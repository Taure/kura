-module(kura_query_compiler).
-moduledoc """
Public entry point for compiling `kura_query` ASTs into SQL.

Resolves the dialect per repo: the configured `dialect` module lives in
the repo's config map (set automatically when the repo declares a
`{backend, ...}`). Different repos in the same app may use different
dialects.

This module is internal. Use `kura_repo_worker` for executing queries.
""".

-include("kura.hrl").

-export([
    to_sql/2,
    to_sql_cached/2,
    statement/2,
    facts/1,
    microsecond_columns/1,
    to_sql_from/3,
    insert/4,
    insert/5,
    update/5,
    delete/3,
    update_all/3,
    delete_all/2,
    insert_all/4,
    insert_all/5,
    dialect/1
]).

-export_type([facts/0]).

-doc """
What holds for every query of one shape, so that a cached shape is not
walked again: how its parameters are shown to telemetry, the table telemetry
names as its source, what it reads that needs a tenant, and which of its
result columns hold a `utc_datetime_usec` value.
""".
-type facts() :: #{
    shown := plain | redacted | hidden,
    source := binary() | undefined,
    tenant_scoped := [atom() | binary()],
    microsecond_columns := [binary()]
}.

-doc """
Return the dialect module configured for `RepoMod`.

Resolution order:

1. `dialect` key in the repo's config map (multi-repo or v2.4 flat env).
2. Global `application:get_env(kura, dialect)` for legacy single-dialect setups.
""".
-spec dialect(module()) -> module().
dialect(RepoMod) ->
    case kura_dialect:of_repo(RepoMod) of
        undefined -> error({no_dialect_configured, RepoMod});
        Dialect -> Dialect
    end.

-doc """
Compile a query record into `{SQL, Params}` for `RepoMod`'s dialect.

Every query compiled here, and by the other query entry points in this
module, is first confined to the ambient tenant with
`kura_tenant:scope_query/2`, so no caller of this module can compile a query that
skips it.

Each of those entry points first runs both guards over the whole query:
the distance checks that `kura_query:order_by/2`,
`kura_query:select_expr/2`, `kura_query:where/2` and
`kura_query:having/2` apply, and the encrypted filter guard with
`kura_query:check_encrypted/1`, so a `#kura_query{}` record built or
updated without `kura_query:where/2` cannot bind an encrypted field's
plaintext either.
""".
-spec to_sql(module(), #kura_query{}) -> {iodata(), [term()]}.
to_sql(RepoMod, Query) ->
    ok = kura_query:check_distances(Query),
    ok = kura_query:check_encrypted(Query),
    ok = check_capabilities(RepoMod, Query),
    compile_query(RepoMod, Query).

-spec check_capabilities(module(), #kura_query{}) -> ok.
check_capabilities(RepoMod, Query) ->
    case kura_repo:settings(RepoMod) of
        #{pool_module := PoolMod} when is_atom(PoolMod) ->
            kura_capabilities:check_query(PoolMod, Query);
        _ ->
            ok
    end.

%% Compiles without the distance and encrypted checks; every caller has
%% run them on the query.
-spec compile_query(module(), #kura_query{}) -> {iodata(), [term()]}.
compile_query(RepoMod, Query) ->
    Dialect = dialect(RepoMod),
    Dialect:to_sql(convert(Dialect, scope(RepoMod, Query))).

-doc """
Cached `to_sql/2`. The cache key includes `RepoMod` so two repos with
different dialects don't share an entry.

The key is the query's shape, with bound values replaced by markers
(see `kura_query_shape`), so every call that differs only in its values
shares one entry. The entry holds the SQL and a parameter template; the
values are bound into the template on each call. A shape the dialect
cannot compile, or whose template fails
`kura_query_shape:valid_template/2`, is remembered as `uncacheable` and
compiled directly from then on, so a genuine compile error still raises
from the real query.

The key holds the whole shape term, never a hash of it. `erlang:phash2/1`
returns only 27 bits, so a long-lived cache accumulates collisions, and a
collision here does not degrade a lookup - it returns another shape's SQL
and parameter template, so the caller silently reads rows from a
different table.

The key also carries the ambient tenant. An attribute tenant is added to the
query by `to_sql/2` itself, and a nested CTE or combination query keeps
`prefix = undefined` and resolves a prefix tenant from `kura_tenant` at emit
time, so the compiled SQL is a function of ambient state the query term does
not describe. Without the tenant in the key, one tenant's cached entry is
served to the next - a cross-tenant read.

The dialect is deliberately *not* in the key: it is resolved from boot-time
repo config. Swapping a repo's dialect at runtime requires an explicit
`kura_query_cache:flush/0`.

The encrypted filter guard (`kura_query:check_encrypted/1`) runs on a miss,
before anything is stored, and on every call that compiles directly. A hit
skips it: the guard reads the sources, joins, selects, CTEs, combinations and
the structure of every condition and subquery, all of which the shape keeps,
and never a bound value, which is all the shape replaces. A hit therefore
means a query of the same shape already passed. The capability check
(`kura_capabilities:check_query/2`) runs at the same points for the same
reason. A query the shape split
cannot take apart, such as one with an improper condition list, goes through
`to_sql/2`, so it is checked and never cached.

An entry also holds what else is the same for every query of its shape
(`t:facts/0`): what it reads that needs a tenant, how telemetry may show its
parameters, and the table telemetry names. A hit judges the tenant
requirement by the first and hands the rest to the caller, so nothing walks
the query again.
""".
-spec to_sql_cached(module(), #kura_query{}) -> {iodata(), [term()]}.
to_sql_cached(RepoMod, Query) ->
    {SQL, Params, _Facts} = statement(RepoMod, Query),
    {SQL, Params}.

-doc false.
-spec statement(module(), #kura_query{}) -> {iodata(), [term()], facts()}.
statement(RepoMod, Query) ->
    case split(convert(dialect(RepoMod), Query)) of
        {ok, Shape, Values} -> cached(RepoMod, Query, Shape, Values);
        malformed -> compiled(RepoMod, Query)
    end.

-spec compiled(module(), #kura_query{}) -> {iodata(), [term()], facts()}.
compiled(RepoMod, Query) ->
    {SQL, Params} = to_sql(RepoMod, Query),
    {SQL, Params, facts(Query)}.

-doc false.
-spec facts(#kura_query{}) -> facts().
facts(Query) ->
    Sources = kura_query:sources(Query),
    #{
        shown => kura_redact:mode(Query, Sources),
        source => kura_db:source_name(Query#kura_query.from),
        tenant_scoped => kura_tenant:scoped_in(Sources),
        microsecond_columns => microsecond_columns(Query)
    }.

-doc """
The names of `Query`'s result columns that hold a `utc_datetime_usec` value,
as the statement names them: a field's column, or its alias in a select
expression, or `min` and `max` over such a field. A field the from schema does
not have is looked for in the joined schemas. A select expression's alias
that the from schema loads as one of its fields, by the field's name or by its
column's, is named exactly when that field is `utc_datetime_usec`, whatever
the expression.
""".
-spec microsecond_columns(#kura_query{}) -> [binary()].
microsecond_columns(#kura_query{from = From, select = []}) ->
    kura_schema:microsecond_columns(From);
microsecond_columns(#kura_query{from = From, select = {exprs, Exprs}} = Query) ->
    Types = selectable_types(Query),
    Loaded = loaded_as(From),
    lists:usort([
        atom_to_binary(Alias)
     || {Alias, Expr} <- Exprs, is_atom(Alias), microsecond_alias(Alias, Expr, Loaded, Types)
    ]);
microsecond_columns(#kura_query{from = From, select = Fields} = Query) when is_list(Fields) ->
    Types = selectable_types(Query),
    lists:usort([
        Name
     || Field <- Fields,
        Name <- selected_name(Field, From, Types)
    ]).

selected_name({Agg, Field}, _From, Types) when Agg =:= min; Agg =:= max ->
    [atom_to_binary(Agg) || microsecond_field(Field, Types)];
selected_name(Field, From, Types) when is_atom(Field) ->
    case microsecond_field(Field, Types) of
        true -> [selected_column(Field, From)];
        false -> []
    end;
selected_name(_Field, _From, _Types) ->
    [].

%% A from field renamed in its schema is selected under its column name; any
%% other under the field's.
selected_column(Field, From) ->
    case is_atom(From) andalso kura_schema:is_schema(From) andalso kura_schema:column_map(From) of
        #{Field := Column} -> Column;
        _ -> atom_to_binary(Field)
    end.

%% An alias the from schema has as a field is loaded as that field, so it is
%% read in microseconds exactly when that field is.
microsecond_alias(Alias, Expr, {Loaded, ByColumn}, Types) ->
    Field = maps:get(atom_to_binary(Alias), ByColumn, Alias),
    case is_map_key(Field, Loaded) of
        true -> microsecond_field(Field, Loaded);
        false -> microsecond_expr(Expr, Types)
    end.

%% The from schema's field types, and its renamed columns by name, which is
%% how kura_db loads a row: a key that is a renamed column is that field.
loaded_as(From) when is_atom(From) ->
    case kura_schema:load_plan(From) of
        {Types, _Specs, ByColumn} -> {Types, ByColumn};
        undefined -> {#{}, #{}}
    end;
loaded_as(_Table) ->
    {#{}, #{}}.

microsecond_expr(Field, Types) when is_atom(Field) ->
    microsecond_field(Field, Types);
microsecond_expr({over, {Agg, Field}, _Spec}, Types) when Agg =:= min; Agg =:= max ->
    microsecond_field(Field, Types);
microsecond_expr(_Expr, _Types) ->
    false.

microsecond_field(Field, Types) ->
    case Types of
        #{Field := utc_datetime_usec} -> true;
        #{Field := {array, utc_datetime_usec}} -> true;
        #{} -> false
    end.

%% The from schema's fields, then each joined schema's that the from schema
%% does not have, as a bare field name resolves to them.
selectable_types(#kura_query{from = From, joins = Joins}) ->
    maps:merge(merged([schema_types(S) || {_Type, S, _On, _As} <- Joins]), schema_types(From)).

merged([]) -> #{};
merged([Types | Rest]) -> maps:merge(merged(Rest), Types).

schema_types(Schema) when is_atom(Schema) ->
    case kura_schema:is_schema(Schema) of
        true -> kura_schema:field_types(Schema);
        false -> #{}
    end;
schema_types(_Table) ->
    #{}.

%% A split crash would carry the query's values in its stacktrace.
-spec split(#kura_query{}) -> {ok, #kura_query{}, tuple()} | malformed.
split(Query) ->
    try kura_query_shape:split(Query) of
        {Shape, Values} -> {ok, Shape, Values}
    catch
        error:_ -> malformed
    end.

%% A hit reads the query's facts from the entry: the tenant requirement is
%% judged by the sources the shape was stored with, without a walk.
-spec cached(module(), #kura_query{}, #kura_query{}, tuple()) ->
    {iodata(), [term()], facts()}.
cached(RepoMod, Query, Shape, Values) ->
    ok = kura_query:check_distances(Query),
    Tenant = kura_tenant:get_tenant(),
    Key = {RepoMod, Tenant, Shape},
    case kura_query_cache:get(Key) of
        {ok, {SQL, Template, #{tenant_scoped := Scoped} = Facts}} ->
            ok = kura_tenant:permit(RepoMod, Tenant, Scoped),
            {SQL, kura_query_shape:bind(Template, Values), Facts};
        {ok, uncacheable} ->
            compiled(RepoMod, Query);
        miss ->
            ok = kura_query:check_encrypted(Query),
            ok = check_capabilities(RepoMod, Query),
            #{tenant_scoped := Scoped} = Facts = facts(Query),
            ok = kura_tenant:permit(RepoMod, Tenant, Scoped),
            case compile_shape(RepoMod, Shape, tuple_size(Values)) of
                {ok, {SQL, Template}} ->
                    kura_query_cache:put(Key, {SQL, Template, Facts}),
                    {SQL, kura_query_shape:bind(Template, Values), Facts};
                uncacheable ->
                    kura_query_cache:put(Key, uncacheable),
                    {SQL, Params} = compile_query(RepoMod, Query),
                    {SQL, Params, Facts}
            end
    end.

%% A dialect may reject a marker where its record type promises an integer
%% (`limit`, `offset`), so a crash here means the shape is uncacheable, not
%% that the query is wrong.
-spec compile_shape(module(), #kura_query{}, non_neg_integer()) ->
    {ok, {binary(), [term()]}} | uncacheable.
compile_shape(RepoMod, Shape, Arity) ->
    try compile_query(RepoMod, Shape) of
        {SQL, Template} ->
            case kura_query_shape:valid_template(Template, Arity) of
                true -> {ok, {iolist_to_binary(SQL), Template}};
                false -> uncacheable
            end
    catch
        _:_ -> uncacheable
    end.

-doc "As `to_sql/2`, numbering placeholders from `StartCounter`. Returns `{SQL, Params, NextCounter}`.".
-spec to_sql_from(module(), #kura_query{}, pos_integer()) ->
    {iodata(), [term()], pos_integer()}.
to_sql_from(RepoMod, Query, StartCounter) ->
    ok = kura_query:check_distances(Query),
    ok = kura_query:check_encrypted(Query),
    ok = check_capabilities(RepoMod, Query),
    Dialect = dialect(RepoMod),
    Dialect:to_sql_from(convert(Dialect, scope(RepoMod, Query)), StartCounter).

-doc "Compile a single-row INSERT with `RepoMod`'s dialect. See `c:kura_dialect:insert/3`.".
-spec insert(module(), atom() | module(), [atom()], map()) -> {iodata(), [term()]}.
insert(RepoMod, SchemaOrTable, Fields, Data) ->
    (dialect(RepoMod)):insert(SchemaOrTable, Fields, Data).

-doc "Compile a single-row INSERT with options with `RepoMod`'s dialect. See `c:kura_dialect:insert/4`.".
-spec insert(module(), atom() | module(), [atom()], map(), map()) -> {iodata(), [term()]}.
insert(RepoMod, SchemaOrTable, Fields, Data, Opts) ->
    (dialect(RepoMod)):insert(SchemaOrTable, Fields, Data, Opts).

-doc "Compile an UPDATE by primary key with `RepoMod`'s dialect. See `c:kura_dialect:update/4`.".
-spec update(module(), atom() | module(), [atom()], map(), [{atom(), term()}]) ->
    {iodata(), [term()]}.
update(RepoMod, SchemaOrTable, Fields, Changes, KeyClauses) ->
    (dialect(RepoMod)):update(SchemaOrTable, Fields, Changes, KeyClauses).

-doc "Compile a DELETE by primary key with `RepoMod`'s dialect. See `c:kura_dialect:delete/2`.".
-spec delete(module(), atom() | module(), [{atom(), term()}]) -> {iodata(), [term()]}.
delete(RepoMod, SchemaOrTable, KeyClauses) ->
    (dialect(RepoMod)):delete(SchemaOrTable, KeyClauses).

-doc """
Compile a bulk UPDATE with `RepoMod`'s dialect, after the guards of
`to_sql/2`. A query with a join, order, grouping, having, limit, offset,
distinct, CTE or combination raises
`{kura, {unsupported_in_bulk_write, Clause}}`: the statement would drop it
and write other rows.
""".
-spec update_all(module(), #kura_query{}, map()) -> {iodata(), [term()]}.
update_all(RepoMod, Query, SetMap) ->
    ok = kura_query:check_distances(Query),
    ok = kura_query:check_encrypted(Query),
    ok = check_bulk_write(Query),
    ok = check_capabilities(RepoMod, Query),
    Dialect = dialect(RepoMod),
    Dialect:update_all(convert(Dialect, scope(RepoMod, Query)), SetMap).

-doc "Compile a bulk DELETE with `RepoMod`'s dialect, guarded as `update_all/3` is.".
-spec delete_all(module(), #kura_query{}) -> {iodata(), [term()]}.
delete_all(RepoMod, Query) ->
    ok = kura_query:check_distances(Query),
    ok = kura_query:check_encrypted(Query),
    ok = check_bulk_write(Query),
    ok = check_capabilities(RepoMod, Query),
    Dialect = dialect(RepoMod),
    Dialect:delete_all(convert(Dialect, scope(RepoMod, Query))).

-doc "Compile a multi-row INSERT with `RepoMod`'s dialect. See `c:kura_dialect:insert_all/3`.".
-spec insert_all(module(), atom() | module(), [atom()], [map()]) -> {iodata(), [term()]}.
insert_all(RepoMod, SchemaOrTable, Fields, Rows) ->
    (dialect(RepoMod)):insert_all(SchemaOrTable, Fields, Rows).

-doc "Compile a multi-row INSERT with options with `RepoMod`'s dialect. See `c:kura_dialect:insert_all/4`.".
-spec insert_all(module(), atom() | module(), [atom()], [map()], map()) ->
    {iodata(), [term()]}.
insert_all(RepoMod, SchemaOrTable, Fields, Rows, Opts) ->
    (dialect(RepoMod)):insert_all(SchemaOrTable, Fields, Rows, Opts).

%% A dialect's convert_values/1 is optional (see kura_dialect).
-spec convert(module(), #kura_query{}) -> #kura_query{}.
convert(Dialect, Query) ->
    case has_convert_values(Dialect) of
        true -> Dialect:convert_values(Query);
        false -> Query
    end.

%% function_exported/3 is false for a module not yet loaded.
-spec has_convert_values(module()) -> boolean().
has_convert_values(Dialect) ->
    erlang:function_exported(Dialect, convert_values, 1) orelse
        (not erlang:module_loaded(Dialect) andalso
            code:ensure_loaded(Dialect) =:= {module, Dialect} andalso
            erlang:function_exported(Dialect, convert_values, 1)).

%% A bulk write compiles only the from table, the where conditions and the
%% prefix, so a clause that narrows or widens the rows a SELECT would read
%% must be refused rather than dropped: a dropped join or limit turns
%% `DELETE ... WHERE <joined condition>` into a delete of every row.
%% select, lock, preloads and include_deleted (applied by the repo worker
%% before this) do not change which rows are written.
-spec check_bulk_write(#kura_query{}) -> ok.
check_bulk_write(#kura_query{} = Q) ->
    Clauses = [
        {joins, Q#kura_query.joins =/= []},
        {order_bys, Q#kura_query.order_bys =/= []},
        {group_bys, Q#kura_query.group_bys =/= []},
        {havings, Q#kura_query.havings =/= []},
        {limit, Q#kura_query.limit =/= undefined},
        {offset, Q#kura_query.offset =/= undefined},
        {distinct, Q#kura_query.distinct =/= false},
        {ctes, Q#kura_query.ctes =/= []},
        {combinations, Q#kura_query.combinations =/= []}
    ],
    case [Clause || {Clause, true} <- Clauses] of
        [] -> ok;
        [Clause | _] -> erlang:error({kura, {unsupported_in_bulk_write, Clause}})
    end.

-spec scope(module(), #kura_query{}) -> #kura_query{}.
scope(RepoMod, Query) ->
    kura_tenant:scope_query(RepoMod, kura_tenant:tenant_for(RepoMod, Query), Query).
