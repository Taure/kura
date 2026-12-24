-module(kura_repo_worker).
-moduledoc """
CRUD operations, preloading, transactions, and raw queries.

All functions take a repo module as the first argument and execute against
its connection pool.

```erlang
ok = kura_repo_worker:start(MyRepo),
{ok, Users} = kura_repo_worker:all(MyRepo, kura_query:from(my_user)),
{ok, User} = kura_repo_worker:get(MyRepo, my_user, 1),
{ok, Inserted} = kura_repo_worker:insert(MyRepo, Changeset).
```
""".

-include("kura.hrl").

-export([
    start/1,
    all/2,
    get/3,
    get_by/3,
    one/2,
    insert/2,
    insert/3,
    update/2,
    delete/2,
    update_all/3,
    delete_all/2,
    insert_all/3,
    insert_all/4,
    exists/2,
    reload/3,
    aggregate/3,
    aggregate/4,
    count/2,
    soft_delete/2,
    restore/2,
    transaction/2,
    multi/2,
    preload/4,
    query/3,
    query/4,
    scope_read/1,
    pgo_query/3,
    build_log_event/5,
    build_telemetry_metadata/4,
    extract_source/1,
    default_logger/0
]).

-ifdef(TEST).
-export([
    generate_uuid/1,
    uuid_version/1,
    key_clauses/2,
    join_delete_sql/3,
    join_insert_sql/3,
    dump_field/3,
    join_error/3
]).
-endif.

-doc "What a write to a repo configured `read_only` returns.".
-type write_error() :: {error, read_only}.
-doc "What a failing `after_insert/1` or `after_update/1` hook returns.".
-type hook_error() :: {error, term()}.
-type assoc_change() :: #kura_changeset{} | [#kura_changeset{}].
-export_type([write_error/0, hook_error/0]).

%%----------------------------------------------------------------------
%% Pool management
%%----------------------------------------------------------------------

-doc """
Start the connection pool for the given repo module.

The repo's config is read as `kura_repo:config/1` returns it, `init/1`
applied, and the pool is named by its `pool` key, as at application boot.
The connection settings in it go to its `pool_module`, which maps them onto
its own options and defaults; kura's own settings are kept back. Returns
`{error, Reason}` when the pool does
not start, with any secret in `Reason` replaced by `redacted`. A pool module
that raises instead makes this raise
`{pool_start_failed, RepoMod, {Class, Redacted}}`. A repo `init/1` that raises
returns `{error, {init_failed, {Class, Shape}}}`, keeping only the shape of its
reason; see `kura_db:start_pool/1`. A pool name another repo's running pool
already has returns `{error, {pool_owned_by, Owner}}`.

Queries then use the settings the pool was started with, without calling
`init/1` again. Calling `start/1` again on a running pool returns `ok` and
re-reads them. When they changed, storing them replaces a `persistent_term`,
which triggers a global garbage collection over every process, so refresh on
a config change, not per request. Settings that are unchanged cost nothing.

A running pool keeps the connection settings it was started with: calling
`start/1` again after changing the credentials returns `ok` and changes
nothing in the pool. Call `kura_db:stop_pool/1` and then `start/1` to apply
new credentials.
""".
-spec start(module()) -> ok | {error, term()}.
start(RepoMod) ->
    kura_db:start_pool(RepoMod).

-doc "Execute a query and return all matching rows.".
-spec all(module(), #kura_query{}) -> {ok, [map()]} | {error, term()}.
all(RepoMod, Query) ->
    {SQL, Params, #{shown := Mode, source := Source, microsecond_columns := UsecColumns}} =
        kura_query_compiler:statement(RepoMod, scope_read(Query)),

    Schema = Query#kura_query.from,
    Shown = kura_redact:shown(Mode, Params),
    case kura_db:query(RepoMod, SQL, Params, Shown, Source, {columns, UsecColumns}) of
        #{command := select, rows := Rows} ->
            Loaded = kura_db:load_rows(RepoMod, Schema, Rows),
            case Query#kura_query.preloads of
                [] -> {ok, Loaded};
                Preloads -> {ok, kura_preloader:do_preload(RepoMod, Loaded, Schema, Preloads)}
            end;
        {error, _} = Err ->
            Err
    end.

-doc """
Fetch a single record by primary key.

For a single-key schema pass the bare key value; for a composite-key
schema pass a `#{field => value}` map covering every key column. A
map-valued single key must be wrapped as `#{KeyField => Map}`, since a
bare map is read as a composite key spec.
""".
-spec get(module(), module(), term()) -> {ok, map()} | {error, not_found} | {error, term()}.
get(RepoMod, SchemaMod, Spec) ->
    Q = apply_clauses(kura_query:from(SchemaMod), key_clauses(SchemaMod, Spec)),
    case all(RepoMod, Q) of
        {ok, [Row]} -> {ok, Row};
        {ok, []} -> {error, not_found};
        {error, _} = Err -> Err
    end.

%% Build the primary-key WHERE clauses from a key spec: a bare value is
%% sugar for a single-key schema; a map addresses each key column.
key_clauses(SchemaMod, Spec) when is_map(Spec) ->
    [{F, fetch_key_field(F, Spec, SchemaMod)} || F <- kura_schema:key(SchemaMod)];
key_clauses(SchemaMod, Value) ->
    case kura_schema:key(SchemaMod) of
        [F] -> [{F, Value}];
        Key -> error({key_spec_required, SchemaMod, Key})
    end.

fetch_key_field(F, Spec, SchemaMod) ->
    case Spec of
        #{F := V} -> V;
        #{} -> error({incomplete_key, SchemaMod, F})
    end.

-doc """
Fetch a single record matching all key-value clauses.

Each clause is an equality and its value is always bound, so an atom taken
from a request cannot turn into an operator: `{status, is_not_nil}` compares
`status` with the atom rather than testing for `NULL`. For a `NULL` test use
`one/2` with `kura_query:where/2` and `{Field, is_nil}`.
""".
-spec get_by(module(), module(), [{atom(), term()}]) ->
    {ok, map()} | {error, not_found} | {error, term()}.
get_by(RepoMod, SchemaMod, Clauses) ->
    Q = apply_clauses(kura_query:from(SchemaMod), Clauses),
    case all(RepoMod, Q) of
        {ok, [Row]} -> {ok, Row};
        {ok, []} -> {error, not_found};
        {ok, [_ | _]} -> {error, multiple_results};
        {error, _} = Err -> Err
    end.

-doc "Execute a query and return exactly one result (adds LIMIT 1).".
-spec one(module(), #kura_query{}) -> {ok, map()} | {error, not_found} | {error, term()}.
one(RepoMod, Query) ->
    Q = kura_query:limit(Query, 1),
    case all(RepoMod, Q) of
        {ok, [Row]} -> {ok, Row};
        {ok, []} -> {error, not_found};
        {error, _} = Err -> Err
    end.

-doc "Check if any record matches the query.".
-spec exists(module(), #kura_query{}) -> {ok, boolean()} | {error, term()}.
exists(RepoMod, Query) ->
    Q = kura_query:limit(Query, 1),
    case all(RepoMod, Q) of
        {ok, []} -> {ok, false};
        {ok, [_ | _]} -> {ok, true};
        {error, _} = Err -> Err
    end.

-doc "Re-fetch a record from the database by its primary key.".
-spec reload(module(), module(), map()) -> {ok, map()} | {error, term()}.
reload(RepoMod, SchemaMod, Record) ->
    Key = kura_schema:key(SchemaMod),
    case maps:with(Key, Record) of
        Spec when map_size(Spec) =:= length(Key) -> get(RepoMod, SchemaMod, Spec);
        _ -> {error, no_primary_key}
    end.

-doc """
Run an aggregate function on a query. Supported: `count`, `sum`, `avg`, `min`, `max`.

The query is scoped as `all/2` scopes it: soft-deleted rows are left out
unless the query asks for them with `kura_query:with_deleted/1`, and the
current tenant applies.

```erlang
{ok, 42} = kura_repo_worker:aggregate(MyRepo, Q, count).
{ok, 150.5} = kura_repo_worker:aggregate(MyRepo, Q, {sum, score}).
```
""".
-spec aggregate(module(), #kura_query{}, count | {count | sum | avg | min | max, atom()}) ->
    {ok, term()} | {error, term()}.
aggregate(RepoMod, Query, count) ->
    aggregate(RepoMod, Query, {count, '*'});
aggregate(RepoMod, Query, {Agg, Field}) ->
    AggQ = Query#kura_query{
        select = [{Agg, Field}],
        order_bys = [],
        limit = undefined,
        offset = undefined,
        preloads = [],
        distinct = false
    },
    {SQL, Params} = kura_query_compiler:to_sql(RepoMod, scope_read(AggQ)),
    Shown = kura_redact:query_params(AggQ, Params),
    UsecColumns = kura_query_compiler:microsecond_columns(AggQ),
    Source = kura_db:source_name(AggQ#kura_query.from),
    case kura_db:query(RepoMod, SQL, Params, Shown, Source, {columns, UsecColumns}) of
        #{rows := [Row]} -> {ok, aggregated(maps:get(Agg, Row), UsecColumns, Field)};
        #{rows := []} -> {ok, nil};
        {error, _} = Err -> Err
    end.

%% min or max over a microsecond field is never loaded through the schema, so
%% a seconds tuple, from a driver that ignored the request, is caught here.
aggregated({{_, _, _}, {_, _, _}}, [_ | _], Field) ->
    erlang:error({kura, {microseconds_not_decoded, Field}});
aggregated(Value, _UsecColumns, _Field) ->
    Value.

-doc """
Run an aggregate with a default value when the result is nil/null.

```erlang
{ok, 0} = kura_repo_worker:aggregate(MyRepo, Q, {sum, score}, 0).
```
""".
-spec aggregate(module(), #kura_query{}, count | {count | sum | avg | min | max, atom()}, term()) ->
    {ok, term()} | {error, term()}.
aggregate(RepoMod, Query, Agg, Default) ->
    case aggregate(RepoMod, Query, Agg) of
        {ok, nil} -> {ok, Default};
        {ok, null} -> {ok, Default};
        {ok, undefined} -> {ok, Default};
        Other -> Other
    end.

-doc """
Count all rows matching a query.

```erlang
{ok, 42} = kura_repo_worker:count(MyRepo, kura_query:from(my_schema)).
```
""".
-spec count(module(), #kura_query{}) -> {ok, non_neg_integer()} | {error, term()}.
count(RepoMod, Query) ->
    case aggregate(RepoMod, Query, count) of
        {ok, N} when is_integer(N) -> {ok, N};
        {error, _} = Err -> Err
    end.

-doc """
Soft-delete a record by setting `deleted_at` to the current timestamp.
The record remains in the database but is excluded from normal queries.

Returns `{error, not_soft_deletable}` if the schema has no `deleted_at` field.
""".
-spec soft_delete(module(), #kura_changeset{}) -> {ok, map()} | {error, term()}.
soft_delete(RepoMod, CS = #kura_changeset{schema = SchemaMod}) ->
    case has_soft_delete(SchemaMod) of
        true ->
            Now = os:system_time(microsecond),
            CS1 = kura_changeset:put_change(CS, deleted_at, stamped(SchemaMod, deleted_at, Now)),
            update(RepoMod, CS1);
        false ->
            {error, not_soft_deletable}
    end.

-doc """
Restore a soft-deleted record by clearing its `deleted_at` field.
""".
-spec restore(module(), #kura_changeset{}) -> {ok, map()} | {error, term()}.
restore(RepoMod, CS = #kura_changeset{schema = SchemaMod}) ->
    case has_soft_delete(SchemaMod) of
        true ->
            CS1 = kura_changeset:put_change(CS, deleted_at, undefined),
            update(RepoMod, CS1);
        false ->
            {error, not_soft_deletable}
    end.

guard_write(RepoMod, Fun) ->
    case kura_repo:read_only(RepoMod) of
        true -> {error, read_only};
        false -> Fun()
    end.

-doc "Insert a record from a changeset. Returns `{error, Changeset}` with errors on failure.".
-spec insert(module(), #kura_changeset{}) ->
    {ok, map()} | {error, #kura_changeset{}} | hook_error() | write_error().
insert(RepoMod, CS) ->
    insert(RepoMod, CS, #{}).

-doc """
Insert a record from a changeset with options, such as
`#{on_conflict => {Target, Action}}` for an upsert.

Runs the same pipeline as `insert/2`: `prepare_changes/2` functions,
`before_insert/1` and `after_insert/1`, and the changeset's associations, in
one transaction when there are any.

`after_insert/1` runs whenever the statement returns a row, so on an upsert
it also runs when the conflict updated an existing row. When the conflict
leaves the row as it was (`nothing`, or a row the tenant guard refuses), no
row comes back: the result is the changeset's data with its changes applied,
`after_insert/1` does not run and no association is written.

A changeset with associations takes no `on_conflict` action but `nothing`,
since an upsert that updates a row would insert its children again: it
raises `{kura, on_conflict_with_assocs}`.
""".
-spec insert(module(), #kura_changeset{}, map()) ->
    {ok, map()} | {error, #kura_changeset{}} | hook_error() | write_error().
insert(RepoMod, CS, Opts) ->
    guard_write(RepoMod, fun() -> do_insert(RepoMod, CS, Opts) end).

do_insert(_RepoMod, CS = #kura_changeset{valid = false}, _Opts) ->
    {error, CS#kura_changeset{action = insert}};
do_insert(RepoMod, CS = #kura_changeset{schema = SchemaMod}, Opts) ->
    ok = permit_write(RepoMod, SchemaMod),
    insert_permitted(RepoMod, CS, Opts).

insert_permitted(RepoMod, CS = #kura_changeset{schema = SchemaMod, assoc_changes = AC}, Opts0) when
    map_size(AC) > 0
->
    ok = refuse_upsert_with_assocs(Opts0),
    Opts = guard_upsert(SchemaMod, Opts0),
    atomically(RepoMod, fun() ->
        case insert_record(RepoMod, CS, Opts) of
            {ok, ParentRow} ->
                persist_assoc_changes(RepoMod, CS#kura_changeset{action = insert}, ParentRow);
            {unchanged, Data} ->
                {ok, Data};
            {error, _} = Err ->
                Err
        end
    end);
insert_permitted(RepoMod, CS = #kura_changeset{schema = SchemaMod}, Opts0) ->
    Opts = guard_upsert(SchemaMod, Opts0),
    case needs_transaction(SchemaMod, insert) of
        true -> atomically(RepoMod, fun() -> inserted(insert_record(RepoMod, CS, Opts)) end);
        false -> inserted(insert_record(RepoMod, CS, Opts))
    end.

refuse_upsert_with_assocs(#{on_conflict := {_Target, nothing}}) ->
    ok;
refuse_upsert_with_assocs(#{on_conflict := {_Target, nothing, _Opts}}) ->
    ok;
refuse_upsert_with_assocs(#{on_conflict := _}) ->
    erlang:error({kura, on_conflict_with_assocs});
refuse_upsert_with_assocs(#{}) ->
    ok.

inserted({unchanged, Data}) -> {ok, Data};
inserted(Result) -> Result.

-doc """
Update a record from a changeset. No-op if there are no changes.

With `kura_changeset:optimistic_lock/2` set, a row whose lock field no longer
matches returns `{error, stale}`.
""".
-spec update(module(), #kura_changeset{}) ->
    {ok, map()} | {error, #kura_changeset{}} | {error, stale} | hook_error() | write_error().
update(RepoMod, CS) ->
    guard_write(RepoMod, fun() -> do_update(RepoMod, CS) end).

do_update(_RepoMod, CS = #kura_changeset{valid = false}) ->
    {error, CS#kura_changeset{action = update}};
do_update(
    RepoMod, CS = #kura_changeset{schema = SchemaMod, changes = Changes, assoc_changes = AC}
) when
    map_size(Changes) > 0; map_size(AC) > 0
->
    ok = permit_write(RepoMod, SchemaMod),
    update_permitted(RepoMod, CS);
do_update(RepoMod, CS) ->
    update_permitted(RepoMod, CS).

update_permitted(RepoMod, CS = #kura_changeset{assoc_changes = AC}) when map_size(AC) > 0 ->
    atomically(RepoMod, fun() ->
        case update_record(RepoMod, CS) of
            {ok, ParentRow} ->
                persist_assoc_changes(RepoMod, CS#kura_changeset{action = update}, ParentRow);
            {error, _} = Err ->
                Err
        end
    end);
update_permitted(RepoMod, CS = #kura_changeset{schema = SchemaMod}) ->
    case needs_transaction(SchemaMod, update) of
        true -> atomically(RepoMod, fun() -> update_record(RepoMod, CS) end);
        false -> update_record(RepoMod, CS)
    end.

-doc "Delete the record referenced by the changeset's data.".
-spec delete(module(), #kura_changeset{}) -> {ok, map()} | {error, term()}.
delete(RepoMod, CS) ->
    guard_write(RepoMod, fun() -> do_delete(RepoMod, CS) end).

do_delete(RepoMod, #kura_changeset{schema = SchemaMod, data = Data}) ->
    ok = permit_write(RepoMod, SchemaMod),
    case needs_transaction(SchemaMod, delete) of
        true -> atomically(RepoMod, fun() -> delete_record(RepoMod, SchemaMod, Data) end);
        false -> delete_record(RepoMod, SchemaMod, Data)
    end.

%% A `{error, _}` from `Fun` is thrown so the transaction rolls back, nested or
%% not, rather than commit whatever was written before it.
atomically(RepoMod, Fun) ->
    Rollback = make_ref(),
    try
        kura_db:transaction_ok(RepoMod, fun() ->
            case Fun() of
                {ok, _} = Ok -> Ok;
                {error, Reason} -> throw({Rollback, Reason})
            end
        end)
    catch
        throw:{Rollback, Reason} -> {error, Reason}
    end.

-doc """
Bulk update all rows matching the query, returning the count of affected rows.

The statement is built from the query's `from`, its where conditions and its
prefix. A query with a join, an `order_by`, a `group_by`, a having, a limit,
an offset, a distinct, a CTE or a combination raises
`{kura, {unsupported_in_bulk_write, Clause}}`, since the write would
otherwise ignore the clause and touch rows the query does not select.
`Clause` is the first of `joins`, `order_bys`, `group_bys`, `havings`,
`limit`, `offset`, `distinct`, `ctes` and `combinations`, in that order,
that the query sets.
""".
-spec update_all(module(), #kura_query{}, map()) -> {ok, non_neg_integer()} | {error, term()}.
update_all(RepoMod, Query, Updates) ->
    guard_write(RepoMod, fun() -> do_update_all(RepoMod, Query, Updates) end).

do_update_all(RepoMod, Query, Updates) ->
    Q1 = scope_read(Query),
    From = Q1#kura_query.from,
    case dump_set_map(From, pin_tenant(From, Updates)) of
        {error, _} = DumpErr ->
            DumpErr;
        {ok, Dumped} ->
            {SQL, Params} = kura_query_compiler:update_all(RepoMod, Q1, Dumped),
            Shown = kura_redact:update_all_params(Q1, maps:keys(Dumped), Params),
            Source = kura_db:source_name(Q1#kura_query.from),

            case kura_db:query(RepoMod, SQL, Params, Shown, Source, Q1#kura_query.from) of
                #{command := update, num_rows := Count} -> {ok, Count};
                {error, _} = Err -> Err
            end
    end.

-doc """
Bulk delete all rows matching the query, returning the count of deleted rows.

Raises `{kura, {unsupported_in_bulk_write, Clause}}` for the same clauses as
`update_all/3`: `Clause` is the first of `joins`, `order_bys`,
`group_bys`, `havings`, `limit`, `offset`, `distinct`, `ctes` and
`combinations`, in that order, that the query sets.
""".
-spec delete_all(module(), #kura_query{}) -> {ok, non_neg_integer()} | {error, term()}.
delete_all(RepoMod, Query) ->
    guard_write(RepoMod, fun() -> do_delete_all(RepoMod, Query) end).

do_delete_all(RepoMod, Query) ->
    Q1 = scope_read(Query),
    {SQL, Params} = kura_query_compiler:delete_all(RepoMod, Q1),

    Shown = kura_redact:query_params(Q1, Params),
    Schema = Q1#kura_query.from,
    case kura_db:query(RepoMod, SQL, Params, Shown, kura_db:source_name(Schema), Schema) of
        #{command := delete, num_rows := Count} -> {ok, Count};
        {error, _} = Err -> Err
    end.

-doc """
Bulk insert a list of maps in one statement, returning the count of
inserted rows.

An empty list inserts nothing and returns `{ok, 0}` without a statement.

Every entry must set the same fields. The statement has one column list,
so an entry with a field the others lack, or without one they have,
returns `{error, {entries_differ, Fields, EntryFields}}` and nothing is
written.

A statement holds a limited number of bound values, 65535 on PostgreSQL,
and each entry binds one per field. A list over the limit raises
`{kura, {too_many_parameters, Count, Max}}`. Split the list and insert
the parts inside one transaction.
""".
-spec insert_all(module(), module(), [map()]) -> {ok, non_neg_integer()} | {error, term()}.
insert_all(RepoMod, SchemaMod, Entries) ->
    guard_write(RepoMod, fun() -> do_insert_all(RepoMod, SchemaMod, Entries) end).

do_insert_all(RepoMod, SchemaMod, Entries) ->
    do_insert_all(RepoMod, SchemaMod, Entries, #{}).

-doc """
Bulk insert with options. `#{returning => true | [atom()]}` returns
inserted rows, so an empty list returns `{ok, 0, []}`. See `insert_all/3`
for the limits on the entries.
""".
-spec insert_all(module(), module(), [map()], map()) ->
    {ok, non_neg_integer()} | {ok, non_neg_integer(), [map()]} | {error, term()}.
insert_all(RepoMod, SchemaMod, Entries, Opts) ->
    guard_write(RepoMod, fun() -> do_insert_all(RepoMod, SchemaMod, Entries, Opts) end).

do_insert_all(RepoMod, SchemaMod, Entries, Opts) ->
    case dump_entries(SchemaMod, tenant_entries(RepoMod, SchemaMod, Entries)) of
        {error, _} = DumpErr -> DumpErr;
        {ok, Rows} -> do_insert_all_rows(RepoMod, SchemaMod, Rows, guard_upsert(SchemaMod, Opts))
    end.

do_insert_all_rows(_RepoMod, _SchemaMod, [], #{returning := RetOpt}) when
    RetOpt =:= true; is_list(RetOpt)
->
    {ok, 0, []};
do_insert_all_rows(_RepoMod, _SchemaMod, [], _Opts) ->
    {ok, 0};
do_insert_all_rows(RepoMod, SchemaMod, [First | _] = Rows, Opts) ->
    Fields = maps:keys(First),
    case entry_with_other_fields(Rows, Fields, length(Fields)) of
        none -> insert_rows(RepoMod, SchemaMod, Fields, Rows, Opts);
        Row -> {error, {entries_differ, Fields, maps:keys(Row)}}
    end.

entry_with_other_fields([], _Fields, _Count) ->
    none;
entry_with_other_fields([Row | Rest], Fields, Count) ->
    case map_size(Row) =:= Count andalso lists:all(fun(F) -> is_map_key(F, Row) end, Fields) of
        true -> entry_with_other_fields(Rest, Fields, Count);
        false -> Row
    end.

insert_rows(RepoMod, SchemaMod, Fields, Rows, Opts) ->
    {SQL, Params} = kura_query_compiler:insert_all(RepoMod, SchemaMod, Fields, Rows, Opts),
    Shown = kura_redact:write_params(SchemaMod, Fields, Params),

    case Opts of
        #{returning := RetOpt} when RetOpt =:= true; is_list(RetOpt) ->
            case
                kura_db:query(
                    RepoMod, SQL, Params, Shown, kura_db:source_name(SchemaMod), SchemaMod
                )
            of
                #{command := insert, num_rows := Count, rows := RetRows} ->
                    Loaded = kura_db:load_rows(RepoMod, SchemaMod, RetRows),
                    {ok, Count, Loaded};
                {error, _} = Err ->
                    Err
            end;
        #{} ->
            case
                kura_db:query(
                    RepoMod, SQL, Params, Shown, kura_db:source_name(SchemaMod), SchemaMod
                )
            of
                #{command := insert, num_rows := Count} -> {ok, Count};
                {error, _} = Err -> Err
            end
    end.

-doc "Execute a function inside a database transaction.".
-spec transaction(module(), fun(() -> term())) -> term().
transaction(RepoMod, Fun) ->
    kura_db:transaction(RepoMod, Fun).

-doc "Execute a `kura_multi` pipeline inside a transaction.".
-spec multi(module(), kura_multi:t()) ->
    {ok, map()} | {error, atom(), term(), map()}.
multi(RepoMod, Multi) ->
    Ops = kura_multi:to_list(Multi),
    try
        kura_db:transaction(RepoMod, fun() ->
            execute_multi_ops(RepoMod, Ops, #{})
        end)
    catch
        throw:{multi_error, Name, Value, Completed} ->
            {error, Name, Value, Completed}
    end.

-doc """
Execute raw SQL with parameters.

Rows come back as the driver decodes them: no schema is involved, so no
field type is applied. A `jsonb` column arrives as its JSON text, and an
enum column as a binary. Decode such a column yourself (`json:decode/1`),
extract the value in SQL (`metadata->>'key'`), or read through a schema
query, which loads every column through its field type.

A row is a map from column name to value. With
`{kura, [{raw_row_binary_keys, true}]}`, or `query/4` with
`#{keys => binary}`, every key is the column's name as a binary, as in
3.0. Otherwise a key is the atom of the name when that atom exists in the
VM and the binary otherwise, so one row can hold both and a key can change
type when a module is loaded; with the setting unset this logs one warning
per boot. No atom is created either way.

`Params` are reported to telemetry and the query log as they are: kura
cannot tell which of them is sensitive. Use `query/4` when one is.
""".
-spec query(module(), iodata(), [term()]) -> {ok, list()} | {error, term()}.
query(RepoMod, SQL, Params) ->
    query(RepoMod, SQL, Params, #{}).

-doc """
Execute raw SQL as `query/3` does. With `#{sensitive => true}` telemetry
and the query log get `~"[redacted]"` in place of each parameter, and a
failure's code and names without its message or detail. The SQL text is
reported as it is, so keep values out of it.

With `#{keys => binary}` every key of a row is a binary whatever
`raw_row_binary_keys` says: a library that hands rows on pins their shape
this way, and the setting stays the application's.
""".
-spec query(module(), iodata(), [term()], #{sensitive => boolean(), keys => binary}) ->
    {ok, list()} | {error, term()}.
query(RepoMod, SQL, Params, Opts) ->
    case Opts of
        #{keys := binary} -> query(RepoMod, SQL, Params, Opts, binary);
        #{keys := _NotKeys} -> {error, {invalid_option, keys}};
        #{} -> query(RepoMod, SQL, Params, Opts, setting)
    end.

query(RepoMod, SQL, Params, Opts, Keys) ->
    Shown =
        case Opts of
            #{sensitive := true} -> kura_redact:sensitive_params(Params);
            #{} -> Params
        end,
    case kura_db:query(RepoMod, SQL, Params, Shown) of
        #{rows := Rows} -> {ok, kura_db:raw_rows(Rows, Keys)};
        {error, _} = Err -> Err
    end.

%%----------------------------------------------------------------------
%% Preloading (delegated to kura_preloader)
%%----------------------------------------------------------------------

-doc "Preload associations on one or more records (standalone, outside of queries).".
-spec preload(module(), module(), map() | [map()], [atom() | {atom(), list() | map()}]) ->
    map() | [map()].
preload(RepoMod, Schema, Records, Assocs) ->
    kura_preloader:preload(RepoMod, Schema, Records, Assocs).

%%----------------------------------------------------------------------
%% Internal: multi execution
%%----------------------------------------------------------------------

-spec execute_multi_ops(module(), [{atom(), term()}], map()) -> {ok, map()}.
execute_multi_ops(_RepoMod, [], Acc) ->
    {ok, Acc};
execute_multi_ops(RepoMod, [{Name, Op} | Rest], Acc) ->
    case execute_multi_op(RepoMod, Op, Acc) of
        {ok, Result} ->
            execute_multi_ops(RepoMod, Rest, Acc#{Name => Result});
        {error, Value} ->
            throw({multi_error, Name, Value, Acc})
    end.

execute_multi_op(RepoMod, {insert, Fun}, Acc) when is_function(Fun, 1) ->
    execute_multi_op(RepoMod, {insert, Fun(Acc)}, Acc);
execute_multi_op(RepoMod, {insert, CS}, _Acc) ->
    insert(RepoMod, CS);
execute_multi_op(RepoMod, {update, Fun}, Acc) when is_function(Fun, 1) ->
    execute_multi_op(RepoMod, {update, Fun(Acc)}, Acc);
execute_multi_op(RepoMod, {update, CS}, _Acc) ->
    update(RepoMod, CS);
execute_multi_op(RepoMod, {delete, Fun}, Acc) when is_function(Fun, 1) ->
    execute_multi_op(RepoMod, {delete, Fun(Acc)}, Acc);
execute_multi_op(RepoMod, {delete, CS}, _Acc) ->
    delete(RepoMod, CS);
execute_multi_op(_RepoMod, {run, Fun}, Acc) ->
    Fun(Acc).

%%----------------------------------------------------------------------
%% Internal: query bridge (delegates to kura_db)
%%----------------------------------------------------------------------

-doc false.
pgo_query(RepoMod, SQL, Params) ->
    kura_db:query(RepoMod, SQL, Params).

-doc """
The metadata of the `[kura, repo, query]` telemetry event for a statement
and its result. See the [telemetry guide](telemetry.md).

```erlang
1> kura_repo_worker:build_telemetry_metadata(my_repo, ~"SELECT * FROM \"users\"", [], #{rows => []}).
#{error_reason => undefined,num_rows => 0,params => [],
  query => <<"SELECT * FROM \"users\"">>,repo => my_repo,result => ok,
  source => <<"users">>,tenant => undefined}
```
""".
-spec build_telemetry_metadata(module(), iodata(), [term()], term()) -> map().
build_telemetry_metadata(RepoMod, SQL, Params, Result) ->
    kura_db:build_telemetry_metadata(RepoMod, SQL, Params, Result).

-doc """
The table a statement names first, as telemetry reports it. See
`kura_db:extract_source/1`.

```erlang
1> kura_repo_worker:extract_source(~"INSERT INTO \"public\".\"users\" (\"name\") VALUES ($1)").
<<"users">>
2> kura_repo_worker:extract_source(~"SELECT 1").
undefined
```
""".
-spec extract_source(iodata()) -> binary() | undefined.
extract_source(SQL) ->
    kura_db:extract_source(SQL).

insert_record(RepoMod, CS0 = #kura_changeset{schema = SchemaMod}, Opts) ->
    CS1 = run_prepare(CS0),
    case kura_schema:run_before_insert(SchemaMod, CS1) of
        {error, ErrCS} ->
            {error, ErrCS#kura_changeset{action = insert}};
        {ok, CS} ->
            Changes = maybe_apply_tenant_changes(RepoMod, SchemaMod, CS#kura_changeset.changes),
            Changes0 = maybe_generate_pk(RepoMod, SchemaMod, Changes),
            Changes1 = maybe_add_timestamps(SchemaMod, Changes0, insert),
            case dump_changes(SchemaMod, Changes1) of
                {error, DumpErr} ->
                    dump_error_changeset(CS, insert, DumpErr);
                {ok, DumpedChanges} ->
                    {SQL, Params} = insert_sql(RepoMod, SchemaMod, DumpedChanges, Opts),
                    Shown = kura_redact:write_params(
                        SchemaMod, inserted_fields(DumpedChanges, Opts), Params
                    ),
                    case
                        kura_db:query(
                            RepoMod, SQL, Params, Shown, kura_db:source_name(SchemaMod), SchemaMod
                        )
                    of
                        #{command := insert, rows := [Row]} ->
                            Row1 = kura_db:load_row(RepoMod, SchemaMod, Row),
                            kura_schema:run_after_insert(SchemaMod, Row1);
                        #{command := insert, rows := []} ->
                            {unchanged, kura_changeset:apply_changes(CS)};
                        {error, PgError} ->
                            {error, handle_pg_error(CS#kura_changeset{action = insert}, PgError)}
                    end
            end
    end.

%% An upsert binds its replacement values after the row's, so only a plain
%% insert has one parameter per field, in field order.
inserted_fields(DumpedChanges, Opts) when map_size(Opts) =:= 0 -> maps:keys(DumpedChanges);
inserted_fields(DumpedChanges, _Opts) -> {touches, maps:keys(DumpedChanges)}.

insert_sql(RepoMod, SchemaMod, DumpedChanges, Opts) when map_size(Opts) =:= 0 ->
    kura_query_compiler:insert(RepoMod, SchemaMod, maps:keys(DumpedChanges), DumpedChanges);
insert_sql(RepoMod, SchemaMod, DumpedChanges, Opts) ->
    kura_query_compiler:insert(RepoMod, SchemaMod, maps:keys(DumpedChanges), DumpedChanges, Opts).

update_record(RepoMod, CS0 = #kura_changeset{schema = SchemaMod, data = Data}) ->
    CS1 = run_prepare(CS0),
    case kura_schema:run_before_update(SchemaMod, CS1) of
        {error, ErrCS} ->
            {error, ErrCS#kura_changeset{action = update}};
        {ok, CS} ->
            Changes = CS#kura_changeset.changes,
            case map_size(Changes) of
                0 when map_size(CS#kura_changeset.assoc_changes) > 0 ->
                    owned_by_tenant(RepoMod, CS, Data);
                0 ->
                    {ok, Data};
                _ ->
                    KeyClauses = tenant_key_clauses(RepoMod, SchemaMod, key_pairs(SchemaMod, Data)),
                    Changes1 = maybe_add_timestamps(
                        SchemaMod, pin_tenant(SchemaMod, Changes), update
                    ),
                    case dump_changes(SchemaMod, Changes1) of
                        {error, DumpErr} ->
                            dump_error_changeset(CS, update, DumpErr);
                        {ok, DumpedChanges} ->
                            Fields = maps:keys(DumpedChanges),
                            case
                                do_update_query(
                                    RepoMod, CS, SchemaMod, Fields, DumpedChanges, KeyClauses
                                )
                            of
                                {ok, Row} ->
                                    kura_schema:run_after_update(SchemaMod, Row);
                                {error, _} = Err ->
                                    Err
                            end
                    end
            end
    end.

%% With no field to write the key never reaches the database, so a record
%% that is matched on the attribute tenant is looked up before its
%% associations are written.
owned_by_tenant(RepoMod, CS = #kura_changeset{schema = SchemaMod}, Data) ->
    case kura_tenant:attribute(SchemaMod) of
        {_Field, _Value} ->
            Q0 = apply_clauses(kura_query:from(SchemaMod), key_pairs(SchemaMod, Data)),
            case all(RepoMod, kura_query:limit(Q0#kura_query{include_deleted = true}, 1)) of
                {ok, [Row]} ->
                    {ok, Row};
                {ok, []} ->
                    {error,
                        kura_changeset:add_error(
                            CS#kura_changeset{action = update}, base, ~"record not found"
                        )};
                {error, _} = Err ->
                    Err
            end;
        none ->
            {ok, Data}
    end.

do_update_query(RepoMod, CS, SchemaMod, Fields, DumpedChanges, KeyClauses) ->
    case CS#kura_changeset.optimistic_lock of
        undefined ->
            {SQL, Params} = kura_query_compiler:update(
                RepoMod, SchemaMod, Fields, DumpedChanges, KeyClauses
            ),
            Shown = kura_redact:write_params(
                SchemaMod, Fields ++ clause_fields(KeyClauses), Params
            ),
            case
                kura_db:query(
                    RepoMod, SQL, Params, Shown, kura_db:source_name(SchemaMod), SchemaMod
                )
            of
                #{command := update, rows := [Row]} ->
                    {ok, kura_db:load_row(RepoMod, SchemaMod, Row)};
                #{command := update, rows := []} ->
                    {error,
                        kura_changeset:add_error(
                            CS#kura_changeset{action = update},
                            base,
                            ~"record not found"
                        )};
                {error, PgError} ->
                    {error, handle_pg_error(CS#kura_changeset{action = update}, PgError)}
            end;
        LockField ->
            Data = CS#kura_changeset.data,
            LockValue = maps:get(LockField, Data, 0),
            LockClauses = KeyClauses ++ [{LockField, LockValue}],
            {SQL, Params} = kura_query_compiler:update(
                RepoMod, SchemaMod, Fields, DumpedChanges, LockClauses
            ),
            Shown = kura_redact:write_params(
                SchemaMod, Fields ++ clause_fields(LockClauses), Params
            ),
            case
                kura_db:query(
                    RepoMod, SQL, Params, Shown, kura_db:source_name(SchemaMod), SchemaMod
                )
            of
                #{command := update, rows := [Row]} ->
                    {ok, kura_db:load_row(RepoMod, SchemaMod, Row)};
                #{command := update, rows := []} ->
                    {error, stale};
                {error, PgError} ->
                    {error, handle_pg_error(CS#kura_changeset{action = update}, PgError)}
            end
    end.

clause_fields(KeyClauses) ->
    [Field || {Field, _Value} <- KeyClauses].

run_prepare(CS = #kura_changeset{prepare = []}) ->
    CS;
run_prepare(CS = #kura_changeset{prepare = Funs}) ->
    apply_prepare_funs(CS, Funs).

-spec apply_prepare_funs(#kura_changeset{}, [fun((#kura_changeset{}) -> #kura_changeset{})]) ->
    #kura_changeset{}.
apply_prepare_funs(CS, []) ->
    CS;
apply_prepare_funs(CS, [Fun | Rest]) ->
    apply_prepare_funs(Fun(CS), Rest).

%% The key column/value pairs from a record, in key order.
key_pairs(SchemaMod, Data) ->
    [{K, maps:get(K, Data)} || K <- kura_schema:key(SchemaMod)].

%% An explicit `=`, so a value is always bound: `{Field, is_nil}` would read
%% the atoms `is_nil` and `is_not_nil` as the NULL tests.
-spec apply_clauses(#kura_query{}, [{atom(), term()}]) -> #kura_query{}.
apply_clauses(Q, []) ->
    Q;
apply_clauses(Q, [{Field, Value} | Rest]) ->
    apply_clauses(kura_query:where(Q, {Field, '=', Value}), Rest).

persist_assoc_changes(RepoMod, CS = #kura_changeset{assoc_changes = AC}, ParentRow) ->
    persist_assocs(RepoMod, CS, ParentRow, maps:to_list(AC)).

persist_assocs(_RepoMod, _CS, Row, []) ->
    {ok, Row};
persist_assocs(RepoMod, CS, Row, [{AssocName, ChildCSs} | Rest]) ->
    SchemaMod = CS#kura_changeset.schema,
    {ok, Assoc} = kura_schema:association(SchemaMod, AssocName),
    Persisted =
        case Assoc#kura_assoc.type of
            many_to_many -> persist_many_to_many(RepoMod, SchemaMod, Row, Assoc, ChildCSs);
            _ -> persist_owned_assoc(RepoMod, SchemaMod, Row, Assoc, ChildCSs)
        end,
    case Persisted of
        {ok, Children} ->
            persist_assocs(RepoMod, CS, Row#{AssocName => Children}, Rest);
        {child_failed, Failed} ->
            AC = CS#kura_changeset.assoc_changes,
            {error, CS#kura_changeset{valid = false, assoc_changes = AC#{AssocName => Failed}}};
        {join_failed, PgError} ->
            {error, join_error(CS, AssocName, PgError)};
        link_missing ->
            {error, kura_changeset:add_error(CS, AssocName, ~"does not exist")};
        {error, Reason} ->
            {error, kura_changeset:add_error(CS, base, child_error(Reason))}
    end.

%% The violated constraint is the join table's, so it is the association
%% that is at fault unless the changeset declares the constraint.
join_error(CS, AssocName, {pgsql_error, #{code := ~"23502"}}) ->
    kura_changeset:add_error(CS, AssocName, ~"can't be blank");
join_error(CS, AssocName, {pgsql_error, #{code := Code} = Error}) when
    Code =:= ~"23505"; Code =:= ~"23503"; Code =:= ~"23514"; Code =:= ~"23P01"
->
    {_Type, DefaultMsg} = violation(Code),
    case find_constraint(CS#kura_changeset.constraints, maps:get(constraint, Error, undefined)) of
        {ok, #kura_constraint{field = Field, message = Msg}} ->
            kura_changeset:add_error(CS, Field, Msg);
        error ->
            kura_changeset:add_error(CS, AssocName, DefaultMsg)
    end;
join_error(CS, AssocName, _PgError) ->
    kura_changeset:add_error(CS, AssocName, ~"could not be saved").

child_error(stale) -> ~"an associated record is stale";
child_error(_Reason) -> ~"an associated record could not be saved".

-spec persist_owned_assoc(
    module(),
    module(),
    map(),
    #kura_assoc{},
    #kura_changeset{} | [#kura_changeset{}]
) -> {ok, map() | [map()]} | {child_failed, assoc_change()} | {error, term()}.
persist_owned_assoc(RepoMod, SchemaMod, AccRow, Assoc, ChildCSs) when is_list(ChildCSs) ->
    Binding = owned_fk_binding(Assoc, SchemaMod, AccRow),
    Bound = [set_owned_fk(ChildCS, Binding) || ChildCS <- ChildCSs],
    persist_children(RepoMod, owned, Bound, ChildCSs);
persist_owned_assoc(RepoMod, SchemaMod, AccRow, Assoc, ChildCS) ->
    Binding = owned_fk_binding(Assoc, SchemaMod, AccRow),
    case persist_child(RepoMod, owned, set_owned_fk(ChildCS, Binding)) of
        {ok, Child} -> {ok, Child};
        {error, #kura_changeset{} = Failed} -> {child_failed, Failed};
        {error, _} = Err -> Err
    end.

%% On a failure the failed changeset takes its place in the list the caller
%% passed, so the parent's `assoc_changes` shows which child it was.
-spec persist_children(
    module(), owned | many_to_many, [#kura_changeset{}], [#kura_changeset{}]
) -> {ok, [map()]} | {child_failed, [#kura_changeset{}]} | {error, term()}.
persist_children(_RepoMod, _Kind, [], _Given) ->
    {ok, []};
persist_children(RepoMod, Kind, [ChildCS | Rest], [Given | GivenRest]) ->
    case persist_child(RepoMod, Kind, ChildCS) of
        {ok, Child} ->
            case persist_children(RepoMod, Kind, Rest, GivenRest) of
                {ok, Children} -> {ok, [Child | Children]};
                {child_failed, Failed} -> {child_failed, [Given | Failed]};
                {error, _} = Err -> Err
            end;
        {error, #kura_changeset{} = Failed} ->
            {child_failed, [Failed | GivenRest]};
        {error, _} = Err ->
            Err
    end.

%% Single-column FKs are the one-element case of the same binding.
owned_fk_binding(Assoc, SchemaMod, AccRow) ->
    FKCols = kura_schema:assoc_fields(Assoc),
    ParentKey =
        case kura_schema:assoc_target_key(Assoc) of
            undefined -> kura_schema:key(SchemaMod);
            Cols -> Cols
        end,
    lists:zip(FKCols, [maps:get(K, AccRow) || K <- ParentKey]).

set_owned_fk(CS, []) ->
    CS;
set_owned_fk(CS, [{Col, Value} | Rest]) ->
    set_owned_fk(kura_changeset:put_change(CS, Col, Value), Rest).

persist_child(RepoMod, _Kind, CS = #kura_changeset{action = insert}) ->
    insert_record(RepoMod, CS, #{});
persist_child(RepoMod, _Kind, CS = #kura_changeset{action = update}) ->
    update_record(RepoMod, CS);
persist_child(_RepoMod, many_to_many, CS = #kura_changeset{action = undefined}) ->
    {ok, kura_changeset:apply_changes(CS)}.

-spec persist_many_to_many(
    module(),
    module(),
    map(),
    #kura_assoc{},
    [#kura_changeset{}]
) ->
    {ok, [map()]}
    | {child_failed, assoc_change()}
    | {join_failed, term()}
    | link_missing
    | {error, term()}.
persist_many_to_many(RepoMod, SchemaMod, AccRow, Assoc, ChildCSs) ->
    case linked(RepoMod, ChildCSs) of
        true -> persist_linked(RepoMod, SchemaMod, AccRow, Assoc, ChildCSs);
        false -> link_missing;
        {error, _} = Err -> Err
    end.

persist_linked(RepoMod, SchemaMod, AccRow, Assoc, ChildCSs) ->
    case persist_children(RepoMod, many_to_many, ChildCSs, ChildCSs) of
        {ok, Children} -> join_many_to_many(RepoMod, SchemaMod, AccRow, Assoc, Children);
        Failed -> Failed
    end.

%% A child with no action links a row by its key, so the row is looked up the
%% way any read is, under the current tenant, before a join row names it.
-spec linked(module(), [#kura_changeset{}]) -> boolean() | {error, term()}.
linked(_RepoMod, []) ->
    true;
linked(RepoMod, [#kura_changeset{action = undefined, schema = RelSchema} = CS | Rest]) ->
    Key = key_pairs(RelSchema, kura_changeset:apply_changes(CS)),
    case exists(RepoMod, apply_clauses(kura_query:from(RelSchema), Key)) of
        {ok, true} -> linked(RepoMod, Rest);
        {ok, false} -> false;
        {error, _} = Err -> Err
    end;
linked(RepoMod, [_Written | Rest]) ->
    linked(RepoMod, Rest).

join_many_to_many(RepoMod, SchemaMod, AccRow, Assoc, Children) ->
    #kura_assoc{schema = RelSchema, join_through = JoinThrough} = Assoc,
    {OwnerCols, RelatedCols} = kura_schema:assoc_join_keys(Assoc),
    Owner = lists:zip(OwnerCols, [maps:get(K, AccRow) || K <- kura_schema:key(SchemaMod)]),
    RelKey = kura_schema:key(RelSchema),
    Dialect = kura_query_compiler:dialect(RepoMod),
    Inserts = [
        join_insert_sql(
            Dialect,
            JoinThrough,
            Owner ++ lists:zip(RelatedCols, [maps:get(K, Child) || K <- RelKey])
        )
     || Child <- Children
    ],
    case join_writes(RepoMod, [join_delete_sql(Dialect, JoinThrough, Owner) | Inserts]) of
        ok -> {ok, Children};
        {error, PgError} -> {join_failed, PgError}
    end.

%% Join-table writes go to the dialect unscoped: a join table has no tenant
%% attribute, and the rows it links were checked under the tenant.
-spec join_delete_sql(module(), kura_dialect:table(), [{atom(), term()}]) ->
    {iodata(), [term()]}.
join_delete_sql(Dialect, JoinThrough, Owner) ->
    Dialect:delete_all(#kura_query{
        from = JoinThrough, wheres = [{Col, '=', Value} || {Col, Value} <- Owner]
    }).

-spec join_insert_sql(module(), kura_dialect:table(), [{atom(), term()}]) ->
    {iodata(), [term()]}.
join_insert_sql(Dialect, JoinThrough, Row) ->
    Dialect:insert_all(JoinThrough, [Col || {Col, _} <- Row], [maps:from_list(Row)]).

join_writes(_RepoMod, []) ->
    ok;
join_writes(RepoMod, [{SQL, Params} | Rest]) ->
    case kura_db:query(RepoMod, SQL, Params) of
        {error, _} = Err -> Err;
        _ -> join_writes(RepoMod, Rest)
    end.

delete_record(RepoMod, SchemaMod, Data) ->
    case kura_schema:run_before_delete(SchemaMod, Data) of
        {error, _} = Err ->
            Err;
        ok ->
            KeyClauses = tenant_key_clauses(RepoMod, SchemaMod, key_pairs(SchemaMod, Data)),
            {SQL, Params} = kura_query_compiler:delete(RepoMod, SchemaMod, KeyClauses),
            Shown = kura_redact:write_params(SchemaMod, clause_fields(KeyClauses), Params),
            case
                kura_db:query(
                    RepoMod, SQL, Params, Shown, kura_db:source_name(SchemaMod), SchemaMod
                )
            of
                #{command := delete, rows := [Row]} ->
                    Row1 = kura_db:load_row(RepoMod, SchemaMod, Row),
                    case kura_schema:run_after_delete(SchemaMod, Row1) of
                        ok -> {ok, Row1};
                        {error, _} = AfterErr -> AfterErr
                    end;
                #{command := delete, rows := []} ->
                    {error, not_found};
                {error, _} = Err ->
                    Err
            end
    end.

-spec dump_set_map(kura_dialect:table() | undefined, map()) ->
    {ok, map()} | {error, {dump_failed, atom(), binary()}}.
dump_set_map(From, Updates) when is_atom(From), From =/= undefined ->
    case is_schema_module(From) of
        true -> dump_set_fields(maps:to_list(Updates), kura_schema:field_specs(From), #{});
        false -> {ok, Updates}
    end;
dump_set_map(_From, Updates) ->
    {ok, Updates}.

dump_set_fields([], _Specs, Acc) ->
    {ok, Acc};
dump_set_fields([{K, V} | Rest], {Types, Encryption} = Specs, Acc) ->
    case Types of
        #{K := Type} ->
            case dump_field(Type, V, field_context(K, Encryption)) of
                {ok, Dumped} -> dump_set_fields(Rest, Specs, Acc#{K => Dumped});
                {error, Msg} -> {error, {dump_failed, K, Msg}}
            end;
        #{} ->
            dump_set_fields(Rest, Specs, Acc#{K => V})
    end.

field_context(K, EncryptionSpecs) ->
    case EncryptionSpecs of
        #{K := #{context := Context}} -> Context;
        #{} -> no_context
    end.

%% The bulk paths take raw maps rather than cast changesets, so a caller
%% reasonably passes a value in the form `cast/2` accepts - `~"admin"` for an
%% enum, `~"2026-01-01"` for a date. Dump first so the cast costs nothing on
%% the happy path, and fall back to casting before failing the write. When the
%% cast also fails its message is the one reported - `dump/2` only knows the
%% shape is wrong, while `cast/2` knows why the value is invalid.
dump_field(Type, V, Context) ->
    case dump_value(Type, V, Context) of
        {ok, Dumped} ->
            {ok, Dumped};
        {error, Msg} ->
            %% cast/2 is not total: it reaches list_to_binary/1 and the
            %% datetime parsers unguarded, and `{custom, Mod}` calls arbitrary
            %% consumer code that can raise anything. Catching keeps the write
            %% fail closed. An {encrypted, _} value never reaches here - its
            %% dump raises rather than returning {error, _} - so the crypto
            %% fail-loud guarantee does not depend on this catch being narrow.
            %% The `of` body is unprotected, so a raise from the re-dump in
            %% dump_cast/4 still propagates.
            try kura_types:cast(Type, V) of
                {ok, Cast} -> dump_cast(Type, Cast, Context, Msg);
                {error, CastMsg} -> {error, CastMsg}
            catch
                error:_ -> {error, Msg};
                throw:_ -> {error, Msg}
            end
    end.

dump_cast(Type, Cast, Context, Msg) ->
    case dump_value(Type, Cast, Context) of
        {ok, Dumped} -> {ok, Dumped};
        {error, _} -> {error, Msg}
    end.

dump_value(Type, V, no_context) -> kura_types:dump(Type, V);
dump_value(Type, V, Context) -> kura_types:dump(Type, V, Context).

is_schema_module(Mod) ->
    case code:ensure_loaded(Mod) of
        {module, Mod} -> erlang:function_exported(Mod, table, 0);
        _ -> false
    end.

-spec dump_entries(module(), [map()]) -> {ok, [map()]} | {error, {dump_failed, atom(), binary()}}.
dump_entries(SchemaMod, Entries) ->
    NonVirtual = kura_schema:non_virtual_fields(SchemaMod),
    dump_entries(SchemaMod, NonVirtual, Entries, []).

dump_entries(_SchemaMod, _NonVirtual, [], Acc) ->
    {ok, lists:reverse(Acc)};
dump_entries(SchemaMod, NonVirtual, [Entry | Rest], Acc) ->
    WithTS = maybe_add_timestamps(SchemaMod, Entry, insert),
    Filtered = maps:with(NonVirtual, WithTS),
    case dump_changes(SchemaMod, Filtered) of
        {ok, Row} -> dump_entries(SchemaMod, NonVirtual, Rest, [Row | Acc]);
        {error, {Field, Msg}} -> {error, {dump_failed, Field, Msg}}
    end.

-spec dump_changes(module(), map()) -> {ok, map()} | {error, {atom(), binary()}}.
dump_changes(SchemaMod, Changes) ->
    NonVirtual = kura_schema:non_virtual_fields(SchemaMod),
    dump_change_fields(maps:to_list(Changes), kura_schema:field_specs(SchemaMod), NonVirtual, #{}).

dump_change_fields([], _Specs, _NonVirtual, Acc) ->
    {ok, Acc};
dump_change_fields([{K, V} | Rest], {Types, Encryption} = Specs, NonVirtual, Acc) ->
    case {lists:member(K, NonVirtual), Types} of
        {false, _} ->
            dump_change_fields(Rest, Specs, NonVirtual, Acc);
        {true, #{K := Type}} ->
            case dump_field(Type, V, field_context(K, Encryption)) of
                {ok, Dumped} -> dump_change_fields(Rest, Specs, NonVirtual, Acc#{K => Dumped});
                {error, Msg} -> {error, {K, Msg}}
            end
    end.

dump_error_changeset(CS, Action, {Field, Msg}) ->
    {error, kura_changeset:add_error(CS#kura_changeset{action = Action}, Field, Msg)}.

%% One reading of the clock, so inserted_at and updated_at of an insert are
%% equal whatever type each has.
maybe_add_timestamps(SchemaMod, Changes, Action) ->
    {OnInsert, OnUpdate} = kura_schema:timestamp_fields(SchemaMod),
    Now = os:system_time(microsecond),
    case Action of
        insert -> stamp(SchemaMod, OnInsert, Changes, Now);
        update -> stamp(SchemaMod, OnUpdate, Changes, Now)
    end.

stamp(_SchemaMod, [], Changes, _Now) ->
    Changes;
stamp(SchemaMod, [Field | Rest], Changes, Now) ->
    Stamped =
        case Changes of
            #{Field := Given} -> Given;
            #{} -> stamped(SchemaMod, Field, Now)
        end,
    stamp(SchemaMod, Rest, Changes#{Field => Stamped}, Now).

stamped(SchemaMod, Field, Micros) ->
    case kura_schema:field_types(SchemaMod) of
        #{Field := utc_datetime_usec} -> Micros;
        #{} -> calendar:system_time_to_universal_time(Micros, microsecond)
    end.

-spec maybe_generate_pk(module(), module(), map()) -> map().
maybe_generate_pk(RepoMod, SchemaMod, Changes) ->
    case kura_schema:key(SchemaMod) of
        [PK] -> maybe_generate_single_pk(RepoMod, SchemaMod, PK, Changes);
        _ -> Changes
    end.

-spec maybe_generate_single_pk(module(), module(), atom(), map()) -> map().
maybe_generate_single_pk(RepoMod, SchemaMod, PK, Changes) ->
    case maps:is_key(PK, Changes) of
        true ->
            Changes;
        false ->
            case kura_schema:generate_id(SchemaMod) of
                {ok, Id} ->
                    Changes#{PK => Id};
                undefined ->
                    Types = kura_schema:field_types(SchemaMod),
                    case maps:get(PK, Types, undefined) of
                        uuid -> Changes#{PK => generate_uuid(uuid_version(RepoMod))};
                        _ -> Changes
                    end
            end
    end.

-spec uuid_version(module()) -> v7 | v4.
uuid_version(RepoMod) ->
    case maps:get(uuid_version, kura_repo:settings(RepoMod), v4) of
        v7 -> v7;
        _ -> v4
    end.

-spec generate_uuid(v7 | v4) -> binary().
generate_uuid(v7) -> generate_uuid_v7();
generate_uuid(v4) -> generate_uuid_v4().

-spec generate_uuid_v7() -> binary().
generate_uuid_v7() ->
    TsMs = os:system_time(millisecond),
    <<RandA:12, RandB:62, _:6>> = crypto:strong_rand_bytes(10),
    format_uuid(<<TsMs:48, 7:4, RandA:12, 2:2, RandB:62>>).

-spec generate_uuid_v4() -> binary().
generate_uuid_v4() ->
    <<A:48, _:4, B:12, _:2, C:62>> = crypto:strong_rand_bytes(16),
    format_uuid(<<A:48, 4:4, B:12, 2:2, C:62>>).

-spec format_uuid(binary()) -> binary().
format_uuid(Bytes) ->
    Hex = binary:encode_hex(Bytes, lowercase),
    <<P1:8/binary, P2:4/binary, P3:4/binary, P4:4/binary, P5:12/binary>> = Hex,
    <<P1/binary, "-", P2/binary, "-", P3/binary, "-", P4/binary, "-", P5/binary>>.

handle_pg_error(CS, {pgsql_error, Fields}) when is_map(Fields) ->
    handle_pg_error(CS, Fields);
handle_pg_error(CS, {pgsql_error, Fields}) when is_list(Fields) ->
    handle_pg_error(CS, maps:from_list(Fields));
handle_pg_error(CS, #{code := Code, constraint := Constraint} = Error) when
    Code =:= ~"23505"; Code =:= ~"23503"; Code =:= ~"23514"; Code =:= ~"23P01"
->
    {Type, DefaultMsg} = violation(Code),
    case find_constraint(CS#kura_changeset.constraints, Constraint) of
        {ok, #kura_constraint{field = Field, message = Msg}} ->
            kura_changeset:add_error(CS, Field, Msg);
        error ->
            Field = constraint_field(CS#kura_changeset.schema, Type, Error),
            kura_changeset:add_error(CS, Field, DefaultMsg)
    end;
handle_pg_error(CS, #{code := ~"23502", column := Column} = Error) ->
    Field =
        case on_table(CS#kura_changeset.schema, Error) of
            {true, _Table} -> column_field(CS#kura_changeset.schema, Column);
            false -> base
        end,
    kura_changeset:add_error(CS, Field, ~"can't be blank");
handle_pg_error(CS, #{code := Code}) when
    Code =:= ~"23505"; Code =:= ~"23503"; Code =:= ~"23514"; Code =:= ~"23P01"
->
    {_Type, DefaultMsg} = violation(Code),
    kura_changeset:add_error(CS, base, DefaultMsg);
handle_pg_error(CS, Reason) ->
    kura_changeset:add_error(CS, base, base_message(Reason)).

%% The server's text can quote a value and a driver may withhold it, so only
%% an SQLSTATE code is shown.
base_message(#{code := <<_:5/binary>> = Code}) ->
    case sqlstate(Code) of
        true -> <<"database error ", Code/binary>>;
        false -> ~"database error"
    end;
base_message(_Reason) ->
    ~"database error".

sqlstate(<<>>) -> true;
sqlstate(<<C, Rest/binary>>) when C >= $0, C =< $9; C >= $A, C =< $Z -> sqlstate(Rest);
sqlstate(_Code) -> false.

violation(~"23505") -> {unique, ~"has already been taken"};
violation(~"23503") -> {foreign_key, ~"does not exist"};
violation(~"23514") -> {check, ~"is invalid"};
violation(~"23P01") -> {exclusion, ~"violates an exclusion constraint"}.

find_constraint([], _Name) ->
    error;
find_constraint([C = #kura_constraint{constraint = Name} | _], Name) ->
    {ok, C};
find_constraint([_ | Rest], Name) ->
    find_constraint(Rest, Name).

-doc """
The field an undeclared constraint is reported on. Only a name the database
generates for one column of the changeset's own table is resolved:
`<table>_<column>_key` and the like, and `<table>_pkey`. Any other name is
reported on `base`, never guessed from its parts.
""".
-spec constraint_field(module() | undefined, unique | foreign_key | check | exclusion, map()) ->
    atom().
constraint_field(Schema, Type, #{constraint := Constraint} = Error) when is_binary(Constraint) ->
    case on_table(Schema, Error) of
        {true, Table} -> generated_name_field(Schema, Type, Table, Constraint);
        false -> base
    end;
constraint_field(_Schema, _Type, _Error) ->
    base.

on_table(undefined, _Error) ->
    false;
on_table(Schema, Error) ->
    case kura_schema:is_schema(Schema) of
        true ->
            Table = Schema:table(),
            case Error of
                #{table := Table} -> {true, Table};
                #{} -> false
            end;
        false ->
            false
    end.

generated_name_field(Schema, Type, Table, Constraint) ->
    case Constraint of
        <<Table:(byte_size(Table))/binary, "_pkey">> when Type =:= unique ->
            try kura_schema:key(Schema) of
                [Key] -> Key;
                _Composite -> base
            catch
                error:{no_primary_key, Schema} -> base
            end;
        <<Table:(byte_size(Table))/binary, "_", Named/binary>> ->
            suffixed_column_field(Schema, Named, generated_suffixes(Type));
        _ ->
            base
    end.

generated_suffixes(unique) -> [~"_key", ~"_index", ~"_idx"];
generated_suffixes(foreign_key) -> [~"_fkey"];
generated_suffixes(check) -> [~"_check"];
generated_suffixes(exclusion) -> [~"_excl"].

suffixed_column_field(_Schema, _Named, []) ->
    base;
suffixed_column_field(Schema, Named, [Suffix | Suffixes]) ->
    ColumnSize = byte_size(Named) - byte_size(Suffix),
    case Named of
        <<Column:ColumnSize/binary, Suffix/binary>> when ColumnSize > 0 ->
            case column_field(Schema, Column) of
                base -> suffixed_column_field(Schema, Named, Suffixes);
                Field -> Field
            end;
        _ ->
            suffixed_column_field(Schema, Named, Suffixes)
    end.

column_field(Schema, Column) ->
    case [Field || Field := Stored <- kura_schema:column_map(Schema), Stored =:= Column] of
        [Field] -> Field;
        _ -> base
    end.

-doc "Build a log event map from query execution data.".
-spec build_log_event(module(), iodata(), [term()], term(), integer()) -> map().
build_log_event(Repo, SQL, Params, Result, DurationUs) ->
    kura_db:build_log_event(Repo, SQL, Params, Result, DurationUs).

-doc "Return a default logger function that logs queries via logger:info.".
-spec default_logger() -> fun((map()) -> ok).
default_logger() ->
    kura_db:default_logger().

%%----------------------------------------------------------------------
%% Internal: multitenancy
%%----------------------------------------------------------------------

needs_transaction(undefined, _Action) ->
    false;
needs_transaction(SchemaMod, Action) ->
    kura_schema:has_after_hook(SchemaMod, Action).

-doc false.
-spec scope_read(#kura_query{}) -> #kura_query{}.
scope_read(Query) ->
    maybe_apply_soft_delete(maybe_apply_tenant_prefix(Query)).

maybe_apply_soft_delete(Query) ->
    case Query#kura_query.include_deleted of
        true ->
            Query;
        false ->
            Schema = Query#kura_query.from,
            case has_soft_delete(Schema) of
                true -> kura_query:where(Query, {deleted_at, is_nil});
                false -> Query
            end
    end.

%% A table name, a CTE name or a bare table atom has no schema to declare
%% `deleted_at`.
has_soft_delete(SchemaMod) when is_atom(SchemaMod), SchemaMod =/= undefined ->
    kura_schema:is_schema(SchemaMod) andalso
        maps:is_key(deleted_at, kura_schema:field_types(SchemaMod));
has_soft_delete(_From) ->
    false.

maybe_apply_tenant_prefix(Query) ->
    case kura_tenant:get_tenant() of
        {prefix, Prefix} ->
            case Query#kura_query.prefix of
                undefined -> Query#kura_query{prefix = Prefix};
                _ -> Query
            end;
        _ ->
            Query
    end.

%% A write kura_tenant refuses is refused here, before a prepare function
%% or a hook of the caller's runs and before a transaction is opened. The
%% step that builds the statement asks again: either can change the
%% process's tenant.
permit_write(RepoMod, SchemaMod) ->
    _ = kura_tenant:write_attribute(RepoMod, SchemaMod),
    ok.

%% What a write is matched on and stamped with is kura_tenant's to say: a
%% schema every tenant shares has no tenant column, so none of the steps
%% below name one.
tenant_key_clauses(RepoMod, SchemaMod, KeyClauses) ->
    case kura_tenant:write_attribute(RepoMod, SchemaMod) of
        {Field, Value} ->
            ok = refuse_encrypted_tenant(SchemaMod, Field),
            KeyClauses ++ [{Field, Value}];
        none ->
            KeyClauses
    end.

%% Every write path that matches rows on the attribute tenant goes through
%% here. An update or delete key clause would bind the tenant value in
%% plaintext, and an upsert's conflict guard compares two ciphertexts with
%% different nonces, so it would silently never update. Both are refused
%% with the reason where/2 gives.
refuse_encrypted_tenant(SchemaMod, Field) ->
    case lists:member(Field, kura_schema:encrypted_fields(SchemaMod)) of
        true -> erlang:error({kura, {encrypted_field_in_where, Field}});
        false -> ok
    end.

pin_tenant(Source, Changes) ->
    case kura_tenant:attribute(Source) of
        {Field, Value} when is_map_key(Field, Changes) -> Changes#{Field => Value};
        _ -> Changes
    end.

guard_upsert(SchemaMod, #{on_conflict := OnConflict} = Opts) ->
    ok = refuse_encrypted_conflict_guard(SchemaMod, OnConflict),
    case kura_tenant:attribute(SchemaMod) of
        {Field, _Value} ->
            Opts#{on_conflict => guarded(OnConflict, SchemaMod, Field)};
        none ->
            Opts
    end;
guard_upsert(_SchemaMod, Opts) ->
    Opts.

guarded({_Target, nothing} = OnConflict, _SchemaMod, _Field) ->
    OnConflict;
guarded({_Target, nothing, _Opts} = OnConflict, _SchemaMod, _Field) ->
    OnConflict;
guarded(OnConflict, SchemaMod, Field) ->
    ok = refuse_encrypted_tenant(SchemaMod, Field),
    guarded(OnConflict, Field).

refuse_encrypted_conflict_guard(SchemaMod, {_Target, Action, #{guard := Fields}}) when
    Action =/= nothing, is_list(Fields)
->
    Encrypted = kura_schema:encrypted_fields(SchemaMod),
    case [F || F <- Fields, lists:member(F, Encrypted)] of
        [] -> ok;
        [Field | _] -> erlang:error({kura, {encrypted_field_in_conflict_guard, Field}})
    end;
refuse_encrypted_conflict_guard(_SchemaMod, _OnConflict) ->
    ok.

guarded({Target, Action}, Field) ->
    {Target, Action, #{guard => [Field]}};
guarded({Target, Action, Opts}, Field) when is_map(Opts) ->
    {Target, Action, Opts#{guard => lists:usort([Field | maps:get(guard, Opts, [])])}}.

tenant_entries(_RepoMod, _SchemaMod, []) ->
    [];
tenant_entries(RepoMod, SchemaMod, Entries) ->
    case kura_tenant:write_attribute(RepoMod, SchemaMod) of
        {Field, Value} -> [Entry#{Field => Value} || Entry <- Entries];
        none -> Entries
    end.

maybe_apply_tenant_changes(RepoMod, SchemaMod, Changes) ->
    case kura_tenant:write_attribute(RepoMod, SchemaMod) of
        {Field, Value} -> Changes#{Field => Value};
        none -> Changes
    end.
