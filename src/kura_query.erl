-module(kura_query).
-moduledoc """
Composable, functional query builder.

Build queries by piping through `from/1`, `where/2`, `select/2`, `order_by/2`,
etc. Queries are compiled to parameterized SQL by `kura_query_compiler`.

```erlang
Q = kura_query:from(my_user),
Q1 = kura_query:where(Q, {active, true}),
Q2 = kura_query:order_by(Q1, [{name, asc}]),
Q3 = kura_query:limit(Q2, 10).
```
""".

-include("kura.hrl").

-export([
    from/1,
    select/2,
    select_expr/2,
    over/2,
    distance/3,
    check_distances/1,
    where/2,
    escape_like/1,
    join/4, join/5,
    order_by/2,
    group_by/2,
    having/2,
    limit/2,
    offset/2,
    distinct/1, distinct/2,
    lock/2,
    lock_clause/1,
    prefix/2,
    preload/2,
    with_cte/3,
    union/2,
    union_all/2,
    intersect/2,
    except/2,
    scope/2,
    with_deleted/1,
    only_deleted/1,
    count/1, count/2,
    sum/2,
    avg/2,
    min/2,
    max/2,
    check_encrypted/1,
    where_unrewritten/2,
    sources/1,
    nested/1
]).

-export_type([
    window_fn/0,
    window_spec/0,
    distance/0,
    distance_metric/0,
    order/0,
    lock/0,
    row_lock/0,
    lock_strength/0,
    lock_wait/0,
    source/0
]).

%% Stands for every column of a CTE whose ciphertext columns cannot be named.
-define(ANY_COLUMN, '$kura_any_column').

-doc "A window function for `over/2`: an aggregate over a field, or a ranking function.".
-type window_fn() ::
    {count | sum | avg | min | max, atom()} | row_number | rank | dense_rank.
-doc "The window of `over/2`: the fields it partitions by and its order, both optional.".
-type window_spec() ::
    #{partition_by => [atom()], order_by => [{atom(), asc | desc}]}.
-doc "The pgvector distance of `distance/3`.".
-type distance_metric() :: l2 | cosine | inner_product.
-doc "A vector distance built by `distance/3`.".
-type distance() :: {distance, atom(), distance_metric(), binary()}.
-doc "One ORDER BY clause of `order_by/2`: a field or a distance, and its direction.".
-type order() :: {atom() | distance(), asc | desc}.

-doc "The row lock of a locking clause, `FOR UPDATE` and the weaker ones.".
-type lock_strength() :: for_update | for_no_key_update | for_share | for_key_share.
-doc "What a locking clause does about rows another transaction holds: fail at once (`nowait`) or leave them out (`skip_locked`).".
-type lock_wait() :: nowait | skip_locked.

-doc """
One locking clause: a strength, alone, with a wait policy, or with the
tables it locks and a wait policy. A table is a schema module, a table or
alias name as an atom, or one as a binary.
""".
-type row_lock() ::
    lock_strength()
    | {lock_strength(), lock_wait()}
    | {lock_strength(), #{tables => [atom() | binary(), ...], wait => lock_wait()}}.

-doc "What `lock/2` takes: one clause, several, or SQL the caller vouches for.".
-type lock() :: row_lock() | [row_lock(), ...] | {fragment, binary()}.

-define(IS_LOCK_STRENGTH(S),
    (S =:= for_update orelse S =:= for_no_key_update orelse S =:= for_share orelse
        S =:= for_key_share)
).
-define(IS_LOCK_WAIT(W), (W =:= nowait orelse W =:= skip_locked)).
-define(IS_BLANK(C), (C =:= $\s orelse (C >= $\t andalso C =< $\r))).
-define(IS_NAME_START(C),
    ((C >= $a andalso C =< $z) orelse (C >= $A andalso C =< $Z) orelse C =:= $_)
).
-define(IS_NAME_BYTE(C), (?IS_NAME_START(C) orelse (C >= $0 andalso C =< $9) orelse C =:= $$)).

-define(IS_METRIC(M), (M =:= l2 orelse M =:= cosine orelse M =:= inner_product)).
%% pgvector's VECTOR_MAX_DIM.
-define(MAX_DIMENSIONS, 16000).

-doc """
Start a query from a schema module, a bare table atom, or a binary table or
CTE name (see `with_cte/3`). Rows read from a schema are loaded through its
field types; rows read from a name come back as the driver returns them.
""".
-spec from(module() | binary()) -> #kura_query{}.
from(Source) ->
    #kura_query{from = Source}.

-doc """
Set the SELECT fields. Pass atoms for columns or `{agg, field}` tuples for
aggregates.

`sum`, `avg`, `min` or `max` of an encrypted field raises
`{kura, {encrypted_field_in_aggregate, Field}}`: it would be computed over
ciphertexts. `count` is allowed.
""".
-spec select(#kura_query{}, [atom() | term()]) -> #kura_query{}.
select(Q, Fields) ->
    reject_selected_distances(Fields),
    refuse_select(Fields, guard_scope(Q, [], [])),
    Q#kura_query{select = Fields}.

-doc """
Set SELECT expressions with aliases. Each expression is `{Alias, Expr}`
where `Expr` is a plain field atom, a `{fragment, SQL, Params}`, a
window expression from `over/2`, or a vector distance from `distance/3`.

A distance over a field that may hold ciphertext, such as any column of a
CTE whose encrypted columns cannot be named, raises
`{kura, {encrypted_field_in_select, Field}}`: the distance would be
computed over ciphertexts.

```erlang
Q = kura_query:select_expr(kura_query:from(sales), [
    {category, category},
    {rn, kura_query:over(row_number, #{partition_by => [category], order_by => [{amount, desc}]})},
    {running_total, kura_query:over({sum, amount}, #{partition_by => [category], order_by => [{day, asc}]})}
]).
```
""".
-spec select_expr(#kura_query{}, [term()]) -> #kura_query{}.
select_expr(Q = #kura_query{from = From}, Exprs) ->
    check_distances(From, expr_distances(Exprs)),
    Selected = Q#kura_query{select = {exprs, Exprs}},
    Scope = guard_scope(Selected, [], []),
    refuse_select({exprs, Exprs}, Scope),
    refuse_output(Selected, Scope),
    Selected.

-doc """
Build a window-function expression for use inside `select_expr/2`.

`WindowFn` is an aggregate (`{count, '*'}`, `{count, Field}`, `{sum, Field}`,
`{avg, Field}`, `{min, Field}`, `{max, Field}`) or a ranking function atom
(`row_number`, `rank`, `dense_rank`). `Spec` is a map with optional
`partition_by => [Field]` and `order_by => [{Field, asc | desc}]`.

Window functions require a backend declaring the `window_functions`
capability (PostgreSQL, or SQLite 3.25+).
""".
-spec over(window_fn(), window_spec()) -> {over, window_fn(), window_spec()}.
over(WindowFn, Spec) when is_map(Spec) ->
    reject_window_distances(WindowFn, Spec),
    {over, WindowFn, Spec}.

reject_window_distances(WindowFn, Spec) ->
    reject_window_fn_distance(WindowFn),
    reject_window_spec_distances(Spec).

reject_window_fn_distance({_Agg, Field}) -> reject_distance(over, Field);
reject_window_fn_distance(_Fn) -> ok.

reject_window_spec_distances(Spec) when is_map(Spec) ->
    reject_distances(over, maps:get(partition_by, Spec, [])),
    reject_order_distances(over, maps:get(order_by, Spec, []));
reject_window_spec_distances(_Spec) ->
    ok.

-doc """
Build a pgvector distance between the vector field `Field` and `Vector`,
for use in `order_by/2`, `select_expr/2`, and as a threshold
`{Distance, Op, Number}` in `where/2` and `having/2`, where `Op` is
`'<'`, `'<='`, `'>'` or `'>='`.

`Metric` is `l2`, `cosine` or `inner_product`. For every metric a smaller
value is nearer: `inner_product` is the negative inner product, as
pgvector's `<#>` returns it. Order `asc` to get the nearest rows first;
`desc` cannot use an approximate-nearest-neighbour index.

`Vector` is a list of numbers. It is cast and dumped to pgvector's text
form here, so only a binary enters the query. A list that is empty or
holds anything but numbers raises.

The query must be `from/1` a schema in which `Field` is a `vector` or
`{vector, N}` field, and for `{vector, N}` the vector must have `N`
elements. `order_by/2`, `select_expr/2`, `where/2` and `having/2` raise
otherwise. A threshold that is not a number raises `{kura,
{invalid_distance_threshold, Field}}`.

A distance anywhere else, in any other condition of `where/2` or
`having/2`, `group_by/2`, `distinct/2`, `select/2` (and the aggregate
helpers), `count/2`, a `join` column or a window from `over/2`, raises
`{kura, {distance_not_supported_here, Clause}}`.

```erlang
D = kura_query:distance(embedding, cosine, QueryVector),
Q = kura_query:select_expr(kura_query:from(memory), [{id, id}, {dist, D}]),
Q1 = kura_query:where(Q, {D, '<', 0.35}),
Q2 = kura_query:limit(kura_query:order_by(Q1, [{dist, asc}]), 10).
```

Ordering by the alias of a selected distance sends the vector once and
still uses an index. Order by `D` itself when the distance is not
selected.
""".
-spec distance(atom(), distance_metric(), [number()]) -> distance().
distance(Field, Metric, Vector) when is_atom(Field), ?IS_METRIC(Metric) ->
    case length_upto(Vector, ?MAX_DIMENSIONS) of
        {ok, 0} -> invalid_vector(Field, ~"is empty");
        {ok, _} -> {distance, Field, Metric, cast_vector(Field, Vector)};
        too_long -> invalid_vector(Field, too_many_dimensions());
        improper -> invalid_vector(Field, ~"is not a list of numbers")
    end;
distance(Field, Metric, _Vector) when is_atom(Field) ->
    erlang:error({kura, {invalid_distance_metric, Metric}}).

too_many_dimensions() ->
    iolist_to_binary([~"has more than ", integer_to_binary(?MAX_DIMENSIONS), ~" dimensions"]).

%% Stops at Max, so an oversized list costs Max steps, not its length.
length_upto(List, Max) ->
    length_upto(List, Max, 0).

length_upto([], _Max, N) -> {ok, N};
length_upto([_ | _], Max, Max) -> too_long;
length_upto([_ | Rest], Max, N) -> length_upto(Rest, Max, N + 1);
length_upto(_NotAList, _Max, _N) -> improper.

%% float/1 raises badarg on an integer beyond the double range.
cast_vector(Field, Vector) ->
    try kura_types:cast(vector, Vector) of
        {ok, Floats} when is_list(Floats) -> vector_text(Floats);
        {error, Reason} -> invalid_vector(Field, Reason)
    catch
        error:badarg -> invalid_vector(Field, ~"has an element outside the float range")
    end.

-spec invalid_vector(atom(), binary()) -> no_return().
invalid_vector(Field, Reason) ->
    erlang:error({kura, {invalid_vector, Field, Reason}}).

vector_text(Floats) ->
    case kura_types:dump(vector, Floats) of
        {ok, Text} when is_binary(Text) -> Text
    end.

%% Called by kura_query_compiler before it compiles. Checks the distance
%% nodes of select expressions (windows included), order_bys and the
%% thresholds of wheres and havings, in the query and in its CTEs,
%% combinations and condition subqueries, as the builders do. It walks
%% structure only, never into bound values: a distance that is itself a
%% condition's value is refused, but one inside a list, a range or a
%% hand-built group_by, distinct, plain select or join is not inspected.
%% where/2 and having/2 refuse those.
-doc false.
-spec check_distances(#kura_query{}) -> ok.
check_distances(#kura_query{
    from = From,
    select = Select,
    wheres = Wheres,
    havings = Havings,
    order_bys = [],
    ctes = [],
    combinations = []
}) when
    is_list(Select)
->
    case query_thresholds(where, Wheres) ++ query_thresholds(having, Havings) of
        [] -> ok;
        Thresholds -> check_thresholds(From, Thresholds)
    end;
check_distances(#kura_query{
    from = From,
    select = Select,
    wheres = Wheres,
    havings = Havings,
    order_bys = Orders,
    ctes = Ctes,
    combinations = Combinations
}) ->
    Thresholds = query_thresholds(where, Wheres) ++ query_thresholds(having, Havings),
    check_distances(
        From,
        select_distances(Select) ++ [D || {D, _} <- Thresholds] ++ order_distances(Orders)
    ),
    check_threshold_values(Thresholds),
    check_bodies(Ctes),
    check_bodies(Combinations).

select_distances({exprs, Exprs}) -> expr_distances(Exprs);
select_distances(_Select) -> [].

%% Explicit recursion rather than list comprehensions, so a malformed list
%% raises a reason of its own instead of a bad_generator carrying the
%% distance and its vector.
expr_distances([]) ->
    [];
expr_distances([{_Alias, {over, Fn, Spec}} | Rest]) ->
    reject_window_distances(Fn, Spec),
    expr_distances(Rest);
expr_distances([{_Alias, {distance, _, _, _} = D} | Rest]) ->
    [D | expr_distances(Rest)];
expr_distances([_ | Rest]) ->
    expr_distances(Rest);
expr_distances(_Improper) ->
    erlang:error({kura, malformed_select}).

order_distances([]) ->
    [];
order_distances([{{distance, _, _, _} = D, _Dir} | Rest]) ->
    [D | order_distances(Rest)];
order_distances([_ | Rest]) ->
    order_distances(Rest);
order_distances(_Improper) ->
    erlang:error({kura, malformed_order_by}).

%% A malformed CTE or combination is left to check_encrypted/1, which
%% refuses it.
check_bodies([{_Name, #kura_query{} = Q} | Rest]) ->
    check_distances(Q),
    check_bodies(Rest);
check_bodies([_ | Rest]) ->
    check_bodies(Rest);
check_bodies(_) ->
    ok.

check_distances(_From, []) ->
    ok;
check_distances(From, Distances) ->
    case is_atom(From) andalso From =/= undefined andalso kura_schema:is_schema(From) of
        true -> check_each_distance(kura_schema:field_types(From), Distances);
        false -> erlang:error({kura, {distance_requires_schema, From}})
    end.

check_each_distance(_Types, []) ->
    ok;
check_each_distance(Types, [D | Rest]) ->
    check_distance(Types, D),
    check_each_distance(Types, Rest).

check_distance(Types, {distance, Field, Metric, Text}) when
    is_atom(Field), ?IS_METRIC(Metric), is_binary(Text)
->
    case maps:get(Field, Types, undefined) of
        vector ->
            ok;
        {vector, Dim} ->
            case dimension(Text) of
                Dim -> ok;
                Got -> erlang:error({kura, {vector_dimension_mismatch, Field, Dim, Got}})
            end;
        _ ->
            erlang:error({kura, {not_a_vector_field, Field}})
    end;
check_distance(_Types, {distance, Field, _Metric, _Vector}) when is_atom(Field) ->
    erlang:error({kura, {invalid_distance, Field}});
check_distance(_Types, _Distance) ->
    erlang:error({kura, invalid_distance}).

dimension(Text) ->
    count_commas(Text, 1).

count_commas(<<$,, Rest/binary>>, N) -> count_commas(Rest, N + 1);
count_commas(<<_, Rest/binary>>, N) -> count_commas(Rest, N);
count_commas(<<>>, N) -> N.

%% An improper tail is checked as one more term, so a distance there is
%% refused too and a malformed list is left to the guards that follow.
reject_distances(Clause, [Term | Rest]) ->
    reject_distance(Clause, Term),
    reject_distances(Clause, Rest);
reject_distances(Clause, Tail) ->
    reject_distance(Clause, Tail).

reject_distance(Clause, {distance, _Field, _Metric, _Vector}) ->
    erlang:error({kura, {distance_not_supported_here, Clause}});
reject_distance(_Clause, _Term) ->
    ok.

reject_order_distances(Clause, [{Expr, _Dir} | Rest]) ->
    reject_distance(Clause, Expr),
    reject_order_distances(Clause, Rest);
reject_order_distances(Clause, [Term | Rest]) ->
    reject_distance(Clause, Term),
    reject_order_distances(Clause, Rest);
reject_order_distances(Clause, Tail) ->
    reject_distance(Clause, Tail).

reject_selected_distances([{Agg, Field} | Rest]) when is_atom(Agg) ->
    reject_distance(select, Field),
    reject_selected_distances(Rest);
reject_selected_distances([Field | Rest]) ->
    reject_distance(select, Field),
    reject_selected_distances(Rest);
reject_selected_distances(Tail) ->
    reject_distance(select, Tail).

reject_join_distances({Left, Right}) ->
    reject_distance(join, Left),
    reject_distance(join, Right);
reject_join_distances(On) ->
    reject_distance(join, On).

%% A distance anywhere but a threshold would be bound as a parameter
%% wherever it sits, so where/2 and having/2 refuse it.
cond_thresholds(Clause, [Cond | Rest]) ->
    cond_thresholds(Clause, Cond) ++ cond_thresholds(Clause, Rest);
cond_thresholds(_Clause, []) ->
    [];
cond_thresholds(Clause, {Op, Conds}) when (Op =:= 'and' orelse Op =:= 'or'), is_list(Conds) ->
    cond_thresholds(Clause, Conds);
cond_thresholds(Clause, {'not', Cond}) ->
    cond_thresholds(Clause, Cond);
cond_thresholds(_Clause, {fragment, _SQL, _Params}) ->
    [];
cond_thresholds(_Clause, {{distance, _, _, _} = D, Op, Threshold}) when
    ?KURA_IS_THRESHOLD_OP(Op)
->
    [{D, Threshold}];
cond_thresholds(_Clause, {Exists, {subquery, #kura_query{} = Sub}}) when
    Exists =:= exists; Exists =:= not_exists
->
    check_distances(Sub),
    [];
cond_thresholds(Clause, {Field, in, {subquery, #kura_query{} = Sub}}) ->
    reject_distance_field(Clause, Field),
    check_distances(Sub),
    [];
cond_thresholds(Clause, {Field, Value}) ->
    reject_distance_field(Clause, Field),
    reject_distance_value(Clause, '=', Value),
    [];
cond_thresholds(Clause, {Field, Op, Value}) ->
    reject_distance_field(Clause, Field),
    reject_distance(Clause, Op),
    reject_distance_value(Clause, Op, Value),
    [];
cond_thresholds(Clause, Cond) ->
    reject_distance(Clause, Cond),
    [].

%% The compiler's walk: thresholds and subqueries, and nothing in a bound
%% position, so its cost does not grow with the values.
query_thresholds(Clause, [Cond | Rest]) ->
    query_thresholds(Clause, Cond) ++ query_thresholds(Clause, Rest);
query_thresholds(Clause, {Op, Conds}) when (Op =:= 'and' orelse Op =:= 'or'), is_list(Conds) ->
    query_thresholds(Clause, Conds);
query_thresholds(Clause, {'not', Cond}) ->
    query_thresholds(Clause, Cond);
query_thresholds(_Clause, {{distance, _, _, _} = D, Op, Threshold}) when
    ?KURA_IS_THRESHOLD_OP(Op)
->
    [{D, Threshold}];
query_thresholds(_Clause, {Exists, {subquery, #kura_query{} = Sub}}) when
    Exists =:= exists; Exists =:= not_exists
->
    check_distances(Sub),
    [];
query_thresholds(_Clause, {_Field, in, {subquery, #kura_query{} = Sub}}) ->
    check_distances(Sub),
    [];
%% A distance bound as a value would reach the driver, which would put the
%% vector in its crash reason.
query_thresholds(Clause, {_Field, _Op, {distance, _, _, _}}) ->
    erlang:error({kura, {distance_not_supported_here, Clause}});
query_thresholds(Clause, {_Field, {distance, _, _, _}}) ->
    erlang:error({kura, {distance_not_supported_here, Clause}});
query_thresholds(_Clause, _Cond) ->
    [].

%% The distances first, so a malformed node raises the distance's reason
%% and a threshold reason always names an atom field.
check_thresholds(From, Thresholds) ->
    check_distances(From, [D || {D, _} <- Thresholds]),
    check_threshold_values(Thresholds).

check_threshold_values([]) ->
    ok;
check_threshold_values([{_D, Threshold} | Rest]) when is_number(Threshold) ->
    check_threshold_values(Rest);
check_threshold_values([{{distance, Field, _Metric, _Vector}, _Threshold} | _]) ->
    erlang:error({kura, {invalid_distance_threshold, Field}}).

reject_distance_field(Clause, Fields) when is_list(Fields) ->
    reject_distances(Clause, Fields);
reject_distance_field(Clause, Field) ->
    reject_distance(Clause, Field).

reject_distance_value(Clause, between, {Low, High}) ->
    reject_distance(Clause, Low),
    reject_distance(Clause, High);
reject_distance_value(Clause, _Op, Values) when is_list(Values) ->
    reject_distance_values(Clause, Values);
reject_distance_value(Clause, _Op, Value) ->
    reject_distance(Clause, Value).

%% An element may be a row of a row-value `in`.
reject_distance_values(_Clause, []) ->
    ok;
reject_distance_values(Clause, [{distance, _, _, _} = D | Rest]) ->
    reject_distance(Clause, D),
    reject_distance_values(Clause, Rest);
reject_distance_values(Clause, [Row | Rest]) when is_tuple(Row) ->
    reject_distances(Clause, tuple_to_list(Row)),
    reject_distance_values(Clause, Rest);
reject_distance_values(Clause, [Value | Rest]) ->
    reject_distance(Clause, Value),
    reject_distance_values(Clause, Rest);
reject_distance_values(_Clause, _Improper) ->
    erlang:error({kura, unrecognised_condition}).

-doc """
Add a WHERE condition. Conditions: `{field, value}`, `{field, op, value}`,
`{'and', [...]}`, etc.

`{Field, is_nil}` and `{Field, is_not_nil}` are the `NULL` tests, so in the
two-element form those two atoms are operators, never values. A condition
whose value is an atom that comes from outside, such as an enum filter read
from a request, must use the three-element form: `{Field, '=', Value}` always
binds `Value`.

`{Field, contains, Text}`, `{Field, starts_with, Text}` and
`{Field, ends_with, Text}` match `Text` as it is: `%` and `_` in it are not
wildcards. `icontains`, `istarts_with` and `iends_with` do the same ignoring
case. `{Field, like, Pattern}` and `{Field, ilike, Pattern}` take a pattern,
in which `%` and `_` are wildcards; see `escape_like/1` before putting
outside input into one.

`{Distance, Op, Threshold}` keeps the rows whose vector distance from
`distance/3` compares to the number `Threshold` by `'<'`, `'<='`, `'>'`
or `'>='`. The distance is checked against the schema as in
`order_by/2`, and its column by the encrypted-field guard below.

A condition that compares an encrypted field (see
`kura_types:encryption/1`) to a value raises
`{kura, {encrypted_field_in_where, Field}}`, wherever the field appears: under
`and`, `or` or `not`, in an `in` list, or as one column of a row-value `in`.
Randomized encryption uses a random nonce, so a freshly encrypted value never
equals the stored ciphertext: the condition cannot match, and it would ship
the plaintext to the server as a bind parameter, into `pg_stat_statements`,
the query log and telemetry.

A deterministic field (`{encrypted, Inner, #{mode => deterministic}}`) can be
looked up by equality. `{Field, Value}`, `{Field, '=', Value}` and
`{Field, in, Values}` become `{Field, encrypted_in, Ciphertexts}`, and
`{Field, '!=', Value}` and `{Field, not_in, Values}` become
`{Field, encrypted_not_in, Ciphertexts}`, here, before the condition is
stored: each value is cast and normalised as a write of it would be and
encrypted under every lookup key (see `kura_encryption`), so the plaintext
never enters the query, its cache key, telemetry or logs. The dialect
compiles them to `IN` and `NOT IN`. A value that does not cast to a non-null
value raises `{kura, {invalid_lookup_value, Field}}`; use `is_nil` for
`NULL`. Every other operator on a deterministic field raises as on a
randomized one, and so do a row-value `in` and an `in` subquery. A field is
looked up only when exactly one source of the query (the `from` schema or a
joined one, not one read through a CTE) declares it encrypted; otherwise it
raises as on a randomized field. `encrypted_in` and `encrypted_not_in` are
built by kura: passing one to `where/2` raises
`{kura, {reserved_operator, Op}}`.

The lookup reveals which rows share the value, and the ciphertexts bound as
parameters are a stable pseudonym of it in telemetry and logged parameters.

For a deterministic field `where/2` reads the keyring, so it can raise a
keyring error such as `{kura_crypto, no_deterministic_key}`. `!=` and
`not_in` on a deterministic field return the rows stored under a key
generation missing from `deterministic_keys`, since those never equal the
excluded value.

Fields of the `from` schema and of every joined schema are
checked. So are the conditions of an `in` or `exists` subquery, against the
subquery's own schemas and against the outer query's encrypted fields that
its schemas do not declare: the database resolves such a name to the outer
column. `{Field, is_nil}` and `{Field, is_not_nil}` bind nothing and are
allowed. A `{fragment, SQL, Params}` is not inspected: what it binds is the
caller's responsibility. A query over a bare table name has no schema and is
not checked. A `{subquery, Q}` anywhere but `exists`, `not_exists` or a
single-column `in` raises `{kura, unrecognised_condition}`.

The condition is stored as given. Whether a value is converted to the
field's type before it is bound is up to the dialect, when the query is
compiled: `kura_dialect_pg` does it (see `kura_dialect_pg:convert_values/1`),
a dialect without `convert_values/1` binds every value as given.
""".
-spec where(#kura_query{}, term()) -> #kura_query{}.
where(Q = #kura_query{from = From, wheres = W}, Condition) ->
    check_thresholds(From, cond_thresholds(where, Condition)),
    Q#kura_query{wheres = W ++ [lookup_condition(Q, Condition, encrypted_field_in_where)]}.

-doc """
Escape `Text` for use inside a `like` or `ilike` pattern: `%`, `_` and `\`
are each prefixed with a backslash, so they match themselves.

```erlang
Pattern = <<(kura_query:escape_like(Input))/binary, "%">>,
Q = kura_query:where(kura_query:from(my_user), {name, like, Pattern}).
```

The backslash is the escape character of `like` and `ilike` on every
backend: PostgreSQL's `LIKE` has it by default, and a dialect for a backend
whose `LIKE` has none, as kura_sqlite's, names it in an `ESCAPE` clause (see
`m:kura_dialect`). Where the whole value is to be matched as it is, use
`contains`, `starts_with` or `ends_with` in `where/2`, which escape the
value in SQL.
""".
-spec escape_like(binary()) -> binary().
escape_like(Text) when is_binary(Text) ->
    <<<<(escaped_like_byte(Byte))/binary>> || <<Byte>> <= Text>>.

escaped_like_byte(Byte) when Byte =:= $%; Byte =:= $_; Byte =:= $\\ -> <<$\\, Byte>>;
escaped_like_byte(Byte) -> <<Byte>>.

%% where/2 without deterministic lookups: kura_tenant scopes with it, as
%% writes refuse an encrypted tenant field in either mode.
-doc false.
-spec where_unrewritten(#kura_query{}, term()) -> #kura_query{}.
where_unrewritten(Q = #kura_query{from = From, wheres = W}, Condition) ->
    check_thresholds(From, cond_thresholds(where, Condition)),
    refuse_each([Condition], guard_scope(Q, [], []), [], encrypted_field_in_where),
    Q#kura_query{wheres = W ++ [Condition]}.

%% The plaintext of a deterministic lookup is replaced by its ciphertexts
%% before the condition is checked or stored.
lookup_condition(Q, Condition, Reason) ->
    Scope = guard_scope(Q, [], []),
    Lookups = lookup_specs(Q, Scope),
    Rewritten = rewrite_lookups(Condition, Lookups),
    refuse_each([Rewritten], Scope, maps:keys(Lookups), Reason),
    Rewritten.

rewrite_lookups({Op, Conds}, Lookups) when (Op =:= 'and' orelse Op =:= 'or'), is_list(Conds) ->
    {Op, rewrite_each(Conds, Lookups)};
rewrite_lookups({'not', Cond}, Lookups) ->
    {'not', rewrite_lookups(Cond, Lookups)};
rewrite_lookups({_Field, Op, _Frames}, _Lookups) when ?KURA_IS_LOOKUP_OP(Op) ->
    erlang:error({kura, {reserved_operator, Op}});
rewrite_lookups({Field, Op, Value} = Cond, Lookups) when Op =:= '='; Op =:= '!=' ->
    rewrite_lookup(Cond, Field, Op, [Value], Lookups);
rewrite_lookups({Field, Op, Values} = Cond, Lookups) when
    (Op =:= in orelse Op =:= not_in), is_list(Values)
->
    rewrite_lookup(Cond, Field, Op, Values, Lookups);
rewrite_lookups({Field, Value} = Cond, Lookups) when
    is_atom(Field), not ?KURA_IS_UNARY_OP(Value)
->
    rewrite_lookup(Cond, Field, '=', [Value], Lookups);
rewrite_lookups(Cond, _Lookups) ->
    Cond.

rewrite_each([Cond | Rest], Lookups) ->
    [rewrite_lookups(Cond, Lookups) | rewrite_each(Rest, Lookups)];
rewrite_each(Tail, _Lookups) ->
    Tail.

%% A subquery value is left for the guard, which refuses it.
rewrite_lookup(Cond, Field, Op, Values, Lookups) ->
    case Lookups of
        #{Field := Spec} ->
            case has_subquery(Values) of
                false -> {Field, lookup_op(Op), kura_encryption:lookup(Field, Spec, Values)};
                true -> Cond
            end;
        #{} ->
            Cond
    end.

has_subquery([{subquery, _} | _]) -> true;
has_subquery([_ | Rest]) -> has_subquery(Rest);
has_subquery(_) -> false.

lookup_op(Op) when Op =:= '='; Op =:= in -> encrypted_in;
lookup_op(Op) when Op =:= '!='; Op =:= not_in -> encrypted_not_in.

%% The deterministic fields a condition of Q may look up: a field exactly one
%% source of Q declares encrypted, and declares deterministic. A source that
%% reads a CTE holds whatever the CTE selects, and a CTE whose encrypted
%% columns cannot be named may hold ciphertext under any name, so neither
%% offers a lookup. After a join a dialect names a field of the `from`
%% schema with the `from` table (kura_dialect:qualified_columns/1), so
%% only the `from` schema can offer a lookup on such a field.
lookup_specs(_Q, {[], _Ctes}) ->
    #{};
lookup_specs(Q, {Encrypted, Ctes}) ->
    case lists:member(?ANY_COLUMN, Encrypted) of
        true ->
            #{};
        false ->
            FromOwned = from_owned_fields(Q),
            maps:from_list([
                {F, Spec}
             || Source <- from_and_joins(Q),
                not reads_cte(Source, Ctes),
                F := #{mode := deterministic} = Spec <- source_specs(Source),
                declared_once(F, Encrypted),
                Source =:= Q#kura_query.from orelse not is_map_key(F, FromOwned)
            ])
    end.

from_owned_fields(Q) ->
    case kura_dialect:qualified_columns(Q) of
        {_Table, FromFields} -> FromFields;
        undefined -> #{}
    end.

declared_once(Field, Encrypted) ->
    length([E || E <- Encrypted, E =:= Field]) =:= 1.

source_specs(Source) when is_atom(Source), Source =/= undefined ->
    kura_schema:encryption_specs(Source);
source_specs(_Source) ->
    #{}.

reads_cte(Source, Ctes) ->
    Names = source_names(Source),
    [Name || {Name, _Body} <- Ctes, lists:member(Name, Names)] =/= [].

%% A nested query reads its own CTEs before those of the queries around it.
guard_scope(#kura_query{ctes = Own} = Q, OuterEncrypted, OuterCtes) ->
    Ctes = Own ++ OuterCtes,
    {encrypted_in_scope(Q, Ctes) ++ unshadowed(OuterEncrypted, Q, Ctes), Ctes}.

encrypted_in_scope(Q, Ctes) ->
    lists:append([source_encrypted(S, Ctes) || S <- from_and_joins(Q)]).

source_encrypted(Source, Ctes) ->
    encrypted_fields(Source) ++ cte_encrypted(Source, Ctes).

encrypted_fields(Source) when is_atom(Source), Source =/= undefined ->
    kura_schema:encrypted_fields(Source);
encrypted_fields(_Source) ->
    [].

%% A source whose name, or whose schema's table name, is a CTE name reads
%% from that CTE: the database resolves a CTE before a table. Every CTE of
%% that name counts, and so does the schema's own encryption. A CTE is
%% dropped from the scope it is resolved in, so a self-reference ends.
cte_encrypted(_Source, []) ->
    [];
cte_encrypted(Source, Ctes) ->
    Names = source_names(Source),
    lists:append([
        cte_exports(Body, [C || {N, _} = C <- Ctes, N =/= Name])
     || {Name, Body} <- Ctes, lists:member(Name, Names)
    ]).

source_names(Source) when is_binary(Source) ->
    [Source];
source_names(Source) when is_atom(Source) ->
    case kura_schema:is_schema(Source) of
        true -> [atom_to_binary(Source), Source:table()];
        false -> [atom_to_binary(Source)]
    end;
source_names(_Source) ->
    [].

%% A union exposes its first query's column names, so a branch's ciphertext
%% column is exported under the name at the same position. When positions
%% cannot be matched (a SELECT * on either side), fail closed: every column
%% of the CTE counts.
cte_exports(#kura_query{ctes = Own, select = Select, combinations = C} = Body, OuterCtes) ->
    Ctes = Own ++ OuterCtes,
    Encrypted = encrypted_in_scope(Body, Ctes),
    Main = Encrypted ++ ciphertext_aliases(Select, Encrypted),
    Main ++ lists:append([branch_exports(Body, Branch, Ctes) || {_, Branch} <- C]).

branch_exports(Main, Branch, Ctes) ->
    case cte_exports(Branch, Ctes) of
        [] -> [];
        Exports -> positional_exports(Main, Branch, Exports)
    end.

positional_exports(
    #kura_query{select = [], joins = J} = Main,
    #kura_query{select = [], joins = J} = Branch,
    Exports
) when
    Main#kura_query.from =:= Branch#kura_query.from
->
    Exports;
positional_exports(#kura_query{select = MainSelect}, #kura_query{select = BranchSelect}, Exports) ->
    case {column_names(MainSelect), column_names(BranchSelect)} of
        {{ok, Names}, {ok, BranchNames}} ->
            [
                N
             || {N, B} <- lists:zip(Names, BranchNames, trim),
                ciphertext_column(B, Exports)
            ];
        _ ->
            [?ANY_COLUMN]
    end.

column_names([]) -> unknown;
column_names({exprs, Exprs}) -> names([A || {A, _} <- Exprs], length(Exprs));
column_names(Fields) -> names([column_name(F) || F <- Fields], length(Fields)).

column_name(Field) when is_atom(Field) -> Field;
column_name({Agg, _}) when is_atom(Agg) -> Agg;
column_name(_) -> undefined.

names(Names, Count) ->
    case length(Names) =:= Count andalso not lists:member(undefined, Names) of
        true -> {ok, Names};
        false -> unknown
    end.

ciphertext_aliases({exprs, Exprs}, Encrypted) ->
    [Alias || {Alias, Field} <- Exprs, is_atom(Field), ciphertext_column(Field, Encrypted)];
ciphertext_aliases(_Fields, _Encrypted) ->
    [].

ciphertext_column(Field, Encrypted) ->
    lists:member(Field, Encrypted) orelse lists:member(?ANY_COLUMN, Encrypted).

%% Explicit recursion rather than lists:foreach/2, so an improper list raises
%% a reason of its own instead of a function_clause carrying the values.
refuse_each([], _Scope, _Lookup, _Reason) ->
    ok;
refuse_each([Cond | Rest], Scope, Lookup, Reason) ->
    refuse_encrypted_cond(Cond, Scope, Lookup, Reason),
    refuse_each(Rest, Scope, Lookup, Reason);
refuse_each(_Improper, _Scope, _Lookup, _Reason) ->
    erlang:error({kura, unrecognised_condition}).

%% An allow-list over the condition grammar kura_dialect_pg compiles. Every
%% form that names a field is checked; a shape not listed here is refused
%% rather than passed, so a new form cannot slip a value past the check.
%% Lookup is the deterministic fields a lookup may name (lookup_specs/2).
refuse_encrypted_cond({Op, Conds}, Scope, Lookup, Reason) when Op =:= 'and'; Op =:= 'or' ->
    refuse_each(Conds, Scope, Lookup, Reason);
refuse_encrypted_cond({'not', Cond}, Scope, Lookup, Reason) ->
    refuse_encrypted_cond(Cond, Scope, Lookup, Reason);
refuse_encrypted_cond({fragment, _SQL, _Params}, _Scope, _Lookup, _Reason) ->
    ok;
refuse_encrypted_cond({Exists, {subquery, #kura_query{} = Sub}}, Scope, _Lookup, _Reason) when
    Exists =:= exists; Exists =:= not_exists
->
    refuse_encrypted_subquery(Sub, Scope);
refuse_encrypted_cond({Field, in, {subquery, #kura_query{} = Sub}}, Scope, _Lookup, Reason) when
    is_atom(Field)
->
    refuse_field(Field, Scope, Reason),
    refuse_encrypted_subquery(Sub, Scope);
refuse_encrypted_cond({Field, Op}, _Scope, _Lookup, _Reason) when
    is_atom(Field), ?KURA_IS_UNARY_OP(Op)
->
    ok;
refuse_encrypted_cond({Field, Op, Frames}, _Scope, Lookup, _Reason) when ?KURA_IS_LOOKUP_OP(Op) ->
    refuse_lookup(Field, Frames, Lookup);
refuse_encrypted_cond(
    {{distance, Field, _Metric, _Vector}, Op, _Threshold}, Scope, _Lookup, Reason
) when
    is_atom(Field), ?KURA_IS_THRESHOLD_OP(Op)
->
    refuse_field(Field, Scope, Reason);
refuse_encrypted_cond({Field, Value}, Scope, _Lookup, Reason) when is_atom(Field) ->
    refuse_field(Field, Scope, Reason),
    refuse_subquery_value(Value);
refuse_encrypted_cond({Field, between, {Low, High}}, Scope, _Lookup, Reason) when is_atom(Field) ->
    refuse_field(Field, Scope, Reason),
    refuse_subquery_value(Low),
    refuse_subquery_value(High);
refuse_encrypted_cond({Field, _Op, Values}, Scope, _Lookup, Reason) when
    is_atom(Field), is_list(Values)
->
    refuse_field(Field, Scope, Reason),
    refuse_subquery_values(Values);
refuse_encrypted_cond({Field, _Op, Value}, Scope, _Lookup, Reason) when is_atom(Field) ->
    refuse_field(Field, Scope, Reason),
    refuse_subquery_value(Value);
refuse_encrypted_cond({Fields, _Op, Rows}, Scope, _Lookup, Reason) when
    is_list(Fields), is_list(Rows)
->
    refuse_fields(Fields, Scope, Reason),
    refuse_subquery_rows(Rows);
refuse_encrypted_cond({Fields, _Op, Value}, Scope, _Lookup, Reason) when is_list(Fields) ->
    refuse_fields(Fields, Scope, Reason),
    refuse_subquery_value(Value);
refuse_encrypted_cond(_Cond, {[], _Ctes}, _Lookup, _Reason) ->
    ok;
refuse_encrypted_cond(_Cond, _Scope, _Lookup, _Reason) ->
    erlang:error({kura, unrecognised_condition}).

%% A lookup must name a field this scope may look up and hold only values
%% laid out as deterministic frames. Whether those frames are ciphertexts of
%% this column is not checked: only where/2 and having/2 build a lookup, and
%% refuse one passed to them, so a lookup that binds anything else is one
%% written into a #kura_query{} record by hand, like a fragment.
refuse_lookup(Field, Frames, Lookup) when is_atom(Field) ->
    case lists:member(Field, Lookup) andalso kura_crypto:are_deterministic_frames(Frames) of
        true -> ok;
        false -> erlang:error({kura, {invalid_encrypted_lookup, Field}})
    end;
refuse_lookup(_Field, _Frames, _Lookup) ->
    erlang:error({kura, {invalid_encrypted_lookup, not_a_column}}).

%% Ordering, windowing and aggregating by an encrypted field bind nothing,
%% but would order or compute over ciphertexts, so they are refused too.
%% Malformed entries are left to the dialect: they carry no values. A
%% distance is checked by its column, so the query vector stays out of the
%% error.
refuse_orders([{{distance, Field, _Metric, _Vector}, _Dir} | Rest], Scope) ->
    refuse_field(Field, Scope, encrypted_field_in_order_by),
    refuse_orders(Rest, Scope);
refuse_orders([{Field, _Dir} | Rest], Scope) ->
    refuse_field(Field, Scope, encrypted_field_in_order_by),
    refuse_orders(Rest, Scope);
refuse_orders([_ | Rest], Scope) ->
    refuse_orders(Rest, Scope);
refuse_orders(_, _Scope) ->
    ok.

refuse_select({exprs, Exprs}, Scope) ->
    refuse_exprs(Exprs, Scope);
refuse_select(Fields, Scope) ->
    refuse_aggregates(Fields, Scope).

refuse_exprs([{_Alias, {distance, Field, _Metric, _Vector}} | Rest], Scope) ->
    refuse_field(Field, Scope, encrypted_field_in_select),
    refuse_exprs(Rest, Scope);
refuse_exprs([{_Alias, {over, Fn, Spec}} | Rest], Scope) ->
    refuse_aggregates([Fn], Scope),
    refuse_window(Spec, Scope),
    refuse_exprs(Rest, Scope);
refuse_exprs([_ | Rest], Scope) ->
    refuse_exprs(Rest, Scope);
refuse_exprs(_, _Scope) ->
    ok.

refuse_aggregates([{Agg, Field} | Rest], Scope) when
    Agg =:= sum; Agg =:= avg; Agg =:= min; Agg =:= max
->
    refuse_field(Field, Scope, encrypted_field_in_aggregate),
    refuse_aggregates(Rest, Scope);
refuse_aggregates([_ | Rest], Scope) ->
    refuse_aggregates(Rest, Scope);
refuse_aggregates(_, _Scope) ->
    ok.

refuse_window(#{} = Spec, Scope) ->
    refuse_columns(maps:get(partition_by, Spec, []), Scope, encrypted_field_in_window),
    refuse_columns(maps:get(order_by, Spec, []), Scope, encrypted_field_in_window);
refuse_window(_Spec, _Scope) ->
    ok.

refuse_columns([{Field, _Dir} | Rest], Scope, Reason) ->
    refuse_field(Field, Scope, Reason),
    refuse_columns(Rest, Scope, Reason);
refuse_columns([Field | Rest], Scope, Reason) ->
    refuse_field(Field, Scope, Reason),
    refuse_columns(Rest, Scope, Reason);
refuse_columns(_, _Scope, _Reason) ->
    ok.

%% ORDER BY, GROUP BY and DISTINCT ON also resolve the query's own output
%% aliases, so an alias of an encrypted field is ciphertext there too.
output_scope(#kura_query{select = Select}, {Encrypted, Ctes}) ->
    {Encrypted ++ ciphertext_aliases(Select, Encrypted), Ctes}.

refuse_output(Q, Scope) ->
    Output = output_scope(Q, Scope),
    refuse_orders(Q#kura_query.order_bys, Output),
    refuse_columns(Q#kura_query.group_bys, Output, encrypted_field_in_group_by),
    refuse_columns(Q#kura_query.distinct, Output, encrypted_field_in_distinct).

%% The dialect qualifies join columns: the left one with the source before
%% the join, the right one with the joined table.
refuse_joins([{_Type, Table, {Left, Right}, _As} | Rest], Previous, Ctes) ->
    refuse_field(Left, {source_encrypted(Previous, Ctes), Ctes}, encrypted_field_in_join),
    refuse_field(Right, {source_encrypted(Table, Ctes), Ctes}, encrypted_field_in_join),
    refuse_joins(Rest, Table, Ctes);
refuse_joins([_ | Rest], Previous, Ctes) ->
    refuse_joins(Rest, Previous, Ctes);
refuse_joins(_, _Previous, _Ctes) ->
    ok.

%% kura_dialect_pg compiles a subquery only in the clauses above; in any
%% other value position it would be bound as a parameter.
refuse_subquery_value({subquery, _}) ->
    erlang:error({kura, unrecognised_condition});
refuse_subquery_value(_Value) ->
    ok.

refuse_subquery_values([Value | Rest]) ->
    refuse_subquery_value(Value),
    refuse_subquery_values(Rest);
refuse_subquery_values(Tail) ->
    refuse_subquery_value(Tail).

refuse_subquery_rows([Row | Rest]) when is_tuple(Row) ->
    refuse_subquery_values(tuple_to_list(Row)),
    refuse_subquery_rows(Rest);
refuse_subquery_rows([Value | Rest]) ->
    refuse_subquery_value(Value),
    refuse_subquery_rows(Rest);
refuse_subquery_rows(Tail) ->
    refuse_subquery_value(Tail).

refuse_encrypted_subquery(Sub, {Encrypted, Ctes}) ->
    refuse_encrypted_query(Sub, Encrypted, Ctes).

%% Walk every condition of Q: its wheres and havings, the bodies of its CTEs
%% and its union branches, each with the outer scope it can see. A subquery's
%% conditions see the outer query's columns too: the dialect emits
%% unqualified names, so the database resolves one the subquery's own sources
%% lack to the outer column.
refuse_encrypted_query(
    #kura_query{wheres = W, havings = H, ctes = Own, combinations = C} = Q,
    OuterEncrypted,
    OuterCtes
) ->
    {_, Ctes} = Scope = guard_scope(Q, OuterEncrypted, OuterCtes),
    Lookup = maps:keys(lookup_specs(Q, Scope)),
    refuse_each(W, Scope, Lookup, encrypted_field_in_where),
    refuse_each(H, Scope, Lookup, encrypted_field_in_having),
    refuse_output(Q, Scope),
    refuse_select(Q#kura_query.select, Scope),
    refuse_joins(Q#kura_query.joins, Q#kura_query.from, Ctes),
    refuse_bodies(Own ++ C, OuterEncrypted, Ctes).

refuse_bodies([], _OuterEncrypted, _Ctes) ->
    ok;
refuse_bodies([{_, #kura_query{} = Body} | Rest], OuterEncrypted, Ctes) ->
    refuse_encrypted_query(Body, OuterEncrypted, Ctes),
    refuse_bodies(Rest, OuterEncrypted, Ctes);
refuse_bodies(_Malformed, _OuterEncrypted, _Ctes) ->
    erlang:error({kura, unrecognised_condition}).

%% Only a column the subquery's schemas declare shadows an outer one. A bare
%% table's or a CTE's columns are not known here, so it shadows nothing.
unshadowed([], _Q, _Ctes) ->
    [];
unshadowed(OuterEncrypted, Q, Ctes) ->
    Defined = lists:append([columns(S, Ctes) || S <- from_and_joins(Q)]),
    [F || F <- OuterEncrypted, not lists:member(F, Defined)].

from_and_joins(#kura_query{from = From, joins = Joins}) ->
    [From | [T || {_, T, _, _} <- Joins]].

columns(Source, Ctes) when is_atom(Source) ->
    case kura_schema:is_schema(Source) andalso not reads_cte(Source, Ctes) of
        true -> kura_schema:non_virtual_fields(Source);
        false -> []
    end;
columns(_Source, _Ctes) ->
    [].

refuse_fields([], _Scope, _Reason) ->
    ok;
refuse_fields([Field | Rest], Scope, Reason) ->
    refuse_field(Field, Scope, Reason),
    refuse_fields(Rest, Scope, Reason);
refuse_fields(_Improper, _Scope, _Reason) ->
    erlang:error({kura, unrecognised_condition}).

%% A term that is not a column, such as a distance, is named by what it is
%% not, so its values stay out of the reason.
refuse_field(Field, {Encrypted, _Ctes}, Reason) ->
    case ciphertext_column(Field, Encrypted) of
        true when is_atom(Field) -> erlang:error({kura, {Reason, Field}});
        true -> erlang:error({kura, {Reason, not_a_column}});
        false -> ok
    end.

-doc """
Add a JOIN clause. `Table` can be a schema module, a raw table atom, or a
binary table or CTE name.
Conditions already added with `where/2` or `having/2` are checked against the
joined schema's encrypted fields, as if added after the join.
`On` is `{LeftCol, RightCol}` where LeftCol is on the previous table
(FROM for the first join, or the last joined table) and RightCol is on
the joined table. For chained joins, the left side automatically advances.
A column of `On` that is encrypted on its side raises
`{kura, {encrypted_field_in_join, Field}}`.

```erlang
Q = kura_query:from(user_schema),
Q1 = kura_query:join(Q, inner, post_schema, {id, user_id}),
%% => users.id = posts.user_id
Q2 = kura_query:join(Q1, inner, comment_schema, {id, post_id}).
%% => posts.id = comments.post_id
```
""".
-spec join(#kura_query{}, inner | left | right | full, module() | binary(), {atom(), atom()}) ->
    #kura_query{}.
join(Q, Type, Table, On) ->
    join(Q, Type, Table, On, undefined).

-doc """
As `join/4`, with the joined table under the alias `As`.

```erlang
1> Q = kura_query:join(kura_query:from(posts), left, comments, {id, post_id}, c).
2> {SQL, []} = kura_dialect_pg:to_sql(Q).
3> iolist_to_binary(SQL).
<<"SELECT \"posts\".* FROM \"posts\" LEFT JOIN \"comments\" AS \"c\" ON \"posts\".\"id\" = \"c\".\"post_id\"">>
```
""".
-spec join(
    #kura_query{},
    inner | left | right | full,
    module() | binary(),
    {atom(), atom()},
    atom() | undefined
) -> #kura_query{}.
join(Q = #kura_query{joins = J}, Type, Table, On, As) ->
    reject_join_distances(On),
    recheck_encrypted(Q#kura_query{joins = J ++ [{Type, Table, On, As}]}).

-doc """
Set ORDER BY clauses as `[{Expr, asc | desc}]`, where `Expr` is a field
atom or a vector distance from `distance/3`.

Ordering by an encrypted field raises
`{kura, {encrypted_field_in_order_by, Field}}`: the order of ciphertexts
says nothing about the order of the values. A distance is checked by its
column, so the reason names the field and never carries the vector.
""".
-spec order_by(#kura_query{}, [order()]) -> #kura_query{}.
order_by(Q = #kura_query{from = From}, Orders) ->
    check_distances(From, order_distances(Orders)),
    refuse_orders(Orders, output_scope(Q, guard_scope(Q, [], []))),
    Q#kura_query{order_bys = Orders}.

-doc """
Set GROUP BY fields. Grouping by an encrypted field raises
`{kura, {encrypted_field_in_group_by, Field}}`: equal values encrypt to
different ciphertexts, so each row would be its own group.
""".
-spec group_by(#kura_query{}, [atom()]) -> #kura_query{}.
group_by(Q, Fields) ->
    reject_distances(group_by, Fields),
    refuse_columns(Fields, output_scope(Q, guard_scope(Q, [], [])), encrypted_field_in_group_by),
    Q#kura_query{group_bys = Fields}.

-doc """
Add a HAVING condition, in the same forms as `where/2`. A condition that
compares an encrypted field to a value raises
`{kura, {encrypted_field_in_having, Field}}`, as `where/2` does, and an
equality on a deterministic field becomes a lookup, as in `where/2`.
""".
-spec having(#kura_query{}, term()) -> #kura_query{}.
having(Q = #kura_query{from = From, havings = H}, Condition) ->
    check_thresholds(From, cond_thresholds(having, Condition)),
    Q#kura_query{havings = H ++ [lookup_condition(Q, Condition, encrypted_field_in_having)]}.

-doc """
Return at most `N` rows. `N` is a bound parameter.

```erlang
1> {SQL, [10]} = kura_dialect_pg:to_sql(kura_query:limit(kura_query:from(users), 10)).
2> iolist_to_binary(SQL).
<<"SELECT * FROM \"users\" LIMIT $1">>
```
""".
-spec limit(#kura_query{}, non_neg_integer()) -> #kura_query{}.
limit(Q, N) ->
    Q#kura_query{limit = N}.

-doc """
Skip the first `N` rows. `N` is a bound parameter.

```erlang
1> {SQL, [20]} = kura_dialect_pg:to_sql(kura_query:offset(kura_query:from(users), 20)).
2> iolist_to_binary(SQL).
<<"SELECT * FROM \"users\" OFFSET $1">>
```
""".
-spec offset(#kura_query{}, non_neg_integer()) -> #kura_query{}.
offset(Q, N) ->
    Q#kura_query{offset = N}.

-doc """
Return only distinct rows, as `SELECT DISTINCT`.

```erlang
1> {SQL, []} = kura_dialect_pg:to_sql(kura_query:distinct(kura_query:from(users))).
2> iolist_to_binary(SQL).
<<"SELECT DISTINCT * FROM \"users\"">>
```
""".
-spec distinct(#kura_query{}) -> #kura_query{}.
distinct(Q) ->
    Q#kura_query{distinct = true}.

-doc """
Set DISTINCT ON fields. An encrypted field raises
`{kura, {encrypted_field_in_distinct, Field}}`, as `group_by/2` does.
""".
-spec distinct(#kura_query{}, [atom()]) -> #kura_query{}.
distinct(Q, Fields) ->
    reject_distances(distinct, Fields),
    refuse_columns(Fields, output_scope(Q, guard_scope(Q, [], [])), encrypted_field_in_distinct),
    Q#kura_query{distinct = Fields}.

-doc """
Lock the selected rows.

`Lock` is a row-lock strength, `for_update`, `for_no_key_update`, `for_share`
or `for_key_share`, alone, with a wait policy, or with the tables to lock:

```erlang
kura_query:lock(Q, for_update).
kura_query:lock(Q, {for_update, skip_locked}).
kura_query:lock(Q, {for_update, #{tables => [posts], wait => nowait}}).
kura_query:lock(Q, [{for_update, #{tables => [posts]}}, {for_share, #{tables => [users]}}]).
```

`tables` names what `OF` lists: a schema module, or a table or alias name as
an atom or a binary. An atom that is a schema module is always read as that
schema's table, so an alias a schema module shares its name with is given as
a binary. The dialect quotes each name, so none is ever written into the
statement as SQL. A list holds several clauses.

The same clauses are read from SQL text, whatever the case and spacing, and
stored as the term: `~"FOR UPDATE"`, `~"for share nowait"`,
`~"FOR UPDATE OF posts, comments SKIP LOCKED"`. An unquoted table name is
folded to lower case, as PostgreSQL folds it.

Text that is not such a clause is written into the statement as it is, as
2.30 wrote any text. While `strict_locks` is unset in the `kura`
application environment that logs one warning per boot, naming the text;
`{strict_locks, false}` allows it without the warning. With
`{strict_locks, true}` it raises `{kura, {invalid_lock, Lock}}` instead;
that is the default in kura 3.0.
For SQL kura should not read, say so with `{fragment, SQL}`: it is written
as it is under either setting, without a warning, and must never hold
outside input.

Anything else raises `{kura, {invalid_lock, Lock}}`.
""".
-spec lock(#kura_query{}, lock() | binary()) -> #kura_query{}.
lock(Q, Lock) ->
    Q#kura_query{lock = lock_clause(Lock)}.

-doc """
The lock `Lock` stands for, as `lock/2` stores it. A dialect calls this on
the `lock` of a query, which may be a record built without `lock/2`, and
compiles what comes back:

- a strength, or `{Strength, Wait}`;
- `{Strength, #{tables := [Name, ...]}}`, with `wait` when there is one.
  Each `Name` is a binary, to be quoted as an identifier;
- a list of two or more of those, one per clause;
- `{fragment, SQL}`, written as it is.

Raises `{kura, {invalid_lock, Lock}}` as `lock/2` does.
""".
-spec lock_clause(term()) -> lock().
lock_clause({fragment, SQL} = Fragment) when is_binary(SQL) ->
    Fragment;
lock_clause(Text) when is_binary(Text) ->
    case lock_tokens(Text, []) of
        {ok, Tokens} ->
            case worded_locks(Tokens, []) of
                {ok, Clauses} -> stored_lock(Clauses);
                error -> unread_lock(Text)
            end;
        error ->
            unread_lock(Text)
    end;
lock_clause([_ | _] = Locks) ->
    case row_locks(Locks, []) of
        {ok, Clauses} -> stored_lock(Clauses);
        error -> invalid_lock(Locks)
    end;
lock_clause(Lock) ->
    case row_lock(Lock) of
        {ok, Clause} -> stored_lock([Clause]);
        error -> invalid_lock(Lock)
    end.

%% 2.30 wrote the text into the statement; kura 3.0 refuses it.
-spec unread_lock(binary()) -> lock().
unread_lock(Text) ->
    case kura_settings:flag(strict_locks) of
        true ->
            invalid_lock(Text);
        false ->
            {fragment, Text};
        unset ->
            ok = kura_boot_warning:once(lock_text, #{
                msg =>
                    ~"kura: a lock given as text is not a locking clause kura reads, and is written into the statement as it is",
                lock => Text,
                fix =>
                    ~"use a lock term such as {for_update, #{tables => [posts]}}, or {fragment, SQL} for SQL kura should not read; set {kura, [{strict_locks, true}]} to refuse other text, as 3.0 does"
            }),
            {fragment, Text}
    end.

-type parsed_lock() :: {lock_strength(), [binary()], lock_wait() | undefined}.

-spec stored_lock([parsed_lock(), ...]) -> lock().
stored_lock([Clause]) -> stored_row_lock(Clause);
stored_lock(Clauses) -> [stored_row_lock(Clause) || Clause <- Clauses].

-spec stored_row_lock(parsed_lock()) -> row_lock().
stored_row_lock({Strength, [], undefined}) ->
    Strength;
stored_row_lock({Strength, [], Wait}) ->
    {Strength, Wait};
stored_row_lock({Strength, [_ | _] = Tables, undefined}) ->
    {Strength, #{tables => Tables}};
stored_row_lock({Strength, [_ | _] = Tables, Wait}) ->
    {Strength, #{tables => Tables, wait => Wait}}.

row_locks([], Acc) ->
    {ok, lists:reverse(Acc)};
row_locks([Lock | Rest], Acc) ->
    case row_lock(Lock) of
        {ok, Clause} -> row_locks(Rest, [Clause | Acc]);
        error -> error
    end;
row_locks(_Improper, _Acc) ->
    error.

-spec row_lock(term()) -> {ok, parsed_lock()} | error.
row_lock(Strength) when ?IS_LOCK_STRENGTH(Strength) ->
    {ok, {Strength, [], undefined}};
row_lock({Strength, Wait}) when ?IS_LOCK_STRENGTH(Strength), ?IS_LOCK_WAIT(Wait) ->
    {ok, {Strength, [], Wait}};
row_lock({Strength, Spec}) when ?IS_LOCK_STRENGTH(Strength), is_map(Spec) ->
    case map_size(maps:without([tables, wait], Spec)) of
        0 -> map_lock(Strength, lock_tables(Spec), lock_wait(Spec));
        _ -> error
    end;
row_lock(_Lock) ->
    error.

-spec map_lock(
    lock_strength(), {ok, [binary()]} | error, {ok, lock_wait() | undefined} | error
) -> {ok, parsed_lock()} | error.
map_lock(Strength, {ok, Tables}, {ok, Wait}) -> {ok, {Strength, Tables, Wait}};
map_lock(_Strength, _Tables, _Wait) -> error.

-spec lock_wait(map()) -> {ok, lock_wait() | undefined} | error.
lock_wait(#{wait := Wait}) when ?IS_LOCK_WAIT(Wait) -> {ok, Wait};
lock_wait(#{wait := _}) -> error;
lock_wait(#{}) -> {ok, undefined}.

lock_tables(#{tables := [_ | _] = Tables}) -> lock_table_names(Tables, []);
lock_tables(#{tables := _}) -> error;
lock_tables(#{}) -> {ok, []}.

lock_table_names([], Acc) ->
    {ok, lists:reverse(Acc)};
lock_table_names([Table | Rest], Acc) ->
    case lock_table_name(Table) of
        {ok, Name} -> lock_table_names(Rest, [Name | Acc]);
        error -> error
    end;
lock_table_names(_Improper, _Acc) ->
    error.

lock_table_name(Name) when is_binary(Name) ->
    case is_identifier(Name) of
        true -> {ok, Name};
        false -> error
    end;
lock_table_name(Table) when is_atom(Table), Table =/= undefined ->
    case kura_schema:is_schema(Table) of
        true -> lock_table_name(Table:table());
        false -> lock_table_name(atom_to_binary(Table, utf8))
    end;
lock_table_name(_Table) ->
    error.

%% What a dialect can quote: text with something in it and no NUL, which no
%% identifier holds.
is_identifier(<<>>) ->
    false;
is_identifier(Name) ->
    binary:match(Name, <<0>>) =:= nomatch andalso
        is_binary(unicode:characters_to_binary(Name, utf8, utf8)).

lock_tokens(<<>>, Acc) ->
    {ok, lists:reverse(Acc)};
lock_tokens(<<C, Rest/binary>>, Acc) when ?IS_BLANK(C) ->
    lock_tokens(Rest, Acc);
lock_tokens(<<$,, Rest/binary>>, Acc) ->
    lock_tokens(Rest, [comma | Acc]);
lock_tokens(<<$", Rest/binary>>, Acc) ->
    case quoted_name(Rest, <<>>) of
        {ok, Name, After} -> lock_tokens(After, [{name, Name} | Acc]);
        error -> error
    end;
lock_tokens(<<C, _/binary>> = Text, Acc) when ?IS_NAME_START(C) ->
    {Word, Rest} = bare_word(Text, 0),
    lock_tokens(Rest, [{word, string:uppercase(Word), string:lowercase(Word)} | Acc]);
lock_tokens(_Text, _Acc) ->
    error.

bare_word(Text, Size) ->
    case Text of
        <<_:Size/binary, C, _/binary>> when ?IS_NAME_BYTE(C) ->
            bare_word(Text, Size + 1);
        <<Word:Size/binary, Rest/binary>> ->
            {Word, Rest}
    end.

quoted_name(<<$", $", Rest/binary>>, Acc) ->
    quoted_name(Rest, <<Acc/binary, $">>);
quoted_name(<<$", Rest/binary>>, Acc) ->
    case is_identifier(Acc) of
        true -> {ok, Acc, Rest};
        false -> error
    end;
quoted_name(<<C, Rest/binary>>, Acc) ->
    quoted_name(Rest, <<Acc/binary, C>>);
quoted_name(<<>>, _Acc) ->
    error.

%% FOR strength [OF table [, ...]] [NOWAIT | SKIP LOCKED], once or more.
worded_locks([], [_ | _] = Acc) ->
    {ok, lists:reverse(Acc)};
worded_locks([{word, ~"FOR", _} | Words], Acc) ->
    case worded_strength(Words) of
        {Strength, AfterStrength} ->
            case worded_tables(AfterStrength) of
                {Tables, AfterTables} ->
                    {Wait, Rest} = worded_wait(AfterTables),
                    worded_locks(Rest, [{Strength, Tables, Wait} | Acc]);
                error ->
                    error
            end;
        error ->
            error
    end;
worded_locks(_Words, _Acc) ->
    error.

worded_strength([{word, ~"UPDATE", _} | Rest]) ->
    {for_update, Rest};
worded_strength([{word, ~"NO", _}, {word, ~"KEY", _}, {word, ~"UPDATE", _} | Rest]) ->
    {for_no_key_update, Rest};
worded_strength([{word, ~"SHARE", _} | Rest]) ->
    {for_share, Rest};
worded_strength([{word, ~"KEY", _}, {word, ~"SHARE", _} | Rest]) ->
    {for_key_share, Rest};
worded_strength(_Words) ->
    error.

worded_tables([{word, ~"OF", _} | Words]) -> worded_table(Words, []);
worded_tables(Words) -> {[], Words}.

worded_table([{name, Name} | Rest], Acc) -> more_worded_tables(Rest, [Name | Acc]);
worded_table([{word, _Upper, Folded} | Rest], Acc) -> more_worded_tables(Rest, [Folded | Acc]);
worded_table(_Words, _Acc) -> error.

more_worded_tables([comma | Words], Acc) -> worded_table(Words, Acc);
more_worded_tables(Words, Acc) -> {lists:reverse(Acc), Words}.

worded_wait([{word, ~"NOWAIT", _} | Rest]) -> {nowait, Rest};
worded_wait([{word, ~"SKIP", _}, {word, ~"LOCKED", _} | Rest]) -> {skip_locked, Rest};
worded_wait(Words) -> {undefined, Words}.

-spec invalid_lock(term()) -> no_return().
invalid_lock(Lock) ->
    erlang:error({kura, {invalid_lock, Lock}}).

-doc """
Qualify the query's table with the database schema `Schema`, as a prefix tenant of `m:kura_tenant` does.

```erlang
1> {SQL, []} = kura_dialect_pg:to_sql(kura_query:prefix(kura_query:from(users), ~"tenant_a")).
2> iolist_to_binary(SQL).
<<"SELECT * FROM \"tenant_a\".\"users\"">>
```
""".
-spec prefix(#kura_query{}, binary()) -> #kura_query{}.
prefix(Q, Schema) ->
    Q#kura_query{prefix = Schema}.

-doc """
Add associations to preload after query execution.

Each is an association's name, `{Name, Nested}` to preload the `Nested`
associations on the records it loads, or `{Name, Opts}` to load a
`has_many` or `has_one` association with conditions: `Opts` is a map of
`where`, a condition as `where/2` takes it, `order_by`, as `order_by/2`
takes it, and `limit`. They apply to the one query that loads the
association for every record, so `limit` caps the rows of that query, not
the rows of each record.

```erlang
kura_query:preload(Q, [author, {comments, [author]}]),
kura_query:preload(Q, [{comments, #{where => {approved, true}, order_by => [{inserted_at, desc}]}}]).
```

A `belongs_to` or `many_to_many` association given `Opts` is loaded whole:
the map is not applied to it. A `through` association is preloaded by its
name only.
""".
-spec preload(#kura_query{}, [atom() | {atom(), list() | map()}]) -> #kura_query{}.
preload(Q = #kura_query{preloads = P}, Assocs) ->
    Q#kura_query{preloads = P ++ Assocs}.

-doc """
Add a Common Table Expression (WITH clause).

A query, subquery or CTE that reads `Name` (by its name, or by a schema whose
table is named `Name`) gets the CTE's encrypted fields in its filter guard
scope: every encrypted field of `CteQuery`'s sources, and every alias it
selects one under. The conditions already in the query, and the bodies of
its CTEs, are checked again, so the order of `where/2` and `with_cte/3` does
not matter. A name used by more than one CTE, or by a CTE and a schema, gets
the encrypted fields of all of them.
""".
-spec with_cte(#kura_query{}, binary(), #kura_query{}) -> #kura_query{}.
with_cte(Q = #kura_query{ctes = CTEs}, Name, CteQuery) ->
    recheck_encrypted(Q#kura_query{ctes = CTEs ++ [{Name, CteQuery}]}).

%% A join or a CTE can bring encrypted fields into the scope of conditions
%% already added, so the whole query is walked again.
recheck_encrypted(Q) ->
    check_encrypted(Q),
    Q.

-doc """
Raise if any condition of `Query` would bind an encrypted field's plaintext,
with the reasons `where/2` and `having/2` raise, wherever the condition sits:
in the query's wheres or havings, a subquery, a CTE body or a union branch.
It also raises where `order_by/2`, `group_by/2`, `distinct/2`, `join/5`,
`select/2` and `select_expr/2` would: on ordering, grouping, DISTINCT ON,
joining, windowing or aggregating (`sum`, `avg`, `min`, `max`) by an
encrypted field or an alias of one, and on selecting a distance of one
(`{kura, {encrypted_field_in_select, Field}}`). A term in a column
position that is not a column, such as a distance, is reported as
`not_a_column` in place of the field.

A deterministic lookup (`{Field, encrypted_in | encrypted_not_in, Frames}`)
passes only on a field the query's scope may look up (as `where/2` decides)
and only when `Frames` is a list of binaries laid out as deterministic
frames (version 2, mode 1, a full header); anything else raises
`{kura, {invalid_encrypted_lookup, Field}}`. That keeps a lookup off a
randomized or plain field and keeps any non-binary value out of one. It
does not prove the frames are ciphertexts of that column: bytes in the
frame layout pass. Only `where/2` and `having/2` build a lookup, and they
refuse one passed to them, so such a value can only come from a record
written by hand, which is trusted like a `{fragment, SQL, Params}`.

The verdict depends only on the query's structure (sources, selects, CTEs and
the shape of every condition), never on a bound value, except whether a
lookup's values are in the frame layout, which the query's shape records
(see `kura_query_shape`). `kura_query_compiler` relies on that: it calls
this on every query it compiles, except a cache hit in `to_sql_cached/2`,
whose shape already passed. So a `#kura_query{}` built or updated without
`where/2` is checked too.
""".
-spec check_encrypted(#kura_query{}) -> ok.
check_encrypted(Q) ->
    refuse_encrypted_query(Q, [], []).

-doc """
A schema or table a query reads, and how: as its `from`, through a `join`,
or in a `preload`. `cte` marks a `from` or a join that names one of the
query's CTEs, which is a name and not a table: what the CTE reads is listed
from its body. A source names a CTE by its table name, a schema's being
that of its `table/0`, and only in a query with no `prefix/2`, since a
prefix qualifies the name and a qualified name is a table's.

A CTE's body sees the CTEs listed before it, as the `WITH` kura writes has
no `RECURSIVE`: in the body, the CTE's own name and the name of a CTE listed
after it are tables.

A later release may add a role, so a caller matches the roles it knows and
passes over any other.
""".
-type source() :: {from | join | cte | preload, module() | atom() | binary()}.

-doc """
Every schema and table `Query` reads, at any depth: its `from` and joins,
then those of its CTE bodies, of the queries combined with it, and of the
`in`, `exists` and `not_exists` subqueries in its `WHERE` and `HAVING`
conditions, and last what its preloads read.

A preload is resolved from the associations of the `from` schema: the
associated schema, the join table of a many-to-many, and each step of a
`through`. Only the preloads of `Query` itself are listed, since those of a
nested query are never run. A source may be listed more than once.

Each source is `{Role, SchemaOrTable}`, the role being `from`, `join`, `cte`
or `preload` (`t:source/0`). The set of roles may grow in a later release:
match the roles you need and tolerate one you do not know.

```erlang
Q = kura_query:preload(kura_query:join(kura_query:from(post), inner, author, {author_id, id}), [tags]),
[{from, post}, {join, author}, {preload, tag}, {preload, ~"posts_tags"}] = kura_query:sources(Q).
```
""".
-spec sources(#kura_query{}) -> [source()].
sources(#kura_query{from = From, preloads = Preloads} = Query) ->
    read_sources(Query, []) ++ preload_sources(From, Preloads).

-doc false.
-spec nested(#kura_query{}) -> [#kura_query{}].
nested(#kura_query{ctes = Ctes, combinations = Combinations, wheres = Wheres, havings = Havings}) ->
    bodies(Ctes) ++ bodies(Combinations) ++ subqueries(Wheres) ++ subqueries(Havings).

%% A nested query reads its own CTEs before those of the queries around it.
%% A prefix qualifies every table of the query it is set on, and a qualified
%% name is a table's, never a CTE's.
-spec read_sources(#kura_query{}, [term()]) -> [source()].
read_sources(
    #kura_query{
        from = From,
        joins = Joins,
        ctes = Ctes,
        combinations = Combinations,
        wheres = Wheres,
        havings = Havings
    } = Query,
    OuterNames
) ->
    Names = cte_names(Ctes) ++ OuterNames,
    Readable =
        case Query#kura_query.prefix of
            undefined -> Names;
            _Prefix -> []
        end,
    read_source(from, From, Readable) ++ joined_sources(Joins, Readable) ++
        cte_sources(Ctes, OuterNames) ++
        nested_sources(bodies(Combinations) ++ subqueries(Wheres) ++ subqueries(Havings), Names).

%% The statement says WITH, never WITH RECURSIVE, so a CTE's body sees the
%% CTEs listed before it and not itself or a later one: there, that name is
%% a table's.
-spec cte_sources(term(), [term()]) -> [source()].
cte_sources([{Name, #kura_query{} = Body} | Rest], Visible) ->
    read_sources(Body, Visible) ++ cte_sources(Rest, [Name | Visible]);
cte_sources([_ | Rest], Visible) ->
    cte_sources(Rest, Visible);
cte_sources(_, _Visible) ->
    [].

-spec nested_sources([#kura_query{}], [term()]) -> [source()].
nested_sources([], _Names) ->
    [];
nested_sources([Query | Rest], Names) ->
    read_sources(Query, Names) ++ nested_sources(Rest, Names).

-spec joined_sources(term(), [term()]) -> [source()].
joined_sources([{_Type, Joined, _On, _As} | Rest], Names) ->
    read_source(join, Joined, Names) ++ joined_sources(Rest, Names);
joined_sources([_ | Rest], Names) ->
    joined_sources(Rest, Names);
joined_sources(_, _Names) ->
    [].

-spec read_source(from | join, term(), [term()]) -> [source()].
read_source(_Role, undefined, _Names) ->
    [];
read_source(Role, Source, Names) when is_atom(Source); is_binary(Source) ->
    case names_cte(Source, Names) of
        true -> [{cte, Source}];
        false -> [{Role, Source}]
    end;
read_source(_Role, _Source, _Names) ->
    [].

%% The database resolves the name it is given, which for a schema is its
%% table's and not the module's.
-spec names_cte(atom() | binary(), [term()]) -> boolean().
names_cte(Source, Names) when is_binary(Source) ->
    lists:member(Source, Names);
names_cte(Source, Names) when is_atom(Source) ->
    case kura_schema:is_schema(Source) of
        true -> lists:member(Source:table(), Names);
        false -> lists:member(atom_to_binary(Source), Names)
    end.

-spec cte_names(term()) -> [term()].
cte_names([{Name, _Body} | Rest]) -> [Name | cte_names(Rest)];
cte_names(_) -> [].

-spec bodies(term()) -> [#kura_query{}].
bodies([{_NameOrKind, #kura_query{} = Body} | Rest]) -> [Body | bodies(Rest)];
bodies([_ | Rest]) -> bodies(Rest);
bodies(_) -> [].

-spec subqueries(term()) -> [#kura_query{}].
subqueries([Condition | Rest]) -> condition_subqueries(Condition) ++ subqueries(Rest);
subqueries(_) -> [].

-spec condition_subqueries(term()) -> [#kura_query{}].
condition_subqueries({Op, Conditions}) when Op =:= 'and'; Op =:= 'or' ->
    subqueries(Conditions);
condition_subqueries({'not', Inner}) ->
    condition_subqueries(Inner);
condition_subqueries({_Field, in, {subquery, #kura_query{} = Sub}}) ->
    [Sub];
condition_subqueries({Exists, {subquery, #kura_query{} = Sub}}) when
    Exists =:= exists; Exists =:= not_exists
->
    [Sub];
condition_subqueries(_Condition) ->
    [].

-spec preload_sources(term(), term()) -> [source()].
preload_sources(_Schema, []) ->
    [];
preload_sources(Schema, Preloads) when is_atom(Schema), Schema =/= undefined ->
    case kura_schema:is_schema(Schema) of
        true -> preloaded(Schema, Preloads);
        false -> []
    end;
preload_sources(_Schema, _Preloads) ->
    [].

-spec preloaded(module(), term()) -> [source()].
preloaded(Schema, [Preload | Rest]) ->
    preload_reads(Schema, Preload) ++ preloaded(Schema, Rest);
preloaded(_Schema, _) ->
    [].

%% As kura_preloader reads them: a bare name follows a `through`, a name
%% with options does not, and a nested list goes on from the association's
%% schema.
-spec preload_reads(module(), term()) -> [source()].
preload_reads(Schema, {Name, Nested}) when is_atom(Name), is_list(Nested) ->
    case kura_schema:association(Schema, Name) of
        {ok, #kura_assoc{schema = Related}} ->
            preload_reads(Schema, Name) ++ preload_sources(Related, Nested);
        {error, not_found} ->
            []
    end;
preload_reads(Schema, {Name, Opts}) when is_atom(Name), is_map(Opts) ->
    case kura_schema:association(Schema, Name) of
        {ok, Assoc} -> association_reads(Assoc);
        {error, not_found} -> []
    end;
preload_reads(Schema, Name) when is_atom(Name) ->
    case kura_schema:association(Schema, Name) of
        {ok, #kura_assoc{through = [_ | _] = Through}} -> through_reads(Schema, Through);
        {ok, Assoc} -> association_reads(Assoc);
        {error, not_found} -> []
    end;
preload_reads(_Schema, _Preload) ->
    [].

-spec through_reads(module(), [atom()]) -> [source()].
through_reads(_Schema, []) ->
    [];
through_reads(Schema, [Step | Rest]) ->
    case kura_schema:association(Schema, Step) of
        {ok, #kura_assoc{schema = Next} = Assoc} ->
            association_reads(Assoc) ++ through_reads(Next, Rest);
        {error, not_found} ->
            []
    end.

-spec association_reads(#kura_assoc{}) -> [source()].
association_reads(#kura_assoc{type = many_to_many, join_through = JoinTable} = Assoc) when
    JoinTable =/= undefined
->
    association_target(Assoc) ++ [{preload, JoinTable}];
association_reads(Assoc) ->
    association_target(Assoc).

-spec association_target(#kura_assoc{}) -> [source()].
association_target(Assoc) ->
    case kura_schema:assoc_target(Assoc) of
        undefined -> [];
        Target -> [{preload, Target}]
    end.

-doc "Combine queries with UNION (removes duplicates).".
-spec union(#kura_query{}, #kura_query{}) -> #kura_query{}.
union(Q = #kura_query{combinations = C}, Q2) ->
    Q#kura_query{combinations = C ++ [{union, Q2}]}.

-doc "Combine queries with UNION ALL (keeps duplicates).".
-spec union_all(#kura_query{}, #kura_query{}) -> #kura_query{}.
union_all(Q = #kura_query{combinations = C}, Q2) ->
    Q#kura_query{combinations = C ++ [{union_all, Q2}]}.

-doc "Combine queries with INTERSECT.".
-spec intersect(#kura_query{}, #kura_query{}) -> #kura_query{}.
intersect(Q = #kura_query{combinations = C}, Q2) ->
    Q#kura_query{combinations = C ++ [{intersect, Q2}]}.

-doc "Combine queries with EXCEPT.".
-spec except(#kura_query{}, #kura_query{}) -> #kura_query{}.
except(Q = #kura_query{combinations = C}, Q2) ->
    Q#kura_query{combinations = C ++ [{except, Q2}]}.

-doc "Apply a composable query transform function.".
-spec scope(#kura_query{}, fun((#kura_query{}) -> #kura_query{})) -> #kura_query{}.
scope(Query, Fun) when is_function(Fun, 1) ->
    Fun(Query).

-doc """
Include soft-deleted records in query results.

A schema with a `deleted_at` field is soft-deletable: `kura_repo_worker`'s
reads (`all/2`, `get/3`, `one/2`, `exists/2`, `count/2`, `aggregate/3,4`),
`update_all/3`, `delete_all/2` and `kura_stream:stream/3,4` leave out its
rows whose `deleted_at` is set unless the query is marked with this
function. The filter applies to the query's own `from` schema; the bodies
of its CTEs, subqueries and combined queries are not filtered, so add
`{deleted_at, is_nil}` to them where needed.
""".
-spec with_deleted(#kura_query{}) -> #kura_query{}.
with_deleted(Q) ->
    Q#kura_query{include_deleted = true}.

-doc "Return only soft-deleted records.".
-spec only_deleted(#kura_query{}) -> #kura_query{}.
only_deleted(Q) ->
    Q1 = Q#kura_query{include_deleted = true},
    where(Q1, {deleted_at, is_not_nil}).

-doc "Set query to SELECT COUNT(*).".
-spec count(#kura_query{}) -> #kura_query{}.
count(Q) ->
    Q#kura_query{select = [{count, '*'}]}.

-doc """
Set the query to `SELECT count(Field)`, which counts the rows where `Field` is not null.

```erlang
1> {SQL, []} = kura_dialect_pg:to_sql(kura_query:count(kura_query:from(users), email)).
2> iolist_to_binary(SQL).
<<"SELECT count(\"email\") AS \"count\" FROM \"users\"">>
```
""".
-spec count(#kura_query{}, atom()) -> #kura_query{}.
count(Q, Field) ->
    reject_distance(count, Field),
    Q#kura_query{select = [{count, Field}]}.

-doc """
Select the sum of `Field`, in a column named `sum`.

```erlang
1> {SQL, []} = kura_dialect_pg:to_sql(kura_query:sum(kura_query:from(orders), total)).
2> iolist_to_binary(SQL).
<<"SELECT sum(\"total\") AS \"sum\" FROM \"orders\"">>
```
""".
-spec sum(#kura_query{}, atom()) -> #kura_query{}.
sum(Q, Field) ->
    select(Q, [{sum, Field}]).

-doc """
Select the average of `Field`, in a column named `avg`.

```erlang
1> {SQL, []} = kura_dialect_pg:to_sql(kura_query:avg(kura_query:from(orders), total)).
2> iolist_to_binary(SQL).
<<"SELECT avg(\"total\") AS \"avg\" FROM \"orders\"">>
```
""".
-spec avg(#kura_query{}, atom()) -> #kura_query{}.
avg(Q, Field) ->
    select(Q, [{avg, Field}]).

-doc """
Select the smallest value of `Field`, in a column named `min`.

```erlang
1> {SQL, []} = kura_dialect_pg:to_sql(kura_query:min(kura_query:from(orders), total)).
2> iolist_to_binary(SQL).
<<"SELECT min(\"total\") AS \"min\" FROM \"orders\"">>
```
""".
-spec min(#kura_query{}, atom()) -> #kura_query{}.
min(Q, Field) ->
    select(Q, [{min, Field}]).

-doc """
Select the largest value of `Field`, in a column named `max`.

```erlang
1> {SQL, []} = kura_dialect_pg:to_sql(kura_query:max(kura_query:from(orders), total)).
2> iolist_to_binary(SQL).
<<"SELECT max(\"total\") AS \"max\" FROM \"orders\"">>
```
""".
-spec max(#kura_query{}, atom()) -> #kura_query{}.
max(Q, Field) ->
    select(Q, [{max, Field}]).
