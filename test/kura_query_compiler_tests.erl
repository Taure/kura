-module(kura_query_compiler_tests).
-include_lib("eunit/include/eunit.hrl").
-include("kura.hrl").

%% Verifies that kura_query_compiler delegates to a dialect that the
%% per-repo config can swap. The fake dialect below records its calls
%% so we can assert the facade reached it.

-behaviour(kura_dialect).

-export([
    to_sql/1,
    to_sql_from/2,
    insert/3,
    insert/4,
    update/4,
    delete/2,
    update_all/2,
    delete_all/1,
    insert_all/3,
    insert_all/4
]).

-define(REPO, my_test_repo).
-define(FACTS, #{
    shown => plain, source => undefined, tenant_scoped => [], microsecond_columns => []
}).

set_repo_dialect(Dialect) ->
    application:set_env(kura, repos, #{?REPO => #{dialect => Dialect}}).

unset_repo() ->
    application:unset_env(kura, repos).

%%----------------------------------------------------------------------
%% No dialect configured: must error with the repo name.
%%----------------------------------------------------------------------

dialect_unconfigured_errors_test() ->
    application:unset_env(kura, dialect),
    application:set_env(kura, repos, #{?REPO => #{}}),
    try
        ?assertError({no_dialect_configured, ?REPO}, kura_query_compiler:dialect(?REPO))
    after
        unset_repo()
    end.

%%----------------------------------------------------------------------
%% Dialect override is honored by the facade
%%----------------------------------------------------------------------

facade_delegates_to_configured_dialect_test() ->
    set_repo_dialect(?MODULE),
    try
        Q = #kura_query{from = my_schema},
        Result = kura_query_compiler:to_sql(?REPO, Q),
        ?assertEqual({~"FAKE_SQL", [fake_param]}, Result)
    after
        unset_repo()
    end.

facade_delegates_insert_to_configured_dialect_test() ->
    set_repo_dialect(?MODULE),
    try
        Result = kura_query_compiler:insert(?REPO, my_schema, [name], #{name => <<"x">>}),
        ?assertEqual({~"FAKE_INSERT", []}, Result)
    after
        unset_repo()
    end.

%%----------------------------------------------------------------------
%% to_sql_cached: cache miss + hit (key prefixed with RepoMod)
%%----------------------------------------------------------------------

to_sql_cached_miss_compiles_and_stores_test() ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    try
        Q = #kura_query{from = cache_miss_schema},
        Result = kura_query_compiler:to_sql_cached(?REPO, Q),
        ?assertEqual(kura_query_compiler:to_sql(?REPO, Q), Result),
        Key = {?REPO, kura_tenant:get_tenant(), Q},
        {SQL, Template} = Result,
        ?assertEqual(
            {ok, {SQL, Template, kura_query_compiler:facts(Q)}}, kura_query_cache:get(Key)
        )
    after
        unset_repo()
    end.

%% An entry from a release that stored no facts, still in the table after a
%% hot upgrade, is not served, and the shape's next compile takes its place.
to_sql_cached_entry_without_facts_is_a_miss_test() ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    try
        Q = #kura_query{from = cache_old_entry_schema},
        Key = {?REPO, kura_tenant:get_tenant(), Q},
        true = ets:insert(kura_query_cache, {Key, {~"PRE_BAKED_SQL", [pre_baked_param]}}),
        ?assertEqual(miss, kura_query_cache:get(Key)),
        {SQL, Template} = kura_query_compiler:to_sql(?REPO, Q),
        ?assertEqual({SQL, Template}, kura_query_compiler:to_sql_cached(?REPO, Q)),
        ?assertEqual(
            {ok, {SQL, Template, kura_query_compiler:facts(Q)}}, kura_query_cache:get(Key)
        )
    after
        unset_repo()
    end.

%% A row another release of kura wrote holds no version, or another one.
to_sql_cached_replaces_a_row_of_another_version_test_() ->
    Entry = {~"PRE_BAKED_SQL", [], ?FACTS},
    [
        {Title, fun() ->
            replaced(fun(Key) -> true = ets:insert(kura_query_cache, Row(Key)) end)
        end}
     || {Title, Row} <- [
            {"no version", fun(Key) -> {Key, Entry} end},
            {"no version, an uncacheable shape", fun(Key) -> {Key, uncacheable} end},
            {"an older version", fun(Key) -> {Key, {0, Entry}} end},
            {"a version that is not a number", fun(Key) -> {Key, {old, Entry}} end},
            {"an older version of an uncacheable shape", fun(Key) -> {Key, {0, uncacheable}} end},
            {"a version beside the entry", fun(Key) -> {Key, 1, Entry} end},
            {"a key alone", fun(Key) -> {Key} end}
        ]
    ].

%% An entry is served only when every part of it is what the compiler stores.
to_sql_cached_replaces_an_entry_it_cannot_read_test_() ->
    [
        {Title, fun() ->
            replaced(fun(Key) ->
                ok = kura_query_cache:put(Key, kura_test_typing:ill_typed(Entry))
            end)
        end}
     || {Title, Entry} <- [
            {"facts that are not a map", {~"PRE_BAKED_SQL", [], [plain]}},
            {"no shown", {~"PRE_BAKED_SQL", [], maps:remove(shown, ?FACTS)}},
            {"no source", {~"PRE_BAKED_SQL", [], maps:remove(source, ?FACTS)}},
            {"no tenant_scoped", {~"PRE_BAKED_SQL", [], maps:remove(tenant_scoped, ?FACTS)}},
            {"an unknown shown", {~"PRE_BAKED_SQL", [], maps:put(shown, loud, ?FACTS)}},
            {"a source that is not a name", {~"PRE_BAKED_SQL", [], maps:put(source, users, ?FACTS)}},
            {"tenant_scoped that is not a list", {
                ~"PRE_BAKED_SQL", [], maps:put(tenant_scoped, users, ?FACTS)
            }},
            {"tenant_scoped holding no source", {
                ~"PRE_BAKED_SQL", [], maps:put(tenant_scoped, [users, 7], ?FACTS)
            }},
            {"tenant_scoped that does not end", {
                ~"PRE_BAKED_SQL",
                [],
                maps:put(tenant_scoped, [users | kura_test_typing:ill_typed(orders)], ?FACTS)
            }},
            {"SQL that is not a binary", {"PRE_BAKED_SQL", [], ?FACTS}},
            {"no microsecond_columns", {
                ~"PRE_BAKED_SQL", [], maps:remove(microsecond_columns, ?FACTS)
            }},
            {"microsecond_columns that is not a list", {
                ~"PRE_BAKED_SQL", [], maps:put(microsecond_columns, nope, ?FACTS)
            }},
            {"microsecond_columns holding no name", {
                ~"PRE_BAKED_SQL", [], maps:put(microsecond_columns, [at], ?FACTS)
            }},
            {"a template that is not a list", {~"PRE_BAKED_SQL", {}, ?FACTS}},
            {"no facts", {~"PRE_BAKED_SQL", []}},
            {"an atom", cached}
        ]
    ].

every_shown_and_source_is_read_back_test_() ->
    [
        fun() ->
            kura_query_cache:init(),
            Key = {?REPO, undefined, {read_back, Facts}},
            try
                ok = kura_query_cache:put(Key, {~"SELECT 1", [1], Facts}),
                ?assertEqual({ok, {~"SELECT 1", [1], Facts}}, kura_query_cache:get(Key))
            after
                kura_query_cache:flush()
            end
        end
     || Facts <- [
            #{shown => plain, source => undefined, tenant_scoped => [], microsecond_columns => []},
            #{
                shown => redacted,
                source => ~"users",
                tenant_scoped => [users],
                microsecond_columns => []
            },
            #{
                shown => hidden,
                source => ~"users",
                tenant_scoped => [users, ~"orders"],
                microsecond_columns => []
            }
        ]
    ].

an_uncacheable_shape_is_read_back_test() ->
    kura_query_cache:init(),
    Key = {?REPO, undefined, uncacheable_shape},
    try
        ok = kura_query_cache:put(Key, uncacheable),
        ?assertEqual({ok, uncacheable}, kura_query_cache:get(Key)),
        ?assertEqual(1, kura_query_cache:entry_count())
    after
        kura_query_cache:flush()
    end.

replaced(Store) ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    kura_query_cache:flush(),
    try
        Q = #kura_query{from = cache_unreadable_schema},
        Key = {?REPO, kura_tenant:get_tenant(), Q},
        _ = Store(Key),
        ?assertEqual(miss, kura_query_cache:get(Key)),
        ?assertEqual(0, kura_query_cache:entry_count()),
        _ = Store(Key),
        {SQL, Params} = kura_query_compiler:to_sql(?REPO, Q),
        Facts = kura_query_compiler:facts(Q),
        ?assertEqual({SQL, Params, Facts}, kura_query_compiler:statement(?REPO, Q)),
        ?assertEqual({ok, {SQL, Params, Facts}}, kura_query_cache:get(Key)),
        ?assertEqual(1, kura_query_cache:entry_count())
    after
        kura_query_cache:flush(),
        unset_repo()
    end.

to_sql_cached_hit_returns_stored_result_test() ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    try
        Q = #kura_query{from = cache_hit_schema},
        Stored = {~"PRE_BAKED_SQL", [pre_baked_param]},
        {SQL, Template} = Stored,
        Key = {?REPO, kura_tenant:get_tenant(), Q},
        kura_query_cache:put(Key, {SQL, Template, ?FACTS}),
        ?assertEqual(Stored, kura_query_compiler:to_sql_cached(?REPO, Q)),
        ?assertEqual({SQL, Template, ?FACTS}, kura_query_compiler:statement(?REPO, Q))
    after
        unset_repo()
    end.

%%----------------------------------------------------------------------
%% Regression: two distinct shapes that share an `erlang:phash2/1' value
%% must not share a cache entry. A cached entry carries SQL and a parameter
%% template, so keying on that hash returned another query's rows - in the
%% wild, rows of a different table entirely. The cache keys on the shape,
%% so the collisions are searched for between shapes.
%%
%% The colliding pairs are searched for at run time rather than hardcoded:
%% the test then stays meaningful if a future OTP changes phash2/1, and it
%% documents how dense collisions are in a 27-bit keyspace.
%%----------------------------------------------------------------------

colliding_shapes_across_schemas_do_not_share_cache_entries_test() ->
    Build = fun(N) ->
        Prefix = <<"t_", (integer_to_binary(N))/binary>>,
        [
            #kura_query{from = schema_a, prefix = Prefix, wheres = [{id, N}]},
            #kura_query{from = schema_b, prefix = Prefix, wheres = [{id, N}]}
        ]
    end,
    DifferentTable = fun(A, B) -> A#kura_query.from =/= B#kura_query.from end,
    {QA, QB} = find_collision(Build, DifferentTable),
    assert_cached_independently(QA, QB).

%% The severity driver: a collision between two tenants' queries is a
%% cross-tenant read, not merely a wrong table.
colliding_tenants_do_not_share_cache_entries_test() ->
    Build = fun(N) ->
        [
            #kura_query{
                from = players,
                prefix = <<"t_", (integer_to_binary(N))/binary>>,
                wheres = [{id, 1}]
            }
        ]
    end,
    {QA, QB} = find_collision(Build, fun(_, _) -> true end),
    ?assertNotEqual(QA#kura_query.prefix, QB#kura_query.prefix),
    assert_cached_independently(QA, QB).

%% A nested CTE keeps prefix = undefined and resolves the tenant from
%% kura_tenant at emit time, so the ambient tenant has to be part of the
%% cache key or one tenant is served the other's compiled SQL.
ambient_tenant_is_part_of_the_cache_key_test() ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    kura_query_cache:flush(),
    Q = kura_query:with_cte(
        kura_query:from(outer_schema),
        ~"scoped",
        kura_query:from(inner_schema)
    ),
    try
        kura_tenant:put_tenant({prefix, ~"tenant_a"}),
        SqlA = kura_query_compiler:to_sql_cached(?REPO, Q),
        kura_tenant:put_tenant({prefix, ~"tenant_b"}),
        SqlB = kura_query_compiler:to_sql_cached(?REPO, Q),
        ?assertNotEqual(SqlA, SqlB),
        ?assertEqual(kura_query_compiler:to_sql(?REPO, Q), SqlB)
    after
        kura_tenant:clear_tenant(),
        kura_query_cache:flush(),
        unset_repo()
    end.

%% Walk N upwards building candidate queries until two whose shapes hash
%% alike are approved by Accept. A rejected collision keeps the incumbent
%% and scanning goes on.
find_collision(Build, Accept) ->
    find_collision(Build, Accept, #{}, 0).

find_collision(_Build, _Accept, _Seen, N) when N > 200000 ->
    erlang:error(no_phash2_collision_found);
find_collision(Build, Accept, Seen, N) ->
    case scan_candidates(Build(N), Accept, Seen) of
        {collision, Pair} -> Pair;
        {ok, Seen1} -> find_collision(Build, Accept, Seen1, N + 1)
    end.

scan_candidates([], _Accept, Seen) ->
    {ok, Seen};
scan_candidates([Q | Rest], Accept, Seen) ->
    Hash = shape_hash(Q),
    case Seen of
        #{Hash := Other} ->
            case Accept(Other, Q) of
                true -> {collision, {Other, Q}};
                false -> scan_candidates(Rest, Accept, Seen)
            end;
        #{} ->
            scan_candidates(Rest, Accept, Seen#{Hash => Q})
    end.

shape_hash(Q) ->
    {Shape, _} = kura_query_shape:split(Q),
    erlang:phash2(Shape).

assert_cached_independently(QA, QB) ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    kura_query_cache:flush(),
    try
        ?assertEqual(shape_hash(QA), shape_hash(QB)),
        ExpectedA = kura_query_compiler:to_sql(?REPO, QA),
        ExpectedB = kura_query_compiler:to_sql(?REPO, QB),
        ?assertNotEqual(ExpectedA, ExpectedB),
        %% Prime the cache with A, then B must still compile to its own SQL
        %% and its own parameters, not A's.
        ?assertEqual(ExpectedA, kura_query_compiler:to_sql_cached(?REPO, QA)),
        ?assertEqual(ExpectedB, kura_query_compiler:to_sql_cached(?REPO, QB)),
        ?assertEqual(ExpectedA, kura_query_compiler:to_sql_cached(?REPO, QA))
    after
        kura_query_cache:flush(),
        unset_repo()
    end.

%%----------------------------------------------------------------------
%% The cache is bounded: an `in' list is one shape per list length, so a
%% caller-supplied array can still intern many entries. Both limits are in
%% words, because entry *size* is caller-influenced - an `in' list puts a
%% marker per element in the key and again in the template.
%%----------------------------------------------------------------------

cache_is_bounded_by_max_memory_test() ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    kura_query_cache:flush(),
    application:set_env(kura, query_cache_max_memory, 2000),
    try
        Q = fun(N) -> #kura_query{from = bounded_schema, wheres = [{id, in, lists:seq(1, N)}]} end,
        _ = [kura_query_compiler:to_sql_cached(?REPO, Q(N)) || N <- lists:seq(1, 60)],
        ?assert(kura_query_cache:entry_count() < 60),
        ?assert(ets:info(kura_query_cache, memory) < 2000 * 2),
        %% Eviction must never change what a query compiles to. This is what
        %% stops a future LRU from evicting by anything other than whole key.
        Evicted = Q(1),
        ?assertEqual(
            kura_query_compiler:to_sql(?REPO, Evicted),
            kura_query_compiler:to_sql_cached(?REPO, Evicted)
        )
    after
        application:unset_env(kura, query_cache_max_memory),
        kura_query_cache:flush(),
        unset_repo()
    end.

oversized_entries_are_never_interned_test() ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    kura_query_cache:flush(),
    application:set_env(kura, query_cache_max_entry_size, 64),
    try
        Big = #kura_query{
            from = bounded_schema,
            wheres = [{id, in, lists:seq(1, 5000)}]
        },
        Expected = kura_query_compiler:to_sql(?REPO, Big),
        ?assertEqual(Expected, kura_query_compiler:to_sql_cached(?REPO, Big)),
        ?assertEqual(0, kura_query_cache:entry_count()),
        %% Still correct on every subsequent call, just uncached.
        ?assertEqual(Expected, kura_query_compiler:to_sql_cached(?REPO, Big))
    after
        application:unset_env(kura, query_cache_max_entry_size),
        kura_query_cache:flush(),
        unset_repo()
    end.

facade_delegates_all_callbacks_to_dialect_test_() ->
    set_repo_dialect(?MODULE),
    Q = #kura_query{from = my_schema},
    Cleanup = fun unset_repo/0,
    {setup, fun() -> ok end, fun(_) -> Cleanup() end, [
        ?_assertEqual(
            {~"FAKE_SQL", [fake_param], 2},
            kura_query_compiler:to_sql_from(?REPO, Q, 1)
        ),
        ?_assertEqual(
            {~"FAKE_INSERT", []},
            kura_query_compiler:insert(?REPO, my_schema, [name], #{name => <<"x">>}, #{})
        ),
        ?_assertEqual(
            {~"FAKE_UPDATE", []},
            kura_query_compiler:update(?REPO, my_schema, [name], #{name => <<"x">>}, [{id, 1}])
        ),
        ?_assertEqual(
            {~"FAKE_DELETE", []},
            kura_query_compiler:delete(?REPO, my_schema, [{id, 1}])
        ),
        ?_assertEqual(
            {~"FAKE_UPDATE_ALL", []},
            kura_query_compiler:update_all(?REPO, Q, #{name => <<"x">>})
        ),
        ?_assertEqual(
            {~"FAKE_DELETE_ALL", []},
            kura_query_compiler:delete_all(?REPO, Q)
        ),
        ?_assertEqual(
            {~"FAKE_INSERT_ALL", []},
            kura_query_compiler:insert_all(?REPO, my_schema, [name], [#{name => <<"x">>}])
        ),
        ?_assertEqual(
            {~"FAKE_INSERT_ALL", []},
            kura_query_compiler:insert_all(
                ?REPO, my_schema, [name], [#{name => <<"x">>}], #{returning => true}
            )
        )
    ]}.

%%----------------------------------------------------------------------
%% Two repos with different dialects don't share cache entries.
%%----------------------------------------------------------------------

%% erlang:function_exported/3 is false for a module the code server has not
%% loaded yet, so the first query through a cold dialect must load it rather
%% than skip its convert_values/1.
converts_with_a_dialect_not_yet_loaded_test() ->
    _ = code:purge(kura_test_cold_dialect),
    _ = code:delete(kura_test_cold_dialect),
    _ = code:purge(kura_test_cold_dialect),
    ?assertNot(erlang:module_loaded(kura_test_cold_dialect)),
    set_repo_dialect(kura_test_cold_dialect),
    try
        Q = kura_query:where(kura_query:from(kura_test_schema), {id, ~"42"}),
        {_SQL, Params} = kura_query_compiler:to_sql(?REPO, Q),
        ?assertEqual([42], Params)
    after
        unset_repo()
    end.

two_repos_different_dialects_test() ->
    application:set_env(kura, repos, #{
        repo_a => #{dialect => ?MODULE},
        repo_b => #{dialect => kura_dialect_pg}
    }),
    kura_query_cache:init(),
    try
        Q = #kura_query{from = my_schema},
        ResA = kura_query_compiler:to_sql(repo_a, Q),
        ResB = kura_query_compiler:to_sql(repo_b, Q),
        ?assertEqual({~"FAKE_SQL", [fake_param]}, ResA),
        ?assertNotEqual(ResA, ResB)
    after
        unset_repo()
    end.

%%----------------------------------------------------------------------
%% PG dialect still produces real SQL through the facade
%%----------------------------------------------------------------------

pg_dialect_through_facade_produces_select_test() ->
    set_repo_dialect(kura_dialect_pg),
    try
        Q = #kura_query{from = my_schema},
        {SQL, _Params} = kura_query_compiler:to_sql(?REPO, Q),
        SQLBin = iolist_to_binary(SQL),
        ?assertMatch(<<"SELECT", _/binary>>, SQLBin)
    after
        unset_repo()
    end.

pg_dialect_directly_produces_same_result_test() ->
    set_repo_dialect(kura_dialect_pg),
    try
        Q = #kura_query{from = my_schema},
        Direct = kura_dialect_pg:to_sql(Q),
        Facade = kura_query_compiler:to_sql(?REPO, Q),
        ?assertEqual(Direct, Facade)
    after
        unset_repo()
    end.

%%----------------------------------------------------------------------
%% Fake dialect impl
%%----------------------------------------------------------------------

to_sql(_Q) -> {~"FAKE_SQL", [fake_param]}.
to_sql_from(_Q, C) -> {~"FAKE_SQL", [fake_param], C + 1}.
insert(_S, _F, _D) -> {~"FAKE_INSERT", []}.
insert(_S, _F, _D, _O) -> {~"FAKE_INSERT", []}.
update(_S, _F, _C, _KeyClauses) -> {~"FAKE_UPDATE", []}.
delete(_S, _KeyClauses) -> {~"FAKE_DELETE", []}.
update_all(_Q, _M) -> {~"FAKE_UPDATE_ALL", []}.
delete_all(_Q) -> {~"FAKE_DELETE_ALL", []}.
insert_all(_S, _F, _R) -> {~"FAKE_INSERT_ALL", []}.
insert_all(_S, _F, _R, _O) -> {~"FAKE_INSERT_ALL", []}.

%%----------------------------------------------------------------------
%% Off-heap binaries count against both limits. Neither flat_size nor
%% ets:info(memory) sees the bytes of a binary over 64 bytes.
%%----------------------------------------------------------------------

entry_holding_a_large_binary_is_never_interned_test() ->
    kura_query_cache:init(),
    kura_query_cache:flush(),
    try
        Key = {?REPO, undefined, binary:copy(~"x", 64 * 1024)},
        ok = kura_query_cache:put(Key, {~"SELECT 1", [], ?FACTS}),
        ?assertEqual(miss, kura_query_cache:get(Key))
    after
        kura_query_cache:flush()
    end.

memory_cap_counts_off_heap_binaries_test() ->
    kura_query_cache:init(),
    kura_query_cache:flush(),
    application:set_env(kura, query_cache_max_memory, 5000),
    try
        Keys = [{?REPO, undefined, binary:copy(<<N>>, 16 * 1024)} || N <- lists:seq(1, 10)],
        _ = [ok = kura_query_cache:put(K, {~"SELECT 1", [], ?FACTS}) || K <- Keys],
        ?assert(kura_query_cache:entry_count() < 10)
    after
        application:unset_env(kura, query_cache_max_memory),
        kura_query_cache:flush()
    end.

flush_resets_the_off_heap_count_test() ->
    kura_query_cache:init(),
    kura_query_cache:flush(),
    application:set_env(kura, query_cache_max_memory, 6000),
    try
        Key = fun(N) -> {?REPO, undefined, binary:copy(<<N>>, 16 * 1024)} end,
        ok = kura_query_cache:put(Key(1), {~"SELECT 1", [], ?FACTS}),
        ok = kura_query_cache:put(Key(2), {~"SELECT 1", [], ?FACTS}),
        kura_query_cache:flush(),
        ok = kura_query_cache:put(Key(3), {~"SELECT 1", [], ?FACTS}),
        ok = kura_query_cache:put(Key(4), {~"SELECT 1", [], ?FACTS}),
        ?assertEqual(2, kura_query_cache:entry_count())
    after
        application:unset_env(kura, query_cache_max_memory),
        kura_query_cache:flush()
    end.

%% Concurrent misses on one shape each put it. The count must take the
%% entry once, or the cap drops the cache early.
repeated_put_of_one_key_counts_it_once_test() ->
    kura_query_cache:init(),
    kura_query_cache:flush(),
    application:set_env(kura, query_cache_max_memory, 6000),
    try
        Key = fun(N) -> {?REPO, undefined, binary:copy(<<N>>, 16 * 1024)} end,
        _ = [ok = kura_query_cache:put(Key(1), {~"SELECT 1", [], ?FACTS}) || _ <- [1, 2, 3]],
        ok = kura_query_cache:put(Key(2), {~"SELECT 1", [], ?FACTS}),
        ?assertEqual(2, kura_query_cache:entry_count())
    after
        application:unset_env(kura, query_cache_max_memory),
        kura_query_cache:flush()
    end.

%% The count is a row of the cache table, and entry_count/0 leaves it out.
count_lives_in_the_cache_table_test() ->
    kura_query_cache:init(),
    kura_query_cache:flush(),
    try
        Key = {?REPO, undefined, binary:copy(~"k", 1024)},
        ok = kura_query_cache:put(Key, {~"SELECT 1", [], ?FACTS}),
        ?assertEqual(2, ets:info(kura_query_cache, size)),
        ?assertEqual(1, kura_query_cache:entry_count()),
        ?assertEqual({ok, {~"SELECT 1", [], ?FACTS}}, kura_query_cache:get(Key)),
        ok = kura_query_cache:flush(),
        ?assertEqual(0, ets:info(kura_query_cache, size))
    after
        kura_query_cache:flush()
    end.

%% A table written by a version without the count row starts counting at
%% zero instead of failing.
table_without_a_count_row_still_caches_test() ->
    kura_query_cache:init(),
    kura_query_cache:flush(),
    try
        ets:insert(kura_query_cache, {{?REPO, undefined, old_entry}, {~"SELECT 1", [], ?FACTS}}),
        Key = {?REPO, undefined, binary:copy(~"k", 1024)},
        ok = kura_query_cache:put(Key, {~"SELECT 2", [], ?FACTS}),
        ?assertEqual(2, kura_query_cache:entry_count()),
        ?assertEqual({ok, {~"SELECT 2", [], ?FACTS}}, kura_query_cache:get(Key))
    after
        kura_query_cache:flush()
    end.

%%----------------------------------------------------------------------
%% A #kura_query{} written by hand skips the builder's distance checks,
%% so every compile entry point runs them, the cached one before the
%% shape is split. No reason carries the query vector.
%%----------------------------------------------------------------------

hand_built_distance_queries_raise_before_compiling_test_() ->
    Iodata = {distance, embedding, l2, [~"[1,2,3]"]},
    BadMetric = {distance, embedding, l1, ~"[1.0,2.0,3.0]"},
    WrongDim = {distance, embedding, l2, ~"[1.0,2.0]"},
    Threshold = {distance, embedding, l2, ~"[1.0,2.0,3.0]"},
    Vec = kura_test_vector_schema,
    Cases = [
        {
            #kura_query{from = Vec, order_bys = [{Iodata, asc}]},
            {kura, {invalid_distance, embedding}}
        },
        {
            #kura_query{from = Vec, select = {exprs, [{d, BadMetric}]}},
            {kura, {invalid_distance, embedding}}
        },
        {
            #kura_query{from = Vec, order_bys = [{{distance, "embedding", l2, ~"[1.0]"}, asc}]},
            {kura, invalid_distance}
        },
        {
            #kura_query{from = Vec, order_bys = [{id, asc} | improper({WrongDim, asc})]},
            {kura, malformed_order_by}
        },
        {
            #kura_query{from = Vec, select = {exprs, [{id, id} | improper({d, WrongDim})]}},
            {kura, malformed_select}
        },
        {
            #kura_query{from = Vec, order_bys = [{WrongDim, asc}]},
            {kura, {vector_dimension_mismatch, embedding, 3, 2}}
        },
        {
            #kura_query{from = items, order_bys = [{WrongDim, asc}]},
            {kura, {distance_requires_schema, items}}
        },
        {
            #kura_query{
                from = Vec, select = {exprs, [{r, {over, rank, #{order_by => [{WrongDim, asc}]}}}]}
            },
            {kura, {distance_not_supported_here, over}}
        },
        {
            kura_query:with_cte(#kura_query{from = Vec}, ~"c", #kura_query{
                from = Vec, order_bys = [{BadMetric, asc}]
            }),
            {kura, {invalid_distance, embedding}}
        },
        {
            kura_query:union(#kura_query{from = Vec}, #kura_query{
                from = Vec, select = {exprs, [{d, BadMetric}]}
            }),
            {kura, {invalid_distance, embedding}}
        },
        {
            #kura_query{from = Vec, wheres = [{Iodata, '<', 0.5}]},
            {kura, {invalid_distance, embedding}}
        },
        {
            #kura_query{from = Vec, wheres = [{id, 1}, {'or', [{'not', {WrongDim, '>', 0.5}}]}]},
            {kura, {vector_dimension_mismatch, embedding, 3, 2}}
        },
        {
            #kura_query{from = Vec, havings = [{BadMetric, '<=', 0.5}]},
            {kura, {invalid_distance, embedding}}
        },
        {
            #kura_query{from = items, wheres = [{WrongDim, '<', 0.5}]},
            {kura, {distance_requires_schema, items}}
        },
        {
            #kura_query{from = Vec, wheres = [{Threshold, '<', ~"0.5"}]},
            {kura, {invalid_distance_threshold, embedding}}
        },
        {
            #kura_query{from = Vec, wheres = [{{distance, "embedding", l2, ~"[1.0]"}, '<', ~"x"}]},
            {kura, invalid_distance}
        },
        {
            #kura_query{from = Vec, havings = [{'and', [{id, 1}, {Threshold, '>', nil}]}]},
            {kura, {invalid_distance_threshold, embedding}}
        },
        {
            #kura_query{from = Vec, wheres = [{content, '=', Threshold}]},
            {kura, {distance_not_supported_here, where}}
        },
        {
            #kura_query{from = Vec, havings = [{'not', {id, Threshold}}]},
            {kura, {distance_not_supported_here, having}}
        },
        {
            #kura_query{
                from = Vec,
                wheres = [
                    {id, in, {subquery, #kura_query{from = Vec, wheres = [{WrongDim, '<', 1}]}}}
                ]
            },
            {kura, {vector_dimension_mismatch, embedding, 3, 2}}
        },
        {
            #kura_query{
                from = Vec,
                wheres = [
                    {exists, {subquery, #kura_query{from = Vec, order_bys = [{Iodata, asc}]}}}
                ]
            },
            {kura, {invalid_distance, embedding}}
        }
    ],
    {setup,
        fun() ->
            set_repo_dialect(kura_dialect_pg),
            kura_query_cache:init(),
            kura_query_cache:flush()
        end,
        fun(_) ->
            kura_query_cache:flush(),
            unset_repo()
        end,
        lists:append([
            [
                ?_assertError(Reason, kura_query_compiler:to_sql(?REPO, Q)),
                ?_assertError(Reason, kura_query_compiler:to_sql_cached(?REPO, Q)),
                ?_assertError(Reason, kura_query_compiler:to_sql_from(?REPO, Q, 1)),
                ?_assertError(Reason, kura_query_compiler:update_all(?REPO, Q, #{content => ~"x"})),
                ?_assertError(Reason, kura_query_compiler:delete_all(?REPO, Q)),
                ?_assertEqual(0, kura_query_cache:entry_count())
            ]
         || {Q, Reason} <- Cases
        ])}.

%% An improper list, which the record's field types do not allow.
-spec improper(term()) -> dynamic().
improper(Term) -> Term.

%% Pins the accounting: a binary counts only over 64 bytes, as
%% `Bytes div WordSize + 1', wherever it sits in the key or the result,
%% inside maps and at any list position; every other term counts 0.
binary_count_is_exact_for_key_result_and_maps_test() ->
    kura_query_cache:init(),
    kura_query_cache:flush(),
    try
        W = erlang:system_info(wordsize),
        Big = binary:copy(~"b", 1024),
        AtLimit = binary:copy(~"s", 64),
        JustOver = binary:copy(~"o", 65),
        Sql = binary:copy(~"q", 200),
        Key = {?REPO, Big, #{m => Big}, [AtLimit, 7, JustOver]},
        ok = kura_query_cache:put(Key, {Sql, [], ?FACTS}),
        Expected = 2 * (1024 div W + 1) + (65 div W + 1) + (200 div W + 1),
        ?assertEqual(Expected, binary_count()),
        ok = kura_query_cache:put({?REPO, undefined, small}, {~"SELECT 1", [a, 1], ?FACTS}),
        ?assertEqual(Expected, binary_count())
    after
        kura_query_cache:flush()
    end.

binary_count() ->
    [{_, Words}] = ets:lookup(kura_query_cache, '$kura_binary_words'),
    Words.

%% The entry ceiling counts the result as well as the key.
large_result_is_never_interned_test() ->
    kura_query_cache:init(),
    kura_query_cache:flush(),
    try
        Key = {?REPO, undefined, small_key},
        ok = kura_query_cache:put(Key, {~"SELECT 1", lists:seq(1, 5000), ?FACTS}),
        ?assertEqual(miss, kura_query_cache:get(Key))
    after
        kura_query_cache:flush()
    end.

%%----------------------------------------------------------------------
%% Where values are converted by the dialect, not by kura_query:where/2
%%----------------------------------------------------------------------

boolean_filter() ->
    Q0 = kura_query:from(kura_test_schema),
    Q1 = kura_query:where(Q0, {active, '!=', ~"1"}),
    Q2 = kura_query:where(Q1, {status, in, [active]}),
    kura_query:where(Q2, {age, ~"42"}).

pg_dialect_converts_where_values_test() ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    kura_query_cache:flush(),
    try
        Q = boolean_filter(),
        {_, Direct} = kura_query_compiler:to_sql(?REPO, Q),
        {_, Miss} = kura_query_compiler:to_sql_cached(?REPO, Q),
        {_, Hit} = kura_query_compiler:to_sql_cached(?REPO, Q),
        ?assertEqual([true, ~"active", 42], Direct),
        ?assertEqual(Direct, Miss),
        ?assertEqual(Direct, Hit)
    after
        kura_query_cache:flush(),
        unset_repo()
    end.

sqlite_dialect_leaves_where_values_unconverted_test() ->
    set_repo_dialect(kura_test_sqlite_dialect),
    kura_query_cache:init(),
    kura_query_cache:flush(),
    try
        Q = boolean_filter(),
        {SQL, Direct} = kura_query_compiler:to_sql(?REPO, Q),
        {_, Cached} = kura_query_compiler:to_sql_cached(?REPO, Q),
        ?assertEqual([~"1", active, ~"42"], Direct),
        ?assertEqual(Direct, Cached),
        ?assertEqual(nomatch, binary:match(iolist_to_binary(SQL), ~"$"))
    after
        kura_query_cache:flush(),
        unset_repo()
    end.

%% The stand-in must do what the dialect it stands for does: a `$` that is
%% not a placeholder is text.
sqlite_stand_in_rewrites_only_placeholders_test_() ->
    Q0 = kura_query:where(kura_query:from(user), {name, ~"a"}),
    Fragment = fun(SQL) ->
        {Text, _} = kura_test_sqlite_dialect:to_sql(kura_query:where(Q0, {fragment, SQL, []})),
        Text
    end,
    Where = ~"SELECT * FROM \"user\" WHERE \"name\" = ?1 AND ",
    [
        ?_assertEqual(
            <<Where/binary, "(price = '$5'\n)">>, Fragment(~"price = '$5'")
        ),
        ?_assertEqual(
            <<Where/binary, "(\"cost$1\" > 0\n)">>, Fragment(~"\"cost$1\" > 0")
        ),
        ?_assertEqual(
            <<Where/binary, "(total$1 > 0\n)">>, Fragment(~"total$1 > 0")
        ),
        ?_assertEqual(
            <<Where/binary, "(note = 'it''s $2' -- $3\n AND a /* $4 */ = 1\n)">>,
            Fragment(~"note = 'it''s $2' -- $3\n AND a /* $4 */ = 1")
        ),
        ?_assertEqual(
            <<Where/binary, "(tag = $ || 'x'\n)">>, Fragment(~"tag = $ || 'x'")
        ),
        ?_assertEqual(
            {~"SELECT * FROM \"user\" WHERE \"a\" = ?1 AND \"b\" IN (?2, ?3) LIMIT ?4", [
                1, 2, 3, 10
            ]},
            kura_test_sqlite_dialect:to_sql(
                kura_query:limit(
                    kura_query:where(
                        kura_query:where(kura_query:from(user), {a, 1}), {b, in, [2, 3]}
                    ),
                    10
                )
            )
        ),
        ?_assertEqual(~"?12", iolist_to_binary(kura_test_sqlite_dialect:placeholder(12)))
    ].

cached_compile_refuses_an_encrypted_field_after_converting_test() ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    kura_query_cache:flush(),
    try
        Q = #kura_query{from = kura_test_enc_scalar_schema, wheres = [{owner_id, ~"1"}]},
        ?assertError(
            {kura, {encrypted_field_in_where, owner_id}},
            kura_query_compiler:to_sql_cached(?REPO, Q)
        ),
        ?assertEqual(0, kura_query_cache:entry_count())
    after
        kura_query_cache:flush(),
        unset_repo()
    end.

pg_dialect_converts_the_attribute_tenant_value_test() ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    kura_query_cache:flush(),
    try
        Q = kura_query:from(kura_test_schema),
        {_, Params} = kura_tenant:with_tenant({attribute, {age, ~"7"}}, fun() ->
            kura_query_compiler:to_sql_cached(?REPO, Q)
        end),
        ?assertEqual([7], Params)
    after
        kura_query_cache:flush(),
        unset_repo()
    end.

%%----------------------------------------------------------------------
%% Bulk writes refuse the clauses they would otherwise drop
%%----------------------------------------------------------------------

bulk_write_refuses_clauses_that_change_the_rows_test_() ->
    Base = kura_query:where(kura_query:from(kura_test_schema), {age, '>', 1}),
    Sub = kura_query:from(kura_test_schema),
    Cases = [
        {joins, kura_query:join(Base, inner, kura_test_post_schema, {id, author_id})},
        {order_bys, kura_query:order_by(Base, [{id, asc}])},
        {group_bys, kura_query:group_by(Base, [age])},
        {havings, Base#kura_query{havings = [{age, '>', 1}]}},
        {limit, kura_query:limit(Base, 1)},
        {offset, kura_query:offset(Base, 1)},
        {distinct, kura_query:distinct(Base)},
        {distinct, kura_query:distinct(Base, [age])},
        {ctes, kura_query:with_cte(Base, ~"c", Sub)},
        {combinations, kura_query:union(Base, Sub)},
        {order_bys, kura_query:limit(kura_query:order_by(Base, [{id, asc}]), 1)},
        {limit, kura_query:union(kura_query:limit(Base, 1), Sub)}
    ],
    [
        {atom_to_list(Clause) ++ " " ++ atom_to_list(Dialect), fun() ->
            set_repo_dialect(Dialect),
            try
                ?assertError(
                    {kura, {unsupported_in_bulk_write, Clause}},
                    kura_query_compiler:delete_all(?REPO, Q)
                ),
                ?assertError(
                    {kura, {unsupported_in_bulk_write, Clause}},
                    kura_query_compiler:update_all(?REPO, Q, #{age => 2})
                )
            after
                unset_repo()
            end
        end}
     || {Clause, Q} <- Cases, Dialect <- [kura_dialect_pg, kura_test_sqlite_dialect]
    ].

bulk_write_on_a_where_filter_compiles_test() ->
    set_repo_dialect(kura_dialect_pg),
    try
        Q0 = kura_query:where(kura_query:from(kura_test_schema), {age, '>', ~"1"}),
        Q = kura_query:lock(kura_query:select(Q0, [id]), ~"FOR UPDATE"),
        ?assertEqual(
            {~"DELETE FROM \"users\" WHERE \"age\" > $1", [1]},
            kura_query_compiler:delete_all(?REPO, Q)
        ),
        ?assertEqual(
            {~"UPDATE \"users\" SET \"age\" = $1 WHERE \"age\" > $2", [2, 1]},
            kura_query_compiler:update_all(?REPO, Q, #{age => 2})
        )
    after
        unset_repo()
    end.

microsecond_columns_test_() ->
    Usec = kura_query:from(kura_test_usec_schema),
    Renamed = kura_query:from(kura_test_usec_renamed_schema),
    Joined = kura_query:join(Renamed, inner, kura_test_usec_schema, {id, id}),
    Other = kura_query:join(
        kura_query:from(kura_test_vector_schema), inner, kura_test_usec_renamed_schema, {id, id}
    ),
    Columns = fun kura_query_compiler:microsecond_columns/1,
    [
        ?_assertEqual(
            [~"deleted_at", ~"inserted_at", ~"moments", ~"occurred_at"], lists:sort(Columns(Usec))
        ),
        ?_assertEqual([~"occurred"], Columns(Renamed)),
        ?_assertEqual([~"occurred"], Columns(Renamed#kura_query{select = [occurred_at]})),
        ?_assertEqual([], Columns(Usec#kura_query{select = [seen_at, id]})),
        ?_assertEqual(
            [~"max"], Columns(Usec#kura_query{select = [{max, occurred_at}, {count, '*'}]})
        ),
        ?_assertEqual([], Columns(Usec#kura_query{select = [{max, seen_at}]})),
        ?_assertEqual(
            [~"at"], Columns(kura_query:select_expr(Usec, [{at, occurred_at}, {seen, seen_at}]))
        ),
        ?_assertEqual([~"ms"], Columns(kura_query:select_expr(Joined, [{ms, moments}]))),
        ?_assertEqual([~"occurred"], Columns(Joined)),
        ?_assertEqual([], Columns(kura_query:from(~"usec_events"))),
        ?_assertEqual(
            [~"occurred_at"],
            Columns(kura_query:select_expr(Usec, [{occurred_at, {fragment, ~"now()", []}}]))
        ),
        ?_assertEqual([], Columns(kura_query:select_expr(Usec, [{seen_at, occurred_at}]))),
        ?_assertEqual(
            [~"occurred_at"], Columns(kura_query:select_expr(Usec, [{occurred_at, seen_at}]))
        ),
        ?_assertEqual([], Columns(kura_query:select_expr(Usec, [{n, {fragment, ~"1", []}}]))),
        ?_assertEqual(
            [~"w"], Columns(kura_query:select_expr(Usec, [{w, {over, {min, occurred_at}, #{}}}]))
        ),
        ?_assertEqual(
            [~"w"], Columns(kura_query:select_expr(Usec, [{w, {over, {max, occurred_at}, #{}}}]))
        ),
        ?_assertEqual(
            [], Columns(kura_query:select_expr(Usec, [{w, {over, {max, seen_at}, #{}}}]))
        ),
        ?_assertEqual([~"min"], Columns(Usec#kura_query{select = [{min, occurred_at}]})),
        ?_assertEqual([], Columns(Usec#kura_query{select = [{count, occurred_at}]})),
        ?_assertEqual([~"moments"], Columns(Joined#kura_query{select = [moments]})),
        ?_assertEqual([~"occurred_at"], Columns(Other#kura_query{select = [id, occurred_at]})),
        ?_assertEqual([~"at"], Columns(kura_query:select_expr(Other, [{at, occurred_at}]))),
        ?_assertEqual(
            [~"occurred"],
            Columns(kura_query:select_expr(Renamed, [{occurred, {fragment, ~"now()", []}}]))
        ),
        ?_assertEqual([], Columns(kura_query:select_expr(Renamed, [{seen, occurred_at}]))),
        ?_assertEqual([], Columns(kura_query:select_expr(Renamed, [{seen_at, occurred_at}])))
    ].

to_sql_cached_hit_with_microsecond_columns_test() ->
    set_repo_dialect(kura_dialect_pg),
    kura_query_cache:init(),
    try
        Q = #kura_query{from = cache_usec_hit_schema},
        Facts = maps:put(microsecond_columns, [~"at", ~"moments"], ?FACTS),
        Key = {?REPO, kura_tenant:get_tenant(), Q},
        kura_query_cache:put(Key, {~"PRE_BAKED_SQL", [pre_baked_param], Facts}),
        ?assertEqual(
            {~"PRE_BAKED_SQL", [pre_baked_param], Facts}, kura_query_compiler:statement(?REPO, Q)
        )
    after
        kura_query_cache:flush(),
        unset_repo()
    end.
