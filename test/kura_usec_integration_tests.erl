-module(kura_usec_integration_tests).
-moduledoc """
A utc_datetime_usec field keeps its microseconds on every path that reads rows
through a schema, and the fields beside it that keep seconds read as before.
""".

-include_lib("eunit/include/eunit.hrl").
-include("kura.hrl").

-define(SCHEMA, kura_test_usec_schema).
-define(TEXT, ~"2026-12-19T09:00:00.123456+01:00").
-define(MICROS, 1797667200123456).
-define(SEEN, {{2026, 12, 19}, {8, 0, 0}}).
-define(RENAMED, kura_test_usec_renamed_schema).

usec_test_() ->
    {setup, fun setup/0, fun teardown/1, fun(_) ->
        [
            {"insert returns microseconds and seconds", fun t_insert/0},
            {"stamps inserted_at and updated_at from one clock read", fun t_stamps/0},
            {"get reads the stored microseconds", fun t_get/0},
            {"the database holds the microseconds", fun t_stored/0},
            {"where binds ISO text with a fraction exactly", fun t_where/0},
            {"update returning keeps microseconds", fun t_update/0},
            {"insert_all returning keeps microseconds", fun t_insert_all/0},
            {"max of each kind of field", fun t_aggregate/0},
            {"stream reads microseconds", fun t_stream/0},
            {"delete returning keeps microseconds", fun t_delete/0},
            {"raw SQL still decodes timestamps as tuples", fun t_raw/0},
            {"count of a seconds field is a count", fun t_count/0},
            {"max of naive and time fields", fun t_aggregate_seconds/0},
            {"soft_delete stamps microseconds", fun t_soft_delete/0},
            {"the sandbox reads microseconds", fun t_sandbox/0},
            {"a cursor tells rows of one second apart", fun t_cursor/0},
            {"delete_all on a microsecond value", fun t_delete_all/0},
            {"only the named columns of a select are microseconds", fun t_select_expr/0},
            {"an alias, a min and a joined field keep microseconds", fun t_alias/0},
            {"a renamed microsecond column", fun t_renamed/0},
            {"a microsecond field read as seconds raises", fun t_seconds_raise/0},
            {"a fragment aliased to a microsecond field", fun t_fragment_alias/0},
            {"each named column is one the statement returns", fun t_named_columns/0},
            {"an alias that is a renamed column loads as its field", fun t_column_alias/0}
        ]
    end}.

setup() ->
    application:ensure_all_started(minato),
    application:ensure_all_started(kura),
    kura_test_repo:start(),
    {ok, _} = kura_test_repo:query("DROP TABLE IF EXISTS usec_events", []),
    {ok, _} = kura_test_repo:query("DROP TABLE IF EXISTS usec_renamed", []),
    {ok, _} = kura_test_repo:query(
        "CREATE TABLE usec_renamed (id BIGINT PRIMARY KEY, occurred TIMESTAMPTZ, seen TIMESTAMPTZ)",
        []
    ),
    {ok, _} = kura_test_repo:query(
        "CREATE TABLE usec_events ("
        "  id BIGSERIAL PRIMARY KEY,"
        "  occurred_at TIMESTAMPTZ,"
        "  seen_at TIMESTAMPTZ,"
        "  local_at TIMESTAMP,"
        "  day_time TIME,"
        "  moments TIMESTAMPTZ[],"
        "  inserted_at TIMESTAMPTZ,"
        "  updated_at TIMESTAMPTZ,"
        "  deleted_at TIMESTAMPTZ"
        ")",
        []
    ),
    ok.

teardown(_) ->
    {ok, _} = kura_test_repo:query("DROP TABLE IF EXISTS usec_events", []),
    {ok, _} = kura_test_repo:query("DROP TABLE IF EXISTS usec_renamed", []),
    ok.

params() ->
    #{
        occurred_at => ?TEXT,
        seen_at => ~"2026-12-19T08:00:00.9Z",
        local_at => ~"2026-12-19T08:00:00",
        day_time => ~"10:11:12.5",
        moments => [?MICROS, ?MICROS + 1]
    }.

insert() ->
    insert(params()).

insert(Params) ->
    CS = kura_changeset:cast(?SCHEMA, #{}, Params, maps:keys(Params)),
    kura_test_repo:insert(CS).

t_insert() ->
    {ok, Row} = insert(),
    ?assertEqual(?MICROS, maps:get(occurred_at, Row)),
    ?assertEqual(?SEEN, maps:get(seen_at, Row)),
    ?assertEqual({{2026, 12, 19}, {8, 0, 0}}, maps:get(local_at, Row)),
    ?assertEqual({10, 11, 12}, maps:get(day_time, Row)),
    ?assertEqual([?MICROS, ?MICROS + 1], maps:get(moments, Row)).

t_stamps() ->
    Before = os:system_time(microsecond),
    {ok, Row} = insert(),
    Inserted = maps:get(inserted_at, Row),
    ?assert(is_integer(Inserted)),
    ?assert(Inserted >= Before),
    ?assertEqual(
        calendar:system_time_to_universal_time(Inserted, microsecond),
        maps:get(updated_at, Row)
    ).

t_get() ->
    {ok, #{id := Id}} = insert(),
    {ok, Row} = kura_test_repo:get(?SCHEMA, Id),
    ?assertEqual(?MICROS, maps:get(occurred_at, Row)),
    ?assertEqual(?SEEN, maps:get(seen_at, Row)),
    ?assertEqual({10, 11, 12}, maps:get(day_time, Row)),
    ?assertEqual([?MICROS, ?MICROS + 1], maps:get(moments, Row)).

t_stored() ->
    {ok, #{id := Id}} = insert(),
    {ok, [Row]} = kura_test_repo:query(
        "SELECT to_char(occurred_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US') AS t "
        "FROM usec_events WHERE id = $1",
        [Id]
    ),
    ?assertEqual(~"2026-12-19T08:00:00.123456", maps:get(t, Row)).

t_where() ->
    {ok, #{id := Id}} = insert(#{occurred_at => ~"2026-12-19T07:00:00.000001Z"}),
    Q = kura_query:where(
        kura_query:from(?SCHEMA), {occurred_at, '=', ~"2026-12-19T08:00:00.000001+01:00"}
    ),
    {ok, Rows} = kura_test_repo:all(Q),
    ?assertEqual([Id], [maps:get(id, R) || R <- Rows]).

t_update() ->
    {ok, Row} = insert(),
    CS = kura_changeset:cast(?SCHEMA, Row, #{occurred_at => ?MICROS + 7}, [occurred_at]),
    {ok, Updated} = kura_test_repo:update(CS),
    ?assertEqual(?MICROS + 7, maps:get(occurred_at, Updated)),
    ?assertEqual(?SEEN, maps:get(seen_at, Updated)),
    ?assertMatch({{_, _, _}, {_, _, _}}, maps:get(updated_at, Updated)).

t_insert_all() ->
    {ok, 1, [Row]} = kura_test_repo:insert_all(
        ?SCHEMA, [#{occurred_at => ?MICROS + 3, seen_at => ?SEEN}], #{returning => true}
    ),
    ?assertEqual(?MICROS + 3, maps:get(occurred_at, Row)),
    ?assertEqual(?SEEN, maps:get(seen_at, Row)).

t_aggregate() ->
    {ok, _} = insert(#{occurred_at => ?MICROS + 1000000000, seen_at => ?SEEN}),
    From = kura_query:from(?SCHEMA),
    ?assertEqual(
        {ok, ?MICROS + 1000000000},
        kura_repo_worker:aggregate(kura_test_repo, From, {max, occurred_at})
    ),
    ?assertEqual({ok, ?SEEN}, kura_repo_worker:aggregate(kura_test_repo, From, {max, seen_at})).

t_stream() ->
    {ok, #{id := Id}} = insert(),
    Self = self(),
    Q = kura_query:where(kura_query:from(?SCHEMA), {id, '=', Id}),
    ok = kura_stream:stream(kura_test_repo, Q, fun(Batch) ->
        Self ! {batch, Batch},
        ok
    end),
    receive
        {batch, [Row]} ->
            ?assertEqual(?MICROS, maps:get(occurred_at, Row)),
            ?assertEqual(?SEEN, maps:get(seen_at, Row))
    after 1000 -> ?assert(false)
    end.

t_delete() ->
    {ok, Row} = insert(),
    CS = kura_changeset:cast(?SCHEMA, Row, #{}, []),
    {ok, Deleted} = kura_test_repo:delete(CS),
    ?assertEqual(?MICROS, maps:get(occurred_at, Deleted)),
    ?assertEqual(?SEEN, maps:get(seen_at, Deleted)).

t_count() ->
    {ok, _} = insert(),
    {ok, N} = kura_repo_worker:aggregate(
        kura_test_repo, kura_query:from(?SCHEMA), {count, seen_at}
    ),
    ?assert(is_integer(N) andalso N > 0).

t_aggregate_seconds() ->
    {ok, _} = insert(),
    From = kura_query:from(?SCHEMA),
    ?assertEqual(
        {ok, {{2026, 12, 19}, {8, 0, 0}}},
        kura_repo_worker:aggregate(kura_test_repo, From, {max, local_at})
    ),
    ?assertEqual(
        {ok, {10, 11, 12}}, kura_repo_worker:aggregate(kura_test_repo, From, {max, day_time})
    ).

t_soft_delete() ->
    {ok, Row} = insert(),
    Before = os:system_time(microsecond),
    {ok, Deleted} = kura_repo_worker:soft_delete(
        kura_test_repo, kura_changeset:cast(?SCHEMA, Row, #{}, [])
    ),
    At = maps:get(deleted_at, Deleted),
    ?assert(is_integer(At)),
    ?assert(At >= Before).

t_sandbox() ->
    kura_sandbox:start(),
    kura_sandbox:checkout(kura_test_repo),
    try
        {ok, #{id := Id}} = insert(),
        {ok, Row} = kura_test_repo:get(?SCHEMA, Id),
        ?assertEqual(?MICROS, maps:get(occurred_at, Row)),
        ?assertEqual(?SEEN, maps:get(seen_at, Row))
    after
        kura_sandbox:checkin(kura_test_repo)
    end.

t_cursor() ->
    Base = ?MICROS + 5000000000,
    [{ok, _} = insert(#{occurred_at => Base + N}) || N <- [1, 2, 3]],
    Q = kura_query:where(kura_query:from(?SCHEMA), {occurred_at, '>=', Base}),
    Opts = #{cursor_field => occurred_at, limit => 1},
    {ok, #{entries := [First]} = Page} = kura_paginator:cursor_paginate(kura_test_repo, Q, Opts),
    ?assertEqual(Base + 1, maps:get(occurred_at, First)),
    {ok, #{entries := [Second]}} = kura_paginator:cursor_paginate(
        kura_test_repo, Q, Opts#{'after' => maps:get(end_cursor, Page)}
    ),
    ?assertEqual(Base + 2, maps:get(occurred_at, Second)).

t_delete_all() ->
    Base = ?MICROS + 9000000000,
    {ok, _} = insert(#{occurred_at => Base}),
    {ok, _} = insert(#{occurred_at => Base + 1}),
    Q = kura_query:where(kura_query:from(?SCHEMA), {occurred_at, '=', Base + 1}),
    ?assertEqual({ok, 1}, kura_test_repo:delete_all(Q)).

t_select_expr() ->
    {ok, #{id := Id}} = insert(),
    Q = kura_query:select_expr(
        kura_query:where(kura_query:from(?SCHEMA), {id, '=', Id}),
        [{occurred_at, occurred_at}, {seen, seen_at}]
    ),
    {ok, [Row]} = kura_test_repo:all(Q),
    ?assertEqual(?MICROS, maps:get(occurred_at, Row)),
    ?assertEqual(?SEEN, maps:get(seen, Row)).

t_alias() ->
    {ok, #{id := Id}} = insert(),
    Q = kura_query:where(kura_query:from(?SCHEMA), {id, '=', Id}),
    {ok, [Row]} = kura_test_repo:all(kura_query:select_expr(Q, [{at, occurred_at}])),
    ?assertEqual(?MICROS, maps:get(at, Row)),
    {ok, [Min]} = kura_test_repo:all(Q#kura_query{select = [{min, occurred_at}, {max, seen_at}]}),
    ?assertEqual(?MICROS, maps:get(min, Min)),
    ?assertEqual(?SEEN, maps:get(max, Min)),
    {ok, _} = kura_test_repo:insert(
        kura_changeset:cast(?RENAMED, #{}, #{id => Id, occurred_at => ?MICROS}, [id, occurred_at])
    ),
    Joined = kura_query:select_expr(
        kura_query:where(
            kura_query:join(kura_query:from(?RENAMED), inner, ?SCHEMA, {id, id}),
            {id, '=', Id}
        ),
        [{ms, moments}, {local, local_at}]
    ),
    {ok, [J]} = kura_test_repo:all(Joined),
    ?assertEqual([?MICROS, ?MICROS + 1], maps:get(ms, J)),
    ?assertMatch({{_, _, _}, {_, _, _}}, maps:get(local, J)).

t_renamed() ->
    Id = 900002,
    CS = kura_changeset:cast(?RENAMED, #{}, #{id => Id, occurred_at => ?TEXT}, [id, occurred_at]),
    {ok, Inserted} = kura_test_repo:insert(CS),
    ?assertEqual(?MICROS, maps:get(occurred_at, Inserted)),
    {ok, Got} = kura_test_repo:get(?RENAMED, Id),
    ?assertEqual(?MICROS, maps:get(occurred_at, Got)),
    Q = kura_query:where(kura_query:from(?RENAMED), {id, '=', Id}),
    {ok, [Selected]} = kura_test_repo:all(Q#kura_query{select = [occurred_at]}),
    ?assertEqual(?MICROS, maps:get(occurred_at, Selected)),
    ?assertEqual({ok, ?MICROS}, kura_repo_worker:aggregate(kura_test_repo, Q, {max, occurred_at})).

t_seconds_raise() ->
    {ok, #{id := Id}} = insert(),
    {ok, [Raw]} = kura_test_repo:query("SELECT * FROM usec_events WHERE id = $1", [Id]),
    ?assertError(
        {kura, {microseconds_not_decoded, _}}, kura_db:load_row(?SCHEMA, Raw)
    ).

t_fragment_alias() ->
    {ok, #{id := Id}} = insert(),
    Q = kura_query:where(kura_query:from(?SCHEMA), {id, '=', Id}),
    {ok, [Row]} = kura_test_repo:all(
        kura_query:select_expr(Q, [{occurred_at, {fragment, ~"occurred_at", []}}, {s, seen_at}])
    ),
    ?assertEqual(?MICROS, maps:get(occurred_at, Row)),
    ?assertEqual(?SEEN, maps:get(s, Row)).

t_column_alias() ->
    Id = 900003,
    {ok, _} = kura_test_repo:insert(
        kura_changeset:cast(
            ?RENAMED,
            #{},
            #{id => Id, occurred_at => ?MICROS, seen_at => ?SEEN},
            [id, occurred_at, seen_at]
        )
    ),
    Q = kura_query:where(kura_query:from(?RENAMED), {id, '=', Id}),
    {ok, [Row]} = kura_test_repo:all(
        kura_query:select_expr(Q, [
            {occurred, {fragment, ~"occurred", []}}, {seen, {fragment, ~"occurred", []}}
        ])
    ),
    ?assertEqual(?MICROS, maps:get(occurred_at, Row)),
    ?assertMatch({{2026, 12, 19}, {8, 0, _}}, maps:get(seen_at, Row)).

%% The compiler names result columns as the dialect writes them; a name that
%% matched no column would leave that value in seconds.
t_named_columns() ->
    {ok, #{id := Id}} = insert(),
    {ok, _} = kura_test_repo:insert(
        kura_changeset:cast(?RENAMED, #{}, #{id => Id, occurred_at => ?MICROS}, [id, occurred_at])
    ),
    Usec = kura_query:where(kura_query:from(?SCHEMA), {id, '=', Id}),
    Renamed = kura_query:where(kura_query:from(?RENAMED), {id, '=', Id}),
    Joined = kura_query:join(Renamed, inner, ?SCHEMA, {id, id}),
    Queries = [
        Usec,
        Renamed,
        Joined,
        Renamed#kura_query{select = [occurred_at]},
        Joined#kura_query{select = [id, moments, inserted_at]},
        Usec#kura_query{select = [{min, occurred_at}]},
        kura_query:select_expr(Joined, [{at, occurred_at}, {ms, moments}]),
        kura_query:select_expr(Usec, [{w, kura_query:over({max, occurred_at}, #{})}])
    ],
    [
        begin
            {SQL, Params} = kura_query_compiler:to_sql(kura_test_repo, Q),
            {ok, [Row]} = kura_test_repo:query(iolist_to_binary(SQL), Params),
            Keys = [key(K) || K <- maps:keys(Row)],
            ?assertEqual([], kura_query_compiler:microsecond_columns(Q) -- Keys)
        end
     || Q <- Queries
    ].

key(K) when is_atom(K) -> atom_to_binary(K);
key(K) -> K.

t_raw() ->
    {ok, #{id := Id}} = insert(),
    {ok, [Row]} = kura_test_repo:query(
        "SELECT occurred_at FROM usec_events WHERE id = $1", [Id]
    ),
    ?assertEqual({{2026, 12, 19}, {8, 0, 0}}, maps:get(occurred_at, Row)).
