-module(kura_usec_driver_tests).
-moduledoc "A utc_datetime_usec value a driver returned in seconds is refused, not loaded.".

-include_lib("eunit/include/eunit.hrl").

-define(REPO, kura_usec_driver_test_repo).
-define(SCHEMA, kura_test_usec_schema).
-define(AT, {{2026, 12, 19}, {8, 0, 0}}).

usec_driver_test_() ->
    {foreach, fun() -> kura_test_recording_driver:configure(?REPO) end,
        fun(_) -> kura_test_recording_driver:unconfigure() end, [
            {"min or max in seconds raises", fun t_aggregate/0},
            {"min or max over a seconds field loads as it is", fun t_seconds_aggregate/0},
            {"an array in seconds raises", fun t_array/0},
            {"an array in microseconds loads", fun t_micros_array/0},
            {"a single value in seconds raises", fun t_single/0},
            {"named columns need the capability", fun t_undeclared/0}
        ]}.

t_single() ->
    replied([#{id => 1, occurred_at => ?AT}]),
    ?assertError(
        {kura, {microseconds_not_decoded, occurred_at}},
        kura_repo_worker:all(?REPO, kura_query:from(?SCHEMA))
    ).

t_undeclared() ->
    kura_test_recording_driver:configure(?REPO, #{pool_module => kura_test_limited_pool}),
    replied([]),
    ?assertError(
        {kura, {unsupported_capability, microsecond_timestamps, kura_test_limited_pool}},
        kura_db:query(?REPO, ~"SELECT at FROM t", [], [], from_sql, {columns, [~"at"]})
    ).

t_aggregate() ->
    replied([#{max => ?AT}]),
    ?assertError(
        {kura, {microseconds_not_decoded, occurred_at}},
        kura_repo_worker:aggregate(?REPO, kura_query:from(?SCHEMA), {max, occurred_at})
    ).

t_seconds_aggregate() ->
    replied([#{max => ?AT}]),
    ?assertEqual(
        {ok, ?AT}, kura_repo_worker:aggregate(?REPO, kura_query:from(?SCHEMA), {max, seen_at})
    ).

t_array() ->
    replied([#{id => 1, moments => [1797667200000000, ?AT]}]),
    ?assertError(
        {kura, {microseconds_not_decoded, moments}},
        kura_repo_worker:all(?REPO, kura_query:from(?SCHEMA))
    ).

t_micros_array() ->
    replied([#{id => 1, moments => [1797667200000000]}]),
    ?assertMatch(
        {ok, [#{moments := [1797667200000000]}]},
        kura_repo_worker:all(?REPO, kura_query:from(?SCHEMA))
    ).

replied(Rows) ->
    kura_test_recording_driver:reply_with([
        #{command => select, rows => Rows, num_rows => length(Rows)}
    ]).
