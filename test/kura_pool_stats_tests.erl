-module(kura_pool_stats_tests).
-include_lib("eunit/include/eunit.hrl").

-behaviour(kura_repo).

-export([otp_app/0, init/1]).

ets_pool_test() ->
    {ok, _} = kura_pool_ets:start_pool(stats_pool, #{pool_size => 3}),
    try
        ?assertEqual(
            {ok, #{size => 3, idle => 3, in_use => 0, waiting => 0}},
            kura_pool:stats(kura_pool_ets, stats_pool)
        ),
        {ok, _, Token} = kura_pool_ets:checkout(stats_pool, #{}),
        ?assertEqual(
            {ok, #{size => 3, idle => 2, in_use => 1, waiting => 0}},
            kura_pool:stats(kura_pool_ets, stats_pool)
        ),
        ok = kura_pool_ets:checkin(stats_pool, Token),
        ?assertMatch({ok, #{idle := 3, in_use := 0}}, kura_pool:stats(kura_pool_ets, stats_pool))
    after
        kura_pool_ets:stop_pool(stats_pool)
    end.

no_pool_test() ->
    ?assertEqual({error, no_pool}, kura_pool:stats(kura_pool_ets, absent_stats_pool)).

not_supported_test() ->
    ?assertEqual({error, not_supported}, kura_pool:stats(?MODULE, any_pool)).

unloaded_module_test() ->
    ?assertEqual({error, not_supported}, kura_pool:stats(kura_no_such_pool_module, any_pool)).

repo_test() ->
    persistent_term:put({?MODULE, config}, #{pool => repo_stats_pool, pool_module => kura_pool_ets}),
    {ok, _} = kura_pool_ets:start_pool(repo_stats_pool, #{pool_size => 2}),
    try
        ?assertEqual(
            {ok, #{size => 2, idle => 2, in_use => 0, waiting => 0}},
            kura_repo:pool_stats(?MODULE)
        )
    after
        kura_pool_ets:stop_pool(repo_stats_pool),
        persistent_term:erase({?MODULE, config})
    end.

repo_not_supported_test() ->
    persistent_term:put({?MODULE, config}, #{pool => repo_stats_pool, pool_module => ?MODULE}),
    try
        ?assertEqual({error, not_supported}, kura_repo:pool_stats(?MODULE))
    after
        persistent_term:erase({?MODULE, config})
    end.

otp_app() -> kura.

init(_Config) ->
    persistent_term:get({?MODULE, config}, #{}).

repo_without_pool_module_test() ->
    persistent_term:put({?MODULE, config}, #{pool => repo_stats_pool}),
    try
        ?assertEqual(
            {error, {no_pool_module_configured, ?MODULE}}, kura_repo:pool_stats(?MODULE)
        )
    after
        persistent_term:erase({?MODULE, config})
    end.
