-module(kura_repo_tests).
-include_lib("eunit/include/eunit.hrl").

-export([start_pool/2, stop_pool/1, stats/1]).

-define(STATS, #{size => 6, idle => 1, in_use => 5, waiting => 2}).

pool_stats_test_() ->
    {foreach, fun setup/0, fun cleanup/1, [
        fun answers_the_pool_stats/1,
        fun asks_the_repo_pool/1,
        fun not_supported/1,
        fun no_pool_module/1,
        fun pool_owned_by/1,
        fun pool_not_started/1
    ]}.

setup() ->
    kura_db:forget_pools(),
    Level = maps:get(level, logger:get_primary_config()),
    ok = logger:set_primary_config(level, none),
    Level.

cleanup(Level) ->
    erase({?MODULE, answer}),
    application:unset_env(kura, repos),
    kura_db:forget_pools(),
    ok = logger:set_primary_config(level, Level).

answers_the_pool_stats(_) ->
    ?_test(begin
        repos(#{kura_repo_tests_repo => #{pool => stats_pool, pool_module => ?MODULE}}),
        ?assertEqual({ok, ?STATS}, kura_repo:pool_stats(kura_repo_tests_repo))
    end).

asks_the_repo_pool(_) ->
    ?_test(begin
        repos(#{kura_repo_tests_repo => #{pool => other_pool, pool_module => ?MODULE}}),
        ?assertEqual({error, {no_pool, other_pool}}, kura_repo:pool_stats(kura_repo_tests_repo))
    end).

not_supported(_) ->
    ?_test(begin
        repos(#{kura_repo_tests_repo => #{pool => stats_pool, pool_module => kura_pool}}),
        ?assertEqual({error, not_supported}, kura_repo:pool_stats(kura_repo_tests_repo))
    end).

no_pool_module(_) ->
    ?_test(begin
        repos(#{kura_repo_tests_repo => #{pool => stats_pool}}),
        ?assertEqual(
            {error, {no_pool_module_configured, kura_repo_tests_repo}},
            kura_repo:pool_stats(kura_repo_tests_repo)
        )
    end).

pool_owned_by(_) ->
    ?_test(begin
        Shared = #{pool => stats_pool, pool_module => ?MODULE},
        repos(#{kura_repo_tests_owner => Shared, kura_repo_tests_other => Shared}),
        put({?MODULE, answer}, {ok, self()}),
        ok = kura_db:start_pool(kura_repo_tests_owner),
        put({?MODULE, answer}, {error, {already_started, self()}}),
        {error, _} = kura_db:start_pool(kura_repo_tests_other),
        ?assertEqual(
            {error, {pool_owned_by, kura_repo_tests_owner}},
            kura_repo:pool_stats(kura_repo_tests_other)
        )
    end).

pool_not_started(_) ->
    ?_test(begin
        repos(#{kura_repo_tests_repo => #{pool => stats_pool, pool_module => ?MODULE}}),
        put({?MODULE, answer}, {ok, self()}),
        ok = kura_db:start_pool(kura_repo_tests_repo),
        repos(#{kura_repo_tests_repo => #{pool => new_pool, pool_module => ?MODULE}}),
        put({?MODULE, answer}, {error, econnrefused}),
        {error, econnrefused} = kura_db:start_pool(kura_repo_tests_repo),
        ?assertEqual(
            {error, {pool_not_started, new_pool}},
            kura_repo:pool_stats(kura_repo_tests_repo)
        )
    end).

repos(Repos) ->
    application:set_env(kura, repos, Repos).

start_pool(_Pool, _Config) ->
    get({?MODULE, answer}).

stop_pool(_Pool) ->
    ok.

stats(stats_pool) ->
    {ok, ?STATS};
stats(Pool) ->
    {error, {no_pool, Pool}}.
