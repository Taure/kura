-module(kura_pool_tests).
-include_lib("eunit/include/eunit.hrl").

%% A trivial fake pool that lets us test kura_pool:with_conn/3,4 without PG.
%% The last test checks the minato pool's own contract and needs Postgres.

-export([checkout/2, checkin/2, stats/1]).

with_conn_returns_fun_result_test() ->
    register(fake, self()),
    try
        Result = kura_pool:with_conn(?MODULE, fake, fun(Conn) -> {got, Conn} end),
        ?assertEqual({got, fake_conn}, Result),
        assert_checkin(fake, fake_token)
    after
        unregister(fake)
    end.

with_conn_calls_checkin_on_throw_test() ->
    register(fake, self()),
    try
        ?assertException(
            throw,
            boom,
            kura_pool:with_conn(?MODULE, fake, fun(_) -> throw(boom) end)
        ),
        assert_checkin(fake, fake_token)
    after
        unregister(fake)
    end.

with_conn_propagates_checkout_error_test() ->
    register(fake_err, self()),
    try
        ?assertEqual(
            {error, no_conns},
            kura_pool:with_conn(?MODULE, fake_err, fun(_) -> ok end)
        )
    after
        unregister(fake_err)
    end.

stats_answers_what_the_pool_module_reports_test() ->
    ?assertEqual(
        {ok, #{size => 5, idle => 2, in_use => 3, waiting => 1}},
        kura_pool:stats(?MODULE, fake)
    ).

stats_asks_the_pool_named_test() ->
    ?assertEqual({error, {no_pool, other}}, kura_pool:stats(?MODULE, other)).

stats_of_a_module_without_the_callback_is_not_supported_test() ->
    ?assertEqual({error, not_supported}, kura_pool:stats(kura_pool, fake)).

stats_of_a_missing_module_is_not_supported_test() ->
    ?assertEqual({error, not_supported}, kura_pool:stats(kura_no_such_pool_module, fake)).

stats_loads_the_pool_module_first_test() ->
    _ = code:purge(kura_pool_ets),
    true = code:delete(kura_pool_ets),
    _ = code:purge(kura_pool_ets),
    false = code:is_loaded(kura_pool_ets),
    ?assertEqual({error, no_pool}, kura_pool:stats(kura_pool_ets, kura_pool_tests_absent)).

%%----------------------------------------------------------------------
%% Fake kura_pool implementation used by the tests above
%%----------------------------------------------------------------------

%% kura_pool callbacks (only the ones with_conn touches)

checkout(fake, _Opts) ->
    {ok, fake_conn, fake_token};
checkout(fake_err, _Opts) ->
    {error, no_conns}.

checkin(Name, Token) ->
    Name ! {checkin, Name, Token},
    ok.

stats(fake) ->
    {ok, #{size => 5, idle => 2, in_use => 3, waiting => 1}};
stats(Name) ->
    {error, {no_pool, Name}}.

%%----------------------------------------------------------------------
%% Helpers
%%----------------------------------------------------------------------

assert_checkin(Name, Token) ->
    receive
        {checkin, Name, Token} -> ok
    after 1000 ->
        ?assert(false)
    end.

%% The kura_pool contract: a name already running answers already_started.
minato_pool_reports_a_running_name_as_already_started_test() ->
    Name = kura_pool_tests_minato,
    Opts = #{
        hostname => ~"localhost",
        port => 5555,
        database => ~"kura_test",
        username => ~"postgres",
        password => ~"root",
        pool_size => 1
    },
    {ok, Pid} = kura_pool_minato:start_pool(Name, Opts),
    try
        ?assertEqual({error, {already_started, Pid}}, kura_pool_minato:start_pool(Name, Opts))
    after
        kura_pool_minato:stop_pool(Name)
    end.
