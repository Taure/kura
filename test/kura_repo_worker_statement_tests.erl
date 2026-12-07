-module(kura_repo_worker_statement_tests).
-moduledoc "The statements kura_repo_worker builds, read through a recording driver.".

-include_lib("eunit/include/eunit.hrl").

-export([log/2]).

-define(REPO, kura_statement_test_repo).

statement_test_() ->
    {foreach, fun() -> kura_test_recording_driver:configure(?REPO) end,
        fun(_) -> kura_test_recording_driver:unconfigure() end, [
            {"get binds is_nil as a key value", fun t_get_binds_unary_atoms/0},
            {"get_by binds is_nil and is_not_nil as values", fun t_get_by_binds_unary_atoms/0},
            {"reload binds is_not_nil as a key value", fun t_reload_binds_unary_atoms/0},
            {"insert_all of no entries runs no statement", fun t_insert_all_empty/0},
            {"insert_all refuses entries with differing fields", fun t_insert_all_uneven/0},
            {"insert_all refuses more values than a statement binds",
                fun t_insert_all_too_many_parameters/0},
            {"a raw row's keys follow raw_row_binary_keys", fun t_raw_row_keys/0}
        ]}.

%% The driver gives an atom key where the atom exists and a binary otherwise.
t_raw_row_keys() ->
    Driven = #{id => 1, ~"p50" => 2, 'ünï' => 3},
    Binary = #{~"id" => 1, ~"p50" => 2, ~"ünï" => 3},
    Read = fun(Setting, Run) ->
        case Setting of
            unset -> application:unset_env(kura, raw_row_binary_keys);
            _ -> application:set_env(kura, raw_row_binary_keys, Setting)
        end,
        kura_test_recording_driver:reply_with([
            #{command => select, rows => [Driven, [1, 2]], num_rows => 2}
        ]),
        try
            Run()
        after
            application:unset_env(kura, raw_row_binary_keys)
        end
    end,
    Rows = fun(Setting) ->
        Read(Setting, fun() -> kura_repo_worker:query(?REPO, ~"SELECT 1", []) end)
    end,
    Pinned = fun(Setting) ->
        Read(Setting, fun() -> kura_repo_worker:query(?REPO, ~"SELECT 1", [], #{keys => binary}) end)
    end,
    Schemaless = fun(Setting) ->
        Read(Setting, fun() -> kura_repo_worker:all(?REPO, kura_query:from(~"things")) end)
    end,
    ?assertEqual({ok, [Binary, [1, 2]]}, Rows(true)),
    ?assertEqual({ok, [Driven, [1, 2]]}, Rows(false)),
    ?assertEqual({ok, [Binary, [1, 2]]}, Pinned(false)),
    ?assertEqual(
        {error, {invalid_option, keys}},
        kura_repo_worker:query(?REPO, ~"SELECT 1", [], #{keys => not_keys()})
    ),
    ?assertEqual({ok, [Binary, [1, 2]]}, Schemaless(true)),
    ?assertEqual({ok, [Driven, [1, 2]]}, Schemaless(false)),
    kura_boot_warning:forget(raw_row_binary_keys),
    ok = logger:add_handler(?MODULE, ?MODULE, #{config => self(), level => warning}),
    try
        ?assertEqual({ok, [Binary, [1, 2]]}, Pinned(unset)),
        kura_test_recording_driver:reply_with([#{rows => [], num_rows => 0}]),
        ?assertEqual({ok, []}, kura_repo_worker:query(?REPO, ~"SELECT 1", [])),
        kura_test_recording_driver:reply_with([#{rows => [Binary], num_rows => 1}]),
        ?assertEqual({ok, [Binary]}, kura_repo_worker:query(?REPO, ~"SELECT 1", [])),
        ?assertEqual([], warnings()),
        ?assertEqual({ok, [Driven, [1, 2]]}, Rows(unset)),
        ?assertMatch([#{fix := _}], warnings()),
        kura_boot_warning:forget(raw_row_binary_keys),
        ?assertEqual({ok, [Driven, [1, 2]]}, Schemaless(unset)),
        ?assertMatch([#{fix := _}], warnings()),
        kura_boot_warning:forget(raw_row_binary_keys),
        _ = Rows(false),
        _ = Schemaless(false),
        ?assertEqual([], warnings())
    after
        logger:remove_handler(?MODULE),
        kura_boot_warning:forget(raw_row_binary_keys)
    end,
    application:set_env(kura, raw_row_binary_keys, yes),
    try
        ?assertEqual(
            {error, {invalid_setting, raw_row_binary_keys, yes}}, kura_settings:validate()
        )
    after
        application:unset_env(kura, raw_row_binary_keys)
    end.

log(#{msg := {report, Report}}, #{config := Pid}) ->
    Pid ! {logged, Report},
    ok;
log(_Event, _Config) ->
    ok.

warnings() ->
    receive
        {logged, #{msg := <<"kura: a row read without a schema", _/binary>>} = Report} ->
            [Report | warnings()];
        {logged, _} ->
            warnings()
    after 100 -> []
    end.

statements(Run) ->
    _ = Run(),
    kura_test_recording_driver:statements().

t_get_binds_unary_atoms() ->
    ?assertEqual(
        [{~"SELECT * FROM \"edge_items\" WHERE \"id\" = $1", [is_nil]}],
        statements(fun() -> kura_repo_worker:get(?REPO, kura_test_edge_schema, is_nil) end)
    ).

t_get_by_binds_unary_atoms() ->
    [
        ?assertEqual(
            [{~"SELECT * FROM \"edge_items\" WHERE \"note\" = $1 AND \"qty\" = $2", [Atom, 1]}],
            statements(fun() ->
                kura_repo_worker:get_by(?REPO, kura_test_edge_schema, [{note, Atom}, {qty, 1}])
            end)
        )
     || Atom <- [is_nil, is_not_nil]
    ].

t_reload_binds_unary_atoms() ->
    ?assertEqual(
        [{~"SELECT * FROM \"edge_items\" WHERE \"id\" = $1", [is_not_nil]}],
        statements(fun() ->
            kura_repo_worker:reload(?REPO, kura_test_edge_schema, #{id => is_not_nil})
        end)
    ).

t_insert_all_empty() ->
    ?assertEqual({ok, 0}, kura_repo_worker:insert_all(?REPO, kura_test_edge_schema, [])),
    ?assertEqual({ok, 0}, kura_repo_worker:insert_all(?REPO, kura_test_edge_schema, [], #{})),
    ?assertEqual(
        {ok, 0, []},
        kura_repo_worker:insert_all(?REPO, kura_test_edge_schema, [], #{returning => true})
    ),
    ?assertEqual(
        {ok, 0, []},
        kura_repo_worker:insert_all(?REPO, kura_test_edge_schema, [], #{returning => [id]})
    ),
    ?assertEqual([], kura_test_recording_driver:statements()).

t_insert_all_uneven() ->
    ?assertEqual(
        {error, {entries_differ, [name], [name, note]}},
        kura_repo_worker:insert_all(?REPO, kura_test_edge_schema, [
            #{name => ~"a"}, #{name => ~"b", note => ~"dropped before this fix"}
        ])
    ),
    ?assertEqual(
        {error, {entries_differ, [name, note], [name]}},
        kura_repo_worker:insert_all(?REPO, kura_test_edge_schema, [
            #{name => ~"a", note => ~"n"}, #{name => ~"b"}
        ])
    ),
    ?assertEqual(
        {error, {entries_differ, [name, note], [name, qty]}},
        kura_repo_worker:insert_all(?REPO, kura_test_edge_schema, [
            #{name => ~"a", note => ~"n"}, #{name => ~"b", qty => 1}
        ])
    ),
    ?assertEqual([], kura_test_recording_driver:statements()).

t_insert_all_too_many_parameters() ->
    Entries = [#{name => ~"n", note => ~"t", qty => N} || N <- lists:seq(1, 21846)],
    ?assertError(
        {kura, {too_many_parameters, 65538, 65535}},
        kura_repo_worker:insert_all(?REPO, kura_test_edge_schema, Entries)
    ),
    ?assertEqual([], kura_test_recording_driver:statements()).

-spec not_keys() -> dynamic().
not_keys() -> atom.
