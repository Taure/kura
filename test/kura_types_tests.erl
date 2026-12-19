-module(kura_types_tests).
-include_lib("eunit/include/eunit.hrl").

%%----------------------------------------------------------------------
%% to_pg_type
%%----------------------------------------------------------------------

to_pg_type_test_() ->
    [
        ?_assertEqual(<<"BIGSERIAL">>, kura_types:to_pg_type(id)),
        ?_assertEqual(<<"INTEGER">>, kura_types:to_pg_type(integer)),
        ?_assertEqual(<<"DOUBLE PRECISION">>, kura_types:to_pg_type(float)),
        ?_assertEqual(<<"VARCHAR(255)">>, kura_types:to_pg_type(string)),
        ?_assertEqual(<<"TEXT">>, kura_types:to_pg_type(text)),
        ?_assertEqual(<<"BOOLEAN">>, kura_types:to_pg_type(boolean)),
        ?_assertEqual(<<"DATE">>, kura_types:to_pg_type(date)),
        ?_assertEqual(<<"TIMESTAMPTZ">>, kura_types:to_pg_type(utc_datetime)),
        ?_assertEqual(<<"UUID">>, kura_types:to_pg_type(uuid)),
        ?_assertEqual(<<"JSONB">>, kura_types:to_pg_type(jsonb)),
        ?_assertEqual(<<"VARCHAR(255)">>, kura_types:to_pg_type({enum, [a, b]})),
        ?_assertEqual(<<"INTEGER[]">>, kura_types:to_pg_type({array, integer})),
        ?_assertEqual(<<"TEXT[]">>, kura_types:to_pg_type({array, text}))
    ].

%%----------------------------------------------------------------------
%% from_pg_type
%%----------------------------------------------------------------------

from_pg_type_test_() ->
    [
        ?_assertEqual(id, kura_types:from_pg_type(<<"int8">>, #{serial => true})),
        ?_assertEqual(bigint, kura_types:from_pg_type(<<"int8">>, #{})),
        ?_assertEqual(integer, kura_types:from_pg_type(<<"int4">>, #{})),
        ?_assertEqual(smallint, kura_types:from_pg_type(<<"int2">>, #{})),
        ?_assertEqual(float, kura_types:from_pg_type(<<"float8">>, #{})),
        ?_assertEqual(float, kura_types:from_pg_type(<<"float4">>, #{})),
        ?_assertEqual(decimal, kura_types:from_pg_type(<<"numeric">>, #{})),
        ?_assertEqual(string, kura_types:from_pg_type(<<"varchar">>, #{char_max_length => 255})),
        ?_assertEqual(text, kura_types:from_pg_type(<<"varchar">>, #{char_max_length => 80})),
        ?_assertEqual(text, kura_types:from_pg_type(<<"varchar">>, #{})),
        ?_assertEqual(text, kura_types:from_pg_type(<<"bpchar">>, #{})),
        ?_assertEqual(text, kura_types:from_pg_type(<<"text">>, #{})),
        ?_assertEqual(binary, kura_types:from_pg_type(<<"bytea">>, #{})),
        ?_assertEqual(boolean, kura_types:from_pg_type(<<"bool">>, #{})),
        ?_assertEqual(date, kura_types:from_pg_type(<<"date">>, #{})),
        ?_assertEqual(time, kura_types:from_pg_type(<<"time">>, #{})),
        ?_assertEqual(utc_datetime, kura_types:from_pg_type(<<"timestamptz">>, #{})),
        ?_assertEqual(naive_datetime, kura_types:from_pg_type(<<"timestamp">>, #{})),
        ?_assertEqual(uuid, kura_types:from_pg_type(<<"uuid">>, #{})),
        ?_assertEqual(jsonb, kura_types:from_pg_type(<<"jsonb">>, #{})),
        ?_assertEqual(jsonb, kura_types:from_pg_type(<<"json">>, #{})),
        ?_assertEqual({array, integer}, kura_types:from_pg_type(<<"_int4">>, #{})),
        ?_assertEqual({array, text}, kura_types:from_pg_type(<<"_text">>, #{})),
        ?_assertEqual(
            {unsupported, <<"tsvector">>}, kura_types:from_pg_type(<<"tsvector">>, #{})
        ),
        ?_assertEqual(
            {unsupported, <<"citext">>}, kura_types:from_pg_type(<<"_citext">>, #{})
        ),
        ?_assertEqual(bigint, kura_types:from_pg_type(<<"int8">>, #{serial => false})),
        ?_assertEqual(vector, kura_types:from_pg_type(~"vector", #{typmod => -1})),
        ?_assertEqual(vector, kura_types:from_pg_type(~"vector", #{typmod => 0})),
        ?_assertEqual({vector, 1}, kura_types:from_pg_type(~"vector", #{typmod => 1})),
        ?_assertEqual({vector, 3}, kura_types:from_pg_type(~"vector", #{typmod => 3})),
        ?_assertEqual({array, {vector, 3}}, kura_types:from_pg_type(~"_vector", #{typmod => 3})),
        ?_assertEqual({array, vector}, kura_types:from_pg_type(~"_vector", #{typmod => -1})),
        ?_assertEqual(text, kura_types:from_pg_type(~"varchar", #{typmod => 255})),
        ?_assertEqual(text, kura_types:from_pg_type(~"varchar", #{typmod => 259}))
    ].

%%----------------------------------------------------------------------
%% {encrypted, Inner}
%%----------------------------------------------------------------------

encrypted_test_() ->
    {setup,
        fun() ->
            application:set_env(kura, encryption, #{
                active => 1, keys => [{1, base64:encode(crypto:strong_rand_bytes(32))}]
            })
        end,
        fun(_) -> application:unset_env(kura, encryption) end, [
            {"encryptable_inner allow-set", fun() ->
                ?assert(kura_types:encryptable_inner(string)),
                ?assert(kura_types:encryptable_inner(jsonb)),
                ?assert(kura_types:encryptable_inner(integer)),
                ?assert(kura_types:encryptable_inner(boolean)),
                ?assertNot(kura_types:encryptable_inner(id)),
                ?assertNot(kura_types:encryptable_inner(date)),
                ?assertNot(kura_types:encryptable_inner(float))
            end},
            {"to_pg_type is BYTEA", fun() ->
                ?assertEqual(<<"BYTEA">>, kura_types:to_pg_type({encrypted, string}))
            end},
            {"round-trip string", fun() -> rt({encrypted, string}, <<"pii@example.com">>) end},
            {"round-trip text", fun() -> rt({encrypted, text}, <<"a longer secret">>) end},
            {"round-trip integer", fun() -> rt({encrypted, integer}, 123456789) end},
            {"round-trip negative integer", fun() -> rt({encrypted, integer}, -42) end},
            {"round-trip boolean", fun() ->
                rt({encrypted, boolean}, true),
                rt({encrypted, boolean}, false)
            end},
            {"round-trip jsonb", fun() ->
                {ok, E} = kura_types:dump({encrypted, jsonb}, #{<<"a">> => 1}),
                ?assertEqual({ok, #{<<"a">> => 1}}, kura_types:load({encrypted, jsonb}, E))
            end},
            {"ciphertext hides plaintext", fun() ->
                {ok, <<E/binary>>} = kura_types:dump({encrypted, string}, <<"secret">>),
                ?assertNotEqual(<<"secret">>, E),
                ?assertEqual(nomatch, binary:match(E, <<"secret">>))
            end},
            {"random nonce: two encryptions differ", fun() ->
                {ok, E1} = kura_types:dump({encrypted, string}, <<"x">>),
                {ok, E2} = kura_types:dump({encrypted, string}, <<"x">>),
                ?assertNotEqual(E1, E2)
            end},
            {"cast validates plaintext via inner", fun() ->
                ?assertEqual({ok, 42}, kura_types:cast({encrypted, integer}, <<"42">>)),
                ?assertMatch({error, _}, kura_types:cast({encrypted, integer}, <<"notnum">>))
            end},
            {"NULL stays null, unencrypted", fun() ->
                ?assertEqual({ok, null}, kura_types:dump({encrypted, string}, undefined)),
                ?assertEqual({ok, undefined}, kura_types:load({encrypted, string}, null))
            end},
            {"reject unsupported inner at cast", fun() ->
                ?assertMatch({error, _}, kura_types:cast({encrypted, date}, {2026, 1, 1})),
                ?assertMatch({error, _}, kura_types:cast({encrypted, id}, 1))
            end},
            {"reject unsupported inner at dump raises (fail-closed)", fun() ->
                ?assertError(
                    {kura_crypto, {not_encryptable, float}},
                    kura_types:dump({encrypted, float}, 1.5)
                )
            end},
            {"decode_inner raises on corrupt integer", fun() ->
                ?assertError(
                    {kura_crypto, malformed_plaintext},
                    kura_types:decode_inner(integer, <<"xx">>)
                )
            end},
            {"decode_inner raises on corrupt boolean", fun() ->
                ?assertError(
                    {kura_crypto, malformed_plaintext},
                    kura_types:decode_inner(boolean, <<2>>)
                )
            end},
            {"tampered ciphertext raises through load, never falls open to raw", fun() ->
                {ok, <<E/binary>>} = kura_types:dump({encrypted, string}, <<"secret">>),
                Bad = <<
                    (binary:part(E, 0, byte_size(E) - 1))/binary, ((binary:last(E)) bxor 255):8
                >>,
                ?assertError({kura_crypto, {bad_tag, _}}, kura_types:load({encrypted, string}, Bad))
            end}
        ]}.

rt(Type, Value) ->
    {ok, Enc} = kura_types:dump(Type, Value),
    ?assertEqual({ok, Value}, kura_types:load(Type, Enc)).

%%----------------------------------------------------------------------
%% vector (pgvector)
%%----------------------------------------------------------------------

vector_test_() ->
    [
        ?_assertEqual(<<"VECTOR">>, kura_types:to_pg_type(vector)),
        ?_assertEqual(<<"VECTOR(384)">>, kura_types:to_pg_type({vector, 384})),
        ?_assertEqual(vector, kura_types:from_pg_type(<<"vector">>, #{})),
        %% cast normalizes to floats and dimension-checks
        ?_assertEqual({ok, [1.0, 2.5, 3.0]}, kura_types:cast({vector, 3}, [1, 2.5, 3])),
        ?_assertEqual({ok, [1.0, 2.0]}, kura_types:cast(vector, [1, 2])),
        ?_assertMatch({error, _}, kura_types:cast({vector, 3}, [1, 2])),
        ?_assertMatch({error, _}, kura_types:cast({vector, 2}, [1, <<"x">>])),
        %% dump/load text codec
        ?_assertEqual({ok, <<"[1.0,2.5,3.0]">>}, kura_types:dump({vector, 3}, [1.0, 2.5, 3.0])),
        ?_assertEqual({ok, [1.0, 2.5, 3.0]}, kura_types:load({vector, 3}, <<"[1.0,2.5,3.0]">>)),
        %% pgvector returns integer-style elements without a decimal point
        ?_assertEqual({ok, [1.0, 2.0, 3.0]}, kura_types:load({vector, 3}, <<"[1,2,3]">>)),
        %% negatives + integer-style negatives
        ?_assertEqual({ok, <<"[-1.5,0.0,2.25]">>}, kura_types:dump({vector, 3}, [-1.5, 0.0, 2.25])),
        ?_assertEqual({ok, [-1.5, 0.0, 2.25]}, kura_types:load({vector, 3}, <<"[-1.5,0.0,2.25]">>)),
        ?_assertEqual({ok, [-1.0, -2.0, 3.0]}, kura_types:load({vector, 3}, <<"[-1,-2,3]">>)),
        %% pgvector's float4out emits scientific notation for small/large magnitudes
        ?_assertEqual({ok, [1.0e-5, -3.0e10]}, kura_types:load({vector, 2}, <<"[1e-05,-3E10]">>)),
        ?_assertEqual({ok, [1.5e-5]}, kura_types:load({vector, 1}, <<"[1.5e-05]">>)),
        %% malformed stored data fails closed with a structured error, not a silent [] or bare badarg
        ?_assertError({kura_vector, {malformed, _}}, kura_types:load({vector, 3}, <<"garbage">>)),
        ?_assertError({kura_vector, {malformed, _}}, kura_types:load({vector, 3}, <<"[1,2,3">>)),
        ?_assertError(
            {kura_vector, {malformed_element, _}}, kura_types:load({vector, 1}, <<"[abc]">>)
        ),
        %% empty + NULL
        ?_assertEqual({ok, <<"[]">>}, kura_types:dump(vector, [])),
        ?_assertEqual({ok, []}, kura_types:load(vector, <<"[]">>)),
        ?_assertEqual({ok, null}, kura_types:dump({vector, 3}, undefined)),
        ?_assertEqual({ok, undefined}, kura_types:load({vector, 3}, null))
    ].

%%----------------------------------------------------------------------
%% cast
%%----------------------------------------------------------------------

cast_undefined_test_() ->
    [
        ?_assertEqual({ok, undefined}, kura_types:cast(integer, undefined)),
        ?_assertEqual({ok, undefined}, kura_types:cast(string, null))
    ].

cast_id_test_() ->
    [
        ?_assertEqual({ok, 42}, kura_types:cast(id, 42)),
        ?_assertEqual({ok, 42}, kura_types:cast(id, <<"42">>)),
        ?_assertMatch({error, _}, kura_types:cast(id, <<"abc">>))
    ].

cast_integer_test_() ->
    [
        ?_assertEqual({ok, 42}, kura_types:cast(integer, 42)),
        ?_assertEqual({ok, 42}, kura_types:cast(integer, <<"42">>)),
        ?_assertMatch({error, _}, kura_types:cast(integer, <<"abc">>)),
        ?_assertMatch({error, _}, kura_types:cast(integer, 3.14))
    ].

cast_float_test_() ->
    [
        ?_assertEqual({ok, 3.14}, kura_types:cast(float, 3.14)),
        ?_assertEqual({ok, 42.0}, kura_types:cast(float, 42)),
        ?_assertEqual({ok, 3.14}, kura_types:cast(float, <<"3.14">>)),
        ?_assertEqual({ok, 42.0}, kura_types:cast(float, <<"42">>)),
        ?_assertMatch({error, _}, kura_types:cast(float, <<"abc">>))
    ].

cast_string_test_() ->
    [
        ?_assertEqual({ok, <<"hello">>}, kura_types:cast(string, <<"hello">>)),
        ?_assertEqual({ok, <<"hello">>}, kura_types:cast(string, "hello")),
        ?_assertEqual({ok, <<"hello">>}, kura_types:cast(string, hello)),
        ?_assertMatch({error, _}, kura_types:cast(string, 42))
    ].

cast_text_test_() ->
    [
        ?_assertEqual({ok, <<"hello">>}, kura_types:cast(text, <<"hello">>)),
        ?_assertEqual({ok, <<"hello">>}, kura_types:cast(text, "hello")),
        ?_assertMatch({error, _}, kura_types:cast(text, 42))
    ].

cast_boolean_test_() ->
    [
        ?_assertEqual({ok, true}, kura_types:cast(boolean, true)),
        ?_assertEqual({ok, false}, kura_types:cast(boolean, false)),
        ?_assertEqual({ok, true}, kura_types:cast(boolean, <<"true">>)),
        ?_assertEqual({ok, false}, kura_types:cast(boolean, <<"false">>)),
        ?_assertEqual({ok, true}, kura_types:cast(boolean, <<"1">>)),
        ?_assertEqual({ok, false}, kura_types:cast(boolean, <<"0">>))
    ].

cast_date_test_() ->
    [
        ?_assertEqual({ok, {2024, 1, 15}}, kura_types:cast(date, {2024, 1, 15})),
        ?_assertEqual({ok, {2024, 1, 15}}, kura_types:cast(date, <<"2024-01-15">>)),
        ?_assertMatch({error, _}, kura_types:cast(date, <<"not-a-date">>)),
        ?_assertMatch({error, _}, kura_types:cast(date, <<"20XX-01-15">>))
    ].

cast_utc_datetime_test_() ->
    [
        ?_assertEqual(
            {ok, {{2024, 1, 15}, {10, 30, 0}}},
            kura_types:cast(utc_datetime, {{2024, 1, 15}, {10, 30, 0}})
        ),
        ?_assertEqual(
            {ok, {{2024, 1, 15}, {10, 30, 0}}},
            kura_types:cast(utc_datetime, <<"2024-01-15T10:30:00Z">>)
        ),
        ?_assertEqual(
            {ok, {{2024, 1, 15}, {10, 30, 45}}},
            kura_types:cast(utc_datetime, <<"2024-01-15 10:30:45">>)
        ),
        ?_assertEqual(
            {ok, {{2024, 1, 15}, {10, 30, 0}}},
            kura_types:cast(utc_datetime, <<"2024-01-15T10:30Z">>)
        ),
        ?_assertMatch({error, _}, kura_types:cast(utc_datetime, <<"garbage">>)),
        ?_assertMatch({error, _}, kura_types:cast(utc_datetime, <<"2024-01-15TXX:30:00Z">>)),
        ?_assertMatch({error, _}, kura_types:cast(utc_datetime, <<"2024-01-15TXX:YY">>))
    ].

cast_uuid_test_() ->
    [
        ?_assertEqual(
            {ok, <<"550e8400-e29b-41d4-a716-446655440000">>},
            kura_types:cast(uuid, <<"550e8400-e29b-41d4-a716-446655440000">>)
        ),
        ?_assertEqual(
            {ok, <<"550e8400-e29b-41d4-a716-446655440000">>},
            kura_types:cast(uuid, <<"550e8400e29b41d4a716446655440000">>)
        )
    ].

cast_jsonb_test_() ->
    [
        ?_assertEqual({ok, #{<<"a">> => 1}}, kura_types:cast(jsonb, #{<<"a">> => 1})),
        ?_assertEqual({ok, [1, 2]}, kura_types:cast(jsonb, [1, 2])),
        ?_assertEqual({ok, #{<<"a">> => 1}}, kura_types:cast(jsonb, <<"{\"a\":1}">>)),
        ?_assertMatch({error, _}, kura_types:cast(jsonb, <<"not json">>))
    ].

cast_enum_test_() ->
    [
        ?_assertEqual({ok, active}, kura_types:cast({enum, [active, inactive]}, active)),
        ?_assertEqual({ok, active}, kura_types:cast({enum, [active, inactive]}, <<"active">>)),
        ?_assertEqual({ok, active}, kura_types:cast({enum, [active, inactive]}, "active")),
        ?_assertEqual({ok, undefined}, kura_types:cast({enum, [active, inactive]}, undefined)),
        ?_assertMatch({error, _}, kura_types:cast({enum, [active, inactive]}, banned)),
        ?_assertMatch({error, _}, kura_types:cast({enum, [active, inactive]}, <<"banned">>)),
        ?_assertMatch(
            {error, _}, kura_types:cast({enum, [active, inactive]}, <<"nonexistent_atom_xyz">>)
        ),
        %% list enum - invalid existing atom
        ?_assertMatch({error, _}, kura_types:cast({enum, [active, inactive]}, "banned")),
        %% list enum - nonexistent atom
        ?_assertMatch(
            {error, _}, kura_types:cast({enum, [active, inactive]}, "nonexistent_atom_list_xyz")
        )
    ].

cast_embed_test_() ->
    [
        ?_assertEqual({ok, #{a => 1}}, kura_types:cast({embed, embeds_one, some_mod}, #{a => 1})),
        ?_assertEqual(
            {ok, [#{a => 1}]}, kura_types:cast({embed, embeds_many, some_mod}, [#{a => 1}])
        )
    ].

cast_array_test_() ->
    [
        ?_assertEqual({ok, [1, 2, 3]}, kura_types:cast({array, integer}, [1, 2, 3])),
        ?_assertEqual(
            {ok, [1, 2, 3]}, kura_types:cast({array, integer}, [<<"1">>, <<"2">>, <<"3">>])
        ),
        ?_assertMatch({error, _}, kura_types:cast({array, integer}, [<<"a">>]))
    ].

cast_error_unknown_type_test() ->
    ?assertMatch({error, _}, kura_types:cast(integer, make_ref())).

%%----------------------------------------------------------------------
%% dump - all types
%%----------------------------------------------------------------------

dump_null_test() ->
    ?assertEqual({ok, null}, kura_types:dump(integer, undefined)).

dump_id_test() ->
    ?assertEqual({ok, 42}, kura_types:dump(id, 42)).

dump_integer_test() ->
    ?assertEqual({ok, 42}, kura_types:dump(integer, 42)).

dump_float_test_() ->
    [
        ?_assertEqual({ok, 3.14}, kura_types:dump(float, 3.14)),
        ?_assertEqual({ok, 42.0}, kura_types:dump(float, 42))
    ].

dump_string_test() ->
    ?assertEqual({ok, <<"hello">>}, kura_types:dump(string, <<"hello">>)).

dump_text_test() ->
    ?assertEqual({ok, <<"hello">>}, kura_types:dump(text, <<"hello">>)).

dump_boolean_test_() ->
    [
        ?_assertEqual({ok, true}, kura_types:dump(boolean, true)),
        ?_assertEqual({ok, false}, kura_types:dump(boolean, false))
    ].

dump_date_test() ->
    ?assertEqual({ok, {2024, 1, 15}}, kura_types:dump(date, {2024, 1, 15})).

dump_utc_datetime_test() ->
    ?assertEqual(
        {ok, {{2024, 1, 15}, {10, 30, 0}}},
        kura_types:dump(utc_datetime, {{2024, 1, 15}, {10, 30, 0}})
    ).

dump_uuid_test() ->
    ?assertEqual(
        {ok, <<"550e8400-e29b-41d4-a716-446655440000">>},
        kura_types:dump(uuid, <<"550e8400-e29b-41d4-a716-446655440000">>)
    ).

dump_jsonb_test() ->
    {ok, Encoded} = kura_types:dump(jsonb, #{<<"key">> => <<"val">>}),
    ?assert(is_binary(Encoded)).

dump_jsonb_scalar_roots_test() ->
    {ok, <<N/binary>>} = kura_types:dump(jsonb, 42),
    ?assertEqual(<<"42">>, iolist_to_binary(N)),
    {ok, <<B/binary>>} = kura_types:dump(jsonb, true),
    ?assertEqual(<<"true">>, iolist_to_binary(B)),
    {ok, <<S/binary>>} = kura_types:dump(jsonb, <<"hi">>),
    ?assertEqual(<<"\"hi\"">>, iolist_to_binary(S)).

dump_enum_test() ->
    ?assertEqual({ok, <<"active">>}, kura_types:dump({enum, [active, inactive]}, active)).

dump_null_atom_test() ->
    ?assertEqual({ok, null}, kura_types:dump(integer, null)),
    ?assertEqual({ok, null}, kura_types:dump(jsonb, null)),
    ?assertEqual({ok, null}, kura_types:dump({enum, [active, inactive]}, null)).

dump_jsonb_binary_document_is_not_re_encoded_test() ->
    ?assertEqual({ok, <<"{\"a\":1}">>}, kura_types:dump(jsonb, <<"{\"a\":1}">>)).

dump_jsonb_binary_round_trips_a_string_scalar_test() ->
    %% load/2 decodes a stored JSON string into a bare binary, so dump/2 must
    %% encode it back rather than reading it as a document. Only an object or
    %% an array is unambiguously already-serialised.
    RT = fun(Stored) ->
        {ok, Loaded} = kura_types:load(jsonb, Stored),
        kura_types:dump(jsonb, Loaded)
    end,
    ?assertEqual({ok, <<"\"123\"">>}, RT(<<"\"123\"">>)),
    ?assertEqual({ok, <<"\"true\"">>}, RT(<<"\"true\"">>)),
    ?assertEqual({ok, <<"\"null\"">>}, RT(<<"\"null\"">>)),
    ?assertEqual({ok, <<"\"hi\"">>}, RT(<<"\"hi\"">>)),
    ?assertEqual({ok, <<"{\"a\":1}">>}, RT(<<"{\"a\":1}">>)).

dump_jsonb_binary_array_is_a_document_test() ->
    ?assertEqual({ok, <<"[1,2]">>}, kura_types:dump(jsonb, <<"[1,2]">>)).

dump_jsonb_binary_scalar_is_encoded_test() ->
    ?assertEqual({ok, <<"\"hi\"">>}, kura_types:dump(jsonb, <<"hi">>)).

dump_enum_undefined_test() ->
    ?assertEqual({ok, null}, kura_types:dump({enum, [active, inactive]}, undefined)).

dump_array_test() ->
    ?assertEqual({ok, [1, 2, 3]}, kura_types:dump({array, integer}, [1, 2, 3])).

dump_array_error_test() ->
    ?assertMatch({error, _}, kura_types:dump({array, integer}, [<<"not_an_int">>])).

dump_error_test() ->
    ?assertMatch({error, _}, kura_types:dump(integer, <<"not_an_int">>)).

%%----------------------------------------------------------------------
%% load - all types
%%----------------------------------------------------------------------

load_null_test() ->
    ?assertEqual({ok, undefined}, kura_types:load(integer, null)).

%% The forms a backend without a native type stores a value in: SQLite keeps
%% a boolean as 0 or 1 and a date or a time as ISO 8601 text. Its dialect
%% turns them into the Erlang form before load/2 sees them, here through the
%% in-tree stand-in for that dialect.
stored(Type, Value) ->
    kura_types:load(Type, kura_test_sqlite_dialect:load_stored(Type, Value)).

load_stored_forms_test_() ->
    [
        ?_assertEqual({ok, true}, stored(boolean, 1)),
        ?_assertEqual({ok, false}, stored(boolean, 0)),
        ?_assertEqual({ok, true}, stored(boolean, true)),
        ?_assertMatch({error, _}, stored(boolean, 2)),
        ?_assertMatch({error, _}, stored(boolean, ~"true")),
        ?_assertEqual({ok, {1990, 1, 2}}, stored(date, ~"1990-01-02")),
        ?_assertEqual({ok, {1990, 1, 2}}, stored(date, {1990, 1, 2})),
        ?_assertMatch({error, _}, stored(date, ~"1990-02-30")),
        ?_assertMatch({error, _}, stored(date, ~"yesterday")),
        ?_assertEqual({ok, {7, 30, 0}}, stored(time, ~"07:30:00")),
        ?_assertEqual({ok, {7, 30, 15}}, stored(time, ~"07:30:15.250")),
        ?_assertMatch({error, _}, stored(time, ~"25:00:00")),
        ?_assertEqual(
            {ok, {{2024, 1, 15}, {10, 30, 0}}}, stored(utc_datetime, ~"2024-01-15 10:30:00")
        ),
        ?_assertEqual(
            {ok, {{2024, 1, 15}, {10, 30, 0}}}, stored(utc_datetime, ~"2024-01-15T10:30:00Z")
        ),
        ?_assertEqual(
            {ok, {{2024, 1, 15}, {8, 30, 0}}},
            stored(utc_datetime, ~"2024-01-15T10:30:00.123+02:00")
        ),
        ?_assertEqual(
            {ok, {{2024, 1, 15}, {10, 30, 0}}}, stored(naive_datetime, ~"2024-01-15 10:30:00")
        ),
        ?_assertMatch({error, _}, stored(utc_datetime, ~"2024-01-15")),
        ?_assertMatch({error, _}, stored(naive_datetime, ~"")),
        ?_assertEqual({ok, undefined}, stored(boolean, null)),
        ?_assertEqual({ok, ~"text"}, stored(string, ~"text")),
        ?_assertEqual({ok, 1}, stored(integer, 1)),
        ?_assertEqual({ok, #{~"a" => 1}}, stored(jsonb, ~"{\"a\":1}")),
        ?_assertEqual({ok, [1, 2]}, stored(jsonb, ~"[1,2]"))
    ].

%% load/2 itself reads the Erlang form only, as it did in 2.30: reading a
%% stored form there would apply to every backend, also one whose driver
%% returns the native term and where 1 in a boolean column is a mistake.
load_reads_no_stored_form_itself_test_() ->
    [
        ?_assertMatch({error, _}, kura_types:load(boolean, 1)),
        ?_assertMatch({error, _}, kura_types:load(boolean, 0)),
        ?_assertMatch({error, _}, kura_types:load(date, ~"1990-01-02")),
        ?_assertMatch({error, _}, kura_types:load(time, ~"07:30:00")),
        ?_assertMatch({error, _}, kura_types:load(utc_datetime, ~"2024-01-15 10:30:00")),
        ?_assertMatch({error, _}, kura_types:load(naive_datetime, ~"2024-01-15 10:30:00")),
        ?_assertMatch({error, _}, kura_types:load({array, integer}, ~"[1,2,3]")),
        ?_assertMatch({error, _}, kura_types:load({array, string}, ~"[\"a\",\"b\"]")),
        ?_assertMatch({error, _}, kura_types:load({array, integer}, ~"{1,2,3}")),
        ?_assertError(
            {kura_crypto, malformed_frame},
            kura_types:load({array, {encrypted, string}}, ~"[1]")
        )
    ].

load_decimal_text_test_() ->
    [
        ?_assertEqual({ok, ~"12"}, kura_types:load(decimal, ~"12")),
        ?_assertEqual({ok, ~"-12.50"}, kura_types:load(decimal, ~"-12.50")),
        ?_assertEqual({ok, ~"123.4500"}, kura_types:load(decimal, ~"123.4500")),
        ?_assertEqual({ok, ~"1e3"}, kura_types:load(decimal, ~"1e3")),
        ?_assertEqual(
            {ok, ~"12345678901234567.89"}, kura_types:load(decimal, ~"12345678901234567.89")
        ),
        ?_assertEqual({ok, ~"+0.10E-2"}, kura_types:load(decimal, ~"+0.10E-2")),
        ?_assertMatch({error, _}, kura_types:load(decimal, ~"NaN")),
        ?_assertMatch({error, _}, kura_types:load(decimal, ~"12.")),
        ?_assertMatch({error, _}, kura_types:load(decimal, ~".5")),
        ?_assertMatch({error, _}, kura_types:load(decimal, ~"1e+")),
        ?_assertMatch({error, _}, kura_types:load(decimal, ~"12 "))
    ].

load_stored_text_is_total_test_() ->
    [
        ?_assertMatch({error, _}, stored(Type, Text))
     || Type <- [date, time, utc_datetime, naive_datetime, decimal, {array, integer}],
        Text <- [
            ~"1.2.3",
            ~"1e",
            ~"e3",
            ~"0x10",
            <<>>,
            ~" ",
            ~"T",
            ~"::",
            ~"----",
            ~"0000-00-00",
            ~"2024-01-15T",
            ~"2024-01-15T+",
            ~"99999-01-01 00:00:00",
            <<255, 254>>,
            binary:copy(~"9.", 200)
        ]
    ].

load_id_test() ->
    ?assertEqual({ok, 42}, kura_types:load(id, 42)).

load_integer_test() ->
    ?assertEqual({ok, 42}, kura_types:load(integer, 42)).

load_float_test_() ->
    [
        ?_assertEqual({ok, 3.14}, kura_types:load(float, 3.14)),
        ?_assertEqual({ok, 42.0}, kura_types:load(float, 42))
    ].

load_string_test() ->
    ?assertEqual({ok, <<"hello">>}, kura_types:load(string, <<"hello">>)).

load_text_test() ->
    ?assertEqual({ok, <<"hello">>}, kura_types:load(text, <<"hello">>)).

load_boolean_test_() ->
    [
        ?_assertEqual({ok, true}, kura_types:load(boolean, true)),
        ?_assertEqual({ok, false}, kura_types:load(boolean, false))
    ].

load_date_test() ->
    ?assertEqual({ok, {2024, 1, 15}}, kura_types:load(date, {2024, 1, 15})).

load_utc_datetime_test() ->
    ?assertEqual(
        {ok, {{2024, 1, 15}, {10, 30, 0}}},
        kura_types:load(utc_datetime, {{2024, 1, 15}, {10, 30, 0}})
    ).

load_uuid_test() ->
    ?assertEqual(
        {ok, <<"550e8400-e29b-41d4-a716-446655440000">>},
        kura_types:load(uuid, <<"550e8400-e29b-41d4-a716-446655440000">>)
    ).

load_jsonb_binary_test() ->
    ?assertEqual({ok, #{<<"a">> => 1}}, kura_types:load(jsonb, <<"{\"a\":1}">>)).

load_jsonb_map_test() ->
    ?assertEqual({ok, #{<<"a">> => 1}}, kura_types:load(jsonb, #{<<"a">> => 1})).

load_enum_test() ->
    ?assertEqual({ok, active}, kura_types:load({enum, [active, inactive]}, <<"active">>)).

load_enum_unknown_test() ->
    ?assertMatch({error, _}, kura_types:load({enum, [active, inactive]}, <<"banned">>)).

load_enum_nonexistent_atom_test() ->
    ?assertMatch(
        {error, _}, kura_types:load({enum, [active, inactive]}, <<"nonexistent_load_atom_xyz">>)
    ).

load_enum_null_test() ->
    ?assertEqual({ok, undefined}, kura_types:load({enum, [active, inactive]}, null)).

load_array_test() ->
    ?assertEqual({ok, [1, 2, 3]}, kura_types:load({array, integer}, [1, 2, 3])).

load_array_error_test() ->
    ?assertMatch({error, _}, kura_types:load({array, integer}, [<<"not_an_int">>])).

load_error_test() ->
    ?assertMatch({error, _}, kura_types:load(integer, <<"not_an_int">>)).

%%----------------------------------------------------------------------
%% json error paths
%%----------------------------------------------------------------------

dump_jsonb_unencodable_test() ->
    %% Must be a map (to pass the guard) with an unencodable value
    ?assertMatch({error, _}, kura_types:dump(jsonb, #{<<"f">> => fun() -> ok end})).

%%----------------------------------------------------------------------
%% date/time parsing edge cases
%%----------------------------------------------------------------------

cast_date_invalid_numbers_test() ->
    ?assertMatch({error, _}, kura_types:cast(date, <<"20XX-01-15">>)).

cast_time_only_hours_minutes_test() ->
    ?assertEqual(
        {ok, {{2024, 1, 15}, {10, 30, 0}}},
        kura_types:cast(utc_datetime, <<"2024-01-15T10:30">>)
    ).

cast_time_invalid_hm_test() ->
    ?assertMatch({error, _}, kura_types:cast(utc_datetime, <<"2024-01-15TXX:YY">>)).

cast_time_no_colon_test() ->
    ?assertMatch({error, _}, kura_types:cast(utc_datetime, <<"2024-01-15T1030">>)).

cast_rejects_out_of_range_dates_and_times_test_() ->
    [
        ?_assertMatch({error, _}, kura_types:cast(Type, V))
     || {Type, V} <- [
            {utc_datetime, ~"2024-01-01T24:59:60Z"},
            {utc_datetime, ~"2024-01-01T24:00:01Z"},
            {utc_datetime, ~"2024-01-01T24:00:00.5Z"},
            {utc_datetime, ~"2024-01-01T23:60:00Z"},
            {utc_datetime, ~"2024-01-01T23:59:61Z"},
            {utc_datetime, ~"2024-01-01T+1:00:00Z"},
            {time, ~"25:00:00"},
            {time, ~"00000000001:00:00"},
            {date, ~"0000-01-01"},
            {date, ~"+202-01-01"},
            {date, ~"-001-01-01"},
            {date, ~"2024-02-30"},
            {date, ~"2024-13-01"},
            {date, ~"2024-00-10"},
            {naive_datetime, ~"0000-01-01 00:00:00"},
            {time, ~"12::00"},
            {time, ~"10:00:00000"},
            {date, ~"02024-01-01"},
            {time, ~""},
            {utc_datetime, ~"2024-01-01T"},
            {naive_datetime, ~"2024-01-01 "},
            {utc_datetime, ~"2024-01-01T10:00:00+25:00"},
            {utc_datetime, ~"2024-01-01T10:00:00+02:60"},
            {utc_datetime, ~"2024-01-01T10:00:00+2"},
            {time, ~"10:00:00+aa:00"}
        ]
    ].

cast_accepts_the_end_of_day_and_a_leap_second_test_() ->
    [
        ?_assertEqual(
            {ok, {{2024, 1, 2}, {0, 0, 0}}}, kura_types:cast(utc_datetime, ~"2024-01-01T24:00:00Z")
        ),
        ?_assertEqual(
            {ok, {{2025, 1, 1}, {0, 0, 0}}},
            kura_types:cast(naive_datetime, ~"2024-12-31 23:59:60")
        ),
        ?_assertEqual({ok, {1, 1, 1}}, kura_types:cast(date, ~"0001-01-01")),
        ?_assertEqual({ok, {24, 0, 0}}, kura_types:cast(time, ~"24:00:00.000")),
        ?_assertEqual({ok, {23, 59, 60}}, kura_types:cast(time, ~"23:59:60")),
        ?_assertEqual({ok, {9999, 12, 31}}, kura_types:cast(date, ~"9999-12-31")),
        ?_assertEqual({ok, {2024, 2, 29}}, kura_types:cast(date, ~"2024-02-29"))
    ].

%%----------------------------------------------------------------------
%% embed load through kura_types
%%----------------------------------------------------------------------

load_embed_one_from_binary_test() ->
    Json = <<"{\"street\":\"Main St\",\"city\":\"NY\",\"zip\":\"10001\"}">>,
    {ok, #{} = Result} = kura_types:load({embed, embeds_one, kura_test_address}, Json),
    ?assertEqual(<<"Main St">>, maps:get(street, Result)),
    ?assertEqual(<<"NY">>, maps:get(city, Result)).

load_embed_one_from_map_test() ->
    Map = #{<<"street">> => <<"Main St">>, <<"city">> => <<"NY">>},
    {ok, #{} = Result} = kura_types:load({embed, embeds_one, kura_test_address}, Map),
    ?assertEqual(<<"Main St">>, maps:get(street, Result)).

load_embed_one_invalid_json_test() ->
    ?assertMatch({error, _}, kura_types:load({embed, embeds_one, kura_test_address}, <<"[1,2]">>)).

load_embed_many_from_binary_test() ->
    Json = <<"[{\"label\":\"a\",\"weight\":1},{\"label\":\"b\",\"weight\":2}]">>,
    {ok, [#{} = First | _] = Result} = kura_types:load({embed, embeds_many, kura_test_label}, Json),
    ?assertEqual(2, length(Result)),
    ?assertEqual(<<"a">>, maps:get(label, First)).

load_embed_many_from_list_test() ->
    List = [#{<<"label">> => <<"a">>, <<"weight">> => 1}],
    {ok, [#{} = First | _] = Result} = kura_types:load({embed, embeds_many, kura_test_label}, List),
    ?assertEqual(1, length(Result)),
    ?assertEqual(<<"a">>, maps:get(label, First)).

load_embed_many_invalid_json_test() ->
    ?assertMatch(
        {error, _}, kura_types:load({embed, embeds_many, kura_test_label}, <<"{\"a\":1}">>)
    ).

load_error_unknown_type_test() ->
    ?assertMatch({error, _}, kura_types:load(integer, <<"hello">>)).

%%----------------------------------------------------------------------
%% embed dump through kura_types
%%----------------------------------------------------------------------

dump_embed_one_test() ->
    Val = #{street => <<"Main St">>, city => <<"NY">>, zip => <<"10001">>},
    {ok, Json} = kura_types:dump({embed, embeds_one, kura_test_address}, Val),
    ?assert(is_binary(Json)),
    {ok, #{} = Decoded} = kura_types:load(jsonb, Json),
    ?assertEqual(<<"Main St">>, maps:get(<<"street">>, Decoded)).

dump_embed_many_test() ->
    Val = [#{label => <<"a">>, weight => 1}, #{label => <<"b">>, weight => 2}],
    {ok, Json} = kura_types:dump({embed, embeds_many, kura_test_label}, Val),
    ?assert(is_binary(Json)),
    {ok, [_ | _] = Decoded} = kura_types:load(jsonb, Json),
    ?assertEqual(2, length(Decoded)).

%%----------------------------------------------------------------------
%% Error messages name the type, never the value
%%----------------------------------------------------------------------

vector_type_errors_test_() ->
    [
        ?_assertEqual({error, ~"cannot cast to vector"}, kura_types:cast({vector, 3}, ~"1,2,3")),
        ?_assertEqual({error, ~"cannot dump vector"}, kura_types:dump({vector, 3}, ~"1,2,3")),
        ?_assertEqual({error, ~"cannot load vector"}, kura_types:load({vector, 3}, 42)),
        ?_assertEqual(
            {error, ~"cannot use vector as an encrypted inner type"},
            kura_types:cast({encrypted, {vector, 3}}, [1, 2, 3])
        )
    ].

encrypted_type_errors_test_() ->
    [
        ?_assertError(
            {kura_crypto, malformed_frame},
            kura_types:load({array, {encrypted, string}}, ~"secret-value")
        ),
        ?_assertEqual(
            {error, ~"cannot load array_string"}, kura_types:load({array, string}, ~"plain")
        ),
        ?_assertEqual(
            {error, ~"cannot cast to array_encrypted_string"},
            kura_types:cast({array, {encrypted, string}}, ~"secret-value")
        ),
        ?_assertEqual(
            {error, ~"cannot dump array_encrypted_string"},
            kura_types:dump({array, {encrypted, string}}, ~"secret-value")
        )
    ].

encrypted_options_form_errors_test() ->
    V2 = kura_test_enc_v2_schema:v2_type(),
    ?assertError({kura_crypto, malformed_frame}, kura_types:load({array, V2}, ~"secret-value")).

cast_utc_datetime_applies_the_offset_test_() ->
    [
        ?_assertEqual({ok, Expected}, kura_types:cast(utc_datetime, V))
     || {V, Expected} <- [
            {~"2024-01-01T10:00:00+02:00", {{2024, 1, 1}, {8, 0, 0}}},
            {~"2024-01-01T10:00:00-05:00", {{2024, 1, 1}, {15, 0, 0}}},
            {~"2024-01-01T10:00:00+0530", {{2024, 1, 1}, {4, 30, 0}}},
            {~"2024-01-01T10:00:00+01", {{2024, 1, 1}, {9, 0, 0}}},
            {~"2024-01-01T01:00:00+02:00", {{2023, 12, 31}, {23, 0, 0}}},
            {~"2024-01-01 10:00:00.250+02:00", {{2024, 1, 1}, {8, 0, 0}}},
            {~"2024-01-01T10:00:00Z", {{2024, 1, 1}, {10, 0, 0}}},
            {~"2024-01-01T10:00:00+23:59", {{2023, 12, 31}, {10, 1, 0}}},
            {~"2024-01-01T10:00:00-00:59", {{2024, 1, 1}, {10, 59, 0}}},
            {~"2024-01-01T1:2", {{2024, 1, 1}, {1, 2, 0}}},
            {~"2024-01-01T1:2+01", {{2024, 1, 1}, {0, 2, 0}}}
        ]
    ].

cast_accepts_a_fraction_of_up_to_nine_digits_test_() ->
    [
        ?_assertEqual({ok, {{2024, 1, 1}, {10, 0, 0}}}, kura_types:cast(utc_datetime, V))
     || V <- [~"2024-01-01T10:00:00.123456789Z", ~"2024-01-01T10:00:00.Z"]
    ] ++ [?_assertEqual({ok, {10, 0, 0}}, kura_types:cast(time, ~"10:00:00.123456789"))].

cast_refuses_a_fraction_over_nine_digits_test_() ->
    [
        ?_assertMatch(
            {error, _}, kura_types:cast(utc_datetime, ~"2024-01-01T10:00:00.1234567890Z")
        ),
        ?_assertMatch({error, _}, kura_types:cast(time, ~"10:00:00.1234567890")),
        ?_assertMatch(
            {error, _}, kura_types:cast(naive_datetime, ~"2024-01-01 10:00:00.0000000000")
        )
    ].

%% A long fraction is refused by its size, before any per-digit work.
cast_refuses_a_large_fraction_cheaply_test() ->
    Frac = binary:copy(~"1", 8 * 1024 * 1024),
    Input = <<"2024-01-01T10:00:00.", Frac/binary, "Z">>,
    erlang:garbage_collect(),
    {memory, Before} = process_info(self(), memory),
    ?assertMatch({error, _}, kura_types:cast(utc_datetime, Input)),
    {memory, After} = process_info(self(), memory),
    ?assert(After - Before < 1024 * 1024).

cast_refuses_a_malformed_offset_or_fraction_test_() ->
    [
        ?_assertMatch({error, _}, kura_types:cast(Type, V))
     || {Type, V} <- [
            {utc_datetime, ~"2024-01-01T10:00:00+24:00"},
            {utc_datetime, ~"2024-01-01T10:00:00.5a"},
            {time, ~"1"}
        ]
    ].

cast_naive_datetime_and_time_keep_the_wall_clock_test_() ->
    [
        ?_assertEqual(
            {ok, {{2024, 1, 1}, {10, 0, 0}}},
            kura_types:cast(naive_datetime, ~"2024-01-01T10:00:00+02:00")
        ),
        ?_assertEqual({ok, {10, 0, 0}}, kura_types:cast(time, ~"10:00:00+02:00")),
        ?_assertEqual({ok, {24, 0, 0}}, kura_types:cast(time, ~"24:00:00"))
    ].

-define(USEC, 1797667200123456).

cast_utc_datetime_usec_test_() ->
    [
        ?_assertEqual({ok, ?USEC}, kura_types:cast(utc_datetime_usec, ?USEC)),
        ?_assertEqual(
            {ok, ?USEC}, kura_types:cast(utc_datetime_usec, ~"2026-12-19T09:00:00.123456+01:00")
        ),
        ?_assertEqual(
            {ok, 1797670800120000}, kura_types:cast(utc_datetime_usec, ~"2026-12-19T09:00:00.12Z")
        ),
        ?_assertEqual(
            {ok, 1797670800000000}, kura_types:cast(utc_datetime_usec, ~"2026-12-19 09:00:00")
        ),
        ?_assertEqual(
            {ok, 1797670800000000},
            kura_types:cast(utc_datetime_usec, {{2026, 12, 19}, {9, 0, 0}})
        ),
        ?_assertEqual({ok, -1}, kura_types:cast(utc_datetime_usec, ~"1969-12-31T23:59:59.999999Z")),
        ?_assertEqual(
            {ok, 1797724800000000}, kura_types:cast(utc_datetime_usec, ~"2026-12-19T24:00:00Z")
        )
    ].

cast_utc_datetime_usec_refuses_test_() ->
    [
        ?_assertEqual(
            {error, ~"has more than microsecond precision"},
            kura_types:cast(utc_datetime_usec, ~"2026-12-19T09:00:00.1234567Z")
        ),
        ?_assertMatch({error, _}, kura_types:cast(utc_datetime_usec, ~"2026-12-19T09:00:00.Z")),
        ?_assertMatch({error, _}, kura_types:cast(utc_datetime_usec, ~"2026-12-19T09:00.5Z")),
        ?_assertMatch({error, _}, kura_types:cast(utc_datetime_usec, ~"2026-12-19T24:00:00.1Z")),
        ?_assertMatch({error, _}, kura_types:cast(utc_datetime_usec, ~"2026-02-30T00:00:00Z")),
        ?_assertMatch({error, _}, kura_types:cast(utc_datetime_usec, ~"2026-12-19T09:00:00.1a")),
        ?_assertMatch(
            {error, _}, kura_types:cast(utc_datetime_usec, {{2026, 2, 30}, {0, 0, 0}})
        ),
        ?_assertMatch(
            {error, _}, kura_types:cast(utc_datetime_usec, {{2026, 1, 1}, {25, 0, 0}})
        ),
        ?_assertMatch({error, _}, kura_types:cast(utc_datetime_usec, 1.5))
    ].

dump_and_load_utc_datetime_usec_test_() ->
    [
        ?_assertEqual({ok, ?USEC}, kura_types:dump(utc_datetime_usec, ?USEC)),
        ?_assertEqual(
            {ok, 1797670800000000},
            kura_types:dump(utc_datetime_usec, {{2026, 12, 19}, {9, 0, 0}})
        ),
        ?_assertMatch({error, _}, kura_types:dump(utc_datetime_usec, ~"2026-12-19T09:00:00Z")),
        ?_assertEqual({ok, ?USEC}, kura_types:load(utc_datetime_usec, ?USEC)),
        ?_assertEqual(~"TIMESTAMPTZ", kura_types:to_pg_type(utc_datetime_usec))
    ].

utc_datetime_usec_range_and_length_test_() ->
    Long = <<"2026-12-19T", (binary:copy(~":", 100000))/binary, ".1">>,
    [
        ?_assertEqual(
            {ok, -62135596800000000}, kura_types:cast(utc_datetime_usec, ~"0001-01-01T00:00:00Z")
        ),
        ?_assertEqual(
            {ok, 253402300799999999},
            kura_types:cast(utc_datetime_usec, ~"9999-12-31T23:59:59.999999Z")
        ),
        ?_assertEqual(
            {error, ~"is out of range"},
            kura_types:cast(utc_datetime_usec, ~"9999-12-31T23:59:59.999999-01:00")
        ),
        ?_assertEqual({error, ~"is out of range"}, kura_types:cast(utc_datetime_usec, 1 bsl 100)),
        ?_assertEqual(
            {error, ~"is out of range"}, kura_types:cast(utc_datetime_usec, erlang:system_time())
        ),
        ?_assertEqual({error, ~"is out of range"}, kura_types:dump(utc_datetime_usec, 1 bsl 100)),
        ?_assertEqual(
            {error, ~"is not a valid datetime"}, kura_types:cast(utc_datetime_usec, Long)
        ),
        ?_assertEqual({error, ~"is not a valid datetime"}, kura_types:cast(utc_datetime, Long)),
        ?_assertEqual(
            {error, ~"is not a valid time"}, kura_types:cast(time, binary:copy(~":", 100))
        )
    ].

load_keeps_integers_out_of_seconds_types_test_() ->
    [
        ?_assertMatch({error, _}, kura_types:load(utc_datetime, ?USEC)),
        ?_assertMatch({error, _}, kura_types:load(naive_datetime, ?USEC)),
        ?_assertMatch({error, _}, kura_types:load(time, 3723000001)),
        ?_assertEqual({ok, 1999}, kura_types:load({custom, kura_test_money_type}, 1999))
    ].
