-module(kura_test_stamp_type).
-behaviour(kura_type).

-export([cast/1, dump/1, load/1, pg_type/0]).

pg_type() -> ~"timestamptz".

cast(V) -> {ok, V}.

dump(V) -> {ok, V}.

load({{_, _, _}, {_, _, _}} = V) -> {ok, V};
load(_) -> {error, ~"expected a datetime"}.
