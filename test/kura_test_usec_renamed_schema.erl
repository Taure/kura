-module(kura_test_usec_renamed_schema).
-behaviour(kura_schema).

-include("kura.hrl").

-export([table/0, fields/0]).

table() -> ~"usec_renamed".

fields() ->
    [
        #kura_field{name = id, type = id, primary_key = true, nullable = false},
        #kura_field{name = occurred_at, column = ~"occurred", type = utc_datetime_usec},
        #kura_field{name = seen_at, column = ~"seen", type = utc_datetime}
    ].
