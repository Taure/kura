-module(kura_test_usec_schema).
-behaviour(kura_schema).

-include("kura.hrl").

-export([table/0, fields/0]).

table() -> ~"usec_events".

fields() ->
    [
        #kura_field{name = id, type = id, primary_key = true, nullable = false},
        #kura_field{name = occurred_at, type = utc_datetime_usec},
        #kura_field{name = seen_at, type = utc_datetime},
        #kura_field{name = local_at, type = naive_datetime},
        #kura_field{name = day_time, type = time},
        #kura_field{name = moments, type = {array, utc_datetime_usec}},
        #kura_field{name = inserted_at, type = utc_datetime_usec},
        #kura_field{name = updated_at, type = utc_datetime},
        #kura_field{name = deleted_at, type = utc_datetime_usec}
    ].
