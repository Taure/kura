-module(kura_pool).
-moduledoc """
Pluggable connection-pool behaviour.

Each implementation manages a set of connections to a backend (Postgres,
MySQL, SQLite, an HTTP client, etc.) and exposes a uniform
checkout/checkin/give_away surface to `kura_db` and friends.

Different drivers want different pool shapes:

- Network-protocol drivers like Postgres benefit from caller-side I/O on
  the socket, so the pool just hands out a connection record and stays
  out of the way (`kura_pool_minato`, the canonical PG impl).
- gen_server-style drivers like MySQL or HTTP clients want a worker
  process the caller calls into; a gen_server-call-style pool fits.

This behaviour is the contract; implementations pick the shape that
matches their backend.

## Token vs connection

`checkout/2` returns both a `conn()` and a `token()`. The `conn()` is
what callers actually use to run work: `kura_pool_minato` hands back a
process that owns the connection and answers queries, and
`kura_pool_sqlite` hands back the esqlite connection. The `token()` is the
opaque value the caller hands back to `checkin/2`. Implementations are
free to make them the same value if they like.

`give_away/3` transfers ownership of an in-flight checkout to another
process. The new owner becomes responsible for calling `checkin/2`.
Used by sandbox test patterns: a setup process checks out a connection,
transfers it to the test process for the duration of the test, and the
teardown checks it back in.

## Example

```erlang
{ok, _Pid} = kura_pool_minato:start_pool(my_pool, #{
    host => "localhost",
    database => "my_app",
    user => "postgres",
    password => "secret",
    pool_size => 10
}),

kura_pool:with_conn(kura_pool_minato, my_pool, fun(Conn) ->
    kura_driver_minato:query_on(Conn, ~"SELECT 1", [], #{})
end).
```
""".

-export([with_conn/3, with_conn/4, stats/2]).

-export_type([name/0, opts/0, checkout_opts/0, conn/0, token/0, stats/0]).

-doc "Pool registration name. Implementation chooses the registry semantics.".
-type name() :: atom().

-doc "Implementation-specific pool options. Pass through to `start_pool/2`.".
-type opts() :: map().

-doc "Implementation-specific options for a single checkout (e.g. `#{timeout => 5000}`).".
-type checkout_opts() :: map().

-doc "Opaque per-impl connection handle the caller uses to run work.".
-type conn() :: dynamic().

-doc "Opaque per-impl token handed back to `checkin/2`.".
-type token() :: dynamic().

-doc """
Start a pool registered under `Name`.

Starting a name that is already running returns
`{error, {already_started, Pid}}` and leaves that pool as it is.
""".
-callback start_pool(name(), opts()) -> {ok, pid()} | {error, term()}.

-doc "Stop a previously-started pool.".
-callback stop_pool(name()) -> ok.

-doc "Lease a connection from the pool. Returns the conn and a checkin token.".
-callback checkout(name(), checkout_opts()) ->
    {ok, conn(), token()} | {error, term()}.

-doc "Return a leased connection to the pool.".
-callback checkin(name(), token()) -> ok.

-doc """
Transfer ownership of a checked-out connection to another process.

The new owner becomes responsible for calling `checkin/2`. `GiftData` is
delivered as a message to `NewOwner` if the underlying pool supports
it; otherwise it is silently dropped.
""".
-callback give_away(token(), pid(), term()) -> ok | {error, term()}.

-doc """
A pool's current occupancy, as `stats/2` returns it.

- `size`: the most connections the pool will hold.
- `idle`: connections open and free to check out.
- `in_use`: connections checked out.
- `waiting`: callers queued for a connection. Always `0` for a pool that
  refuses a checkout when it has no connection free, rather than queueing.

`idle + in_use =< size`: a connection still opening counts in neither.

Later versions may add optional keys, so match the keys you read with `:=`
and do not compare whole maps. Each call sends one message to the pool
process: this is for monitoring, not for use on every query.
""".
-type stats() :: #{
    size := non_neg_integer(),
    idle := non_neg_integer(),
    in_use := non_neg_integer(),
    waiting := non_neg_integer()
}.

-doc "Optional. Resize a running pool to `Size` connections.".
-callback resize(name(), pos_integer()) -> ok | {error, term()}.

-doc """
Optional. Report the occupancy of the pool registered under `Name`.

A pool that is not running returns `{error, Reason}`.
""".
-callback stats(name()) -> {ok, stats()} | {error, term()}.

-optional_callbacks([resize/2, stats/1]).

-doc """
Report the occupancy of the pool `Name` run by the implementation `Mod`.

Returns `{error, not_supported}` for a pool module that does not report
statistics, one that does not implement the optional `stats/1` callback.
""".
-spec stats(module(), name()) -> {ok, stats()} | {error, term()}.
stats(Mod, Name) ->
    _ = code:ensure_loaded(Mod),
    case erlang:function_exported(Mod, stats, 1) of
        true -> Mod:stats(Name);
        false -> {error, not_supported}
    end.

-doc "Equivalent to `with_conn(Mod, Name, Fun, #{})`.".
-spec with_conn(module(), name(), fun((conn()) -> Result)) -> Result | {error, term()}.
with_conn(Mod, Name, Fun) ->
    with_conn(Mod, Name, Fun, #{}).

-doc """
Lease a connection, run `Fun(Conn)`, and check it back in.

Equivalent to:
```erlang
case Mod:checkout(Name, Opts) of
    {ok, Conn, Token} ->
        try Fun(Conn) after Mod:checkin(Name, Token) end;
    {error, _} = Err ->
        Err
end.
```

Returns `{error, Reason}` if checkout fails, otherwise the value of `Fun`.
""".
-spec with_conn(module(), name(), fun((conn()) -> Result), checkout_opts()) ->
    Result | {error, term()}.
with_conn(Mod, Name, Fun, Opts) ->
    case Mod:checkout(Name, Opts) of
        {ok, Conn, Token} ->
            try
                Fun(Conn)
            after
                Mod:checkin(Name, Token)
            end;
        {error, _} = Err ->
            Err
    end.
