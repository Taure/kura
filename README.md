# Kura

<p align="center"><img src="priv/kura.png" alt="Kura" width="600" /></p>

<p align="center">
  <a href="https://hex.pm/packages/kura"><img src="https://img.shields.io/hexpm/v/kura.svg" alt="Hex version" /></a>
  <a href="https://hexdocs.pm/kura"><img src="https://img.shields.io/badge/hex-docs-purple.svg" alt="Hex docs" /></a>
  <a href="https://github.com/Taure/kura/actions/workflows/ci.yml"><img src="https://github.com/Taure/kura/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/hexpm/l/kura.svg" alt="License" /></a>
</p>

Kura is a database layer for Erlang that maps schemas to PostgreSQL or SQLite tables, validates writes with changesets and builds queries as plain data.

## What is Kura?

Kura gives an Erlang application schemas, changesets, a composable query
builder, associations and migrations, the same shape Ecto has in Elixir.
It is plain Erlang on OTP with `telemetry` as its only runtime dependency,
and reaches the database through a backend package:
[kura_postgres](https://github.com/Taure/kura_postgres) or
[kura_sqlite](https://github.com/Taure/kura_sqlite).

```erlang
-module(my_user).
-behaviour(kura_schema).
-include_lib("kura/include/kura.hrl").
-export([table/0, fields/0, create/1, adults/0]).

table() -> ~"users".

fields() ->
    [#kura_field{name = id, type = id, primary_key = true},
     #kura_field{name = email, type = string, nullable = false},
     #kura_field{name = age, type = integer}].

create(Params) ->
    CS = kura_changeset:cast(?MODULE, #{}, Params, [email, age]),
    CS1 = kura_changeset:validate_required(CS, [email]),
    kura_repo_worker:insert(my_repo, kura_changeset:validate_format(CS1, email, ~"@")).

adults() ->
    Q = kura_query:where(kura_query:from(?MODULE), {age, '>=', 18}),
    kura_repo_worker:all(my_repo, kura_query:order_by(Q, [{email, asc}])).
```

## Quick start

1. Add Kura, a backend and the migration generator to `rebar.config`, and
   list `kura` and `kura_postgres` in your app's `applications`:

   ```erlang
   {deps, [kura, kura_postgres]}.
   {project_plugins, [rebar3_kura]}.
   {provider_hooks, [{pre, [{compile, {kura, compile}}]}]}.
   ```

2. Add a repo module and its config in `sys.config`. Kura starts the pool
   when it boots:

   ```erlang
   -module(my_repo).
   -behaviour(kura_repo).
   -export([otp_app/0]).

   otp_app() -> my_app.
   ```

   ```erlang
   [{kura, [{repos, #{my_repo => #{backend => kura_backend_postgres,
                                   host => "localhost", database => "my_app_dev",
                                   user => "postgres", password => "postgres"}}}]}].
   ```

3. Add the `my_user` schema above and run
   `rebar3 shell --config config/sys.config`. Compiling
   writes `src/migrations/m<timestamp>_create_users.erl` from the schema.
   Then:

   ```erlang
   {ok, _} = kura_migrator:migrate(my_repo),
   {ok, _} = my_user:create(#{~"email" => ~"ada@example.com", ~"age" => 36}),
   {ok, Adults} = my_user:adults().
   ```

## Why Kura

- **Erlang first** - records, functions and `~"..."` strings, no macros and
  no Elixir runtime.
- **PostgreSQL and SQLite** - one API, a backend chosen per repo; one
  application can run both.
- **Parameterized by construction** - values are bound as parameters and
  never written into the SQL text.
- **Encryption at rest** - `{encrypted, Type}` fields with AES-256-GCM, key
  rotation, and a deterministic mode for equality lookups.
- **Multitenancy that fails closed** - schema prefix or tenant attribute,
  and `require_tenant` makes an unscoped query raise.
- **Migrations from your schemas** - [rebar3_kura](https://github.com/Taure/rebar3_kura)
  diffs schemas on compile and writes the migration; the migrator warns
  about operations that break a rolling deployment.
- **Observable** - a telemetry event per query, OpenTelemetry spans through
  [opentelemetry_kura](https://github.com/Taure/opentelemetry_kura), and
  redaction that keeps sensitive fields out of logs and traces.

## Documentation

- [Getting started](https://hexdocs.pm/kura/getting-started.html),
  [Migrating from Ecto](https://hexdocs.pm/kura/migrating-from-ecto.html), and
  [pet_store](https://github.com/Taure/pet_store), a sample REST API on
  [Nova](https://github.com/novaframework/nova)
- [Changesets](https://hexdocs.pm/kura/changesets.html),
  [Query builder](https://hexdocs.pm/kura/query-builder.html),
  [Associations](https://hexdocs.pm/kura/associations.html),
  [Migrations](https://hexdocs.pm/kura/migrations.html)
- [Encryption at rest](https://hexdocs.pm/kura/encryption.html),
  [Multitenancy](https://hexdocs.pm/kura/multitenancy.html),
  [Telemetry](https://hexdocs.pm/kura/telemetry.html),
  [Testing](https://hexdocs.pm/kura/testing.html)
- [Configuration](https://hexdocs.pm/kura/configuration.html),
  [Upgrading](https://hexdocs.pm/kura/upgrading.html),
  [Compatibility](https://hexdocs.pm/kura/compatibility.html)
  (supported OTP and database versions, what a version number promises)

Report a vulnerability privately through the repository's Security tab;
see [SECURITY.md](SECURITY.md).

## License

MIT. See [LICENSE](LICENSE).
