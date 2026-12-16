# Kura

<p align="center">
  <img src="priv/kura.png" alt="Kura" width="600" />
</p>

<p align="center">
  <a href="https://hex.pm/packages/kura"><img src="https://img.shields.io/hexpm/v/kura.svg" alt="Hex version" /></a>
  <a href="https://hexdocs.pm/kura"><img src="https://img.shields.io/badge/hex-docs-purple.svg" alt="Hex docs" /></a>
  <a href="https://github.com/Taure/kura/actions/workflows/ci.yml"><img src="https://github.com/Taure/kura/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/hexpm/l/kura.svg" alt="License" /></a>
</p>

**A database layer for Erlang.** Schemas, changesets, a composable query
builder, migrations and associations, written in plain Erlang for OTP. If
you have used Ecto, you already know the shape of it.

```erlang
CS = kura_changeset:cast(user, #{}, Params, [name, email]),
CS1 = kura_changeset:validate_required(CS, [name, email]),
{ok, User} = kura_repo_worker:insert(my_repo, CS1),

Q = kura_query:from(post),
Q1 = kura_query:where(Q, {author_id, maps:get(id, User)}),
Q2 = kura_query:preload(kura_query:order_by(Q1, [{inserted_at, desc}]), [comments]),
{ok, Posts} = kura_repo_worker:all(my_repo, Q2).
```

## Why Kura

- **Parameterized by construction.** The query builder binds values as
  parameters and never interpolates them into SQL text.
- **One API, two databases.** PostgreSQL through
  [kura_postgres](https://github.com/Taure/kura_postgres), SQLite through
  [kura_sqlite](https://github.com/Taure/kura_sqlite), chosen per repo. One
  app can run both side by side.
- **Encryption at rest, built in.** `{encrypted, Type}` fields with
  AES-256-GCM, key rotation without backfills, column binding, and
  deterministic mode for equality lookups and unique indexes.
- **Migrations written for you.** [rebar3_kura](https://github.com/Taure/rebar3_kura)
  diffs your schemas on `rebar3 compile` and generates the migration.
  The migrator warns about operations that break a rolling deployment.
- **Multitenancy that fails closed.** Schema prefix or tenant attribute,
  and `require_tenant` makes an unscoped query raise instead of reading
  every tenant's rows.
- **Observable without leaking.** Telemetry events for every query,
  OpenTelemetry spans through
  [opentelemetry_kura](https://github.com/Taure/opentelemetry_kura), and
  redaction that keeps sensitive fields out of logs, traces and the audit
  trail.

## Installation

Add Kura and one backend to `rebar.config`:

```erlang
{deps, [kura, kura_postgres]}.   %% or kura_sqlite
```

Configure a repo in `sys.config`. Kura starts its pool when the `kura`
application boots:

```erlang
[{kura, [
    {repos, #{
        my_repo => #{
            backend => kura_backend_postgres,
            host => "localhost",
            port => 5432,
            database => "my_app_dev",
            user => "postgres",
            password => "postgres",
            pool_size => 10
        }
    }}
]}].
```

Every key, SQLite, multiple repos and read replicas are in the
[configuration guide](guides/configuration.md).

## Quick start

### 1. A repo

```erlang
-module(my_repo).
-behaviour(kura_repo).
-export([otp_app/0]).

otp_app() -> my_app.
```

### 2. A schema

```erlang
-module(user).
-behaviour(kura_schema).
-include_lib("kura/include/kura.hrl").
-export([table/0, fields/0]).

table() -> ~"users".

fields() ->
    [
        #kura_field{name = id, type = id, primary_key = true, nullable = false},
        #kura_field{name = name, type = string, nullable = false},
        #kura_field{name = email, type = string, nullable = false},
        #kura_field{name = age, type = integer},
        #kura_field{name = inserted_at, type = utc_datetime},
        #kura_field{name = updated_at, type = utc_datetime}
    ].
```

### 3. A migration

With [rebar3_kura](https://github.com/Taure/rebar3_kura) this file is
generated from the schema. By hand it looks like this:

```erlang
-module(m20250115120000_create_users).
-behaviour(kura_migration).
-include_lib("kura/include/kura.hrl").
-export([up/0, down/0]).

up() ->
    [{create_table, ~"users", [
        #kura_column{name = id, type = id, primary_key = true, nullable = false},
        #kura_column{name = name, type = string, nullable = false},
        #kura_column{name = email, type = string, nullable = false},
        #kura_column{name = age, type = integer},
        #kura_column{name = inserted_at, type = utc_datetime},
        #kura_column{name = updated_at, type = utc_datetime}
    ]},
    {create_index, ~"users", [email], #{unique => true}}].

down() ->
    [{drop_index, ~"users_email_index"},
     {drop_table, ~"users"}].
```

```erlang
{ok, _Versions} = kura_migrator:migrate(my_repo).
```

### 4. Write and read

```erlang
Params = #{~"name" => ~"Alice", ~"email" => ~"alice@example.com", ~"age" => ~"34"},
CS = kura_changeset:cast(user, #{}, Params, [name, email, age]),
CS1 = kura_changeset:validate_required(CS, [name, email]),
CS2 = kura_changeset:validate_format(CS1, email, ~"@"),
{ok, Alice} = kura_repo_worker:insert(my_repo, CS2),

{ok, Alice} = kura_repo_worker:get(my_repo, user, maps:get(id, Alice)),

Q = kura_query:from(user),
Q1 = kura_query:where(Q, {'or', [{age, '>=', 18}, {name, ilike, ~"a%"}]}),
Q2 = kura_query:limit(kura_query:order_by(Q1, [{name, asc}]), 10),
{ok, Users} = kura_repo_worker:all(my_repo, Q2),

Update = kura_changeset:cast(user, Alice, #{~"age" => 35}, [age]),
{ok, _} = kura_repo_worker:update(my_repo, Update).
```

A failed validation, or a violated constraint the changeset knows about
(unique indexes declared on the schema are registered for you), comes back
as `{error, Changeset}` with the errors on it.

The [getting started guide](guides/getting-started.md) walks through
this end to end.

## What's in the box

| | |
|---|---|
| **Modelling** | [Schemas and types](guides/types.md) · [Associations](guides/associations.md) · [Embedded schemas](guides/embedded-schemas.md) · [Enums](guides/enums.md) · composite primary and foreign keys |
| **Writing** | [Changesets](guides/changesets.md) · [Schemaless changesets](guides/schemaless-changesets.md) · [Nested changesets](guides/cast_assoc.md) · [Multi](guides/multi.md) · [Optimistic locking](guides/optimistic-locking.md) · [Lifecycle hooks](guides/lifecycle-hooks.md) · upserts · bulk writes · soft delete |
| **Reading** | [Query builder](guides/query-builder.md) (joins, subqueries, CTEs, unions, window functions, full-text search, pgvector) · [Pagination](guides/pagination.md) · [Streaming](guides/streaming.md) · preloading |
| **Schema changes** | [Migrations](guides/migrations.md) · [Constraints and indexes](guides/constraints-and-indexes.md) · [Rolling deployments](guides/rolling_deployments.md) |
| **Security** | [Encryption at rest](guides/encryption.md) · [Multitenancy](guides/multitenancy.md) · [Audit trail](guides/audit-trail.md) · field redaction |
| **Operations** | [Configuration](guides/configuration.md) · [Telemetry](guides/telemetry.md) · [Testing with the sandbox](guides/testing.md) · read replicas |

Coming from Elixir? [Coming from Ecto](guides/coming-from-ecto.md) maps
every Ecto concept to its Kura equivalent.

## Ecosystem

| Package | What it does |
|---|---|
| [kura_postgres](https://github.com/Taure/kura_postgres) | PostgreSQL backend, on the [minato](https://github.com/Taure/minato) driver |
| [kura_sqlite](https://github.com/Taure/kura_sqlite) | SQLite backend, on esqlite |
| [rebar3_kura](https://github.com/Taure/rebar3_kura) | Generates migrations from schema changes; generates schemas from an existing database |
| [opentelemetry_kura](https://github.com/Taure/opentelemetry_kura) | OpenTelemetry spans for every query |
| [pet_store](https://github.com/Taure/pet_store) | A sample REST API built with Kura and [Nova](https://github.com/novaframework/nova) |

## Requirements

- Erlang/OTP 28 or later
- PostgreSQL 14 to 18 (each tested in CI) or SQLite 3.35 or later

## Upgrading

[Upgrading](guides/upgrading.md) lists what to do after each release.
Five settings change default in 3.0. Each one logs a warning until you
set it; the [configuration guide](guides/configuration.md) lists them.

## Security

Report a vulnerability privately through the repository's Security tab.
[SECURITY.md](SECURITY.md) has the supported versions and what is in scope.

## License

MIT. See [LICENSE](LICENSE).
