# Configuration

Configure repos under the `kura` app env. Each repo is a map keyed by
its module name; pick a backend package and Kura starts the configured
pool at app boot, populating `dialect`, `pool_module`, and `driver_module`
from the aggregator automatically.

```erlang
%% sys.config — single Postgres repo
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

```erlang
%% sys.config — single SQLite repo
[{kura, [
    {repos, #{
        my_repo => #{
            backend => kura_backend_sqlite,
            database => <<"my_app.db">>,   %% or <<":memory:">>
            pool_size => 4
        }
    }}
]}].
```

```erlang
%% sys.config — Postgres primary + SQLite analytics
[{kura, [
    {repos, #{
        my_repo => #{
            backend => kura_backend_postgres,
            host => "localhost",
            database => "main",
            user => "postgres",
            pool_size => 10
        },
        analytics_repo => #{
            backend => kura_backend_sqlite,
            database => <<":memory:">>
        }
    }}
]}].
```

Each repo module declares itself in code:

```erlang
-module(my_repo).
-behaviour(kura_repo).
-export([otp_app/0]).
otp_app() -> my_app.
```

Queries through `my_repo` emit Postgres SQL; queries through
`analytics_repo` emit SQLite SQL. The query cache is keyed on
`{Repo, Tenant, Shape}` so neither dialects nor tenants share entries.
The shape is the query with its bound values taken out, so
`get(User, Id)` holds one entry however many ids it is called with. An
`in` list is one shape per list length. Two settings bound the table,
both counted in words:

| Setting | Default | Effect |
| --- | --- | --- |
| `query_cache_max_memory` | `8000000` (~64 MB) | cache is dropped wholesale once the table exceeds this |
| `query_cache_max_entry_size` | `4096` | a single entry larger than this is never cached |

Lower `query_cache_max_entry_size` if callers build `in` filters from
user-supplied lists and you want them kept out of the cache entirely.
`kura_query_cache:flush/0` drops every entry; call it if you swap a
repo's dialect at runtime, since the dialect is not part of the key.

UUID primary keys are auto-generated on insert when no value is
provided. The default is **UUIDv4** (random) - secure by default, since
a v4 key discloses nothing about the row. Set `uuid_version => v7` in a
repo's config to use time-ordered UUIDv7 for better index locality; note
that a v7 key embeds its creation timestamp, so avoid it for keys exposed
in URLs or public APIs. A schema's own `generate_id/0` callback still
takes precedence over both.

## Read replicas

A replica is just another repo pointed at a read replica. Mark it
`read_only => true` so writes are refused, and list it under the
primary's `replicas` so the primary can hand it out:

```erlang
{repos, #{
    my_repo => #{backend => kura_backend_postgres, host => "primary", replicas => [my_repo_ro]},
    my_repo_ro => #{backend => kura_backend_postgres, host => "replica", read_only => true}
}}
```

`read_only => true` makes every write (insert/update/delete and the
bulk and soft-delete variants) return `{error, read_only}`. Routing is
explicit - pick a replica per read and own read-after-write yourself:

```erlang
Replica = kura_repo:replica(my_repo),   %% a replica repo, or my_repo if none
{ok, Rows} = kura_repo_worker:all(Replica, Q).
```

There is no automatic write/read split - reads go to whichever repo you
call, so a read that must see a just-written row should use the primary.
The guard covers the changeset write API; raw SQL via `query/3` is not
guarded, so a raw write on a replica is rejected by PostgreSQL itself.

`read_only` and `replicas` are read when the repo's pool starts. Changing
them at runtime takes effect after `kura_repo_worker:start/1` is called
again for that repo.

<details>
<summary>Legacy v1.x config forms (still supported)</summary>

The flat single-repo form:

```erlang
[{kura, [
    {repo, my_repo},
    {backend, kura_backend_postgres},
    {host, "localhost"},
    {port, 5432},
    {database, "my_app_dev"},
    {user, "postgres"},
    {password, "postgres"},
    {pool_size, 10}
]}].
```

The per-app form:

```erlang
[{my_app, [
    {my_repo, #{
        backend => kura_backend_postgres,
        database => ~"my_app_dev",
        host => ~"localhost",
        port => 5432,
        user => ~"postgres",
        password => ~"postgres",
        pool_size => 10
    }}
]}].
```

In the per-app form the settings go to the backend's pool as written, and
the pool applies its own defaults. kura_postgres needs `user`, and defaults
`database` to it. The flat form on Postgres still gets `user` and `database`
set to `"postgres"` when it leaves them out, with a deprecation warning;
kura 3.0 drops that, so set both.

The per-app form requires the consuming app to call `kura_repo_worker:start(my_repo)`
manually. The `{repos, #{...}}` form (above) is preferred for new
projects - single-repo today, no rewrite when you add a second backend.
</details>

Migrations are discovered automatically from compiled modules implementing the `kura_migration` behaviour.

Optional telemetry/logging config:

```erlang
[{kura, [
    {log, true}  %% true | {M, F} | false (default)
]}].
```

## Redacting sensitive fields

A schema lists the fields whose values must stay out of telemetry, the
query log and the audit log with the optional `redact/0` callback.
Encrypted fields are redacted without being listed.

```erlang
redact() -> [password_hash, reset_token].
```

`kura_redact:record/2` and `kura_redact:changeset/1` give you a copy that
is safe to log. See `kura_redact` and the
[telemetry guide](telemetry.md#redacted-fields) for what is
replaced where.

Raw SQL is reported as written. Pass `#{sensitive => true}` to
`kura_repo_worker:query/4` to redact its parameters. A failed statement's
error is reported to telemetry without its message and detail, which can
quote row values; `{telemetry_error_detail, true}` reports the whole error
for statements on schemas without redacted fields. A failed insert or
update kura maps to no field gets `database error <code>` on `base`, never
the database's message, and `database error` when the error has no code.
An `{error, Reason}` returned by a query or a bulk write is the driver's
error, unchanged: log its `code`.

## Defaults that change in 3.0

These settings are unset by default. Unset, each keeps its 2.x behaviour
and logs one warning per boot, the first time what it governs is used. A
setting given either value is a decision and logs nothing. Set them now.

| Setting | Unset in 2.x | 3.0 default | Effect |
| --- | --- | --- | --- |
| `max_page_size` | not capped | `1000` | largest `page_size` / `limit` `kura_paginator` accepts; see the [pagination guide](pagination.md) |
| `encryption_write_format` | writes `v1` | `v2` | frame version new encrypted values are written in; v2 binds a value to its column. See [Encryption at rest](encryption.md) |
| `require_tenant` | as `false` | planned: `true` on a repo that declares a tenancy strategy, which 2.x has no way to declare, and `false` on any other | a query or changeset write in a process with no tenant raises instead of running unscoped; set it for a repo in the repo's config, or here for every repo that sets none. See [Multitenancy](multitenancy.md#requiring-a-tenant) |
| `strict_assoc_cast` | as `false` | `true` | `cast_assoc`, `cast_embed` and `put_assoc` of a raw map must name the child fields params may set (`cast` or `with`); see [Nested Changesets](cast_assoc.md) |
| `raw_row_binary_keys` | as `false` | `true` | every key of a row read without a schema, from `kura_repo_worker:query/3,4` or a query `from` a table name, is the column's name as a binary; unset or `false`, a key is an atom where that atom exists in the VM, so its type depends on what is loaded. `query/4` with `#{keys => binary}` asks for binary keys per call |
| `strict_locks` | as `false` | `true` | `kura_query:lock/2` refuses lock text it cannot read instead of writing it into the statement; see the [query builder guide](query-builder.md) |

kura reads these, and `telemetry_error_detail`, when it starts, and does
not start with a value it cannot read: the error names the setting.
