# Getting Started

## Installation

Add kura and one backend to your `rebar.config` dependencies:

```erlang
{deps, [
    kura,
    kura_postgres   %% or kura_sqlite
]}.
```

Kura holds the schemas, changesets, queries and migrations; the backend
holds the driver and the SQL dialect. Without a backend there is nothing
to connect to.

## Define a Schema

Create a schema module that implements the `kura_schema` behaviour:

```erlang
-module(my_user).
-behaviour(kura_schema).
-include_lib("kura/include/kura.hrl").

-export([table/0, fields/0]).

table() -> ~"users".

fields() ->
    [#kura_field{name = id, type = id, primary_key = true},
     #kura_field{name = name, type = string},
     #kura_field{name = email, type = string},
     #kura_field{name = inserted_at, type = utc_datetime},
     #kura_field{name = updated_at, type = utc_datetime}].
```

The [types guide](types.md) lists every field type and how it is stored
on PostgreSQL and SQLite.

## Define a Repo

Create a repo module that implements the `kura_repo` behaviour:

```erlang
-module(my_repo).
-behaviour(kura_repo).

-export([otp_app/0]).

otp_app() -> my_app.
```

Then add database configuration to your `sys.config`. Repos go under
the `{repos, #{Name => Cfg}}` map; pick a backend per repo:

```erlang
%% single Postgres repo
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
%% single SQLite repo
[{kura, [
    {repos, #{
        my_repo => #{
            backend => kura_backend_sqlite,
            database => <<"my_app.db">>,
            pool_size => 4
        }
    }}
]}].
```

```erlang
%% Postgres primary + SQLite analytics in the same app
[{kura, [
    {repos, #{
        my_repo => #{
            backend => kura_backend_postgres,
            host => "localhost",
            database => "my_app_dev",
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

Each repo module declares itself in code (`-behaviour(kura_repo)` +
`otp_app/0`). Queries through `my_repo` emit Postgres SQL; queries
through `analytics_repo` emit SQLite SQL. The query cache is keyed per
repo so the dialects never share entries. Kura starts the configured
pools automatically; UUID primary keys are auto-generated on insert
when no value is provided.

## Define a Migration

Create a migration module under `src/` (any subdirectory works, e.g. `src/migrations/`). Migrations are regular Erlang modules and must be compiled by rebar3 - files in `priv/` are not compiled and will not be discovered.

The module name must match `m<YYYYMMDDHHMMSS>_<name>`:

```erlang
-module(m20250101120000_create_users).
-behaviour(kura_migration).
-include_lib("kura/include/kura.hrl").

-export([up/0, down/0]).

up() ->
    [{create_table, ~"users", [
        #kura_column{name = id, type = id, primary_key = true},
        #kura_column{name = name, type = string, nullable = false},
        #kura_column{name = email, type = string, nullable = false},
        #kura_column{name = inserted_at, type = utc_datetime, nullable = false},
        #kura_column{name = updated_at, type = utc_datetime, nullable = false}
    ]},
    {create_index, ~"users", [email], #{unique => true}}].

down() ->
    [{drop_index, ~"users_email_index"},
     {drop_table, ~"users"}].
```

If your `rebar.config` does not already enable recursive `src/` compilation, add it so subdirectories are picked up:

```erlang
{erl_opts, [{src_dirs, [{"src", [{recursive, true}]}]}]}.
```

## Run Migrations

Once the `kura` application starts, the connection pool is up. Run pending migrations with:

```erlang
{ok, _Versions} = kura_migrator:migrate(my_repo).
```

If you start the pool manually outside of `kura_app` (for example in a test setup), use `kura_repo_worker:start/1` first.

## Basic CRUD

### Insert

```erlang
CS = kura_changeset:cast(my_user, #{}, #{~"name" => ~"Alice", ~"email" => ~"alice@example.com"}, [name, email]),
CS1 = kura_changeset:validate_required(CS, [name, email]),
{ok, User} = kura_repo_worker:insert(my_repo, CS1).
```

### Read

```erlang
%% By primary key
{ok, User} = kura_repo_worker:get(my_repo, my_user, 1),

%% By a composite primary key: pass a #{field => value} map
{ok, M} = kura_repo_worker:get(my_repo, membership, #{org_id => Org, user_id => User}),

%% All rows
{ok, Users} = kura_repo_worker:all(my_repo, kura_query:from(my_user)),

%% With conditions
Q = kura_query:where(kura_query:from(my_user), {name, ~"Alice"}),
{ok, Users} = kura_repo_worker:all(my_repo, Q).
```

### Update

```erlang
CS = kura_changeset:cast(my_user, User, #{~"name" => ~"Bob"}, [name]),
{ok, Updated} = kura_repo_worker:update(my_repo, CS).
```

### Delete

```erlang
CS = kura_changeset:cast(my_user, User, #{}, []),
{ok, Deleted} = kura_repo_worker:delete(my_repo, CS).
```

## Next steps

- [Changesets](changesets.md): validations, constraints and error handling
- [Query builder](query-builder.md): conditions, joins, aggregates and more
- [Associations](associations.md): relations and preloading
- [Migrations](migrations.md): every DDL operation, rollbacks and status
- [Testing](testing.md): the sandbox for isolated, concurrent tests
