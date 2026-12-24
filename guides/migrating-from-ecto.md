# Migrating from Ecto

For an Elixir developer who knows Ecto and is evaluating Kura for an
Erlang codebase. The concepts carry over; the syntax is plain Erlang
functions and data instead of macros.

## Concept map

| Ecto | Kura |
| --- | --- |
| `Ecto.Schema`, `schema "users" do` | a module with `-behaviour(kura_schema)`, `table/0` and `fields/0` returning `#kura_field{}` records |
| `timestamps()` | fields named `inserted_at` and `updated_at`, stamped on insert and update; `timestamps/0` for other names |
| `Ecto.Changeset` | `kura_changeset`, working on a `#kura_changeset{}` record |
| `Ecto.Repo`, `MyApp.Repo.insert(cs)` | `kura_repo_worker:insert(my_repo, CS)`: the repo module is the first argument |
| `Ecto.Query`, `from u in User, where: ...` | `kura_query` functions on a query value; conditions are tuples such as `{age, '>', 18}` |
| `Ecto.Multi` | `kura_multi`, run with `kura_repo_worker:multi/2` |
| `Repo.transaction/1` | `kura_repo_worker:transaction/2` |
| migrations, `mix ecto.gen.migration` | `kura_migration` modules returning a list of operations, generated from schema changes by [rebar3_kura](https://github.com/Taure/rebar3_kura) |
| `mix ecto.migrate`, `mix ecto.rollback` | `kura_migrator:migrate/1`, `rollback/1,2` and `status/1`, called from code |
| `has_many`, `has_one`, `belongs_to`, `many_to_many` | `associations/0` returning `#kura_assoc{}` records |
| `Repo.preload/2`, `preload:` | `kura_repo_worker:preload/4`, `kura_query:preload/2` |
| `embeds_one`, `embeds_many` | `embeds/0` returning `#kura_embed{}` records, cast with `kura_changeset:cast_embed/2,3` |
| `Ecto.Enum` | the `{enum, [atom()]}` field type |
| `Ecto.Type` | the `kura_type` behaviour |
| `Repo.stream/2` | `kura_stream:stream/3,4`, a callback per batch (PostgreSQL) |
| `prefix:`, multitenancy | `kura_tenant`: a schema prefix or a tenant attribute per process |
| `Ecto.Adapters.SQL.Sandbox` | `kura_sandbox` |
| `[:my_app, :repo, :query]` telemetry | `[kura, repo, query]` for every repo, with `repo` in the metadata |

Rows come back as maps with atom keys, not structs, and a column that is
`NULL` reads as `undefined` where Ecto has `nil`.

## A schema

```elixir
defmodule MyApp.Account do
  use Ecto.Schema

  schema "accounts" do
    field :name, :string
    field :email, :string
    field :age, :integer
    field :role, Ecto.Enum, values: [:admin, :member]
    has_many :posts, MyApp.Post
    embeds_one :address, MyApp.Address
    timestamps()
  end
end
```

```erlang
-module(account).
-behaviour(kura_schema).
-include_lib("kura/include/kura.hrl").
-export([table/0, fields/0, associations/0, embeds/0, indexes/0]).

table() -> ~"accounts".

fields() ->
    [#kura_field{name = id, type = id, primary_key = true},
     #kura_field{name = name, type = string, nullable = false},
     #kura_field{name = email, type = string, nullable = false},
     #kura_field{name = age, type = integer},
     #kura_field{name = role, type = {enum, [admin, member]}},
     #kura_field{name = inserted_at, type = utc_datetime},
     #kura_field{name = updated_at, type = utc_datetime}].

associations() ->
    [#kura_assoc{name = posts, type = has_many, schema = post, foreign_key = account_id}].

embeds() ->
    [#kura_embed{name = address, type = embeds_one, schema = address}].

indexes() ->
    [{[email], #{unique => true}}].
```

Ecto declares the primary key for you; Kura lists it as a field. The
unique index lives on the schema, so the migration generator creates it
and changesets know its constraint name.

## A migration

With rebar3_kura as a compile hook, changing a schema and running
`rebar3 compile` writes the migration:

```
$ rebar3 compile
===> kura: generated src/migrations/m20261224102938_update_schema.erl
```

The generated module is the same shape as a hand-written one:

```elixir
def change do
  create table(:accounts) do
    add :name, :string, null: false
    add :email, :string, null: false
    timestamps()
  end

  create unique_index(:accounts, [:email])
end
```

```erlang
up() ->
    [{create_table, ~"accounts", [
        #kura_column{name = id, type = id, primary_key = true},
        #kura_column{name = name, type = string, nullable = false},
        #kura_column{name = email, type = string, nullable = false},
        #kura_column{name = inserted_at, type = utc_datetime},
        #kura_column{name = updated_at, type = utc_datetime}
    ]},
    {create_index, ~"accounts", [email], #{unique => true}}].

down() ->
    [{drop_table, ~"accounts"}].
```

Kura has no `change/0`: a migration exports `up/0` and `down/0`. Run it
with `kura_migrator:migrate(my_repo)`, usually at boot or from a release
command. See [Migrations](migrations.md).

## Insert with a changeset

```elixir
def changeset(account, params) do
  account
  |> cast(params, [:name, :email, :age])
  |> validate_required([:name, :email])
  |> validate_format(:email, ~r/@/)
  |> validate_length(:name, min: 2, max: 100)
  |> unique_constraint(:email)
end

case Repo.insert(Account.changeset(%Account{}, params)) do
  {:ok, account} -> account
  {:error, changeset} -> traverse_errors(changeset, fn {msg, _opts} -> msg end)
end
```

```erlang
changeset(Data, Params) ->
    CS = kura_changeset:cast(account, Data, Params, [name, email, age]),
    CS1 = kura_changeset:validate_required(CS, [name, email]),
    CS2 = kura_changeset:validate_format(CS1, email, ~"@"),
    CS3 = kura_changeset:validate_length(CS2, name, [{min, 2}, {max, 100}]),
    kura_changeset:unique_constraint(CS3, email).

case kura_repo_worker:insert(my_repo, account:changeset(#{}, Params)) of
    {ok, Account} -> Account;
    {error, CS} -> kura_changeset:traverse_errors(CS, fun(_Field, Msg) -> Msg end)
end.
```

`cast/4` takes the schema module, the existing data (`#{}` for a new row),
the params (binary or atom keys) and the fields params may set. A
duplicate email comes back as
`{error, CS}` with `[{email, ~"has already been taken"}]` in
`CS#kura_changeset.errors`, and `traverse_errors/2` gives
`#{email => [~"has already been taken"]}`. See [Changesets](changesets.md).

An upsert is an option of `insert/3`:

```elixir
Repo.insert(changeset, on_conflict: {:replace, [:name, :updated_at]}, conflict_target: :email)
```

```erlang
kura_repo_worker:insert(my_repo, CS, #{on_conflict => {email, {replace, [name, updated_at]}}}).
```

## Read

```elixir
Repo.get(Account, id)
Repo.get_by(Account, email: "ada@example.com")
Repo.all(from a in Account, where: a.age > 18)
```

```erlang
{ok, Account} = kura_repo_worker:get(my_repo, account, Id),
{ok, Account} = kura_repo_worker:get_by(my_repo, account, [{email, ~"ada@example.com"}]),
{ok, Adults} = kura_repo_worker:all(my_repo, kura_query:where(kura_query:from(account), {age, '>', 18})).
```

`get/3` and `get_by/3` return `{error, not_found}` where Ecto returns
`nil`. There are no bang variants: match on `{ok, _}` to crash on a
missing row.

## Update and delete

```elixir
account |> Account.changeset(%{age: 37}) |> Repo.update()
Repo.delete(account)
```

```erlang
{ok, Updated} = kura_repo_worker:update(my_repo, account:changeset(Account, #{age => 37})),
{ok, Deleted} = kura_repo_worker:delete(my_repo, kura_changeset:cast(account, Account, #{}, [])).
```

`delete/2` takes a changeset, so build one over the row with no params.
Bulk writes take a query:

```erlang
{ok, Count} = kura_repo_worker:update_all(my_repo, kura_query:where(kura_query:from(post), {published, false}), #{published => true}),
{ok, Count2} = kura_repo_worker:delete_all(my_repo, kura_query:where(kura_query:from(post), {account_id, is_nil})).
```

## Compose a query

```elixir
from a in Account,
  join: p in assoc(a, :posts),
  where: a.age > 18 and like(a.email, "%@example.com"),
  where: p.title == "Hello",
  order_by: [desc: a.inserted_at],
  limit: 10,
  distinct: true,
  preload: [:posts]
```

```erlang
Q = kura_query:from(account),
Q1 = kura_query:join(Q, inner, post, {id, account_id}),
Q2 = kura_query:where(Q1, {'and', [{age, '>', 18}, {email, ends_with, ~"@example.com"}]}),
Q3 = kura_query:where(Q2, {title, ~"Hello"}),
Q4 = kura_query:order_by(Q3, [{inserted_at, desc}]),
Q5 = kura_query:limit(kura_query:distinct(Q4), 10),
{ok, Accounts} = kura_repo_worker:all(my_repo, kura_query:preload(Q5, [posts])).
```

A condition is `{Field, Value}` for equality, `{Field, Op, Value}` for
the rest (`'>'`, `'!='`, `in`, `like`, `ilike`, `contains`, `ends_with`
and more), `{Field, is_nil}`, or `{'and', [...]}` / `{'or', [...]}`. A
query is a value, so a function that adds a condition plays the part of
`Ecto.Query.dynamic/2`. Values are always bound as parameters. A field the
`from` schema does not have (`title` above) is looked up in the joined
tables. See [Query builder](query-builder.md).

| Ecto | Kura |
| --- | --- |
| `Repo.one(q)` | `kura_repo_worker:one(my_repo, Q)` |
| `Repo.exists?(q)` | `kura_repo_worker:exists(my_repo, Q)` |
| `Repo.aggregate(q, :count)` | `kura_repo_worker:aggregate(my_repo, Q, count)` |
| `Repo.aggregate(q, :sum, :age)` | `kura_repo_worker:aggregate(my_repo, Q, {sum, age})` |
| `Repo.query(sql, params)` | `kura_repo_worker:query(my_repo, SQL, Params)` |
| `fragment("lower(email) = ?", ^email)` | `{fragment, ~"lower(email) = ?", [Email]}` |
| `lock: "FOR UPDATE"` | `kura_query:lock(Q, for_update)` |

## Associations

```elixir
%Account{}
|> Account.changeset(params)
|> cast_assoc(:posts, with: &Post.changeset/2)
|> Repo.insert()

Repo.preload(accounts, :posts)
```

```erlang
CS = kura_changeset:cast_assoc(account:changeset(#{}, Params), posts, #{cast => [title]}),
{ok, #{posts := [_ | _]}} = kura_repo_worker:insert(my_repo, CS),

Accounts1 = kura_repo_worker:preload(my_repo, account, Accounts, [posts]).
```

The parent and its children are written in one transaction. `#{cast =>
Fields}` names what the nested params may set; `#{with => {post,
changeset}}` hands each child to its own changeset function, as `with:`
does. `preload/4` returns the rows directly, as `Repo.preload/2` does.
Nested preloads are `[{posts, [comments]}]`. See
[Associations](associations.md) and [Nested changesets](cast_assoc.md).

Embeds cast the same way:

```erlang
CS = kura_changeset:cast_embed(account:changeset(#{}, Params), address, #{cast => [street, city]}).
```

## Multi and transactions

```elixir
Multi.new()
|> Multi.insert(:account, Account.changeset(%Account{}, params))
|> Multi.insert(:post, fn %{account: account} ->
  Post.changeset(%Post{account_id: account.id}, %{title: "First"})
end)
|> Multi.run(:notify, fn _repo, %{account: account} -> {:ok, account.email} end)
|> Repo.transaction()
```

```erlang
M = kura_multi:new(),
M1 = kura_multi:insert(M, account, account:changeset(#{}, Params)),
M2 = kura_multi:insert(M1, post, fun(#{account := A}) ->
    kura_changeset:cast(post, #{}, #{title => ~"First", account_id => maps:get(id, A)}, [title, account_id])
end),
M3 = kura_multi:run(M2, notify, fun(#{account := A}) -> {ok, maps:get(email, A)} end),
case kura_repo_worker:multi(my_repo, M3) of
    {ok, #{account := Account, post := Post}} -> {Account, Post};
    {error, FailedStep, Reason, _Completed} -> {FailedStep, Reason}
end.
```

The failure shape matches Ecto's `{:error, name, value, changes}`. A
`run/3` function takes the results so far, with no repo argument.

`kura_repo_worker:transaction/2` returns what the function returns. The
difference from Ecto is how to roll back: there is no `Repo.rollback/1`,
and a function that returns `{error, _}` commits. Raise or throw instead:

```elixir
Repo.transaction(fn ->
  Repo.insert!(changeset)
  Repo.rollback(:out_of_stock)
end)
```

```erlang
try
    kura_repo_worker:transaction(my_repo, fun() ->
        {ok, _} = kura_repo_worker:insert(my_repo, CS),
        throw({rollback, out_of_stock})
    end)
catch
    throw:{rollback, Reason} -> {error, Reason}
end.
```

## Tests

```elixir
setup do
  :ok = Ecto.Adapters.SQL.Sandbox.checkout(MyApp.Repo)
end
```

```erlang
init_per_testcase(_Case, Config) ->
    ok = kura_sandbox:checkout(my_repo),
    Config.

end_per_testcase(_Case, _Config) ->
    ok = kura_sandbox:checkin(my_repo).
```

Each test runs in a transaction that `checkin/1` rolls back.
`kura_sandbox:allow(my_repo, OwnerPid, ChildPid)` and
`checkout(my_repo, #{shared => true})` match Ecto's `allow/3` and shared
mode. See [Testing](testing.md).

## Different by design

- **No query macros.** Queries are built by functions over data, with no
  bindings. A condition can be stored, passed and pattern-matched.
- **The repo is an argument.** The repo module names its OTP app and
  holds config; kura does not generate `insert/1` and friends into it.
  `rebar3 kura setup` writes them as plain wrappers over
  `kura_repo_worker`, which you can keep or delete.
- **Plain maps.** No structs, no protocols, no `Ecto.Schema.Metadata`. A
  row is a map of its fields.
- **Indexes on the schema.** `indexes/0` feeds both the migration
  generator and the changeset's unique-constraint errors.
- **Security defaults that Ecto leaves to the app.** Encrypted fields
  ([Encryption at rest](encryption.md)), a fail-closed tenant check
  ([Multitenancy](multitenancy.md)) and redaction of sensitive fields in
  telemetry ([Telemetry](telemetry.md)).

## What Kura does not have yet

- **Rollback by return value.** No `Repo.rollback/1` or `Repo.transact/2`;
  roll back by raising or throwing, as above.
- **Some Multi steps.** `kura_multi` has `insert/3`, `update/3`,
  `delete/3`, `run/3` and `append/2`. There is no `insert_all`,
  `update_all`, `delete_all`, `put` or `merge`; use `run/3`.
- **`Repo.insert_or_update/1`.** Call `insert/2` or `update/2`, or upsert
  with `on_conflict`.
- **Some changeset functions.** No `change/2` (use `cast/4` with no params
  and `put_change/3`), `unsafe_validate_unique/3`, `validate_acceptance/2`,
  `assoc_constraint/2`, `no_assoc_constraint/2` or `put_embed/3`.
- **Some query functions.** No subquery as a `from` source, no
  `select_merge/2`, `exclude/2`, `first/1` or `last/1`. Subqueries work in
  `in` and `exists` conditions and in CTEs.
- **A migration CLI.** rebar3_kura generates, checks and lints migrations
  but does not run them; `kura_migrator` runs them from code.
- **`explain/3`.** Run `EXPLAIN` through `kura_repo_worker:query/3`.
- **More databases.** PostgreSQL and SQLite only. On SQLite there is no
  streaming and no `utc_datetime_usec` yet; the
  [kura_sqlite README](https://github.com/Taure/kura_sqlite) lists the rest.
