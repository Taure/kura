# Enum Types

Kura supports enum fields stored as `VARCHAR(255)` in PostgreSQL. No `CREATE TYPE` is needed -- values are validated at the application level.

## Defining Enum Fields

Add an enum field to your schema with `{enum, [atom()]}`:

```erlang
fields() ->
    [#kura_field{name = id, type = id, primary_key = true},
     #kura_field{name = title, type = string},
     #kura_field{name = status, type = {enum, [draft, published, archived]}}].
```

The allowed values are atoms. The field is stored as `VARCHAR(255)` in the database.

## Casting

`kura_types:cast/2` accepts atoms, binaries, and charlists. The value is validated against the allowed list and always returned as an atom:

```erlang
kura_types:cast({enum, [draft, published]}, draft).
%% {ok, draft}

kura_types:cast({enum, [draft, published]}, ~"draft").
%% {ok, draft}

kura_types:cast({enum, [draft, published]}, "draft").
%% {ok, draft}

kura_types:cast({enum, [draft, published]}, ~"unknown").
%% {error, ~"is not a valid enum value"}
```

Binary and charlist inputs are converted using `binary_to_existing_atom/2` and `list_to_existing_atom/1` respectively. If the atom doesn't already exist in the VM, casting fails.

## Dump (Erlang to PostgreSQL)

Atoms are converted to binaries for storage:

```erlang
kura_types:dump({enum, [draft, published]}, draft).
%% {ok, ~"draft"}
```

`dump/2` itself takes the atom form. The bulk write paths (`kura_repo_worker:insert_all/3,4`,
`update_all/3`) also accept the binary a `cast/2` would produce it from, because they
cast on a failed dump - see the bulk-write notes in
[Changesets](changesets.md#dump-failures).

## Load (PostgreSQL to Erlang)

Binaries from the database are converted back to atoms:

```erlang
kura_types:load({enum, [draft, published]}, ~"draft").
%% {ok, draft}
```

Load uses `binary_to_existing_atom/2` and validates against the schema's
allowed list. If the value in the database is not in the current enum
list (or the atom does not yet exist in the VM), load returns
`{error, ~"unknown enum value"}` rather than crashing. Be careful when
removing values from an enum list - rows already containing the removed
value will fail to load until you migrate them.

## Querying

A where condition on an enum field of the query's `from` schema takes the
atom, as the changeset does; on PostgreSQL the query is compiled with the
atom dumped to the stored binary. The binary works too:

```erlang
Q = kura_query:from(post),
Q1 = kura_query:where(Q, {status, published}),
Q2 = kura_query:where(Q, {status, in, [draft, published]}),
{ok, Posts} = kura_repo_worker:all(my_repo, Q1).
```

A condition on a joined schema's enum field, a CTE or a bare table name is
bound as given, so pass the binary there (`~"published"`).

For untrusted input pass the binary; never `binary_to_atom/2`.

## Migration Behavior

Enum fields generate `VARCHAR(255)` columns. Adding or removing values from the enum list in your schema doesn't require a new migration since the underlying column type stays the same.

In `rebar3_kura`, the `types_equal/2` function treats all `{enum, _}` tuples as equal:

```erlang
types_equal({enum, _}, {enum, _}) -> true;
types_equal(A, B) -> A =:= B.
```

This prevents no-op `ALTER TABLE` statements when the only difference is the enum value list.
