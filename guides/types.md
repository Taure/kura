# Types

Every `#kura_field{}` and `#kura_column{}` has a `type`. This table shows
how each one is stored and what it looks like in Erlang.

| Kura | PostgreSQL | SQLite | Erlang |
|---|---|---|---|
| `id` | `BIGSERIAL` | `INTEGER PRIMARY KEY` | `integer()` |
| `integer` | `INTEGER` | `INTEGER` | `integer()` |
| `bigint` | `BIGINT` | `INTEGER` | `integer()` |
| `smallint` | `SMALLINT` | `INTEGER` | `integer()` |
| `float` | `DOUBLE PRECISION` | `REAL` | `float()` |
| `decimal` | `NUMERIC` | `NUMERIC` | `binary()` (exact decimal text) or `number()` |
| `string` | `VARCHAR(255)` | `TEXT` | `binary()` |
| `text` | `TEXT` | `TEXT` | `binary()` |
| `binary` | `BYTEA` | `BLOB` | `binary()` |
| `boolean` | `BOOLEAN` | `INTEGER` (0/1) | `boolean()` |
| `date` | `DATE` | `TEXT` (ISO 8601) | `{Y, M, D}` |
| `time` | `TIME` | `TEXT` (ISO 8601) | `{H, M, S}` |
| `utc_datetime` | `TIMESTAMPTZ` | `TEXT` (ISO 8601) | `calendar:datetime()` |
| `utc_datetime_usec` | `TIMESTAMPTZ` | unsupported | `integer()` (microseconds since the Unix epoch) |
| `naive_datetime` | `TIMESTAMP` | `TEXT` (ISO 8601) | `calendar:datetime()` |
| `uuid` | `UUID` | `TEXT` | `binary()` |
| `jsonb` | `JSONB` | `TEXT` | `map()` |
| `{enum, [atom()]}` | `VARCHAR(255)` | `TEXT` | `atom()` |
| `{array, T}` | `T[]` | `TEXT` | `list()` |
| `{embed, embeds_one \| embeds_many, Mod}` | `JSONB` | `TEXT` | map or list of maps |
| `{encrypted, T}` | `BYTEA` | `BLOB` | `T` (encrypted at rest) |
| `{encrypted, T, Opts}` | `BYTEA` | `BLOB` (kura_sqlite 1.2.0+) | `T` (encrypted at rest) |
| `vector`, `{vector, N}` | `VECTOR`, `VECTOR(N)` | unsupported | `[float()]` |
| `{custom, Mod}` | `Mod:pg_type()` | `Mod:sqlite_type()`, else `Mod:pg_type()` | whatever `Mod` loads |

`string` is `VARCHAR(255)`. Use `text` for anything unbounded.

SQLite values round-trip transparently via `kura_types:cast/2` (booleans
0/1 to `true`/`false`, ISO 8601 to date and time tuples, JSON text to
maps). An array of encrypted values is not supported on SQLite.

## Vectors

`{vector, N}` (and dimensionless `vector`) map to
[pgvector](https://github.com/pgvector/pgvector) columns for embeddings;
requires `CREATE EXTENSION vector` and a backend declaring the `vector`
capability. A value is a list of numbers, dimension-checked on cast.
`kura_query:distance/3` orders and selects by `<->`, `<=>` or `<#>`
distance; see [Vector search](query-builder.md#vector-search-pgvector).
Elements are stored as `float4`, so a value read back from a column is the
single-precision approximation of what was written, not the exact double.

## Microsecond timestamps

`utc_datetime` keeps whole seconds. `utc_datetime_usec` keeps the
microseconds PostgreSQL stores, as an integer count of microseconds since
the Unix epoch, the unit of `os:system_time(microsecond)`:

```erlang
#kura_field{name = occurred_at, type = utc_datetime_usec}

{ok, Micros} = kura_types:cast(utc_datetime_usec, ~"2026-12-19T09:00:00.123456+01:00"),
1797667200123456 = Micros,
"2026-12-19T08:00:00.123456Z" =
    calendar:system_time_to_rfc3339(Micros, [{unit, microsecond}, {offset, "Z"}]).
```

- Cast takes the integer, a `calendar:datetime()`, or ISO 8601 text with at
  most six fraction digits, in the years 1 to 9999. More digits are refused
  rather than rounded. An integer is read as microseconds: a count of
  seconds is a time in January 1970, and `erlang:system_time()`, in
  nanoseconds, is refused as out of range.
- Insert and update stamp an `inserted_at` or `updated_at` of this type,
  and `soft_delete` a `deleted_at`, in microseconds, from the same clock
  reading as the record's other timestamps.
- kura asks the driver for these columns, by name, in microseconds. Every
  other column of the statement decodes as before, so adding such a field
  changes nothing else a schema reads. A column of another table, or a
  select expression, with the same name as one of them comes back in
  microseconds too.
- The backend must declare the `microsecond_timestamps` capability:
  kura_postgres does from the release that declares it, kura_sqlite does
  not yet. On any other backend the schema's statements raise
  `{kura, {unsupported_capability, microsecond_timestamps, PoolModule}}`.
- A column made by hand with a precision below 6, such as
  `TIMESTAMPTZ(3)`, rounds what it stores.

Both types are `TIMESTAMPTZ`, so switching a field between them changes no
column. Until rebar3_kura treats them as the same, `rebar3 kura compile`
writes a `modify_column` for the switch: delete it from the migration.

## Custom types

`{custom, Mod}` hands casting and storage to a module implementing the
`kura_type` behaviour: `cast/1`, `dump/1`, `load/1` and `pg_type/0`.

## See also

- [Encryption at rest](encryption.md) for `{encrypted, T}` and `{encrypted, T, Opts}`
- [Enum types](enums.md) for `{enum, Values}`
- [Embedded schemas](embedded-schemas.md) for `{embed, ...}`
