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

{ok, 1797667200123456} =
    kura_types:cast(utc_datetime_usec, ~"2026-12-19T09:00:00.123456+01:00").
Text = calendar:system_time_to_rfc3339(Micros, [{unit, microsecond}, {offset, "Z"}]).
```

- Cast takes the integer, a `calendar:datetime()`, or ISO 8601 text with at
  most six fraction digits. More digits are refused rather than rounded.
  An integer is read as microseconds: a count of seconds is a time in
  January 1970.
- Insert stamps an `inserted_at` or `updated_at` of this type in
  microseconds, from the same clock reading as its other timestamps.
- A schema with such a field reads every timestamp of its statements in
  microseconds and gives the fields that keep seconds their tuples, as
  before. A column the schema does not type, such as a select expression,
  comes back as the integer. Raw SQL is unchanged.
- The backend must declare the `microsecond_timestamps` capability, which
  kura_postgres does; on any other the schema's statements raise
  `{kura, {unsupported_capability, microsecond_timestamps, PoolModule}}`.
- A column made by hand with a precision below 6, such as
  `TIMESTAMPTZ(3)`, rounds what it stores.

Switching a field between `utc_datetime` and `utc_datetime_usec` needs no
migration: both are `TIMESTAMPTZ`.

## Custom types

`{custom, Mod}` hands casting and storage to a module implementing the
`kura_type` behaviour: `cast/1`, `dump/1`, `load/1` and `pg_type/0`.

## See also

- [Encryption at rest](encryption.md) for `{encrypted, T}` and `{encrypted, T, Opts}`
- [Enum types](enums.md) for `{enum, Values}`
- [Embedded schemas](embedded-schemas.md) for `{embed, ...}`
