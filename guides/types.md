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

## Custom types

`{custom, Mod}` hands casting and storage to a module implementing the
`kura_type` behaviour: `cast/1`, `dump/1`, `load/1` and `pg_type/0`.

## See also

- [Encryption at rest](encryption.md) for `{encrypted, T}` and `{encrypted, T, Opts}`
- [Enum types](enums.md) for `{enum, Values}`
- [Embedded schemas](embedded-schemas.md) for `{embed, ...}`
