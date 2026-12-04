# Encryption at Rest

Wrap a field type in `{encrypted, Type}` to store it AES-256-GCM-encrypted
in a `BYTEA` column. Values are encrypted on write and decrypted on read;
casting and validation still run on the plaintext.

```erlang
fields() ->
    [
        #kura_field{name = id, type = id, primary_key = true},
        #kura_field{name = email, type = string},
        #kura_field{name = ssn, type = {encrypted, string}, nullable = false}
    ].
```

Supported inner types: `string`, `text`, `binary`, `uuid`, `jsonb`,
`integer`, `bigint`, `smallint`, `boolean`. Configure keys under the
`kura` app env - each a base64-encoded 32-byte key, with `active`
selecting the one used for new writes:

```erlang
[{kura, [
    {encryption, #{
        active => 1,
        keys => [{1, <<"base64-encoded-32-byte-key">>}]
    }}
]}].
```

**Rotation:** add a new key and move `active` to it. Each ciphertext
carries its key id, so existing rows keep decrypting under their original
key - no backfill. A custom keyring (KMS/Vault) can replace the default by
implementing the `kura_keyring` behaviour and setting `{kura, [{keyring, my_keyring}]}`.

**Frame versions and column binding:** every ciphertext starts with a
version byte. By default reads accept every version, so stored data never
needs a backfill to stay readable.

| Version | Layout | Bound to |
|---|---|---|
| v1 | `<<1, KeyId:8, Nonce:12, Tag:16, CT>>` | nothing: encrypted under the root key |
| v2 | `<<2, Mode:8, KeyId:16, IV:12, Tag:16, CT>>` | its `{Table, Column}` |

A v2 ciphertext is encrypted under a per-column subkey derived with
HKDF-SHA256 from the root key and the column context `{Table, Column}`
(the schema's unprefixed `table()` and the column name), and the context,
mode and key id are authenticated as AAD. A v2 value copied by a
database-level writer into another encrypted column or table fails to
decrypt (`{kura_crypto, {bad_tag, KeyId}}`) instead of being shown as that
column's value. The binding uses the table and column name, so renaming
either makes the stored v2 values undecryptable, unless the field pins its
`context` (see Deterministic encryption). Mode is `0` (randomized) or `1`
(deterministic).

What v2 does not cover yet:

- **`{encrypted, T}` still accepts v1.** A `{encrypted, T}` column accepts
  a v1 frame on read, including a column that only ever had v2 written to
  it, and a v1 frame is bound to nothing. A database-level writer can copy
  a v1 ciphertext (from a backup, or from a column not yet rewritten) into
  such a column and it decrypts there. The options form,
  `{encrypted, T, #{}}`, refuses v1 reads by default (`legacy => reject`),
  which completes the column binding. Switching an existing
  `{encrypted, T}` column to it needs `legacy => accept` until every row
  has been rewritten as v2.
- **Rows and tenants are not bound**, in either tenancy mode (schema
  prefix or tenant attribute). A writer with database access can swap
  ciphertexts of the same column between rows or tenants, and reorder or
  splice the elements of an encrypted array within the column.
- **Only the repo read path decrypts v2**: rows loaded for a schema
  (`kura_db:load_row/2`, which every repo read, stream and preload uses).
  An encrypted column of a joined schema is loaded by the `from` schema's
  types, so it comes back undecrypted. A join without a `select` returns
  the `from` table's columns only, so a joined column that shares its name
  with a field of the `from` schema is never read under that field.

**Write format:** kura writes v1 by default and reads both. Opt in to v2
with:

```erlang
[{kura, [{encryption_write_format, v2}]}].
```

Any other value fails `kura` application start. Turn it on only once every
node runs a kura that reads v2 (2.28.0 or later), since an older node
cannot read a v2 value (see the rolling deployments guide). While the
setting is absent, kura logs one warning per boot at the first encrypted
write: a v1 value is not bound to its column, so someone who can write to
the database can copy it into another encrypted column and have it
decrypted there. Set `v1` explicitly to keep v1 without the warning. kura
3.0 makes v2 the default.
An existing v1 value stays v1 until that field is written again; there is
no in-place re-encryption yet.

**Constraints:** randomized encrypted columns are **not queryable** and
cannot carry a unique constraint (each write has a random nonce, so equal
plaintexts produce different ciphertexts). Deterministic columns can be
looked up by equality (below). `kura_query:where/2` and `having/2` raise
on any condition that compares an encrypted field to a value, however it is
nested, including inside a subquery or over a CTE that selects an encrypted
field; `{Field, is_nil}` and `{Field, is_not_nil}` still work. Ordering,
grouping, `DISTINCT ON` or joining on an encrypted field (or on a
`select_expr/2` alias of one), partitioning or ordering a window by one,
and `sum`, `avg`, `min` or `max` of one raise too; `count` works. A raw
`{fragment, SQL, Params}` is not inspected. The check runs again when a
query is compiled, so a `#kura_query{}` record built by hand is covered
too. Primary keys, association keys and fields of embedded schemas cannot
be encrypted: `kura_schema` raises when it first reads such a schema. An
`{array, {encrypted, Inner}}` field encrypts each element, is stored as
`BYTEA[]`, and is an encrypted field for all of the above. `NULL` stays
`NULL` (unencrypted), so presence still leaks.
Schema introspection (`rebar3 kura gen_schemas`) cannot detect that a
`BYTEA` column was encrypted - annotate it by hand. The audit trail
redacts encrypted fields to `[encrypted]` (it keeps the "changed" signal
but never logs the value).

## Options and deterministic encryption

`{encrypted, Inner, Opts}` takes a closed set of options, checked when
the schema is first read (an unknown key or a bad value raises
`{kura, {unknown_encryption_option | invalid_encryption_option, Mod, Field, Key}}`):

| Option | Values | Default |
|---|---|---|
| `mode` | `randomized`, `deterministic` | `randomized` |
| `normalize` | `none`, `casefold`, `nfc`, `nfc_casefold` (deterministic `string`/`text` only) | `none` |
| `context` | `{Table, Column}`, binaries | the schema's `table()` and the column name |
| `legacy` | `accept`, `reject` | `reject` |

`casefold` is Unicode full case folding (`string:casefold/1`) without the
Turkic mappings, so dotless `ı` and `I` fold to different values.
`nfc_casefold` decomposes, folds and recomposes, so canonically equivalent
forms of a value (precomposed or not) compare equal.

The options form is always written as a v2 frame, whatever
`encryption_write_format` says. With `legacy => reject` a column refuses a
v1 frame (`{kura_crypto, {refused_version, 1}}`) and a v2 frame of the
other mode (`{kura_crypto, {refused_mode, ModeByte}}`, the frame's mode
byte); `accept` reads both, which is how a column moves between modes. Moving a column is complete only
once every row has been rewritten: until a reencrypt tool rewrites them, an
old randomized row never matches a lookup, `!=` and `not_in` return it, and
a unique index does not cover it. `{encrypted, Inner}` keeps its
behaviour: randomized, `legacy => accept`, and the write format decides
the frame.

A **deterministic** field encrypts a value with a synthetic IV
(HMAC-SHA-256 over the value and the column, then AES-256-GCM, with keys
derived per column), so equal values of one column encrypt to equal
ciphertexts under one key:

```erlang
#kura_field{name = email,
            type = {encrypted, string, #{mode => deterministic, normalize => casefold}}}

kura_query:where(kura_query:from(user), {email, ~"Ada@Example.com"}).
```

`where/2` and `having/2` cast and normalise the value as a write would,
encrypt it under every lookup key and replace the condition with
`{email, encrypted_in, Ciphertexts}` before the query is stored, so the
plaintext never reaches the query, the cache, telemetry or logs. `=`,
`in`, `!=` and `not_in` work, as do `is_nil` and `is_not_nil`; every
other operator, ordering, grouping and aggregates still raise. A `unique`
index works, and `normalize => casefold` makes it case-insensitive. A
`uuid` is compared in its lowercase form. For a `{fragment, SQL, Params}`
use `kura_encryption:lookup_params(Schema, Field, Value)`. Inner types:
`string`, `text`, `binary`, `uuid`, `integer`, `bigint`, `smallint`
(`boolean` and `jsonb` are refused), and not in arrays.

Deterministic writes use a separate key, `deterministic_active`, and fail
closed without one (`{kura_crypto, no_deterministic_key}`):

```erlang
{encryption, #{active => 1, deterministic_active => 2, keys => [...]}}
```

A lookup is encrypted under `deterministic_active` and every id in
`deterministic_keys` (default `[]`; at most 8 ids in all, beyond which a
lookup raises `{kura_crypto, {too_many_lookup_keys, N}}`). An `in` of N
values binds N x K ciphertexts for K lookup keys, so PostgreSQL's limit of
65535 parameters is reached at N > 65535 / K. Keys used only
by `active` never enter a lookup. To rotate a deterministic key, add the
new key to `keys`, set `deterministic_active` to it and keep the old id in
`deterministic_keys` until no stored value is encrypted under it, then drop
it:

```erlang
{encryption, #{active => 1, deterministic_active => 3, deterministic_keys => [2],
               keys => [...]}}
```

`!=` and `not_in` are correct only while every key a stored value is
encrypted under is in `deterministic_keys` or is `deterministic_active`: a
row under any other key never equals the excluded value, so it is returned.

What deterministic mode gives away, compared with randomized:

| | Randomized | Deterministic |
|---|---|---|
| Which rows hold equal values | hidden | **revealed** (frequency analysis) |
| Equal values across tenants | hidden | **revealed** in both tenancy modes: the context is the unprefixed table |
| A looked-up value in telemetry and logged query parameters | never bound | `[redacted]` in kura's telemetry and query log; its ciphertext, a stable pseudonym, in the database's own statement log |
| Length of a value, and whether it is `NULL` | revealed | revealed |
| Personal data under the GDPR | yes | yes (pseudonymised, not anonymised) |
| Unique index | never violated | works within one key generation |

Use it only where an equality lookup or uniqueness is needed. Keep a
deterministic column under 2^32 distinct values per key. The same value
written under two deterministic keys is two ciphertexts, so a unique index
does not catch a duplicate across a key rotation until the old rows are
rewritten. Renaming the table or column without pinning `context` makes the
stored values undecryptable. A shared `context` gives two columns equal
ciphertexts for equal values, which raw SQL can compare (`join/5` still
refuses an encrypted column), at the cost of a value being movable between
them. On SQLite, `{encrypted, Inner, Opts}` fields need kura_sqlite 1.2.0 or
later, which reads the options form through `kura_types:encryption/1` and
binds the `encrypted_in` condition as bytes.
