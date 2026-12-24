# Compatibility

What a Kura version number promises, which Erlang/OTP and database
versions are supported, and how deprecations and security fixes ship.

## Versioning

Kura follows [Semantic Versioning 2.0](https://semver.org). Every merge to
`main` is released, and the pull request's conventional-commit title picks
the bump: `feat:` a minor, a breaking marker (`feat!:`, `fix!:`) a major,
any other type a patch. Versions move often; within a major, taking the
latest release is the supported path.

| Release | May contain |
| --- | --- |
| Patch (2.35.0 to 2.35.1) | bug fixes, documentation, dependency and CI changes |
| Minor (2.35 to 2.36) | new modules, functions, options, settings and optional callbacks; deprecations |
| Major (2.x to 3.0) | breaking changes and removal of what was deprecated |

## Public API

The public API is what the [API reference](https://hexdocs.pm/kura/api-reference.html) documents:

- every documented function and type of the modules under Core, Features,
  Security and Extending;
- the behaviours and their callbacks: `kura_schema`, `kura_repo`,
  `kura_migration` and `kura_type` for applications, `kura_driver`,
  `kura_dialect`, `kura_pool` and `kura_keyring` for backends and key
  stores;
- the records in `kura/include/kura.hrl` that schemas and migrations build
  (`#kura_field{}`, `#kura_assoc{}`, `#kura_ref{}`, `#kura_embed{}`,
  `#kura_column{}`), and the fields of `#kura_changeset{}` the guides read;
- the condition, operator and option terms the guides document, such as
  `{Field, Op, Value}` in `kura_query:where/2`;
- the settings in the [configuration guide](configuration.md);
- the telemetry events in the [telemetry guide](telemetry.md) and their
  documented metadata keys.

Not public:

- modules in the Internal group (`kura_db`, `kura_dialect_pg`,
  `kura_pool_ets`, `kura_query_compiler`, `kura_query_cache`,
  `kura_query_shape`, `kura_changeset_assoc`, `kura_preloader`) and modules
  hidden from the docs. A function of one of them is public only where a
  public module's docs or a guide tells an application to call it, as with
  `kura_db:stop_pool/1`;
- functions without docs (`-doc false`);
- the SQL text Kura generates, log message wording and the `Reason` inside
  an error whose docs call it opaque.

## What counts as breaking

Each of these waits for a major:

- removing a public module, function, type, callback, record field,
  setting or telemetry event;
- changing a function's arity, its argument types or the shape of what it
  returns;
- adding a required callback to a behaviour;
- changing the default of a setting or an option;
- renaming or removing a documented telemetry metadata key.

Not breaking, and allowed in a minor:

- a new function, option, setting, optional callback or record field with
  a default;
- a new `{error, Reason}` reason, or a new key in a returned map or in
  telemetry metadata. Match error reasons with a final catch-all clause;
- a check that refuses input the docs already said was invalid.

A minor can also change behaviour to close a security or data-integrity
hole, where keeping the old behaviour would keep the hole. Each such change
is listed under "Behaviour that changes" for that release in
[Upgrading](upgrading.md).

## Deprecation

A deprecation lands in a minor and is removed no earlier than the next
major:

- the CHANGELOG lists it under Deprecated, and the docs name the
  replacement;
- a deprecated function carries `-deprecated`, so the compiler and `xref`
  flag every call to it;
- a deprecated setting, config form or default logs a `logger` warning
  once per boot, the first time it is used.

### Known breaks in 3.0

Six settings keep their permissive 2.x behaviour while unset and log a
warning until you set them. Their defaults change in 3.0; the table is in
[Defaults that change in 3.0](configuration.md#defaults-that-change-in-3-0).
Setting each one now, to either value, makes 3.0 a no-op for it.

## Erlang/OTP

Kura supports the latest two OTP majors. CI runs every suite on OTP 28 and
29 (29.2.1, the version in `.tool-versions`). When a new OTP major ships,
it joins the matrix and the oldest of the two leaves it.

[kura_postgres](https://github.com/Taure/kura_postgres) and
[kura_sqlite](https://github.com/Taure/kura_sqlite) run their CI on the
OTP in their own `.tool-versions` (29.2.1).

## Databases

| Database | Supported | Tested in CI |
| --- | --- | --- |
| PostgreSQL | 14 to 18 | every suite on each major; pgvector 0.8.3 |
| SQLite | 3.35 or later | the SQLite that esqlite bundles |

SQLite before 3.35 has no `RETURNING`, which Kura's writes use.
kura_sqlite builds against the copy of SQLite that
[esqlite](https://hex.pm/packages/esqlite) compiles in, so the version is
the one the esqlite release in your lockfile ships.

kura_postgres and kura_sqlite declare the Kura range they work with in
their `rebar.config` (today `>= 2.31.1 and < 3.0.0`). A Kura minor keeps
working with the backend releases in that range. A new feature that needs
backend support says so in [Upgrading](upgrading.md).

## Security fixes

Security fixes are released for the latest 2.x minor, as a normal release
from `main`. Older minors and 1.x get no backports: upgrade to the latest
2.x. The fix is released before its advisory is published.
[SECURITY.md](../SECURITY.md) has the reporting process and what is in
scope.
