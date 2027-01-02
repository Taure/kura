# Kura Project Instructions

## Before pushing
- Always run `rebar3 fmt` before committing/pushing to GitHub.

## Tests
- A test waits for what it needs with `?wait_until` or `?wait_match` from
  `proctor/include/wait.hrl`, never a fixed `timer:sleep/1`. A sleep stays
  only where a test checks that nothing happens within a time, or needs time
  itself to pass.
- Every wait, interval and timeout in `src/` comes from configuration, so a
  test can shorten it rather than sleep through it.
