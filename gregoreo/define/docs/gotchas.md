# Gotchas: define

What is correct and still surprises, with `gregoreo checks`. Those of the port are in
[facts' gotchas](../../facts/docs/gotchas.md#the-port).

### The command run again is no repeat

- **You might expect:** after an exit 75 the same command can be run again without harm, as the port
  accepts no fact twice.
- **What happens:** if the first run was written, and somebody removed or changed the check since, the
  second run undoes that.
- **Why:** the port protects the identical bundle. A new run reads the audit anew, so its bundle names
  what is in force now, and is a new wish.
- **What to do:** `gregoreo checks list` first. The line on stderr says when that is needed.
- **Where:** [README](../README.md#after-a-75), [port.md](../../facts/docs/port.md#what-a-client-does-after-a-refused-bundle-or-none).

### `define config/*.json` is refused for `shard.json`

- **You might expect:** the pattern to define every check in `config`.
- **What happens:** `config/shard.json: unknown check type None (one of threshold)`, exit 65, and
  nothing is sent.
- **Why:** each file given has to be a check. One that is skipped because it looks like something else
  would be a check that does not run, with a typo in its `type`.
- **What to do:** keep the checks in a directory of their own, or by a pattern of their own. In the config
  repo it must not be called `checks`: `ingest` refuses a config that holds that name
  (ADR [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).

### A file deleted from the repo leaves its check running

- **You might expect:** `define` with all files of a directory to make the shard run just those.
- **What happens:** checks whose files are gone stay in force.
- **Why:** the command does what it was asked and no more. It cannot tell a file that was deleted from
  a check that somebody else defined from another place.
- **What to do:** `gregoreo checks list`, and `remove` what should go.

### Removing a check twice is a refusal, though the port accepts it

- **You might expect:** exit 0, as what was asked for is so already.
- **What happens:** `cpu_high: no check of this name is in force`, exit 65, and nothing is sent, not
  the other removals of the command either.
- **Why:** nobody removes a check that is not there on purpose. The name is mistyped, and "removed" would
  hide that the check that was meant runs on. A definition that is in force already is exit 0 and
  `unchanged`: there the name and the content say that it is the one meant.
- **Not refused:** a removal that went out, and whose check was gone when the repeat arrived. That is a
  lost answer.

### A series over its threshold may stay without an alert after a definition

- **You might expect:** an alert as soon as the check is defined, as the newest sample is over the
  threshold.
- **What happens:** nothing until the series' next sample. A series that has stopped never opens one.
- **Why:** a check judges from its definition on (ADR
  [0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).

### With Docker, the command starts `ingest`

- **You might expect:** `docker compose run --rm define list` to touch nothing that runs.
- **What happens:** it starts `ingest` if it is stopped, and makes it anew if the tree changed since.
- **Why:** the service depends on `ingest`, which builds the one image, so that the two never differ in
  version (ADR [0081](../../../docs/adr/0081-compose-runs-a-container-per-process.md)).
- **What to do:** `docker compose run --rm --no-deps define list` leaves it as it is.
