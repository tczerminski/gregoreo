# define

A tool, not a process: `gregoreo checks define`, `remove` and `list`, with which a person changes and
sees the checks of a shard. It is a client of the ingest port ([port.md](../facts/docs/port.md)), as any
other: it reads the audit, reports one bundle, and ends (ADR
[0090](../../docs/adr/0090-checks-are-defined-with-a-command.md)).

## Running it

`ingest` has to run, but for `list`. A check is a JSON file. Such files lie in a directory of their own, `checks/`
beside `config/`, which is `ingest`'s:

```json
{
  "type": "threshold",
  "name": "cpu_high",
  "matcher": {
    "__name__": "cpu"
  },
  "threshold": 0.9
}
```

```sh
uv run python -m gregoreo checks define checks/cpu_high.json --data data --socket run/port
uv run python -m gregoreo checks list --data data
uv run python -m gregoreo checks remove cpu_high --data data --socket run/port
```

`define checks/*.json` defines them all. With Docker, beside the stack of `docker compose up`, the data and the
socket are given already, and `./checks` is `/checks`. The pattern is the shell's, which does not see
into the container, so each file is named:

```sh
docker compose run --rm define define /checks/cpu_high.json
docker compose run --rm define list
docker compose run --rm define remove cpu_high
```

What each prints, on stdout but for the last:

| Line | Meaning |
|---|---|
| `defined cpu_high@8b615c7d2c33f3ed at LSN 198` | no check of this name was in force |
| `redefined cpu_high@f315d0163eb974bd at LSN 662, in place of cpu_high@8b615c7d2c33f3ed` | another version was: its alerts are closed, and what is owed of them is one closing |
| `unchanged cpu_high@8b615c7d2c33f3ed at LSN 198` | this very definition is in force already, from that LSN. Nothing was written |
| `removed cpu_high@f315d0163eb974bd at LSN 960` | its alerts are closed. Without the LSN: it is gone, and the audit did not say where |
| `quarantined cpu_high@…: …`, on stderr | the check raised as it was defined. It judges nothing until it is redefined or removed |

`list` prints `NAME@VERSION at LSN N` for each check in force, by name, and with `--json` an array:

```json
[
  {
    "check": "cpu_high",
    "version": "f315d0163eb974bd",
    "lsn": 662
  }
]
```

`redefined … in place of …` says what the definition at that LSN replaced, by the audit read after the
answer. It can be somebody else's: two people who define the same get the one LSN. If the audit cannot be
read by then, the line is `defined …`, with the LSN alone.

**A check judges from its definition on.** Samples from before do not count: an alert opens at the
next sample of a series that is over the threshold, and a debounce counts from there.

**One command is all or nothing.** Several files, or several names, are one bundle: `ingest` writes
every one or none. What does not fit one bundle is refused and never divided. A bundle takes 257
definitions of 250 bytes. And its definitions may bring at most 1,000,000 pairs of a check and a series
that it takes, or the command ends with 65 and names the file that was one too many. Define fewer checks
with one command then. One check that takes more series than that needs a narrower matcher.

### A check's file

JSON, strict: an unknown key, a wrong type or a key given twice refuses the file and names it. Every
file's first fault is told in one go, and nothing is sent.

| Key | Meaning |
|---|---|
| `type` | `"threshold"`, the only one |
| `name` | required, at most 255 bytes of UTF-8 |
| `matcher` | required: label names to values. A series that has them all is judged |
| `threshold` | required, a number: a sample above it is "above" |
| `debounce` | the wait before an alert opens: a count of samples (`3`) or a time (`"10s"`) |
| `resolve_debounce` | the wait before it closes, in the same two forms |
| `max_gap` | a time: a sample after a longer silence starts a running wait again |
| `independent_by` | at most 8 label names: one alert for each combination of their values |

A time is a whole number and one unit, `ms`, `s`, `m` or `h`. What a file leaves out is null in the
[definition](../../docs/features.md#checks) that it becomes. The definition's version is a hash of it, so
two files that differ in layout alone are one check.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | it is so now, what was so already included. A check that is quarantined at once is 0 too: it is defined, and its problem is on stderr and at `/status` |
| 2 | unusable arguments: a missing one, a `--data` that is missing, a `--data` or an `audit.log` in it that this user may not read, a `--socket` that is over 107 bytes, is no socket, or is one that this user may not connect to. If a bundle was sent before that was met, the line on stderr says what became of it |
| 65 | refused, and nothing was changed by it, or the line says that this is not known: a file that is no check, a name with no check in force, a refusal of `ingest`, a check that somebody else changed meanwhile, or a damaged audit |
| 70 | `--data` cannot be read (a disk error), or `ingest` cannot read the bundle, which is a bug. The line on stderr says what became of a bundle that was sent |
| 75 | no answer of `ingest` within 10 s: it was not reached, or it was and it is not known whether the bundle was written. The line on stderr says which |
| 130 | Ctrl-C. The line says "nothing was written" if nothing was sent yet, and else that it is not known. While Python still loads the command, Ctrl-C ends it with Python's own traceback; nothing was sent then |

An output that fails changes no exit code: the code tells what became of the checks. A full disk or a closed
stdout is told on stderr, `the output failed: ...`. What the output's encoding lacks is escaped.

### After a 75

The line says one of two things.

- **"nothing was written"**: `ingest` was not reached. Start it, and run the command again.
- **"not known whether it was written"**: the bundle went out and no answer came. **Look with
  `gregoreo checks list` before running the command again.** If the list shows what was asked for,
  it is done.

**If the list does not show it, `ingest` may still be at work on it.** The command waits for 10 s, and a large
bundle can take longer. Then the line on stderr has `no answer (none within 10 s)`. The bundle is in the log first,
and in the audit, which `list` reads, only when every check has its series. In between `list` may say
that no check is in force, though the bundle will hold, also after a crash. Until `ingest` is done it takes no samples
either, and the gateway answers their senders with 503. So wait until samples are taken again, and look
again. If the list still does not show it, run the command again: the same definitions are written once, if
nobody else changed them in between.

Why look first: the command run again is no repeat. While it runs, it sends the identical bundle
again, and `ingest` sees by the LSNs in it that something changed since. A new run reads the audit
anew and takes the LSNs of what it finds there. Say `define` of `cpu_high` was written and its answer
lost, and then a colleague removed the check. Run again, the command reads that nothing is in force,
defines `cpu_high` for the first time, as far as `ingest` can tell, and the check that was removed is back.

## What it holds

```mermaid
flowchart LR
  person([a person]) --> command["command.py<br/>arguments, lines, exit codes"]
  command -->|a check's file| source["source.py<br/>the canonical definition"]
  command -->|what was asked| report["report.py<br/>the bundle, and what a refusal means"]
  command -->|list| inforce["in_force.py<br/>one reading of the audit"]
  report --> inforce
  report --> exchange["exchange.py<br/>one bundle until it is answered"]
  inforce -->|read-only| audit[(audit.log)]
  exchange -->|the ingest port| ingest[ingest]
```

- `source.py`: `compile_check` makes the canonical definition of a file, or says what is wrong with it.
- `in_force.py`: `read` reads the audit once, whole: the log's id, how far it was read, the
  definitions in force, what each replaced, and what was decided about a check since an LSN. `following`
  keeps it open, so that a later reading costs only what is new.
- `report.py`: `report` makes the bundle of a reading. After a refusal because something changed
  (codes 15 and 19) it reads again. If one of its checks was changed, it stops and says what is in
  force. If only others were, it reports a new bundle, three in all.
- `exchange.py`: `exchange` sends one bundle, the identical one on each new connection, until there is
  an answer or the 10 s for `ingest` are over. `Fate` is what is known of what was sent, wherever the
  command ends.
- `command.py`: the command that `gregoreo/__main__.py` calls.
- `docs/`: the [gotchas](docs/gotchas.md).

It imports `gregoreo.facts` and nothing else of gregoreo, and only `gregoreo/__main__.py` imports it.
So it can know nothing that the pages of the port and of the
[audit](../facts/docs/formats.md) do not say. Terms are defined in the
[glossary](../../docs/glossary.md), decisions in the [ADRs](../../docs/adr/README.md).

## Reads and writes

It reads `audit.log` in `--data`, read-only and without a lock, and the files it is given. It writes no file:
what it was asked for is in the log once `ingest` has accepted it. It holds the decoded audit in memory while
it runs, as `explain` does.

## Failure behaviour

- **No `ingest` yet, or no log yet:** it tries every 0.1 s, for 10 s each. So it can be started in
  the same moment as `ingest`. The 10 s for `ingest` begin after the first reading of the audit, which
  takes as long as it takes.
- **`ingest` restarts with the bundle in hand:** the identical bundle goes out again. It is written
  once, whichever of the two was.
- **Somebody else changes the same check at the same time:** one of the two gets 65 and the
  definition that is in force. Nobody's change is undone in silence.
- **A definition that takes `ingest` longer than 10 s** gives 75, though it may be written. The bound of
  1,000,000 pairs limits the pairs and not the whole time: finding the series of each check costs time too. On
  one laptop a million pairs took 3.4 to 4.8 s on a shard of 10,000 series and 17.2 s on one of 100,000, where 362
  checks that took no series at all needed 21.7 s. So on a large shard give fewer checks to one command. The cost of a definition: [checks-cost.md](../../docs/bench/checks-cost.md#a-bundle-that-defines-checks).
- **Checks defined and removed again and again make the next start of `ingest` longer.** It applies again every
  bundle in the log's hot tail, those of removed checks too: 6.1, 11.6 and 17.9 s after one, two and three rounds
  of 100 checks over 10,000 series. That ends as new samples fill the segments. Until `ingest` has started, the
  command says that it was not reached.
- **No authentication.** Who may write to the socket may define checks: it has mode 0600, so that is the
  user `ingest` runs as.

## Testing

- `tests/test_check_files.py`: a check's file, and every refusal of one;
- `tests/test_define_reads.py`: what is read of the audit;
- `tests/test_checks_cli.py`: the command against a real store and port, and against an `ingest` that
  says what the test wrote;
- `tests/test_checks_process.py` (`-m process`): the command and `ingest` as real processes;
- `tests/test_compose_services.py`: the service `define`.

```sh
docker compose --profile dev run --rm dev uv run pytest --no-cov tests/test_checks_cli.py
```
