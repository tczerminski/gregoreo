# 43. One check type: `threshold`, debounced by a count of samples or a duration

- Status: Accepted; amended by [0064](0064-a-check-has-no-type-and-a-removed-check-is-removed.md) (the one kind of check has no type name)
- Date: 2026-12-13
- Refines: [0005](0005-data-time-in-checks.md) (debounce is `debounce` and
  `resolve_debounce`, each a count of samples or a duration in data time),
  [0027](0027-snapshot-at-the-start-of-each-segment.md) (the threshold state
  carries a sample count; the snapshot format is version 5),
  [0026](0026-config-from-the-repo-identity-and-config-applied.md) (every
  threshold check's definition, so its identity, changes once)
- Removes: the `n_of_m` check type (`NOfMCheck`)

## Context

gregoreo had two check types:

- `threshold` (`ThresholdCheck`): fires once the value has stayed above a
  threshold for `for_duration` of data time, resolves once it has stayed at
  or below it for `resolve_for`. An explicit phase machine: OK, PENDING,
  FIRING, RESOLVING (ADR 0005).
- `n_of_m` (`NOfMCheck`): fires while at least `n` of the last `m` samples
  are above the threshold. No phases, no resolve wait, no gap rule; it
  tolerates dips (with n < m, a sample below does not reset anything).

Each type is a second copy of everything a check needs: a config grammar,
a definition for its identity, a snapshot codec, fuzzed decoders,
equivalence machines, time-lapses, and later a Rust port tested against
the Python one (ADR 0036). Each is also a second semantics to explain on
call: "above for 30 s without a break" and "3 of the last 5" answer
different questions, and a reader of an alert has to know which one fired.

The planned audit of debounce windows (ADR 0019's and 0031's amendments of
2026-12-13: the samples that open and abandon a window) describes one
phase machine. With `n_of_m` it would need a second vocabulary for a
window that has no start.

What `n_of_m` offered that `threshold` lacked was a count: "3 scrapes"
rather than "30 s". That is the part worth keeping.

## Options

1. **Two types, as before.** Each question gets the form that fits it. The
   cost is everything above, twice, for every format and every test level,
   and two semantics in every explanation.
2. **One type, plus a dip tolerance** (`threshold` with "allow k samples
   below inside the window"). One type on paper, but the tolerance is
   `n_of_m` in disguise: a window that a sample below no longer resets has
   no clear start, so PENDING and RESOLVING stop meaning "held without a
   break", and the phase machine gains a second rule for every edge.
   Rejected.
3. **One type, smoothing later as a separate derived-series layer
   (chosen).** `threshold` is the only check type. Its debounce can be a
   count of samples or a duration. Tolerating noise, if it is ever needed,
   is a derived series (a recording-rule-like smoothing of the input, ADR
   [0044](0044-the-check-language-and-the-config-compiler.md)) that a
   threshold check then reads, never a second check semantics.

## Decision

### One check type

`threshold` is the only value of a check file's `"type"`. `n_of_m` is
removed from the code, the config, the snapshot codec, the tests and the
benchmark. There is no replacement for tolerating dips (n < m): a check
that needed one is written as a threshold with a count debounce, which
fires on n samples in a row, not n of m.

### Debounce: a count of samples or a duration

`ThresholdCheck(name, matcher, threshold, debounce=None,
resolve_debounce=None, max_gap=None, independent_by=())`.
`debounce` is the wait before firing, `resolve_debounce` the wait before
resolving. Each is `None` (no wait) or a `Debounce`
(`gregoreo/domain/checks/debounce.py`):

- `Samples(n)`, n >= 1: the n-th sample in a row on the same side of the
  threshold.
- `Duration(ms)`, ms >= 1: a sample at least `ms` of data time after the
  window's first.

A sum type, not two keyword arguments (`for_samples`, `for_duration`, at
most one set: a state the type allows and a rule checked by hand) and not
one integer with a unit flag beside it (`3` alone would say nothing).
"No wait" is `None`, not a zero: a zero would be a number meaning "skip
this" that every consumer has to test for.

### What a count means

- **Per series.** Each series has its own window, as with a duration (ADR
  0028: a state shared across series would add samples no series held).
  `Samples(3)` means three samples of *that* series: three of its scrapes.
- **The sample that opens PENDING or RESOLVING counts as 1.**
  `Samples(3)` fires on the third sample in a row above the threshold.
  Options were counting from the first sample (chosen) or counting the
  samples after it (as `for` measures time after the first true
  evaluation). Counting from the first makes the number the reader sees
  the number of samples that were above, and makes `Samples(1)` mean
  "fire on the first", which is exactly no debounce. A duration keeps its
  boundary as before: the first sample at least `ms` after the window's
  first fires.
- **`Samples(1)` behaves exactly like no debounce.** Both fire on the
  first sample above. They are different definitions (so different
  identities), with the same decisions.
- **NaN neither counts nor breaks a window.** `SeriesCheck.apply` drops a
  NaN before `evaluate` (ADR 0005: NaN is no data), so a window of
  `▲ NaN ▲ ▲` with `Samples(3)` fires on the last sample.
- **A gap restarts the window at 1.** With `max_gap`, a sample after a
  longer silence starts the window again at that sample, its count at 1,
  whichever measure the debounce uses: nobody knows what the value did
  during the silence.

### One state shape: the count is kept for both forms

`ThresholdState(phase, since, count, last_seen)`: a windowed phase
(PENDING, RESOLVING) has `since` (its first sample's time) and `count`
(its samples, the latest included); OK and FIRING have neither. Both are
kept whatever the debounce measures. Options were keeping only the one the
check's debounce needs, or both (chosen): a phase has one state shape
whatever the definition says, so the codec reads a state without the
definition, and a state never has to be migrated because a check's
debounce changed form. The price is 4 bytes per series in a snapshot.

- **The state codec:** `PHASE u8 | HAS_SINCE u8 | SINCE u64 | COUNT u32 |
  HAS_LAST_SEEN u8 | LAST_SEEN u64`. COUNT sits next to SINCE because the
  two are one value, the window: the decoder refuses a start without
  samples and samples without a start (`MalformedState`), and a window on
  a phase that has none (OK, FIRING) or none on a phase that waits
  (PENDING, RESOLVING), so every state has one encoding and every decoded
  state is one `evaluate` can carry on from.
- **The count saturates at 2^32 - 1.** A `Samples(n)` window never passes
  n, but a `Duration` window keeps counting while the value holds. Options
  were a u64 (4 more bytes per series for windows of four billion samples,
  over a century at a 1 s scrape) or saturating (chosen): a count that high
  is only ever compared with an n at or below it. One constant,
  `MAX_SAMPLES` in `checks/debounce.py`, is the ceiling for the codec, for
  `Samples(n)` (which refuses a larger n) and for the config loader.
- **The snapshot format is version 5.** An older snapshot is refused, as
  any unknown version is (ADR 0042: nothing is deployed, no reader of an
  older format is kept).

### The config grammar

A check file's keys (`gregoreo/config.py`):

```json
{
  "type": "threshold",
  "name": "cpu_high",
  "matcher": {
    "job": "api"
  },
  "threshold": 90,
  "debounce": 3,
  "resolve_debounce": "30s",
  "max_gap": "1m",
  "independent_by": [
    "cluster"
  ]
}
```

- **`debounce`, `resolve_debounce`:** a JSON integer >= 1 is a count
  (`Samples`); above 2^32 - 1 it is refused, since a count the state can't
  hold could never be reached. A string matching
  `^[1-9][0-9]*(ms|s|m|h)$` is a duration (`Duration`). Absent means no
  debounce.
- **`max_gap`:** only a duration string. A gap is time by nature; a count
  of missing samples would need a scrape interval to mean anything.
- **One spelling for each thing.** `0`, `null` and a zero duration in any
  unit (`"0ms"`, `"0s"`, `"0m"`, `"0h"`) are refused with "omit it for no
  debounce". A duration is one number and one unit: `"90s"`, never
  `"1m30s"`; no days (`"24h"`). Options were ISO 8601 (`"PT30S"`: hard to
  read on call), combined units (several spellings of one value, a loop
  instead of one pattern), or plain milliseconds (what the files held
  before: `30` can't be told apart from a count, which is now also an
  integer).
- **The old forms are refused by name.** `for_duration` and `resolve_for`
  are refused with a message naming `debounce` and `resolve_debounce`, and
  `"type": "n_of_m"` with one naming `threshold` with `"debounce": <count>`.
  A config that silently meant something else after an upgrade is the
  trap strict loading exists to prevent; an unknown-key message alone
  would not say where the setting went.

### The benchmark

The stack benchmark's 3-of-5 rules (`bench/rules.py`) became `threshold`
with `debounce=Samples(3)`, the closest equivalent. In vmalert, `Samples(n)`
becomes `for` (or `keep_firing_for`) of `(n - 1) * scrape`: gregoreo counts
the first sample, vmalert's `for` measures the time after the first true
evaluation. `Samples(1)` sets no `for`. The charts from before and after
this change are not directly comparable (ADR 0014's note of 2026-12-13).

### The phase machine is drawn as marble diagrams, and a test runs them

The one phase machine is explained in [docs/checks.md](../../gregoreo/facts/docs/checks.md) by
pictures, not prose, and each picture is executed. A diagram is a fenced
block with the language `marble`: one row per line, one column per sample.

```marble
check:   threshold 0.9, debounce 2
value:   0.1  0.95  0.95  0.1
count:   .    1     .     .
phase:   OK   PEND  FIRE  OK
notify:  .    .     ●     ○
```

The format is a contract, not a drawing convention:

- `check:` is required, in the words of a check file (`threshold 0.9,
  debounce 3, resolve_debounce 2, max_gap 30s`; an integer is a count, a
  string with a unit a duration), parsed by the config's own parsers.
- `value:` is required (`NaN` is a NaN); `series:` and `t:` (seconds) are
  optional inputs, a series per column and a data time per column (15 s a
  column when absent); a `t:` that goes back in time is refused.
- `count:`, `phase:` (`OK`, `PEND`, `FIRE`, `RESOLV`) and `notify:` (`●`
  the alert went FIRING, `○` it resolved, `.` nothing; the marks of the
  hand-drawn diagrams in docs/checks.md) are expected rows, compared only
  when present. With `series:`, `count` and `phase` are the column's own
  series; `notify` is the alert's, one per check.
- Columns are aligned in the canonical layout `render` draws; a misaligned
  block fails, and the error gives the whole block as `render` draws it.

`tests/test_marble_docs.py` collects every `marble` block of `docs/**/*.md`
and feeds its `value:` row to a real `ThresholdCheck` through
`SeriesCheck.apply`, so NaN filtering and the alert rule are the code's own.
A wrong diagram fails naming the file, the line of its row and the first
column that differs; a malformed one names the line that is malformed. The
parser and runner are a test helper (`tests/marble.py`), with no footprint
in `gregoreo/`. Options were prose with a table of transitions (cannot be
run, drifts), diagrams as images (the source is not what the test runs) and
plain code blocks (nothing can tell them from any other); the reasons are in
the helper's docstring.

## The known gap: one type is not enough on its own

One type keeps the phase machine (PENDING, RESOLVING, debounce) in one
place. It does not make checks expressive enough. A threshold over one
series' raw samples cannot say "the error ratio of the API is above 1%",
"the request rate rose", or "this series stopped reporting". Proving
gregoreo's claim that an alert is a materialized view needs:

- **derived series**: rate and increase over a window, aggregation across
  series (`sum by`), ratios such as SLO error ratios;
- **absent()**, which needs a way to tell that time passed with no events:
  a **watermark** in the log.

Neither is built here. Their design (a check language of operators ending
in this same threshold phase machine, WAL events as check inputs,
continuous aggregation with explicit staleness, the watermark, and a
config compiler) is ADR
[0044](0044-the-check-language-and-the-config-compiler.md). New
expressiveness comes from operators feeding the one check type, not from
new check types.

## Consequences

- One semantics to explain: "above for N samples, or for a duration,
  without a break, per series". One codec, one fuzzed decoder, one set of
  equivalence machines and time-lapses, one type for the Rust port.
- A count is a duration that depends on the scrape interval: `debounce: 3`
  is 20 s after the first sample at a 10 s scrape and 2 s at a 1 s one, and
  both replicas of an HA pair getting through (no leader election, ADR
  0034) or a changed scrape interval changes the real time. A duration is
  the form to use when wall time matters (docs/gotchas.md).
- Every threshold check's definition changed: `debounce` and
  `resolve_debounce` are each an object with a `samples` key or an `ms`
  key (the key names the measure, so a count and a duration of the same
  number differ). So every check has
  a new identity: a store started with the new code on an old log would
  close the old identities and announce the new ones (ADR 0026). In
  practice an old log is refused first, by its snapshot version.
- A check that relied on dip tolerance (n < m) has no equivalent: it
  fires later or not at all on a flapping input, until a smoothing derived
  series exists (ADR 0044).
- Old configs fail at start, loudly, naming the replacement; nothing is
  converted for them.
