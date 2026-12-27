# How checks work

A check is a rule over a set of series, for example "CPU above 90% for 10
seconds, for every series of `job=api`". gregoreo evaluates it in the write
path: each sample is judged as it is written, and the decision is in the
log, in the same order as the sample that caused it.

A check works on two levels, and keeping them apart is the point of this
page:

1. **Evaluation, per series.** Is *this* series breaking the rule? Every
   series has its own state (`ok`, `pend`, `FIRE`), its own window for
   `debounce` / `resolve_debounce`.
2. **The alert, per check.** What the check tells the world. By default a
   check is **one alert**: it fires once, when its first series fires, and
   resolves once, when its last firing series returns to `ok`. With
   `independent_by` it is one alert per value of the listed labels.

## Reading the diagrams

These are marble diagrams drawn by hand: time runs left to right, one
column per scrape, one row per series. Every hand-drawn diagram on this
page assumes a scrape every **10 s**. (The `marble` blocks under "The
series phase machine, drawn" are a different, executable format with its own
default of 15 s a column; see there.)

| Mark | Meaning |
|---|---|
| `·` | sample at or below the threshold |
| `▲` | sample above the threshold |
| `ok` / `pend` / `FIRE` | the series' evaluation state after that sample |
| `firing` | how many series of the alert are in `FIRE` |
| `──` / `━━` | the alert is OK / FIRING |
| `●` | the alert fires: one notification, FIRING |
| `○` | the alert resolves: one notification, OK |
| `✕` | the series is dropped (by an operator); its row ends |

The check in every diagram: `cpu > 90`, `debounce = "10s"` (a series
fires on its second sample in a row above 90), no `resolve_debounce` (it
returns to `ok` on its first sample at or below).

## Debounce: a count of samples or a duration

`threshold` is the only check type
([ADR 0043](../../../docs/adr/0043-one-check-type.md)). It waits before firing
(`debounce`) and before resolving (`resolve_debounce`), each in one of two
forms, or not at all when the key is left out:

- **A count of samples**, a JSON integer (`Samples(n)` in code): the n-th
  sample in a row on the same side of the threshold. The sample that
  opens the wait counts as the first, so `debounce = 2` fires on the
  second sample above, and `debounce = 1` is the same as no debounce.
- **A duration**, a string like `"500ms"`, `"10s"`, `"5m"` or `"1h"`
  (`Duration(ms)`): a sample at least that long, in data time, after the
  wait's first.

Both are **per series**: each series counts its own samples and keeps its
own window (see "Why evaluation stays per series" below). At the 10 s
scrape of the hand-drawn diagrams, `debounce = 2` and `debounce = "10s"`
decide the same. They stop being the same when the scrape interval
changes: a count is a duration that depends on the scrape interval
([gotchas](gotchas.md#a-count-debounce-is-a-duration-that-depends-on-the-scrape-interval)).
A NaN sample neither counts nor breaks a wait, and with `max_gap` a sample
after a longer silence starts the wait again at 1.

## The series phase machine, drawn

Under the per-series state of the diagrams above, a `threshold` series is
in one of four phases: `OK`, `PENDING` (above the threshold, waiting to
fire), `FIRING`, and `RESOLVING` (at or below it, waiting to resolve; to
everything outside the check it is still firing: `SeriesState.firing`
is true in `FIRING` and `RESOLVING`). The diagrams in this
section are marble diagrams that a test runs: it feeds the `value:` row to
a real `Check`, through the same entry point the store uses
(`Check.apply`), and compares what the diagram claims with what the
check does. A diagram that no longer matches the code fails the build
(`tests/test_marble_docs.py`, [ADR 0043](../../../docs/adr/0043-one-check-type.md)).

### The series phase machine is an eFSM

A check is the aggregate over its series; each series runs the series
phase machine (`SeriesPhaseMachine`, in
[`series_phase_machine.py`](../domain/checks/series_phase_machine.py)),
an extended finite state machine (eFSM). Its finite state is
the series phase (`SeriesPhase`: `OK`, `PENDING`, `FIRING`, `RESOLVING`).
Its extended variables are the rest of the series state (`SeriesState`):
the window of a `PENDING` or `RESOLVING` phase (`since`, the data time of
its first sample, and `count`, the samples it holds) and the time of the
series' last sample (`last_seen`). Its guards are the debounce, the
resolve debounce and `max_gap` (with the threshold, its four guards, which
`Check` reads through it): they decide, from those variables and the
new sample, which of the allowed moves a sample makes. The allowed moves
are `TRANSITIONS` in
[`phases.py`](../domain/checks/phases.py), each a `PhaseEdge`, the one
place the transitions live; a move not in it is refused.

### Reading the marble diagrams

One line is one row, one column is one sample. The check is written in
the words of a check file: an integer debounce is a count of samples, a
string with a unit (`30s`) is a duration.

| Row | Meaning |
|---|---|
| `check:` | the check: `threshold 0.9, debounce 3, resolve_debounce 2, max_gap 30s`; only `threshold` is required |
| `series:` | optional: the series of each column (`a b a b`); without it every column is one series |
| `t:` | optional: the data time of each column in seconds, never going back; without it, 15 s a column, the first at 0 |
| `value:` | the sample of each column; `NaN` is a NaN |
| `count:` | expected: samples in the series' running window after this sample, or `.` for no window |
| `phase:` | expected: the series' phase after this sample: `OK`, `PEND`, `FIRE` or `RESOLV` |
| `notify:` | expected: `●` the alert went firing (one notification), `○` it went ok (one notification), `.` nothing |

Unlike the hand-drawn diagrams (10 s a scrape), a `marble` block with no
`t:` row places its columns 15 s apart.

A row of the expected kind that is absent is not compared, so a diagram
shows only what it is about. `count` and `phase` are the state of the
column's own series. `notify` is about the alert, which is one per check
(see below), so with several series only the first to fire and the last to
resolve send anything.

A window is a count of samples that exists only while a series waits: in
`PEND` and `RESOLV`. In `OK` and `FIRE` there is no window, so `count:`
shows `.`, including on the sample that fires.

### A dip resets the count

`debounce 3` fires on the third sample in a row above 0.9. A sample at or
below it ends the wait, and the next one starts again at 1:

```marble
check:   threshold 0.9, debounce 3
value:   0.95  0.95  0.2  0.95  0.95  0.95  0.2
count:   1     2     .    1     2     .     .
phase:   PEND  PEND  OK   PEND  PEND  FIRE  OK
notify:  .     .     .    .     .     ●     ○
```

Columns 1 and 2 reach a count of 2; column 3 resets it, and the wait
starts over at column 4. Column 6 is the third in a row: the series fires
and the notification goes out, and `count:` shows `.` there because a
firing series is no longer waiting, so it has no window to count. Column 7
is below: with no `resolve_debounce` the series is `OK` again at once, and
the alert resolves.

### A duration debounce counts time, not samples

`debounce 30s` fires on the first sample at least 30 s of data time after
the one that opened the wait. The `t:` row gives each sample's time:

```marble
check:   threshold 0.9, debounce 30s
t:       0    5     12    20    33    40    55
value:   0.2  0.95  0.95  0.95  0.95  0.95  0.2
count:   .    1     2     3     4     .     .
phase:   OK   PEND  PEND  PEND  PEND  FIRE  OK
notify:  .    .     .     .     .     ●     ○
```

The wait opens at t=5. Column 5 (t=33) is the fourth sample in a row but
only 28 s after the first, so it keeps waiting; column 6 (t=40) is 35 s
after it and fires. A count of 4 would have fired a column earlier: a
count follows the scrapes, a duration follows the clock
([gotchas](gotchas.md#a-count-debounce-is-a-duration-that-depends-on-the-scrape-interval)).

### `resolve_debounce`: a blip is not a recovery

`resolve_debounce 2` makes a firing series wait for its second sample
at or below the threshold. In between it is `RESOLV`, which the alert
still counts as firing, and a sample above sends it straight back to
`FIRE`:

```marble
check:   threshold 0.9, resolve_debounce 2
value:   0.95  0.2     0.95  0.2     0.2  0.95
count:   .     1       .     1       .    .
phase:   FIRE  RESOLV  FIRE  RESOLV  OK   FIRE
notify:  ●     .       .     .       ○    ●
```

Column 2 is the first sample below: `RESOLV`, count 1, nothing sent.
Column 3 is above again: back in `FIRE`, still nothing sent, the alert never
closed. Columns 4 and 5 are two in a row below: `OK`, and the alert resolves.

### `max_gap`: after a silence the count restarts at 1

With `max_gap 30s`, a sample that arrives more than 30 s after the previous
one of its series restarts a running wait at that sample. Nobody knows what
the value did during the silence, so the samples before it can't vouch for
the ones after:

```marble
check:   threshold 0.9, debounce 3, max_gap 30s
t:       0     15    100   115   130
value:   0.95  0.95  0.95  0.95  0.95
count:   1     2     1     2     .
phase:   PEND  PEND  PEND  PEND  FIRE
notify:  .     .     .     .     ●
```

Columns 1 and 2 count to 2. Column 3 comes 85 s after column 2, so the count
restarts at 1 instead of reaching 3 and firing; the series fires on column
5. A gap never changes the phase by itself: it only starts a wait again.

### NaN is no sample

A NaN says nothing about the threshold (Prometheus uses it as a staleness
marker), so it is dropped before the check sees it: it does not count and
it does not break the wait. The columns with NaN repeat the state of the
column before:

```marble
check:   threshold 0.9, debounce 3
value:   0.95  NaN   0.95  NaN   0.95  0.2
count:   1     1     2     2     .     .
phase:   PEND  PEND  PEND  PEND  FIRE  OK
notify:  .     .     .     .     ●     ○
```

Three samples above, with two NaNs between them: the series fires on the
fifth column, the third sample above.

### Two series, two counts

Each series has its own window. These samples alternate between `a` and `b`
(`debounce 2`); if the check kept one count for both, column 2 would fire:

```marble
check:   threshold 0.9, debounce 2
series:  a     b     a    b     a     b     a
value:   0.95  0.95  0.2  0.95  0.95  0.95  0.95
count:   1     1     .    .     1     .     .
phase:   PEND  PEND  OK   FIRE  PEND  FIRE  FIRE
notify:  .     .     .    ●     .     .     .
```

Column 4 is `b`'s second sample in a row above: `b` fires and the alert
goes FIRING. `a` was reset at column 3, so it is at 1 after column 5. At
column 7 `a` fires too, but the alert is already firing: nothing is sent.

### `debounce 1` is no debounce

The sample that opens a wait counts as the first, so `debounce 1` is held at
once: the same decisions as a check with no `debounce` at all (it is a
different definition, so a different identity,
[gotchas](gotchas.md#a-count-debounce-is-a-duration-that-depends-on-the-scrape-interval)).

```marble
check:   threshold 0.9, debounce 1
value:   0.2  0.95  0.95  0.2  0.95
count:   .    .     .     .    .
phase:   OK   FIRE  FIRE  OK   FIRE
notify:  .    ●     .     ○    ●
```

The same samples, no `debounce`:

```marble
check:   threshold 0.9
value:   0.2  0.95  0.95  0.2  0.95
count:   .    .     .     .    .
phase:   OK   FIRE  FIRE  OK   FIRE
notify:  .    ●     .     ○    ●
```

## One alert per check (the default)

```
t (s)                     0     10    20    30    40    50    60    70
cpu{host=a}               ·     ▲     ▲     ▲     ·     ·     ·     ·
  evaluation              ok   pend  FIRE  FIRE   ok    ok    ok    ok
cpu{host=b}               ·     ·     ▲     ▲     ▲     ▲     ·     ·
  evaluation              ok    ok   pend  FIRE  FIRE  FIRE   ok    ok
alert: firing             0     0     1     2     1     1     0     0
                        ──────────────●━━━━━━━━━━━━━━━━━━━━━━━○─────────
```

- **t=20**: host a fires; the alert goes FIRING. One notification, caused
  by a's sample at t=20.
- **t=30**: b fires too. The alert is already firing: **nothing is sent**.
- **t=40**: a returns to `ok` while b is still firing. The alert stays
  firing: **nothing is sent**. Which series keep it firing changes; the
  alert does not.
- **t=60**: b, the last firing series, returns to `ok`; the alert resolves.
  One notification, caused by b's sample at t=60.

Two hosts with a problem, two notifications in total, not four. With a
thousand hosts and a network outage that hits all of them, still two.

Want separate alerts per host? Define separate checks, or use
`independent_by`.

## Order within a scrape

The samples of one scrape are judged one by one, in the order they are
written. That is what makes a live store, a replay of the log and a restart
from a snapshot decide the same: each decision belongs to one sample, at
one LSN. So if the last firing series leaves in the same scrape in which
another one fires, and its sample is written first, the alert resolves and
fires again, at the same timestamp (a written before b at t=40):

```
t (s)                     0     10    20    30    40    50    60    70
cpu{host=a}               ·     ▲     ▲     ▲     ·     ·     ·     ·
  evaluation              ok   pend  FIRE  FIRE   ok    ok    ok    ok
cpu{host=b}               ·     ·     ·     ▲     ▲     ▲     ·     ·
  evaluation              ok    ok    ok   pend  FIRE  FIRE   ok    ok
alert: firing             0     0     1     1    0,1    1     0     0
                        ──────────────●━━━━━━━━━━━○●━━━━━━━━━━○─────────
```

Four notifications: FIRING (a, t=20), OK (a, t=40), FIRING (b, t=40), OK
(b, t=60). Written b first, the count goes 1, 2, 1 at t=40 and nothing is
sent there. An alert-level hold-off (wait a moment before resolving, in
case another series fires) would hide the difference, at the price of
delaying every resolve and of state that waits for data that may never
come. It is not built.
What closes the gap instead is the series' own `resolve_debounce`, next.

## Handing over between series: `resolve_debounce`

A series leaving `FIRE` waits `resolve_debounce` before it returns to `ok`;
until then it still counts as firing (its state shows `FIRE`). That same
wait lets the alert pass from one series to the next without resolving.
The check here: `debounce = "10s"`, `resolve_debounce = "20s"` (a series
returns to `ok` once it has been at or below 90 for 20 s; at this scrape,
`resolve_debounce = 3` is the same):

```
t (s)                     0     10    20    30    40    50    60    70
cpu{host=a}               ·     ▲     ▲     ▲     ·     ·     ·     ·
  evaluation              ok   pend  FIRE  FIRE  FIRE  FIRE   ok    ok
cpu{host=b}               ·     ·     ·     ·     ▲     ▲     ▲     ▲
  evaluation              ok    ok    ok    ok   pend  FIRE  FIRE  FIRE
alert: firing             0     0     1     1     1     2     1     1
                        ──────────────●━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
```

- **t=40**: a drops to 90 or below, but stays firing while its
  `resolve_debounce` runs. b goes `pend`.
- **t=50**: b fires. The alert is already firing: nothing is sent.
- **t=60**: a's 20 s are up and it returns to `ok`. b is still firing, so
  the alert stays firing: nothing is sent.

The same samples with no `resolve_debounce`: a returns to `ok` at t=40, before
b fires, so the alert resolves and fires again:

```
t (s)                     0     10    20    30    40    50    60    70
cpu{host=a}               ·     ▲     ▲     ▲     ·     ·     ·     ·
  evaluation              ok   pend  FIRE  FIRE   ok    ok    ok    ok
cpu{host=b}               ·     ·     ·     ·     ▲     ▲     ▲     ▲
  evaluation              ok    ok    ok    ok   pend  FIRE  FIRE  FIRE
alert: firing             0     0     1     1     0     1     1     1
                        ──────────────●━━━━━━━━━━━○─────●━━━━━━━━━━━━━━━
```

The handover is seamless when the new series fires before the old one
returns to `ok`:

```
b's first sample above + b's debounce  <  a's first sample below + a's resolve_debounce
```

Here 40 + 10 < 40 + 20 (both debounces as durations; a count of n
samples stands for (n-1) scrapes). If both happen at the same timestamp, the order in
which the samples are written decides (previous section). So to keep
an alert open across a handover, set `resolve_debounce` to at least the
time between the old series recovering and the new one breaking, plus
`debounce`. A longer `resolve_debounce` delays every resolve by as much,
and that is the trade-off you are choosing.

## One alert per label value: `independent_by`

```json
{
  "type": "threshold",
  "name": "cpu_high",
  "matcher": {
    "job": "api"
  },
  "threshold": 90,
  "debounce": "10s",
  "independent_by": [
    "cluster"
  ]
}
```

Series are grouped by the values of the listed labels; each group is its
own alert, firing and resolving independently of the others.

```
t (s)                     0     10    20    30    40    50    60    70
cpu{cluster=x,host=a}     ·     ▲     ▲     ▲     ▲     ·     ·     ·
  evaluation              ok   pend  FIRE  FIRE  FIRE   ok    ok    ok
cpu{cluster=x,host=b}     ·     ·     ▲     ▲     ▲     ▲     ·     ·
  evaluation              ok    ok   pend  FIRE  FIRE  FIRE   ok    ok
cpu{cluster=y,host=c}     ·     ·     ·     ·     ▲     ▲     ▲     ·
  evaluation              ok    ok    ok    ok   pend  FIRE  FIRE   ok
cluster=x: firing         0     0     1     2     2     1     0     0
                        ──────────────●━━━━━━━━━━━━━━━━━━━━━━━○─────────
cluster=y: firing         0     0     0     0     0     1     1     0
                        ────────────────────────────────●━━━━━━━━━━━○───
```

- `cpu_high{cluster=x}` fires at t=20 and resolves at t=60. At t=30 b joins
  it: no notification.
- `cpu_high{cluster=y}` fires at t=50 and resolves at t=70, on its own.
- `independent_by: []` (the default) is the first diagram: one group, one
  alert.
- A series without one of the listed labels belongs to the group where
  that label is empty, the way Prometheus treats a missing label.

`independent_by` is part of the check's definition, so changing it changes
the check's identity (see below): the old alerts are closed, and the
new ones open at the next samples.

## Why evaluation stays per series

The same check, but `debounce = "20s"` (a series fires on its third
sample in a row above 90; at this scrape, `debounce = 3` is the same):

```
t (s)                     0     10    20    30    40    50    60    70
cpu{host=a}               ·     ▲     ▲     ·     ·     ·     ·     ·
  evaluation              ok   pend  pend   ok    ok    ok    ok    ok
cpu{host=b}               ·     ·     ·     ▲     ▲     ·     ·     ·
  evaluation              ok    ok    ok   pend  pend   ok    ok    ok
alert: firing             0     0     0     0     0     0     0     0
                        ────────────────────────────────────────────────
```

Some host was above 90 from t=10 to t=40, but no host was above 90 for
20 s, nor for three samples in a row. "Above for 20 s" and "above for 3
samples" are facts about one series' history. If the check
kept one shared state, a's two samples and b's two samples would add up to
four in a row, and it would fire on something that never happened. So the
alert is built *from* per-series evaluations; it never replaces them.

A shared clock also gets weaker as the alert grows. With a thousand series,
at almost any moment some series has a short spike, and the spikes overlap.
So "some series above 90" holds all the time, and a shared `debounce`
would let it through, although no host has a problem. Per series,
`debounce` filters spikes the same way for two series or for two
thousand, whether it counts samples or measures time. That is also how
Prometheus counts `for`: per alert instance, before Alertmanager groups
the instances into one notification.

## A removed or changed check

A check's identity is its name and a hash of its definition,
`cpu_high@3f2a…` (ADR 0026). When the config read at a start no longer
has a check, gregoreo writes `CheckRemoved` to the log (LSN `C`), and when it
has another version of it, `CheckDefined` (ADR 0086). Either
sends **one** closing for the identity that ended.

A removal is no sample, so it is no column of a marble diagram. No sample
closes this alert, however long the diagram:

```marble
check:   threshold 0.9
value:   0.1  0.95  0.95
phase:   OK   FIRE  FIRE
notify:  .    ●     .
```

The removal after it does:

```
log (LSN →)    ──S────S────S────────────────C─────────
alert           ──────●━━━━━━━━━━━━━━━━━━━━━○─────────
notified              FIRING                CheckClosing(cpu_high@3f2a…, lsn=C)
```

`CheckClosing` names no series and no group: "close everything you hold
open for this identity". gregoreo can't list what was open (the check and
its matcher are gone, and a FIRING sent just before a crash may have no
durable `Delivered`), so receivers close what they hold and **ignore a
closing for which they hold nothing** — a resolve without a trigger is
normal, like a duplicate.

A changed check is a new identity, so an edit while the problem is still
happening reads downstream as close + fire:

```
log (LSN →)       ──S────S────────────C────────S────
cpu_high@3f2a…     ──────●━━━━━━━━━━━━○─────────────   CheckClosing at C
cpu_high@9b1c…                        ─────────●━━━━   FIRING at the next sample
```

The old version, under the threshold 0.9:

```marble
check:   threshold 0.9
value:   0.5  0.95
phase:   OK   FIRE
notify:  .    ●
```

The definition that lowers it to 0.8 closes that alert, and opens none. The next
sample does:

```marble
check:   threshold 0.8
value:   0.95
phase:   FIRE
notify:  ●
```

With a debounce there is a gap as long as the debounce, in which nothing fires.

## A check judges from its definition on

A check knows nothing older than its definition (ADR
[0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).
Each series it follows begins in `OK` with nothing seen, however long it has been
over the threshold. The columns below are the samples after the definition, of a series that
stood at 0.95 for hours before it.

With no debounce the alert opens at the first of them, not at the definition:

```marble
check:   threshold 0.9
value:   0.95  0.95
phase:   FIRE  FIRE
notify:  ●     .
```

With `debounce = 3` the first is number one:

```marble
check:   threshold 0.9, debounce 3
value:   0.95  0.95  0.95
count:   1     2     .
phase:   PEND  PEND  FIRE
notify:  .     .     ●
```

A duration counts the same way, from the time of the first sample after the definition.
A series with no sample after it opens nothing.

## What the pages say

The pages of `query` tell the first as "removed" and the edit as one definition with what it changed
(`threshold 0.9 → 0.8`), not as a check that ended and another that began
([ADR 0086](../../../docs/adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)).
A receiver is told of both closings alike.

## An alert closed by a dropped series

An operator can drop whole series (`drop_series(matcher, note)`, ADR
0030): their definition, their state in every check, and their data for
reads. The drop is a record in the log, with who dropped them and why. A
dropped series leaves its check at the drop's LSN, and if it was its
alert's last firing series, **the drop closes the alert**, with a
notification that says the drop caused it. Here a is dropped at t=40,
between the scrapes of t=30 and t=40, while b stays `ok`:

```
t (s)                     0     10    20    30    40    50    60    70
cpu{host=a}               ·     ▲     ▲     ▲     ✕
  evaluation              ok   pend  FIRE  FIRE
cpu{host=b}               ·     ·     ·     ·     ·     ·     ·     ·
  evaluation              ok    ok    ok    ok    ok    ok    ok    ok
alert: firing             0     0     1     1     0     0     0     0
                        ──────────────●━━━━━━━━━━━○─────────────────────
                                                  cause: series_dropped
```

- **t=20**: a fires; the alert goes FIRING, caused by a's sample.
- **t=40**: a is dropped. It was the only firing series, so the alert
  closes: one OK at the drop's LSN, with `cause = series_dropped`, no value
  (no sample decided it), a's series and labels, and the drop's wall time
  as its timestamp.
- After t=40 a is gone: its samples are no longer read, and a sample with
  the same labels later is a new series, with a new ID, which starts from
  `ok` in every check.

If another series of the group were still firing, the drop would send
nothing, as when a series returns to `ok` while another keeps the alert
firing. A dropped series that was `pend` sends nothing either.

Why close the alert, and why say so: an alert whose only series is gone
can't resolve on its own any more (nothing will ever sample that series
again), and left open it would page forever. Closing it silently is the
Prometheus pitfall: when a series disappears, its alert resolves as if the
problem were fixed, and a host that died at 100% CPU looks healthy. So the
OK carries `cause`: `sample` (a sample moved the alert), `series_dropped`, or
`check_defined` (a definition announced it; no store does that any more).

## At least once: duplicates are normal

A notification is marked sent by a `Delivered` record in the log. If the
sender dies after it sent but before `Delivered` is
durable, the same notification goes out again after a restart:

```
store      ──S@L20──notify FIRING──✗ crash──restart──notify FIRING──Delivered──
receiver             FIRING (L20)                    FIRING (L20) → duplicate, ignore
```

Every notification carries its key: (check, version, group, lsn) for an
alert's FIRING or OK, (check, version, lsn) for a `CheckClosing`. The same
key means the same decision; receivers deduplicate by it.

## What a receiver must handle

- The same notification more than once (same key).
- A `CheckClosing` for an identity it holds nothing for.
- An OK for an alert whose FIRING it never saw (the FIRING was sent before
  a crash that lost the receiver's state, for example).
- An OK with `cause = series_dropped`: the alert closed because its last
  firing series was dropped, not because the value went back to normal.
  The problem may not be fixed, only no longer observed. Present it
  differently from a recovery ("closed: series dropped"), so nobody reads
  it as "it got better". Who dropped it and why is in the audit log (see
  below), next to the closing itself.

The first three are the same rule: notifications are idempotent
statements of state, not commands to be applied exactly once. The fourth
is about what a statement means: an OK says the alert is closed, `cause`
says why.

## Audit

Receivers are not the record: a webhook may be down, a pager may drop a
message, and a notification says only what was decided, not from what.
The record is the audit log (`audit.log`, ADR 0031), next to the WAL on
the same medium, which gregoreo never deletes:

- every FIRING and OK with what decided it: the sample (its series'
  labels and value), or the drop (its reason, the operator's note and the
  dropped series' labels);
- every definition of a check and every removal, every drop (an operator's with
  the labels of every series, a TTL sweep as a count and an ID range),
  every segment deleted early for the disk limit, and every delivery: to
  whom, how, where and when.

Samples and series definitions are left out: they are the raw data
retention is there to forget. Everything else is in, including events
added later. Entries read on their own, with labels rather than series
IDs, so they still mean something long after the WAL has aged out.
`TimeSeriesStore.audit()` reads it, in order.
