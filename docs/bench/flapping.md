# What a flapping series costs

Every decision a sample causes is a recorded fact (ADR
[0049](../adr/0049-decisions-are-facts-in-the-wal.md)), with no aggregation
in the WAL. So a series that flaps around its threshold writes an edge for
every sample. These are the bytes that costs in the three places it lands:
the log (`.seg`), the compacted segment (`.col`) and the audit
(`audit.log`). Bytes and counts only, measured on 2026-12-15 at `f987d1d`
with `bench/flapping.py`. They transfer to any machine (ADR
[0046](../adr/0046-measure-what-transfers.md)). `ConfigApplied`, named
below, was the record of a config's checks at that commit; each check has a
definition of its own since (ADR
[0086](../adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)).

## Method

Two stores on disk are fed the same samples, one write per scrape (15 s
apart), with 512 KiB segments. One store has a check that decides at
every sample, the other has no check. The check is `threshold` over 50,
debounce 3 samples, named `flapping` (n = 8 bytes). The series' labels
are:

```json
{
  "__name__": "cpu",
  "host": "web-0",
  "dc": "eu-1"
}
```

What the first store costs more is what its decisions cost.

- **Edges** are the `SeriesPhaseChanged` entries in the WAL, read back and
  counted with no fold. A **flap** is two edges: a window entered, then
  cancelled.
- **`.seg`** is every segment as written.
- **`.col`** is every closed segment, built into its compacted form as the
  compactor builds it (`compacted.build`). The two stores roll at
  different samples, so the difference is taken per sample and scaled back
  to the closed segments' edges.
- **Audit** is `audit.log`.

The three shapes:

| shape | samples | what makes the edges |
|---|---|---|
| periodic | 99, 10, 99, … at exactly 15 s | every sample is an edge: above enters PENDING, below cancels it |
| jittered | alternating above and below, random values, times 15 s ± 2 s | every sample is an edge, and the samples themselves no longer repeat |
| random | above or below at random, random values, jittered times | about half the samples are edges; a run of three above fires the alert |

Reproduce:

```sh
python -m bench.flapping --series 1 --samples 15000 --shape periodic
python -m bench.flapping --series 1 --samples 15000 --shape jittered
python -m bench.flapping --series 1 --samples 15000 --shape random
```

## Results

| shape | edges | alert changes | `.seg` B per edge | `.col` B per edge | `.col` B per sample without the check | audit B per edge |
|---|---|---|---|---|---|---|
| periodic | 15000 | 0 | 53.045 | 2.495 | 0.064 | 133.005 |
| jittered | 15000 | 0 | 53.045 | 2.623 | 4.299 | 133.005 |
| random | 8403 | 1842 | 69.312 | 5.540 | 4.132 | 165.670 |

A flap costs twice the per-edge figure: 106 B of `.seg`, 5.0 to 5.2 B of
`.col` and 266 B of audit for the shapes where every sample is an edge.

Each shape's `.col` comes from the closed segments only:
- periodic: 11037 edges in 11037 samples (with the check) against 12483
  samples (without);
- jittered: the same counts;
- random: 7267 edges in 13005 samples against 12483 samples.

## The WAL: 45 + n per edge

A phase entry is TYPE 1, BACK 2, SERIES_ID 8, FROM 1, TO 1, SINCE 8 and
COUNT 4, then CHECK (2 + n) and VERSION (2 + 16). That is 45 + n bytes: 53
for an 8-byte name, which is what the periodic and jittered runs measure.

The 0.045 above 53 is fixed costs, not per-edge entries. In the periodic
run it is 679 B over 15000 edges:
- its `ConfigApplied` record, which defines the check;
- an extra roll: a store that writes its decisions fills its segments
  sooner, and each new segment begins with a header and a snapshot;
- the check's section in each snapshot.

In the random shape, each `AlertChanged` adds its own entry, and its
bytes are counted against the edges.

## The compacted segment: 2.5 to 5.5 B per edge

zstd's output can't be derived by hand, so it is measured, not pinned.

- **Edges in step with the samples (periodic, jittered):** an edge costs
  about 2.5 B, whether the samples compress to 0.06 B (a repeating
  pattern) or to 4.3 B (random values and times). What the edges cost
  barely depends on how well the samples beside them compress.
- **Edges at random (random):** about half the samples are edges, and the
  alert opens and closes, so the entries' pattern is irregular. An edge
  then costs 5.5 B.

**Verdict.** The threshold set before measuring was 16 B of `.col` per
edge: above it, recording every edge would be reconsidered. All three
shapes stay well below it, the worst at about a third of it. Recording
every edge needs no change.

## The audit: 65 + n + L per edge

An audit phase entry has three parts:
- the entry head: SOURCE_LSN 8, KIND 1, LENGTH 4;
- the fields: CHECK (2 + n), VERSION (2 + 16), FROM, TO, CAUSE and
  HAS_WINDOW (1 each), TIMESTAMP 8, SINCE 8, COUNT 4;
- the sample: its labels (L bytes) and its VALUE 8.

That is 65 + n + L.

L is the labels' encoding: COUNT u32, then each name and each value as a
u16 length and its UTF-8 bytes. For the series' labels above, L = 4 +
(2 + 8 + 2 + 3) + (2 + 4 + 2 + 5) + (2 + 2 + 2 + 4) = 42. So an edge is
65 + 8 + 42 = 115 bytes.

The other 18 bytes per edge are the record each audit write is framed in:
a 17-byte header and a 1-byte continuation flag. Here every scrape is its
own write and holds one edge. A write holding many edges pays the 18 bytes
once.

The last 0.005 B per edge is the audit entry of the check's
`ConfigApplied`, 72 B, spread over the 15000 edges.

In the random shape, the audit per edge also carries the `AlertChanged`
transitions, which are audited too.

The audit has no compacted form today (ADR
[0031](../adr/0031-audit-log.md)). Its 65 + n + L bytes per edge, plus the
write's framing, is what a flapping series costs it for as long as the
audit is kept.
