# What many checks cost a shard

Each segment begins with a snapshot, which holds every definition in force and the state of every
check. This is what that costs with up to 100,000 checks, the most there may be, what a restart
with them costs, and what it costs to define checks on a running shard.

Measured on 2026-12-27, `gregoreo/` as at `ee7022f5`, where a start writes as many definitions to
a record as fit; the bytes and counts came out the same when a check began to judge from its
definition on. Bytes, reads, writes and records are those of the log's segments alone, and hold on
any machine. **Seconds are internal numbers
of the reference container** (ADR [0046](../adr/0046-measure-what-transfers.md)): CPython
3.14.11 on one core of a Linux VM on an Apple laptop, other containers running beside it, the
files in the page cache. They say which design question is worth asking, and nothing about
another engine or another machine.

```sh
docker compose --profile dev run --rm dev uv run python -m bench checks-cost   # about 2 minutes
```

The bundles were measured later that day, when a running store began to take them. The bytes and
counts of the other rows came out the same again. On 2026-12-28 each snapshot became 4 bytes shorter, as
it no longer counts the checks that ended. The bytes are of that day, the seconds as before. That day
too a bundle got its bound of 1,000,000 pairs, and the row D-all was measured anew. The counts of the
restarts and the sizes of the audits are of that day as well: the benchmark defines its checks through bundles of up to
64,000 bytes since then, some more records than when a start wrote them.

What the text says of shards that are in no row was measured on the same code by scripts of their
own, which are not kept.

## The snapshot at a roll

One series, which every check matches, with one sample under every threshold.

| Row | Definitions section | Whole snapshot | Payloads | Writes | Seconds of the roll | Predicted definitions |
|---|---:|---:|---:|---:|---:|---|
| S 100,000 × 250 bytes | 27,300,012 | 34,100,193 | 521 | 523 | 0.30 | 27.3 MB, 417 payloads |
| S 2,048 × 16,384 bytes | 33,601,548 | 33,740,993 | 515 | 517 | 0.05 | at most 35.9 MB |
| S 100,000 × 335 bytes | 35,800,012 | 42,600,193 | 651 | 653 | 0.34 | at most 35.9 MB |

The definitions are as predicted. What the 417 payloads left out is the checks' states: 68
bytes a check, 6.8 MB for 100,000. The writes are the payloads, the segment's header and the
snapshot's end.

Two things in a snapshot grow with what the checks do, and no limit on definitions bounds them:

- **Series.** A state has 35 bytes for each series its check follows, and here each follows
  one. 100,000 checks add 3.5 MB to every snapshot for each further series they follow.
- **Alerts.** A check that fires has its open alert in the snapshot, and the notification while
  it is owed, with the labels of its series. Measured as the difference between the snapshots
  of the same 200 checks, then 400, quiet and firing, with nothing delivered: 123 bytes a check
  when the series' one label is `__name__="up"`, and 307 when it has the labels of the third
  row, which are 184 bytes longer. It does not grow with the series a check follows
  (one, two and five were tried), as each check has one alert here (no `independent_by`).

A check that ended adds nothing, however many did (ADR
[0089](../adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)). Before
2026-12-28 each identity that ever ended stayed in every later snapshot, with some 30 bytes.

So the third row, which is 40.6 MiB, is not the greatest snapshot of 32 MiB of definitions.
Worked out from these sizes, 100,000 such checks pass 64 MiB:

| The checks | Pass 64 MiB at |
|---|---|
| all quiet | nine series a check |
| all firing and owed, 123 bytes each | five series a check |
| all firing and owed, 307 bytes each | one series a check: 69.9 MiB |

## A restart

The same three shards, opened again with the same checks.

| Row | Bytes read | Reads | Records | Writes | Seconds | Predicted |
|---|---:|---:|---:|---:|---:|---|
| R 100,000 × 250 bytes | 153,153,943 | 4,932 | 2,466 | 0 | 31.3 | the snapshot once |
| R 2,048 × 16,384 bytes | 168,446,985 | 5,856 | 2,928 | 0 | 13.0 | the snapshot once |
| R 100,000 × 335 bytes | 195,668,399 | 6,240 | 3,120 | 0 | 34.8 | the snapshot once |

The prediction was wrong. A start reads each segment of the hot tail twice, once to check every
record and once to replay it, and the head of each, up to the end of its snapshot, once more.
In the first row the closed segment has 25,413,177 bytes, 169 of them its head, and the active
one, which is a head alone, 34,109,140: twice the first, 169, and three times the second.

These are the log's segments only. A start also reads two other files, which are not in the
rows: `audit.log`, whole, and the series catalog. The audit has an entry for each definition:

| Shard | `audit.log`, read once | Catalog, read twice |
|---|---:|---:|
| 1,000 × 250 bytes | 274,124 | 237 |
| 100,000 × 250 bytes | 27,408,008 | 237 |
| 2,048 × 16,384 bytes | 33,615,912 | 16,127 |
| 100,000 × 335 bytes | 35,910,384 | 322 |

So of the segments a start reads the hot tail alone, as ADR
[0042](../adr/0042-local-recovery.md) asks, and the audit grows with every definition there
ever was, which that ADR leaves as it is. These shards have no older segment that could have
been read; that a start does not grow with the closed segments is measured by
`bench.recovery`, in that ADR.

## A bundle that defines checks

One bundle, reported to a running store whose series have a sample each.

| Row | Series | Pairs of a new check and a series it takes | Calls of the checks' `apply` | Reads of the log | Seconds |
|---|---:|---:|---:|---:|---:|
| D1, one check that takes every series | 10,000 | 10,000 | 10,000 | 0 | 0.03 |
| D1 | 100,000 | 100,000 | 100,000 | 0 | 0.44 |
| D257, 257 checks that take one series each | 10,000 | 257 | 257 | 0 | 0.03 |
| D257 | 100,000 | 257 | 257 | 0 | 0.03 |
| D-all, 100 checks that take every series each | 10,000 | 1,000,000 | 1,000,000 | 0 | 3.7 |
| one check that takes every series | 1,000,000 | 1,000,000 | 1,000,000 | 0 | 7.3 |
| before the bound: 257 checks that take every series each | 10,000 | 2,570,000 | 2,570,000 | 0 | 7.9 |
| 362 checks of six labels that take none | 10,000 | 0 | 0 | 0 | 1.9 |
| the same | 100,000 | 0 | 0 | 0 | 21.7 |
| 440 checks | 10,000 | 1,000,000 | 1,000,000 | 0 | 4.8 |
| the same | 100,000 | 1,000,000 | 1,000,000 | 0 | 17.2 |

A bundle costs its pairs, and the finding of them. A matcher walks the series that have its rarest label. In D257
that is one, so the row is the same among ten times as many. Where every label is common it is many, also when the
check takes none of them. The last four rows were measured by scripts that are not kept, their seconds alone: that the calls are
the pairs, and that nothing is read, is what the rows above show. The other
rows of 10,000 series are the command's. Those with more are of the same function, `bundle` in
`bench/checks_cost.py`, called with that number.

D-all stands at the bound: a bundle may bring 1,000,000 pairs, and with a 101st check it is refused, in
0.24 s and before anything is written (ADR
[0089](../adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md), "At
most 1,000,000 pairs a bundle"). Four runs took 3.7 to 4.5 s, and the peak of the process grew by 259 MiB,
from 50 to 310, some 270 bytes a pair. The 257 checks of the row before the bound took 663 MiB. Memory is
an internal number, as the seconds are.

A pair costs after the bundle too: 35 bytes in every later snapshot, also when no sample of the
series was seen. After D-all each segment begins with a snapshot of 35,350,360 bytes. And a start applies
again each bundle in the hot tail, removed checks included: 6.1, 11.6 and 17.9 s after one, two and three rounds of
defining and removing 100 checks over 10,000 series.

What a bundle of definitions of 250 bytes each writes to the log, on a shard without a series:

| Row | Definitions | Bytes written | Writes | Syncs |
|---|---:|---:|---:|---:|
| W1 | 1 | 283 | 1 | 1 |
| W10 | 10 | 2,569 | 1 | 1 |
| W257 | 257 | 65,307 | 1 | 1 |

A record has 29 bytes and 254 for each definition. The 257 of the last row are the most that fit one.

**The number that led to this.** Before, a check that began was given the samples of the hot tail. One
pass over a full one, two segments of 64 MiB with 5.4 million samples, took 18.4 s, and 17.7 s in
another run. `ingest` has one thread and its clients wait ten seconds for an acknowledgement, so no
running shard could have taken a definition. Since then a check judges from its definition on, and
reads nothing (ADR
[0089](../adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).

## The numbers at which the design changes

| The question | The limit | Measured | Answer |
|---|---|---|---|
| Do 33,554,432 bytes of definitions fit? | a snapshot of 64 MiB, a roll of 5 s | 40.6 MiB, 0.34 s, for quiet checks of one series each | Under both there. Over 64 MiB with nine series a check, or with fewer when the checks fire: from one to five, by the labels of their series |
| Does a start read more than the hot tail? | any byte of an older segment | none, in shards that have no older one | No. Of the segments it reads the hot tail twice and the snapshots in it three times; beside them, the audit and the catalog |
| Does a bundle of 257 checks pass within the ten seconds its client waits? | 10 s | 0.03 s where each takes one series, 7.9 to 14.1 s where each took all of 10,000, in runs on the same machine, the slower ones with other work beside them | Yes where each takes few series. Where each took all of 10,000 there was no margin, so a bundle has a bound since: 1,000,000 pairs, which took 3.4 to 7.3 s with few checks or few series, and 17.2 s with 440 checks over 100,000 series: the bound is of the pairs and not of the time. The 257 checks pass with up to 3,891 series each, and are refused with more (ADR 0089) |

The 33,554,432 bytes, half a segment, are the bound of the definitions that a client reports: a bundle
that would leave more is refused. A start is not held to it.
