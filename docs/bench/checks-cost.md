# What many checks cost a shard

A check that comes to a running shard warms up: one pass over the hot tail, the newest closed
segment and the active one. And each segment begins with a snapshot, which holds every
definition in force and the state of every check. These are the costs of both with up to
100,000 checks, the most there may be, and of a restart with them.

Measured on 2026-12-27, `gregoreo/` as at `335c825d`, where a check comes to a running store
by `subscribe` and every definition is a record of its own. Bytes, reads, writes and records
are those of the log's segments alone, and hold on any machine. **Seconds are internal numbers
of the reference container** (ADR [0046](../adr/0046-measure-what-transfers.md)): CPython
3.14.11 on one core of a Linux VM on an Apple laptop, other containers running beside it, the
files in the page cache. They say which design question is worth asking, and nothing about
another engine or another machine.

```sh
docker compose --profile dev run --rm dev uv run python -m bench checks-cost   # about 8 minutes
```

The other rows F are those of 10 and of 40 bundles (`--bundles`). W1 and W1 none are of a later
run than the rest.

## Warm-ups on a full hot tail

Two segments of 64 MiB, 1,000 series, one sample of each in a record. The active segment is
just short of its roll, so the hot tail has about as many samples as it can. The check that
comes matches every series, or none (`W1 none`), and makes no decision.

No check is in force on this shard. Each segment begins with a snapshot on top of its 64 MiB,
so with 100,000 checks of 250 bytes a full hot tail would be about 193 MiB (worked out). A pass
reads those bytes too, but does not decode them, so they cost it little time. Measured with
segments of 4 MiB: 5,000 checks in force make the hot tail 11.5 MB instead of 8.4, and a pass
0.47 s instead of 0.43 for a check that matches nothing, 1.23 s instead of 1.20 for one that
matches every series.

| Row | Passes | Bytes read | Reads | Records | Series held | Seconds | Predicted |
|---|---:|---:|---:|---:|---:|---:|---|
| W1 | 1 | 134,232,489 | 10,738 | 5,369 | 1,000 | 19.1 | 128 MiB, one pass |
| W1 none | 1 | 134,232,489 | 10,738 | 5,369 | 0 | 6.7 | |
| W10 | 10 | 1,342,324,890 | 107,380 | 53,690 | 1,000 | 184.9 | 1.25 GiB |
| W390 (worked out) | 390 | 52,350,670,710 | 4,187,820 | 2,093,910 | 1,000 | about 7,200 | 48.8 GiB |

A pass reads the hot tail exactly once, and ten read exactly ten times as much. What the check
matches changes no byte, only the time: 6.7 s is what reading and decoding 5.4 million samples
takes, and the rest is the check applying them. A check that decides as it warms up does more
than these, and has no row.

Just after a roll the hot tail is one segment and a snapshot, and a pass about half as dear:
some 3.4 s for a check that matches nothing and 9.5 s for one that matches every series, worked
out as half of the rows, not measured. So the two hours of W390, 390 times a pass, are an upper
bound: the log rolls while the bundles come, and most passes meet a hot tail that is not full.
Its bytes are no bound: the snapshots grow with the checks that came before. At the rate
measured above they add under a second to a pass, even with 100,000 checks.

## Bundles on a shard with no sample

257 definitions of 250 bytes a bundle, as many as one record of 64 KiB holds, and a pass
after each bundle. There is nothing to warm up from, and each pass reads and decodes all the
definitions written before it.

| Row | Definitions in the end | Bytes read | Reads | Definitions decoded | Seconds | Predicted |
|---|---:|---:|---:|---:|---:|---|
| F10 | 2,570 | 3,931,180 | 28,330 | 14,135 | 0.7 | |
| F20 | 5,140 | 15,006,960 | 108,060 | 53,970 | 2.6 | |
| F40 | 10,280 | 58,592,320 | 421,720 | 210,740 | 10.8 | |
| F390 (worked out) | 100,230 | 5,447,464,620 | 39,192,270 | 19,594,965 | about 1,000 | about 4.6 GiB, 19.5 million decoded |

The cost is the square of the bundles: twice as many read four times as much. After B bundles
the passes have met 257 × B × (B + 1) / 2 definitions, each in a record of 278 bytes (a header
of 17, 11 before the definition, 250 of it), and the 165 bytes at the segment's head B times.
The three measured rows are exactly that, so F390 is the same sum at 390: 5.07 GiB. The
prediction was 4.6 GiB because it took a bundle for one record, whose header its definitions
share. The seconds are 48 to 51 µs a definition in the three rows, taken as 50 here.

## The snapshot at a roll

One series, which every check matches, with one sample under every threshold.

| Row | Definitions section | Whole snapshot | Payloads | Writes | Seconds of the roll | Predicted definitions |
|---|---:|---:|---:|---:|---:|---|
| S 100,000 × 250 bytes | 27,300,004 | 34,100,189 | 521 | 523 | 0.42 | 27.3 MB, 417 payloads |
| S 2,048 × 16,384 bytes | 33,601,540 | 33,740,989 | 515 | 517 | 0.05 | at most 35.9 MB |
| S 100,000 × 335 bytes | 35,800,004 | 42,600,189 | 651 | 653 | 0.27 | at most 35.9 MB |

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
| R 100,000 × 250 bytes | 157,928,225 | 403,160 | 201,580 | 0 | 32.4 | the snapshot once |
| R 2,048 × 16,384 bytes | 168,505,651 | 11,316 | 5,658 | 0 | 12.8 | the snapshot once |
| R 100,000 × 335 bytes | 200,435,025 | 403,940 | 201,970 | 0 | 35.7 | the snapshot once |

The prediction was wrong. A start reads each segment of the hot tail twice, once to check every
record and once to replay it, and the head of each, up to the end of its snapshot, once more.
In the first row the closed segment has 27,800,326 bytes, 165 of them its head, and the active
one, which is a head alone, 34,109,136: twice the first, 165, and three times the second.

These are the log's segments only. A start also reads two other files, which are not in the
rows: `audit.log`, whole, and the series catalog. The audit has an entry for each definition:

| Shard | `audit.log`, read once | Catalog, read twice |
|---|---:|---:|
| 1,000 × 250 bytes | 292,034 | 237 |
| 100,000 × 250 bytes | 29,200,034 | 237 |
| 2,048 × 16,384 bytes | 33,640,482 | 16,127 |
| 100,000 × 335 bytes | 37,700,034 | 322 |

So of the segments a start reads the hot tail alone, as ADR
[0042](../adr/0042-local-recovery.md) asks, and the audit grows with every definition there
ever was, which that ADR leaves as it is. These shards have no older segment that could have
been read; that a start does not grow with the closed segments is measured by
`bench.recovery`, in that ADR.

## The numbers at which the design changes

| The question | The limit | Measured | Answer |
|---|---|---|---|
| Does one pass hold `ingest` too long? | 5 s, half of the 10 s a sender waits for an acknowledgement | 19.1 s on a full hot tail; 6.7 s for a check that matches nothing | On a nearly full hot tail over it, whatever the check matches. Just after a roll, at about half of that, over it for a check that matches every series and under it for one that matches nothing. A pass taken in slices, between the frames of the stream, would not hold the senders |
| Is a load of 100,000 checks on a full shard too long, where one pass is not? | an hour for 390 passes, if a pass is under 5 s | 2 hours at most, and a pass can be over 5 s | The question falls with the one above: a pass can be too long by itself |
| Is a pass worth making on a shard with no sample? | 1 GiB read in 390 passes, or any definition decoded | 5.07 GiB; 19.6 million decoded | Over both. The first bundle's pass already decodes its 257 definitions, and 1 GiB is passed at about 173 bundles |
| Do 33,554,432 bytes of definitions fit? | a snapshot of 64 MiB, a roll of 5 s | 40.6 MiB, 0.27 s, for quiet checks of one series each | Under both there. Over 64 MiB with nine series a check, or with fewer when the checks fire: from one to five, by the labels of their series |
| Does a start read more than the hot tail? | any byte of an older segment | none, in shards that have no older one | No. Of the segments it reads the hot tail twice and the snapshots in it three times; beside them, the audit and the catalog |

Open: whether the pass is sliced, and whether it is left out while no segment of the hot tail
holds a sample. Both are decided with the change that lets checks come to a running shard; these
are the numbers it starts from.
