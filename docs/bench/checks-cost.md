# What many checks cost a shard

Each segment begins with a snapshot, which holds every definition in force and the state of every
check. This is what that costs with up to 100,000 checks, the most there may be, and what a restart
with them costs. A check that begins reads nothing of the log, so it has no row (ADR
[0089](../adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md), which
also has the numbers of the pass over the hot tail that it replaced).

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

What the text says of shards that are in no row was measured on the same code by scripts of their
own, which are not kept.

## The snapshot at a roll

One series, which every check matches, with one sample under every threshold.

| Row | Definitions section | Whole snapshot | Payloads | Writes | Seconds of the roll | Predicted definitions |
|---|---:|---:|---:|---:|---:|---|
| S 100,000 × 250 bytes | 27,300,012 | 34,100,197 | 521 | 523 | 0.30 | 27.3 MB, 417 payloads |
| S 2,048 × 16,384 bytes | 33,601,548 | 33,740,997 | 515 | 517 | 0.05 | at most 35.9 MB |
| S 100,000 × 335 bytes | 35,800,012 | 42,600,197 | 651 | 653 | 0.34 | at most 35.9 MB |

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
| R 100,000 × 250 bytes | 153,150,893 | 4,720 | 2,360 | 0 | 31.3 | the snapshot once |
| R 2,048 × 16,384 bytes | 168,447,009 | 5,856 | 2,928 | 0 | 13.0 | the snapshot once |
| R 100,000 × 335 bytes | 195,665,175 | 6,016 | 3,008 | 0 | 34.8 | the snapshot once |

The prediction was wrong. A start reads each segment of the hot tail twice, once to check every
record and once to replay it, and the head of each, up to the end of its snapshot, once more.
In the first row the closed segment has 25,411,644 bytes, 173 of them its head, and the active
one, which is a head alone, 34,109,144: twice the first, 173, and three times the second.

These are the log's segments only. A start also reads two other files, which are not in the
rows: `audit.log`, whole, and the series catalog. The audit has an entry for each definition:

| Shard | `audit.log`, read once | Catalog, read twice |
|---|---:|---:|
| 1,000 × 250 bytes | 274,160 | 237 |
| 100,000 × 250 bytes | 27,414,056 | 237 |
| 2,048 × 16,384 bytes | 33,615,912 | 16,127 |
| 100,000 × 335 bytes | 35,918,700 | 322 |

So of the segments a start reads the hot tail alone, as ADR
[0042](../adr/0042-local-recovery.md) asks, and the audit grows with every definition there
ever was, which that ADR leaves as it is. These shards have no older segment that could have
been read; that a start does not grow with the closed segments is measured by
`bench.recovery`, in that ADR.

## The numbers at which the design changes

| The question | The limit | Measured | Answer |
|---|---|---|---|
| Do 33,554,432 bytes of definitions fit? | a snapshot of 64 MiB, a roll of 5 s | 40.6 MiB, 0.34 s, for quiet checks of one series each | Under both there. Over 64 MiB with nine series a check, or with fewer when the checks fire: from one to five, by the labels of their series |
| Does a start read more than the hot tail? | any byte of an older segment | none, in shards that have no older one | No. Of the segments it reads the hot tail twice and the snapshots in it three times; beside them, the audit and the catalog |

The 33,554,432 bytes, half a segment, are the bound planned for the definitions that come through the
ingest port. Nothing holds a shard to it today, and a start is not to be held to it.
