# What many checks cost a shard

A check that comes to a running shard warms up: one pass over the hot tail, the newest closed
segment and the active one. And each segment begins with a snapshot, which holds every
definition in force and the state of every check. These are the costs of both with up to
100,000 checks, the most there may be, and of a restart with them.

Measured on 2026-12-27, `gregoreo/` as at `335c825d`, where a check comes to a running store
by `subscribe` and every definition is a record of its own. Bytes, reads and records hold on
any machine. **Seconds are internal numbers of the reference container** (ADR
[0046](../adr/0046-measure-what-transfers.md)): CPython 3.14.11 on one core of a Linux VM on
an Apple laptop, other containers running beside it, the files in the page cache. They say
which design question is worth asking, and nothing about another engine or another machine.

```sh
docker compose --profile dev run --rm dev uv run python -m bench checks-cost   # about 8 minutes
```

`--bundles 10` and `--bundles 40` gave the other rows F.

## Warm-ups on a full hot tail

Two segments of 64 MiB, 1,000 series, one sample of each in a record. The check that comes
matches every series, the dearest there is for one check, and makes no decision.

| Row | Passes | Bytes read | Reads | Records | Seconds | Predicted |
|---|---:|---:|---:|---:|---:|---|
| W1 | 1 | 134,232,489 | 10,738 | 5,369 | 18.4 | 128 MiB, one pass |
| W10 | 10 | 1,342,324,890 | 107,380 | 53,690 | 184.9 | 1.25 GiB |
| W390 (worked out) | 390 | 52,350,670,710 | 4,187,820 | 2,093,910 | about 7,200 | 48.8 GiB |

A pass reads the hot tail exactly once, and ten read exactly ten times as much. So W390 is
390 times W1: 48.8 GiB, and two hours at the 18.5 s a pass takes in W10.

What the check matches changes no byte, only the time. Measured once each, with the same
shard and another matcher:

| The check matches | Seconds of a pass |
|---|---:|
| no series | 6.6 |
| one of the 1,000 | 6.9 |
| every series | 18.4 |

So 6.6 s is what reading and decoding 5.4 million samples takes, before any check applies one.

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

A state has 35 bytes for each series its check follows (in the phase `ok`), and here each follows one. **So the
states, not the definitions, are what grows without a limit**: 100,000 checks add 3.5 MB to
every snapshot for each further series they follow. The third row would pass 64 MiB at nine
series a check on average. That is worked out from the layout, not measured.

## A restart

The same three shards, opened again with the same checks.

| Row | Bytes read | Reads | Records | Seconds | Predicted |
|---|---:|---:|---:|---:|---|
| R 100,000 × 250 bytes | 157,928,225 | 403,160 | 201,580 | 32.4 | the snapshot once |
| R 2,048 × 16,384 bytes | 168,505,651 | 11,316 | 5,658 | 12.8 | the snapshot once |
| R 100,000 × 335 bytes | 200,435,025 | 403,940 | 201,970 | 35.7 | the snapshot once |

The prediction was wrong. A start reads the hot tail twice, once to check every record and once
to replay it, and the head of the active segment, its snapshot, once more. In the first row
that is two times 27.8 MB of definitions' records and three times 34.1 MB of snapshot, which
leaves 817 bytes for all the rest. So a start reads nothing but the hot tail, as ADR
[0042](../adr/0042-local-recovery.md) asks. These shards have no older segment that could have
been read; that a start does not grow with the closed segments is measured by
`bench.recovery`, in that ADR.

## The numbers at which the design changes

| The question | The limit | Measured | Answer |
|---|---|---|---|
| Does one pass hold `ingest` too long? | 5 s, half of the 10 s a sender waits for an acknowledgement | 18.4 s; 6.6 s for a check that matches nothing | Over it, whatever the check matches. One pass on a full hot tail also outlasts the 10 s itself when the check matches every series. A pass taken in slices, between the frames of the stream, would not hold the senders |
| Is a load of 100,000 checks on a full shard too long, where one pass is not? | an hour for 390 passes, if a pass is under 5 s | 2 hours, and a pass is over 5 s | The question falls with the one above: the pass is too long by itself |
| Is a pass worth making on a shard with no sample? | 1 GiB read in 390 passes, or any definition decoded | 5.07 GiB; 19.6 million decoded | Over both. The first bundle's pass already decodes its 257 definitions, and 1 GiB is passed at about 173 bundles |
| Do 33,554,432 bytes of definitions fit? | a snapshot of 64 MiB, a roll of 5 s | 40.6 MiB, 0.27 s | Under both, with one series a check. With nine or more a check the snapshot passes 64 MiB, whatever the limit of the definitions says about them |
| Does a start read more than the hot tail? | any byte of an older segment | none | No. It reads the hot tail twice and the newest snapshot three times |

Open: whether the pass is sliced, and whether it is left out while no segment of the hot tail
holds a sample. Both are decided with the change that lets checks come to a running shard; these
are the numbers it starts from.
