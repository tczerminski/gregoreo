# The audit of an HA leader change carries its causing sample

Status: approved by the user on 2026-12-11. This is a small change.

## Intent

The audit keeps every domain fact, and each decision in it carries what decided it (ADR 0031). A leader change in an HA pair is a decision: it chooses which replica's data the checks see from then on. Today the audit's `HaLeaderEntry` says which cluster changed, from which leader to which, and at what time. It does not say which sample caused the change. That sample is the proof behind "why did this alert come from p1's data": a sample of p1 whose time is past `last_seen + failover_timeout`.

The user agreed on 2026-12-11 that the leader change counts as a decision under that rule.

## Goals

- `HaLeaderEntry` carries the causing sample: its series' labels, as stored (with the replica label removed), and its value. The time is already in `HaLeaderChanged.at`, and the replica name is already in `leader`.
- A crash makes no difference. The entry written live and the entry derived again on recovery are equal, bit for bit (ADR 0031).

## Non-goals

- No change to the WAL. Neither the `HaLeaderChanged` event nor its encoding changes.
- No change to `HaConfigEntry`. A config change is caused by a config record, which the entry already is.

## Anti-goals

- An audit that depends on whether the process crashed.
- A second copy in the WAL of bytes that the same record already holds.

## Approaches

1. **The audit adds the sample (chosen).** The change is written inside the EVENTS record of the sample that brought it about, just before that sample's `SampleAppended` (ADR 0034). So the sample is in the log already, at a fixed place.
   - On the live path, the store knows the stripped labels and the value, and hands them over in `Audited`, as it does a drop's labels.
   - On the catch-up path, the fact waits for the next `SampleAppended` in replay. It takes the labels from the registry, after that sample's `SeriesDefined` (if any) has been dispatched, and the value from the sample.
2. **Put the sample in the WAL event (rejected).** That would duplicate the bytes that sit in the same record, and change the WAL format only to serve the audit.

## Decided

- **Audit kind 7 (`HA_LEADER_CHANGED`) changes in place, with no new code.** Its body becomes the WAL's change payload as today, followed by LABELS and VALUE, encoded as a transition's sample is.
  - The feature was merged on 2026-12-11 and has no deployments, and the project keeps no compatibility with old logs.
  - An old entry without a sample is refused as damage: the trailing-bytes and length checks catch it. It is never misread.
- **The value is kept bit for bit, NaN included.** A staleness marker that reaches the log can elect a leader. A transition refuses NaN ("a NaN sample decides nothing"), but an HA change does not. `HaLeaderEntry` does not refuse NaN.
- **The labels are the stored labels:** `gregoreo_cluster` is kept and the replica label is removed (ADR 0035). They are the series a reader can look up.

## Tests (ADR 0024)

- Live: an election and a takeover each produce an entry carrying the sample's labels and value, including a NaN value with its exact bits.
- Equality: the audit after a crash between the WAL write and the audit write, caught up on recovery, equals the audit of a run without the crash. Use `for_each_failure`, and cover a change whose sample defines a new series (with a SeriesDefined in between) and one whose sample doesn't.
- Codec: round trip; a body without the sample is refused as `WalCorrupted`, and the medium is left unchanged; the existing fuzz of the audit decoder still covers the kind.
- Coverage stays at 100% branch, with and without the fuzz file.

## Left to the builder

- Where the pending fact waits during replay. Keep it local to the replay loop.
- How `Audited` carries the sample: reuse `DecidingSample`.

## Docs

- ADR 0031: a leader change is a decision with its cause.
- ADR 0034: the audit section.
- `HaLeaderEntry` docstring.
- docs/event-storming.md and the Miro audit sticky, if they list the entry's fields.
