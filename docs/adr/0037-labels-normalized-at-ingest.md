# 37. Labels are normalized by one rule on every ingest path, and the store refuses an empty value

- Status: Accepted; amended 2026-12-24 by
  [0079](0079-the-ingest-port-is-a-stream-of-facts.md): where the rule lives, and
  what it raises
- Date: 2026-12-11
- Refines: [0033](0033-remote-write-ingestion.md) (its per-series label
  rules are now this ADR's, for the text endpoint too)

## Context

gregoreo has two ingest paths: remote write (`POST /api/v1/write`, ADR 0033)
and Prometheus' text format (`POST /api/v1/import/prometheus`). They
disagreed about what a series is, in two ways:

1. **Empty values.** Remote write dropped a label whose value is empty, as
   Prometheus' data model says (`m{a="1",b=""}` is `m{a="1"}`). The text
   parser kept it. So the same line sent the two ways landed in two
   different series, and a check matching one saw half the data.
2. **A label name sent twice.** Remote write refused the series: which value
   was meant would be a guess, and a guess makes a series the sender never
   had. The text parser built a dict as it went, so the last value won in
   silence, which is exactly that guess.

The rule lived in one decoder, not in one place. That was the bug: any path
added later would have had to copy it, and could get it wrong without anyone
noticing.

## Options

- **(A) One normalizer that both decoders call.** `normalize_labels` takes
  the label pairs as sent and applies the rule: drop empty values, refuse a
  name sent twice (empty ones included), refuse a series with no
  `__name__`. Fixes both mismatches. But a new path that forgets to call it
  drifts again, in silence.
- **(A) plus a guard in the store (chosen).** As (A), and `append_batch`
  refuses a sample whose labels still hold an empty value, with a reason,
  as it refuses an out-of-order sample. No decoder sends one, so the guard
  never fires on a correct path; a path that forgot the rule fails loudly
  instead of making a second series.
- **(B) The store drops empty values itself.** One place, and every path is
  covered. But the store would silently change what it was given, hiding a
  path's bug, and it can't see a name sent twice at all: its API takes a
  mapping, where the duplicate is already gone.

## Decision

(A) plus the guard.

- `normalize_labels(pairs) -> dict[str, str]`, in
  `gregoreo/infrastructure/http_ingest.py`, is the rule. It raises
  `ValueError` with `duplicate label name {name!r}` or `no __name__ label`.
  - Remote write (`to_samples`) refuses the series with
    `series {i}: {reason}`, the messages it had before.
  - The text parser collects the pairs of a line as a list (not a dict, which
    would hide a duplicate) and refuses the line with
    `line {n}: {reason}: {head!r}`. The metric name before the brace is one
    pair; when it is absent, `{__name__="m"}` alone names the metric, and
    `m{__name__="n"}` is a name sent twice.
  - The text parser's cache holds the normalized dict. A refused head raises
    before it is cached, so a hit never needs checking.
- `append_batch` refuses a sample with any empty label value as
  `ValueError("label {name!r} has an empty value")`. The check is the first
  thing in the per-sample loop, before HA decides, so a refused sample
  elects nothing, needs no HA undo and touches no registry state. Nothing of
  it reaches the log. Through HTTP it is a line of the 400, as any store
  refusal, and the rest of the request is written.
- An HA replica label sent with an empty value (`__replica__=""`) is no
  label: the decoders drop it, so HA sees a lone cluster label and refuses
  the sample as before (`cluster label without a replica label`, ADR 0034).
  The same label from the direct API is refused by the guard instead.

## Consequences

- The same labels make the same series, whichever endpoint they came by.
- A text line with a name sent twice, which used to be written with the last
  value, is now a line error; nothing of it is written.
- The text endpoint's message for a line without a metric name changed from
  `no metric name: …` to `no __name__ label: …`, the remote write wording.
- The direct API (`store.append`, `append_batch`) refuses an empty label
  value where it used to store it as given.
- **No migration.** A series already stored with an empty value (only the
  text endpoint or the direct API could make one) stays as it is: old logs
  are not kept compatible, and a log replays exactly what it holds. New
  samples for it go to the series without the label, so the old one simply
  stops receiving data; an operator may drop it (ADR 0030).
- A new ingest path must call `normalize_labels`. If it doesn't, the guard
  refuses its samples with empty values; a duplicate name it lets through as
  last-wins is still its own bug, which only the rule in the decoder can
  catch.

## Amendment (2026-12-24): the rule is in `ingest`'s domain, and each refusal has a type

The ingest port (ADR [0079](0079-the-ingest-port-is-a-stream-of-facts.md)) is a
third path. An adapter imports no other adapter, so the rule could not stay in the
HTTP one.

- `normalize_labels` is in `gregoreo/ingest/domain/label_rules.py`. The rule and its
  messages are as above. Remote write and the text parser call it in the HTTP adapter
  (now `gregoreo/ingest/adapters/remote_write/http_ingest.py`), the port calls it in
  `Stream`.
- It raises `DuplicateLabelName` or `NoMetricName`, both a `ValueError`. The port
  answers with a code per reason, and a code must not be read out of a message.
- A sample sent by its series' id does not pass the rule again: its series did.
- The text parser also refuses a blank inside the metric name before the brace. Two
  samples with no `\n` between them would otherwise become one series with a name
  nobody sent.
