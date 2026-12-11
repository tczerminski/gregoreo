# The same labels from every ingest path

Status: approved by the user on 2026-12-11 ("A + strażnik"). This is a small change.

## Intent

Remote write and the text endpoint disagree about what a series is:

1. **Empty values.** Remote write drops a label whose value is empty, as Prometheus' data model says (`m{a="1",b=""}` is `m{a="1"}`). The text parser keeps it. So the same line sent the two ways lands in two different series.
2. **A label name sent twice.** Remote write refuses the series, because guessing which value was meant would make a series the sender never had. The text parser builds a dict, so the last value wins silently, which is exactly the guess.

The rule lives in one decoder rather than in one place. That is the bug.

## Goals

- **One function applies the rule to both decoders.** It takes the label pairs as sent:
  - it drops empty values;
  - it refuses a name sent twice, empty ones included;
  - it refuses a series with no `__name__`, whether it is absent or empty.
- **A guard in the domain.** `append_batch` rejects a sample whose labels hold an empty value, with a reason, as it rejects an out-of-order sample. A decoder never sends one, so a path that forgets the rule fails loudly and never makes a second series in silence.

## Non-goals

- Label name syntax (UTF-8 names, legacy validation): out of scope.
- No migration of series already stored with an empty value. Old logs are not kept compatible, so such series stay as they are and new samples go to the series without the label. The ADR records this.

## Approaches

- **(A) shared normaliser + guard: chosen.**
- **(A) alone: rejected.** A new path that forgets the rule would drift again, silently.
- **(B) the store drops empty values: rejected.** The store would silently change what it was given, and it can't see duplicate names, because the API hands it a dict.

## Decided

- **The function** is `normalize_labels(pairs: Iterable[tuple[str, str]]) -> dict[str, str]`, in `gregoreo/infrastructure/http_ingest.py`. It raises `ValueError` with these messages:
  - `duplicate label name {name!r}`
  - `no __name__ label`

  `to_samples` turns the error into its per-series refusal, with the current messages. `TextParser._parse_labels` turns it into the line's error.
- **The text parser collects pairs as a list**, not a dict, so it can see duplicates. Its cache stores the normalized dict. A refused head is not cached, since it raises.
- **The guard** sits in `append_batch`, before the HA policy. A sample with any empty label value is rejected as `ValueError("label {name!r} has an empty value")`. It takes no HA undo and does no registry work.
- **The ADR** is a new ADR 0037. ADR 0033's rule list points to it.

## Tests (ADR 0024)

- **Equality across paths.** The same series sent by remote write and by text gives one series ID, both with an empty-value label and without one.
- **Text duplicate refused.** A text line with a name twice is a line error, and nothing is written.
- **Guard.** `append_batch` with `{"__name__": "m", "b": ""}` is rejected with the reason, the rest of the batch is written, and the WAL holds nothing for the rejected sample.
- **Property.** For any list of pairs, `normalize_labels` gives the same result as what `to_samples` used to compute. Hypothesis checks this.
- **Coverage.** Branch coverage stays at 100%, both with and without the fuzz file.
