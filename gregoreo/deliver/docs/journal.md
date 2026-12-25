# The journal

The file the journal adapter ([journal.py](../adapters/journal/journal.py))
appends to: one line per notification, UTF-8, each line compact JSON
(wire data: `separators=(",", ":")`, labels in their own characters,
never `\u` escapes) ended by `\n`, and synced (`os.fsync`) before the next
is written. Lines are only appended, never rewritten.

## The line format

Every line starts with the notification's kind and the audit position it
came from: `audit_offset`, the audit LSN of the write the entry came in,
and `audit_index`, the entry's index within that write. Then the audit
entry's own `lsn`, `check` and `version`. Keys come in this order.

An alert transition (shown pretty-printed; on disk it is one line):

```json
{
  "notification": "alert_transition",
  "audit_offset": 40960,
  "audit_index": 0,
  "lsn": 812,
  "check": "hot",
  "version": "<the check's version>",
  "group": {},
  "from": "ok",
  "to": "firing",
  "timestamp": 1765000000000,
  "cause": "sample",
  "series": {
    "__name__": "temp",
    "host": "a"
  },
  "value": 0.95
}
```

- `group`, `series`: label objects, name to value.
- `from`, `to`: the alert's states, `ok` or `firing`.
- `cause`: `sample`, `series_dropped` or `config`. For `sample`, `series`
  and `value` are the deciding sample's labels and value; for
  `series_dropped`, `series` is the dropped series and `value` is null;
  for `config`, both are null.
- `value`: a JSON number, or `"NaN"`, `"+Inf"`, `"-Inf"` as Prometheus
  spells them (`/status`'s own `number`).

A check removal:

```json
{
  "notification": "check_removed",
  "audit_offset": 45056,
  "audit_index": 1,
  "lsn": 900,
  "check": "hot",
  "version": "<the check's version>"
}
```

## The resume rule

At open, the journal's last position is the audit position of its last
line that is JSON in UTF-8, and `deliver` hands on only the audit's
notifications owed strictly after it, compared as pairs (offset, then
index). It reads the audit from the beginning all the same, because its follower
starts there; it folds only the entries after the position, as what was decided
before it is not handed on, owed or not. That
line must be a notification line: an object whose `audit_offset` and
`audit_index` are integers (booleans not counted) in [0, 2**64), unsigned
64-bit as a Rust reader holds them. Any other JSON there is a file this
writer did not write: the open is refused (`Journal.Refused`, "line N is
not a notification", N counted from 1), no byte changes, and `deliver`
exits 65. What is no JSON (a torn line, invalid UTF-8, a number past
Python's digit limit, nesting past its recursion limit) is skipped.
`\n` terminates a line; it does not commit one. A new or empty journal has
no position, and all that the audit still owes is journaled.

- A last line without `\n` is torn (a `deliver` killed mid-write, or a
  write that failed partway). It is sealed with `\n` at open, so the next
  line starts on a line of its own.
- A torn line is journaled again unless its JSON object was already
  whole; then it counts, and the seal only ends it. Cut before its closing
  brace (or inside a character), it is no JSON object and is skipped, on
  the first open and on every later one alike.
- A line whose sync failed is in the file whole, so it is the last
  position on the next open, not journaled again (see the limit in the
  [README](../README.md#sla-and-failure-behaviour)).
- A journal that is deleted loses nothing: the next start journals all that
  the audit still owes (docs/adr/0065).
