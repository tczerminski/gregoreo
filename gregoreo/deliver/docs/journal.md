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
complete line that is a notification, and `deliver` hands on only the
audit's entries strictly after it, compared as pairs (offset, then index).
A new or empty journal has none, and the whole audit is journaled.

- A last line without `\n` is torn (a `deliver` killed mid-write). It is
  sealed with `\n` at open, so the next line starts on a line of its own,
  and it is not a position: its notification is journaled again after it.
- A sealed torn line is complete but no JSON object (its closing brace is
  missing), so it is skipped on every later open too.
- A journal that is deleted loses nothing: the next start journals the
  audit from its beginning (docs/adr/0065).
