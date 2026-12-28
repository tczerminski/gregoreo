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
- `cause`: `sample` or `series_dropped`. For `sample`, `series`
  and `value` are the deciding sample's labels and value; for
  `series_dropped`, `series` is the dropped series and `value` is null.
- `value`: a JSON number, or `"NaN"`, `"+Inf"`, `"-Inf"` as Prometheus
  spells them (`/status`'s own `number`).

The end of a check's version:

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

It is written when a version of a check ends, and all its alerts with it. A client removed the check, or
defined it anew, and that definition replaced this version. The line is the same for both, so the
journal alone does not tell which it was. The audit does: if it has a
[definition](../../facts/docs/formats.md#a-definition-in-the-audit-and-in-a-snapshot) of the same check at
the line's `lsn`, the version was replaced. If not, the check was removed.

The audit position is evidence: it says which write of the audit the line came from. No start
goes on from it.

## What a start does with the file

It opens the file to append, creates it if it is not there, and looks at the last byte only.
Where to go on is what the audit says is owed (docs/adr/0083).

- A last line without `\n` is torn (a `deliver` killed mid-write, or a
  write that failed partway). It is sealed with `\n`, so the next line starts on a line of its
  own. Its notification was never reported, so it is owed and written again, even when the torn
  line was whole but for its `\n`.
- A line whose sync failed is in the file whole. It was reported as failed, and is written again.
- A file that `deliver` did not write is kept as it is, and appended to.
- A journal that is deleted is made anew, with what is still owed. What it held is not written
  again.

So one notification can have several lines. A reader that wants each once drops the later ones of the
same `check`, `version`, `group` and `lsn`.

## The receipt

`Journal.notify` returns one receipt for each line: recipient and channel are `journal`, the
target is the file's name, and the reference is empty. `query` shows it as who was told.
