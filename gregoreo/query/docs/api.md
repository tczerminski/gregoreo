# query's HTTP API

The routes `gregoreo query` serves (`query_http.py`), all read-only.
What each answer means, and how to run it:
[The shard explorer](../../../docs/features.md#the-shard-explorer-query-and-explain);
the terms in the [glossary](../../../docs/glossary.md).

## Routes

| Route | Answers |
|---|---|
| `GET /` | the status page |
| `GET /checks/{name}` | a check's page |
| `GET /checks?name=` | the same, for a check named `.` or `..` |
| `GET /alerts/{check}/{group_key}/{opening_lsn}` | an episode's page |
| `GET /alerts?check=&group_key=&opening_lsn=` | the same, for `.` and `..` |
| `GET /timeline?before=LSN` | the timeline's page below LSN |
| `GET /fragments/timeline?before=LSN` | an older page of the timeline |
| `GET /static/{name}[?v=VERSION]` | the page's static files |
| `GET /api/shard` | what burns, what is broken, and how `query` follows the shard (`reader`) |
| `GET /api/checks/{name}` | a check and its episodes |
| `GET /api/alerts/{check}/{group_key}/{opening_lsn}` | an episode's evidence |
| `GET /api/timeline?before=LSN&limit=N` | the shard's facts, newest first |
| `GET /api/series?check=&group_key=&opening_lsn=` | an episode's chart |
| `GET /events[?after=ID]` | the live stream (Server-Sent Events) |

Every JSON answer carries `lsn`, the last audit entry folded. A chart is
named by its episode, never by labels. Of the facts' kinds, `delivery_failed`
and `delivery_restored` open and close the delivery problem, whose `kind` is
`delivery_failed` too.

A check is told by two kinds, each at the wall-clock time of its fact:

- `check_defined`: the `identity` defined; `change`, what it did to the version that ran before
  (`from`, `to`, `difference`: a list of `key`, `before`, `after`, `absent`; `note`), null where none
  ran; and `again`, true where the check had this definition, byte for byte, before it was removed;
- `check_removed`: the `identity` removed. A version that another one replaced has no such row.

A decision's `cause`, and a closed episode's, is `sample`, `defined check`, `dropped series` or
`removed check`. A check's state is `live`, `quarantined` or `removed`.
An alert's `facts` have `role` too
([ADR 0086](../../../docs/adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)).

An alert's `definition` is the one it opened under, or null where the audit holds none
([ADR 0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)):

```json
{
  "lsn": 198,
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "hot",
    "matcher": {
      "__name__": "temp"
    },
    "threshold": 0.9,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null,
    "independent_by": [
      "host"
    ]
  },
  "source": "config",
  "note": null
}
```

- `lsn`: of the fact that defined it;
- `source`: where the check is defined, today always `config`;
- `note`: why a definition of other semantics is not interpreted, else null.

A check's `definitions` is a list, one for each identity of its name: the same keys and the `identity`.
Of an identity whose bytes were defined more than once `lsn` is the newest. One that the audit holds no definition
of has null for `lsn`, `definition` and `source`, and a `note` that says so.

A static file asked for by its
current version is sent with a year's `immutable` cache; asked without it,
or by another version, it is sent `no-store`. Each HTML answer carries a
Content-Security-Policy that allows only this server's own files and no
inline script.

## Refusals

Each refusal is JSON, `{"error": ...}`, and changes nothing:

- 400: a target that is not well formed (a character outside printable
  ASCII, a bad `%` escape, bytes that are not UTF-8, a group key that is not
  16 lowercase hex digits, an LSN or a limit that is not a canonical
  decimal in range, a parameter the route doesn't take, given twice, or
  without `=`, a required one missing);
- 404: a route that doesn't exist, or a check or episode the audit doesn't
  hold (yet);
- 405: any method but GET, with `Allow: GET`;
- 414, 431, 400 and 505: the standard library's own, before a route is
  reached (a target past 64 KiB, too many or too long headers, a request
  line or version it can't read, a version from 2.0 up).

A page route's 404, and a check page's 400 for a malformed page number,
are pages with the way back, not JSON. The full rules are in
`query_http.py`'s docstring.
