# 18. One file is the source of truth; derived files are allowed

- Status: Accepted; refined by [0031](0031-audit-log.md) (a second stateful
  file: the audit log, derived from the WAL and never deleted); amended by
  [0065](0065-one-directory-per-process.md) (`deliver`'s journal is an adapter's output it resumes
  from, not a stateful file to ask about); amended 2026-12-25 by
  [0083](0083-deliver-goes-on-from-what-is-owed.md): no start resumes from the journal
- Date: 2026-12-10
- Refines: ADR 0009 ("the store's whole durable state is the one WAL file")

## Context

ADR 0009 made the store one file, after SQLite: one thing to run, copy and
back up. Taken literally, it also forbids files that only make the data
easier to use. Take an audit history of notifications that people outside
gregoreo can read: grep it, send it to a SIEM, hand it to an auditor. Its
facts are already in the log, as `Delivered` events (ADR 0017).

SQLite draws the same line. The database file is the truth. In WAL mode the
`-shm` file is only an index and can be rebuilt from the database.

## Decision

- **Durable state lives only in the WAL.** Anything whose loss would lose
  data is a record in the log. This part of ADR 0009 is unchanged.
- **A derived file is allowed** if:
  - deleting it loses nothing;
  - the store rebuilds it from the log;
  - nothing reads it back as input. The store never trusts it over the log.
- **A file that doesn't meet those conditions** (snapshots, segments,
  anything that becomes the only copy of something) is a second source of
  truth and still needs its own ADR, as in ADR 0009.

## Options

- **Literally one file (ADR 0009 as written).** The simplest rule, but it
  pushes every export out of gregoreo into an external tool reading the
  WAL's binary format.
- **Any file, decided case by case.** Every file would be a new thing to
  back up and keep in step with the log. That's the complexity the rule
  exists to prevent.
- **Source of truth vs derived (chosen).** Backups and recovery still deal
  with one file. Derived files are disposable conveniences.

## Consequences

- A notification audit file (JSON Lines from `Delivered`, say) can be added
  when it's needed. It is a projection written to disk.
- **Retention will test this rule** (answered by ADR 0019: the WAL is the
  truth within retention, older history goes out through plugins). Once old WAL segments are dropped
  (snapshots, retention), the history in them leaves the log. A derived file
  that kept it would then become its only copy, and stop being derived.

## Amended 2026-12-25: the journal is output only

`deliver` no longer resumes from its journal (ADR
[0083](0083-deliver-goes-on-from-what-is-owed.md)). What still has to go out is what the audit says
is owed. The journal is read by nobody but people and tests: a start looks at its last byte only,
to end a torn line.
