# A shard written by the release before

`data/` and `config/` were written on 2026-12-25 by the processes of e6f3cb92 (`master`), whose `ingest` told
the alerts itself and had nobody to tell them to. So four notifications are owed and the delivery problem is open.
Each format is there: the WAL with its snapshots (version 7), two `.col` files (1), the catalog and the audit (2).

How: `ingest` and `gateway` of that revision on `config/`, and 40 requests, 15 s of sample time apart, the first at
2026-12-25T12:00:00Z:

| host | first | then |
|---|---|---|
| `a` | 0.95 | 0.5 |
| `b`, `c` | 0.95 | 0.95 |

A second later, for the compactions, SIGTERM to both. `wal/`, the catalog and `audit.log` are as they were left.

`tests/test_directory_of_the_release_before.py` serves a copy of it. When a format's version is raised, that test fails
on purpose, as no reader of an older one is kept (ADR 0042). Then replace this directory by one that the first revision
with the new version writes in the same way, and the LSNs and the version in the test by its own.
