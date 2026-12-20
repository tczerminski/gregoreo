# Architecture decision records

Why gregoreo is the way it is, one decision per file. See [0000](0000-record-decisions.md) for the format.

| # | Decision | Status |
|---|---|---|
| 0000 | [Record architecture decisions](0000-record-decisions.md) | Accepted |
| 0001 | [The WAL is the single source of truth; checks are projections in the write path](0001-wal-is-the-source-of-truth.md) | Accepted |
| 0002 | [WAL record format: LSN is the byte offset, CRC covers LSN and type](0002-wal-record-format.md) | Accepted |
| 0003 | [Sync every record; a torn tail is cut off, anything else is corruption](0003-sync-every-record-and-torn-tail-recovery.md) | Accepted; the macOS sync removed, Linux only (0052) |
| 0004 | [Series are defined once in the log; samples carry a numeric ID](0004-series-definitions-and-ids.md) | Accepted |
| 0005 | [Checks measure time from sample timestamps; NaN is no data](0005-data-time-in-checks.md) | Accepted; amended 2026-12-13: debounce is a count or a duration, 0043; absence decidable through a watermark, and wall-clock ticks for escalation, 0044 (planned) |
| 0006 | [Check decisions are delivered at least once](0006-at-least-once-delivery.md) | Accepted; a stuck delivery made visible by 0038 |
| 0007 | [A projection whose apply raises is quarantined](0007-quarantine.md) | Accepted; refined by 0038 (a quarantine is a fact in the log) |
| 0008 | [Delivery position in a cursor file next to the log](0008-delivery-cursor-file.md) | Superseded by 0009 |
| 0009 | [Delivery position is a DELIVERED record in the WAL; the store is one file](0009-delivered-records-in-the-wal.md) | Accepted; record shape superseded by 0017, one-file rule refined by 0018 and 0025 |
| 0010 | [latest() answers from an inverted label index](0010-inverted-label-index-for-reads.md) | Accepted |
| 0011 | [Route samples only to the projections that select their series](0011-route-samples-per-series.md) | Accepted |
| 0012 | [Push vs poll benchmark on a virtual clock, validated in real time](0012-benchmark-methodology.md) | Accepted; cost comparison superseded by 0014 |
| 0013 | [Group commit as one WAL record per batch](0013-group-commit-one-record-per-batch.md) | Accepted; refined 2026-12-11 |
| 0014 | [Measured against a real VictoriaMetrics + vmalert, stack against stack](0014-alerting-cost-against-a-real-stack.md) | Accepted; rerun on the disk medium 2026-12-12 (0039); compacted bytes per sample, 0040; its memory numbers predate local recovery, 0042; where ingest's CPU goes, 2026-12-13; the 3-of-5 rules became `threshold` with `Samples(3)`, 2026-12-13 (0043) |
| 0015 | [HTTP ingestion: Prometheus' text format, one request per batch](0015-http-ingestion-prometheus-text.md) | Accepted; refined by 0033 |
| 0016 | [Benchmarks run in CI; the README shows the latest master's charts](0016-benchmarks-in-ci-charts-in-the-readme.md) | Accepted; partly superseded by 0046 (the README shows only charts that transfer) |
| 0017 | [Delivered is a domain event: what, to whom, how, where, when](0017-delivered-is-a-domain-event.md) | Accepted |
| 0018 | [One file is the source of truth; derived files are allowed](0018-one-source-of-truth-file-derived-files-allowed.md) | Accepted; refined by 0025 (segments, series catalog); second stateful file (the audit log) by 0031 |
| 0019 | [The WAL is the truth within retention; older history goes out through plugins](0019-retention-wal-truth-within-retention-history-to-plugins.md) | Accepted (direction); the window refined by 0029; decision history kept by the audit log, 0031; amended 2026-12-13: downsampling is derived data on the read side, cold storage is read back, retention waits for every consumer (planned) |
| 0020 | [Scale out by sharding, Kubernetes-native, with an operator and CRDs](0020-sharding-kubernetes-native-operator.md) | Accepted (direction; not implemented yet); amended 2026-12-17: many small shards as StatefulSets, aggregating shards for global checks, explain across shards, the cluster view |
| 0021 | [Charts are drawn twice: light, and a chosen dark theme](0021-charts-in-light-and-dark.md) | Accepted |
| 0022 | [The Python prototype aims at correct features; performance waits for a Rust rewrite](0022-python-prototype-correctness-first-rust-later.md) | Accepted; refined by 0036 (amended 2026-12-12: Python for readers, Rust for speed) |
| 0023 | [Core first, over a storage medium port](0023-core-first-over-a-storage-medium.md) | Accepted; crash model refined by 0024; the disk medium refined by 0039 |
| 0024 | [Tested like SQLite: full branch coverage, a failure at every write, fuzzed decoders](0024-tested-like-sqlite.md) | Accepted; two test levels below the model and one log for the container tests, 0039 |
| 0025 | [The log is split into segments; series live on in a catalog](0025-segments-and-series-catalog.md) | Accepted; segment frame and rolling refined by 0027, drops in the catalog by 0030, a second form of a closed segment by 0040 |
| 0026 | [Config comes from the repo; identity is name and content hash; ConfigApplied is in the log](0026-config-from-the-repo-identity-and-config-applied.md) | Accepted; closing of runtime-subscribed checks and alert level by 0028; amended 2026-12-16: the definition hashed is the canonical expression tree, 0057 (planned); an evaluation-semantics number in the definition, 0056 |
| 0027 | [Every segment begins with a header and a snapshot; recovery starts from the newest](0027-snapshot-at-the-start-of-each-segment.md) | Accepted; pending order and an announcement's missing value refined by 0028; repairs deferred to `finish_recovery` by 0038; head and chain kept through compaction, 0040; amended 2026-12-12: a start reads the hot tail, the oldest replayed `PREV_HASH` anchored by the manifest (0042) |
| 0028 | [A check is one alert; `independent_by` splits it](0028-a-check-is-one-alert.md) | Accepted; closing by a dropped series refined by 0030; amended 2026-12-13: one check type, its debounce a count or a duration, 0043 |
| 0029 | [Retention: a TTL per tenant, segments deleted at the roll](0029-retention-ttl-per-tenant.md) | Accepted; refined: the disk limit leaves out the audit log, 0031; checks warm up from the hot tail, 0040; amended 2026-12-12: the live store answers what a restart would; amended 2026-12-12: every deletion a fact, resends at the hot tail's boundary, a start never rolls (0042) |
| 0030 | [Dropping series: a record in the log, and the alerts it closes say so](0030-dropping-series.md) | Accepted |
| 0031 | [The audit log: every domain fact but raw data, kept past retention](0031-audit-log.md) | Accepted; `SegmentCompacted` audited, 0040; amended 2026-12-13: hash-linked chunks, and every event in the WAL with the audit built by its own process (planned); read back by the query process, 0045; amended 2026-12-16: a format number in the header; amended 2026-12-18 by 0067: causes as references plus a one-hop readable copy |
| 0032 | [Writes and alerting, and queries, are separate processes with separate SLAs](0032-serve-and-query-are-separate-processes.md) | Accepted (direction); the format and read API it will read, 0040; amended 2026-12-13: `serve` renamed `ingest`, and the split goes down to the data structures (planned); amended 2026-12-14: the query process exists and explains alerts, 0045 |
| 0033 | [Remote write ingestion: Prometheus remote write 1.0, decoded by hand](0033-remote-write-ingestion.md) | Accepted; refined: label rules shared, 0037 |
| 0034 | [HA pairs: a leader per cluster, recorded in the log; label names](0034-ha-pairs-a-leader-per-cluster.md) | Accepted; amended 2026-12-12: the seed is the hot tail's snapshot, the check of every snapshot moves to `verify` (0042); amended 2026-12-13: the debounce example counted as 0043 counts |
| 0035 | [Label names: `gregoreo_` for ours that stay in the data, `__x__` for ones never stored](0035-label-names-gregoreo-prefix-and-dunder.md) | Accepted |
| 0036 | [The production rewrite is in Rust, with a synchronous core and the Python prototype as its oracle](0036-target-language-rust.md) | Accepted; amended 2026-12-12: Python for readers, Rust data-oriented and fast |
| 0037 | [Labels are normalized by one rule on every ingest path, and the store refuses an empty value](0037-labels-normalized-at-ingest.md) | Accepted |
| 0038 | [Problems are facts: in the log, in the audit, and at `/status`](0038-problems-are-facts.md) | Accepted; amended 2026-12-12: the pre-pass reads the hot tail (0042) |
| 0039 | [The disk medium: a directory of WAL files, one composition root, `python -m gregoreo ingest`](0039-the-disk-medium.md) | Accepted; supersedes the single-file mode; `WalCorrupted`'s exit code open; the macOS sync and CI removed, Linux only (0052) |
| 0040 | [Compacted segments: closed history as columns, built in a child, committed by a fact](0040-compacted-segments.md) | Accepted; amended 2026-12-12: a start expands no `.col`, `SegmentCompacted` carries the size, a range read frames its record (0042); amended 2026-12-13: `threshold` is the only check type (0043); measured against VictoriaMetrics on the same samples (0041) |
| 0041 | [The codec corpus: `.col` against VictoriaMetrics on the same real samples](0041-codec-corpus.md) | Accepted |
| 0042 | [Local recovery: a start reads the hot tail, memory is the hot tail, `gregoreo verify` reads the rest](0042-local-recovery.md) | Accepted |
| 0043 | [One check type: `threshold`, debounced by a count of samples or a duration](0043-one-check-type.md) | Accepted; removes `n_of_m` |
| 0044 | [The check language and the config compiler](0044-the-check-language-and-the-config-compiler.md) | Accepted as direction; every part planned |
| 0045 | [The query process explains a shard: a fold over the audit, followed without locks, one evidence contract](0045-query-process-and-explain.md) | Accepted; refines 0031, 0032, 0038; amended 2026-12-17 by 0061: `quarantined_since`, the pages' state words; amended 2026-12-18 by 0067: `"role"` becomes `"relation"` (`"about"`, `"during"`), `cause` an object with `signature` and `roles` (planned) |
| 0046 | [Measure what transfers: published numbers are ones the Rust version keeps](0046-measure-what-transfers.md) | Accepted; partly supersedes 0016 |
| 0047 | [Tests by a separate author: the tests come first, and the implementer may not touch them](0047-tests-by-a-separate-author.md) | Accepted |
| 0048 | [Domain-driven design: one language, a pure domain, facts as events](0048-domain-driven-design.md) | Accepted; amended by 0065, 0066 (a glossary header's code name is the identifier) |
| 0049 | [Decisions are facts in the WAL: every edge of a series' lifecycle, in its sample's record](0049-decisions-are-facts-in-the-wal.md) | Accepted (read side planned); refines 0001, 0031, 0045 |
| 0052 | [Linux only: gregoreo supports Linux, and the gates run in a Linux container](0052-linux-only.md) | Accepted |
| 0055 | [Times in the reader's zone: the server says UTC, the page says it again](0055-times-in-the-readers-zone.md) | Accepted; refines 0045 |
| 0056 | [Evaluation semantics number: a change of what `threshold` decides is a new identity for every check](0056-evaluation-semantics-number.md) | Accepted; refines 0026, 0049 |
| 0057 | [The check language has a normative standard, and the standard is the test input](0057-the-check-language-standard.md) | Accepted; the standard itself is a draft; amended 2026-12-16: five open issues decided; two conformance targets; `all_firing` and `any_firing` |
| 0058 | [ext4 is the recommended filesystem: many small synced appends, no parallel writes](0058-ext4-is-the-recommended-filesystem.md) | Accepted |
| 0059 | [Notification adapters, on-call schedules, overrides and escalations](0059-notification-adapters-on-call-and-escalations.md) | Accepted (direction; not implemented yet) |
| 0060 | [A browser replay demo on GitHub Pages](0060-browser-replay-demo-on-github-pages.md) | Accepted (direction; not implemented yet) |
| 0061 | [One word per state, one colour per word: the domain's words on three axes, a palette derived in OKLCH](0061-one-word-per-state-one-colour-per-word.md) | Accepted; amends 0045; its type names renamed by 0066 |
| 0062 | [UI work starts with a prototype on target data](0062-ui-work-starts-with-a-prototype-on-target-data.md) | Accepted; the mock port and the snapshot check not implemented yet; refines 0047 |
| 0063 | [On-call lines: several people on call at once, one person per line](0063-on-call-lines-and-their-invariants.md) | Accepted (direction; not implemented yet); amends 0059 |
| 0064 | [A check has no type, and a check no version of which runs is "removed"](0064-a-check-has-no-type-and-a-removed-check-is-removed.md) | Accepted (with checks submitted as facts); amends 0043; its rename list amended by 0066 |
| 0065 | [One repository, one directory per process, adapters beside their process; everything on one host for an end-to-end test](0065-one-directory-per-process.md) | Accepted; amends 0018, 0032, 0036, 0044, 0048, 0059 |
| 0066 | [Names in the code are the glossary's terms](0066-names-in-the-code-are-the-glossarys-terms.md) | Accepted; amends 0048, 0064; amended 2026-12-19 (the closure rule held by a test; the guard reads its references from mypy), 2026-12-20 (overrides follow inheritance; no table of check types) |
| 0067 | [Facts form a causal graph: each fact names the earlier facts that caused it](0067-facts-form-a-causal-dag.md) | Accepted (direction; each fact kind implements it when it is added or changed); amends 0031, 0045 |
| 0068 | [Types are checked at the strictest level, and warnings are errors](0068-types-are-checked-at-the-strictest-level.md) | Accepted; the closure guard of 0066 reads its references from it |
