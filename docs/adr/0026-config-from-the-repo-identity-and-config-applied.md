# 26. Config comes from the repo; a check's identity is its name and content hash; ConfigApplied is in the log

- Status: Accepted
- Date: 2026-12-10
- Refines: [0006](0006-at-least-once-delivery.md) (what is owed after a
  config change), [0017](0017-delivered-is-a-domain-event.md) (Delivered is
  what the store knows of a check that is gone)

## Context

The log holds **facts**: samples, series definitions, deliveries. The
checks are **configuration**: the rules that turn facts into decisions.
State (a check's per-series state, what is open, what is owed) is derived
from both. Until now the store took whatever checks it was handed and
assumed they were the same ones as before. They aren't always: a threshold
gets edited, a check is deleted. Then:

- a check that was deleted leaves every alert it had open, open forever:
  nobody will ever send the resolve;
- an edited check under the same name decides differently from the old
  one, yet replay would treat the old one's decisions as its own;
- an audit ("why did this fire at 3:02?") can't say which rules were in
  force at that LSN.

Retention snapshots (next tasks) also need a key for a check's state that
says "the same rules", so a snapshot is reused only by the check it was
taken from.

## Decision

- **Config lives in the user's repo**, as JSON now (`gregoreo/config.py`),
  YAML later; the loader only builds check objects. Checks built in code
  (tests, benchmarks) stay valid.
- **A check's identity is `name@version`**, the version being a content
  hash: SHA-256 of the built check's canonical definition (type, name,
  matcher, every parameter), 16 hex chars (`SeriesCheck.version`).
  `Transition` and `Delivery` carry it next to the name.
- **A changed check is a new check.** Same name, new hash: the old identity
  goes, a new one comes.
- **`ConfigApplied(sha, identities, at)`** is a domain event, record type
  `CONFIG_APPLIED` (10). The store writes it when it starts, after replay,
  **whenever the set of identities differs** from the last ConfigApplied
  in the log (none before the first). So: on the first start with checks,
  on every change, when the last check goes; never for a store that never
  had checks. `sha` is the config repo's commit, `""` when none is known
  (checks built in code); `identities` sorted and unique; `at` wall clock,
  like `Delivery.at`.
- **At its LSN `L`:**
  - every **open** alert of an identity that went is **closed**: a
    transition to OK at `L` for each series whose newest decided state is
    PENDING or FIRING. "Decided" means delivered or still owed, so it is
    tracked (`OpenAlerts`) from every transition the store keeps and from
    every Delivered;
  - an identity that came **announces**: its warm-up decisions are
    discarded (as `subscribe` does), and each series it ends in FIRING gets
    OK -> FIRING at `L`. (Precisely: from what is known to have been
    decided for it, nothing for a new check, to FIRING if firing, else OK.
    That also resolves an alert a `subscribe`d check told and whose resolve
    was still owed at restart.)
  - a check that is firing and gets edited thus shows up downstream as a
    resolve of the old identity and a fire of the new one, at the same
    LSN. That is the honest outcome of "a changed check is a new check".
- **Replay does the same at every ConfigApplied in the log.** A check's
  decisions count only while its identity is applied; before (or between
  its configs) they are warm-up. So the closings and announcements are
  derived from the log, and a crash before they went out owes them again,
  at the same LSN, without writing another ConfigApplied.
- Closing transitions carry the series' newest sample time and NaN as the
  value: no sample decided them, the config did.
- **Audit path**: a transition's LSN -> the last ConfigApplied before it ->
  its `sha` -> `git show <sha>:<file>`.

## Options

- **The commit SHA as the check's identity.** Rejected: every commit, even
  one touching nothing but a README, would change every identity, so every
  snapshot would be invalid and every alert closed and re-announced.
- **A hash of the config file's text.** Changes with whitespace, key order
  and `0.9` vs `0.90`; misses checks built in code. The hash of the built
  check changes only when a decision could.
- **A version number bumped by hand.** Forgotten exactly when it matters.
- **Writing ConfigApplied only when the commit changes, or on every
  start.** The first misses code-built checks and leaves closings without
  an LSN when no commit is known; the second writes a record per restart
  that says nothing.
- **Leaving removed checks' alerts open** (today). Receivers end up with
  alerts nobody resolves.
- **Not announcing new identities.** Editing a check while its problem is
  happening would send "resolved" for the old identity and then nothing.
- **`CheckDefined` events, or check definitions in the catalog.** Would let
  a removed check be rebuilt (see the limit below), but makes the log hold
  configuration; superseded by this, with the definitions in the repo.

## Consequences

- **What the store knows of a removed check is what was delivered.** The
  check is gone, so its decisions can't be rebuilt; OpenAlerts falls back
  on the Delivered records. Two limits follow:
  - a decision owed when its check was removed is never sent; the closing
    covers it if receivers had heard of the series at all;
  - a notification that went out without its Delivered record becoming
    durable (a crash in between), about a check removed at the very next
    start, can't be closed. Receivers keep that alert. Snapshots narrow
    the window (they carry owed transitions per identity), they don't
    close it.
  - A notification that reached nobody (a notifier returning no receipts)
    leaves no Delivered entry, so nothing is closed for it: nobody to tell.
- The first start of a store with checks writes one more record, before
  any sample, so every LSN after it moves by that record's size.
- A config of more than about 2,000 checks (64 KiB of identities) is
  refused when the store starts; splitting it over records needs a
  "complete" marker so a torn half never reads as the whole set.
- A check added at runtime with `subscribe` writes no ConfigApplied. On the
  next restart it counts as new unless a ConfigApplied listed it: warmed
  up again, and reconciled from what it told receivers.
