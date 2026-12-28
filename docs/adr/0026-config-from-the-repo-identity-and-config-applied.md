# 26. Config comes from the repo; a check's identity is its name and content hash; ConfigApplied is in the log

- Status: Accepted; amended 2026-12-16: the definition that is hashed is
  the canonical expression tree ([0057](0057-the-check-language-standard.md), planned);
  a threshold check's definition holds an evaluation-semantics number, by
  [0056](0056-evaluation-semantics-number.md); amended 2026-12-20: the
  threshold hashed and the threshold compared are one float, and the config
  refuses an integer threshold a float cannot hold exactly; amended
  2026-12-23 by [0074](0074-shard-not-tenant.md) (the settings file is
  `shard.json`); amended 2026-12-25 by
  [0085](0085-a-checks-definition-is-a-fact.md): the log holds each check's
  definition, which "Check definitions in ConfigApplied (or `CheckDefined`
  events ...)" below had rejected; amended 2026-12-26: the check-level
  closing is named `CheckClosing` (it was `CheckRemoved`), for a redefined
  check closes its old version's alerts too, and nothing is removed there;
  amended 2026-12-26 by
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md): there is
  no `ConfigApplied`; a definition and a removal say what runs, each at its own
  LSN, and the pages, the answers and `explain` tell a check by them; amended
  2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): a start
  writes as many of them to a record as fit;
  amended 2026-12-27 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md):
  a check that comes announces nothing, and no config has a check: the port is the only way in, a
  start changes none, and the config is the shard's settings. The identity below holds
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
  - every identity that went gets **one check-level closing**,
    `CheckClosing(check, version, lsn=L)`: "`name@version` was removed,
    close all its alerts". It names no series and no causing sample, and
    is sent always, whether or not anything is known to be open. It
    supersedes every earlier decision of the identity: what it still owed
    is dropped, not sent before it (revised in ADR 0027, so a restart from
    a snapshot and a full replay owe the same). The notifier gets
    it through `Notifier.notify` like a transition; the Delivered record
    stores it as a delivery with no series and state OK, so its dedup key
    is (check, version, no series, lsn). *Revised after the
    first implementation, which closed per series (see Options).*
  - **Receiver contract**: a receiver closes whatever it holds open for
    the identity, and **ignores a closing for which it holds nothing**. A
    resolve without a trigger is to be tolerated, the same family as
    tolerating duplicates under at least once (ADR 0006);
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
  its configs) they are warm-up. A crash before the closings and
  announcements went out owes them again, at the same LSN, without
  writing another ConfigApplied. **Closings depend only on the log**: the
  identity sets of consecutive ConfigApplied events. The same log gives
  the same closings whatever checks are configured today.
- Announcements carry the series' newest sample time and NaN as the value:
  no sample decided them, the config did. What a new identity starts from
  (`OpenAlerts`) is what is known to have been decided for it: nothing
  for a new check, what a `subscribe`d one told (Delivered), OK after a
  closing.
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
- **Closing per series** (the first implementation): a transition to OK
  for each series whose newest decided state was not OK. Rejected: a removed check is gone with its matcher, so the store knows its
  series only from Delivered records, and a FIRING notified just before a
  crash may have none; that alert stayed open forever. Its closings also
  depended on which check objects were configured at replay (with the
  check present, its own decisions were known too), so the same log could
  close differently on two restarts.
- **Check definitions in ConfigApplied** (or `CheckDefined` events, or the
  catalog), so a removed check could be rebuilt and closed per series.
  Rejected: the log would hold configuration, every type of check would
  need a stable codec for its definition (the Rust rewrite included), and
  ConfigApplied would grow from a list of identities to a config; the
  definitions already live in the repo, at the commit the `sha` names.
- **An outbox record before notify**: write "about to notify X" durably,
  then notify, then Delivered, so a crash in between leaves a trace of
  what may have gone out. Rejected: a synced write per notification round
  more, on the hot path, to fix only this case; the check-level closing
  covers it with no write at all.

## Consequences

- **No alert of a removed check is left open.** The check-level closing
  covers every series, including one whose FIRING went out just before a
  crash with no durable Delivered. A decision still owed when its check
  was removed is never sent, whatever is configured later; the closing
  covers it (ADR 0027).
- Receivers must handle `CheckClosing` (close all alerts of the identity,
  ignore it if none). A notifier written for transitions only has to
  learn one more type.
- A removal closes even when nothing was open: one notification per
  removed identity, sometimes about nothing.
- The first start of a store with checks writes one more record, before
  any sample, so every LSN after it moves by that record's size.
- A config of more than about 2,000 checks (64 KiB of identities) is
  refused when the store starts; splitting it over records needs a
  "complete" marker so a torn half never reads as the whole set.
- A check added at runtime with `subscribe` writes no ConfigApplied. On the
  next restart it counts as new unless a ConfigApplied listed it: warmed
  up again, and reconciled from what it told receivers.
- **Note (open alerts of runtime subscriptions, ADR 0028):** a check added
  with `subscribe` whose FIRING went out (a durable `Delivered`) and that
  is not configured at the next start used to get no `CheckClosing` (it
  was never in a ConfigApplied) and its alert stayed open. Now every
  identity with an alert known open (from `Delivered`, through OpenAlerts)
  that is not in the new set is closed too, at the LSN of a ConfigApplied
  written for that even when the set is the same. Each ConfigApplied, live
  or replayed, closes `(previous set ∪ identities known open) − its set`;
  OpenAlerts at its LSN is the same on every recovery path, so it closes
  the same. Only a durable `Delivered` makes it known: a FIRING sent just
  before a crash with none is still left open (the window is described in
  ADR 0028). Since ADR 0028, `Transition` is `AlertTransition` and
  OpenAlerts is kept per alert (identity, group), not per series.

## Amendment (2026-12-16): the definition that is hashed is the canonical expression tree

Decided with ADR [0057](0057-the-check-language-standard.md). The identity
is still `name@version`, the version the first 16 hexadecimal digits of
the SHA-256 of the check's canonical definition. What changes is what
that definition holds. "Type, name, matcher, every parameter" becomes the
canonical JSON expression tree of the check language standard
(`docs/check-language.md`, its sections on the canonical form and on
identity):

- `input`, a tree of operators, in place of the top-level `matcher`; a
  plain threshold check's tree is one `select` node holding the matcher;
- `direction`, always written;
- the evaluation-semantics number, and in each node the version of its
  operator, so a release that changes what is decided changes the
  identity;
- in a node that reads another check, that check's version, so a changed
  check changes the identity of every check that reads it.

The canonical bytes are defined to the byte by the standard, so that the
Python reference and the Rust port hash one check to one identity.

Options were keeping the `matcher` form for plain checks beside the tree
(two canonical forms for one meaning) or one form (chosen). Cost: every
existing check's identity changes once when the tree form is built, as
happened when the debounce changed form (ADR
[0043](0043-one-check-type.md)); each check is then announced as a new
identity and the old one closed, as this ADR describes.

Planned: until the tree form is implemented, a definition is as described
above this amendment.

## Amendment (2026-12-20): one float threshold, hashed and compared

The definition held `float(threshold)`, while `evaluate` compared a sample
with the threshold as given. For an integer a float cannot hold, the two
differed: `2**53 + 3` and `9007199254740996.0` (its nearest float) hashed
to one version, yet a sample of exactly `9007199254740996.0` was above the
integer and not above the float. One identity decided two ways, and a
replay under the other spelling would meet decisions its own check never
made.

Options:

- compare and hash the integer as an integer: exact, but a second kind of
  threshold, and a new version for every integer threshold in use;
- round the integer to its float silently: one value, but the check decides
  on a number the config does not say;
- hold the threshold as a float in `Check`, and have the config refuse an
  integer threshold a float cannot hold exactly, naming the nearest float
  (chosen).

Decided: `Check` holds `float(threshold)`, which both `evaluate` and the
definition use. The config refuses, for example, `2**53 + 1` with
`'threshold' 9007199254740993 is not exact as a float, the nearest is
9007199254740992.0`, after the "too large" and "wrong type" refusals of
the threshold and before the keys after it; `2**53` and `2**53 + 2` load. A
number written with a fraction or an exponent says it is a float, and
rounds as floats do.

Consequences: every exact threshold, as an integer or as a float, decides
and hashes as before, so no version and no `EVALUATION_SEMANTICS` changes.
An integer between the largest float and halfway to `2**1024`, which
loaded as the largest float, is now refused as not exact. The cost: an
operator with a huge integer threshold writes it as its float. A check
built in code with such an integer is held as its nearest float.

A log decided with an integer threshold that is not exact (possible only
before this change), restarted with the config rewritten to its nearest
float (the same identity), is quarantined for a `DecisionMismatch` on
replay. Accepted: nothing is deployed, and the alternative would keep two
values for one check.

## Amendment (2026-12-23): the settings file is `shard.json`

ADR [0074](0074-shard-not-tenant.md). The config this ADR describes is a
shard's, the only word now for what was also called a tenant. Its settings
file, beside `checks/`, was `tenant.json` and is `shard.json`, with the same
keys. A directory that still holds `tenant.json` is refused by name.

## Amended 2026-12-26: each check starts and ends at a fact of its own

Decided: `ConfigApplied` goes. `ingest` decides by two facts, `CheckDefined`
([0085](0085-a-checks-definition-is-a-fact.md)) and `CheckRemoved`
([0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)). Checks still come from the
config, read at a start, and an identity is what it was.

The options were:

- **Keep the list beside the two facts.** What runs is then said twice, and a crash between a
  definition and the list leaves them saying different things until the next start. A list is one
  record of 64 KiB too, so it caps a shard at some 2,000 checks, by the length of their names.
- **The two facts alone (chosen).** Cost: a start that changes n checks makes n records with a
  sync each, and as many in the audit, where the list was one of each. A crash among them leaves
  some of the changes made. Every such prefix is a state that the facts describe, and the next
  start writes the rest.

> Amended 2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): the facts of a start
> are not a record each. Each record of 64 KiB holds as many as fit, so the cost above is a sync a
> record, and a crash leaves whole records.

At a start, after the replay, the store compares the definitions in force with the config:

1. for each name in force that the config does not have, ascending, a `CheckRemoved` that cites
   its definition;
2. for each configured check whose definition is not in force, ascending by name, a `CheckDefined`.

A name with another version gets the definition alone, which ends the version before. So the
removals make room for the names that come, under the limit of 100,000. A start with the checks
in force writes nothing.

What "At its LSN `L`" says above holds at the LSN of each fact: the version that ended gets its
one `CheckClosing`, the version that began announces its alerts that fire. An edited check that is
firing is still closed and opened at one LSN, that of its `CheckDefined`. Two checks that change at
one start change at two LSNs. Closings still depend on the log alone. The cause of an announcement
is `Cause.CHECK_DEFINED`, stored as `check_defined`; it was `config`.

"Audit path" above no longer goes over a commit: a transition's identity names its definition,
which the audit holds. `sha` had always been empty.

A check added with `subscribe` is in neither fact, so nothing closes what it told receivers. The
start that found such an alert open wrote a `ConfigApplied` to close it (the note above, and ADR
[0028](0028-a-check-is-one-alert.md)). Options were a removal of a check that no fact defined, which
would have nothing to cite, or none (chosen). Cost: an alert of a check that was only subscribed can
stay open at a receiver. `subscribe` is a test tool.

Record type 10 is refused as unknown, and is never given to another record: an older log would be
read as something it does not say.

## Amended 2026-12-27: a check that comes announces nothing

A check judges from its definition on (ADR [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)). It is given no sample from before, so nothing is
decided in a warm-up and there is nothing to announce: a definition closes the version it replaces, and
decides nothing else. An edited check that is firing is closed at its definition, and opens again at the
next sample of its series, or after its debounce. "Not announcing new identities", which this record
rejected, left an alert closed for as long as its problem lasted. That does not come back: the new
version is given every later sample, and the first over the threshold counts.

A start builds its checks from the definitions in the log. The config only says which should be in
force. `subscribe` refuses a check, so there is none that no fact defines.
