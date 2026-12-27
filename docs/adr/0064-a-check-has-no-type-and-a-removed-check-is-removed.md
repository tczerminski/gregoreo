# 64. A check has no type, and a check no version of which runs is "removed"

- Status: Accepted (`removed` is in the code, the answers and the pages; the
  definition without a `type` is not); amended by
  [0066](0066-names-in-the-code-are-the-glossarys-terms.md)
  (the names the code takes); amended 2026-12-26: `removed` came before the
  definition's format change (below); amended 2026-12-26 by
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md): a removal
  is a fact, `CheckRemoved`
- Date: 2026-12-18
- Amends: [0043](0043-one-check-type.md) (the name of the one kind of
  check), [0048](0048-domain-driven-design.md) (one language)

## Context

A UI prototype on target data drew each check's definition as the
pipeline it runs. Two words in the model showed up wrong on screen, and
one gap in the model showed up too.

- **"threshold check".** ADR 0043 left one kind of check. Even so, the
  code still calls it `ThresholdCheck`, with `ThresholdPhase` and
  `ThresholdState`, and every definition carries `"type": "threshold"`.
  Code reading a definition checks `type != "threshold"`, a branch that
  can never be taken (`board.py`, `marbles.py`). On screen, "threshold
  check" suggests there are other kinds.
- **"dead" and "removed".** `removed` is said of an identity, a version
  that a config dropped (`CheckClosing`). `dead` is said of a name: no
  version of it runs any more. An operator sees one event, a check
  taken away, under two words. "dead" also reads as a failure, when it
  was a deliberate removal.
- **No comparison direction.** A check fires only above its threshold.
  "A certificate expires in under 14 days" and "the heartbeat has been
  silent for over 5 minutes, measured as the age of its last sample"
  could be expressed only through made-up metrics.

## Options

1. Keep the names. No change, but every page and doc goes on carrying
   the noise.
2. Rename in the UI only. The UI and the code would then speak
   different languages, which breaks ADR 0048.
3. **Rename in the code, the formats, the glossary and the UI together,
   when definitions change format anyway (chosen).**

## Decision

- **A check is a "check".** `ThresholdCheck` becomes `Check`,
  `ThresholdPhase` becomes `Phase`, and `ThresholdState` becomes
  `CheckState`. (Superseded by ADR 0066: "`ThresholdState` becomes
  `CheckState`" collided with the existing `CheckState`; the names are
  `SeriesPhase` and `SeriesState`.) The canonical definition carries no `type`, and
  "threshold" names only the value compared. The UI never shows a
  check's kind.
- **A check no version of which runs is `removed`.** The name's state
  takes the word its identities already use. `dead` leaves the code,
  the glossary and the page. Once checks are submitted as facts, a
  removal is an explicit command with a time, not an absence from the
  newest config, so the state follows an event, not a gap.
- **`removed` came first** (amended 2026-12-26), when the pages began to tell a
  check by its definitions and removals
  ([0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)). It changes
  no stored byte, so it had no format to wait for. `removed` is said of a check
  and no longer of a version: a version that another one replaced was changed,
  and "removed" there told one edit as two events. What closed an alert is
  worded by what did it: `defined check` or `removed check`.
- **A removal is a fact with a time** (amended 2026-12-26). `ingest` writes a
  `CheckRemoved` for each check that its config no longer has
  ([0026](0026-config-from-the-repo-identity-and-config-applied.md)), so the state
  `removed` follows that fact, and no reader compares two lists. The request itself still
  comes from the config, read at a start; through the ingest port it is planned.
- **The definition loses its `type` with checks submitted as facts.** (Amended 2026-12-26: this
  said "both changes"; `removed` came first, see above.) That change
  writes a new definition format and refuses old data directories. So
  dropping `type` costs no compatibility, and it changes the check's
  version hash once, along with every other definition.
- **A comparison direction is an open question, not decided here.** It
  goes to the check language's standard (ADR 0057) as an issue: either
  a direction on the threshold, or an operator that negates the series.

### Kept pure, and tested like the rest (ADR 0048, ADR 0024)

- **The rename leaves behaviour unchanged.** The check stays a pure
  function in `gregoreo/domain/checks/`. The marble diagrams in
  `docs/checks.md` run unchanged, and the phase machine's equivalence
  test passes edge by edge before and after.
- **A differential test** replays one recorded WAL under the old and
  the new names. Every phase, decision and notification must match;
  only identities may differ, because the version hash changes.
- **The language is checked by a test, not by review.** A scan of
  identifiers and page text fails on `Threshold` as a check's kind, on
  `dead` as a check's state, and on a definition's `type`, as the scan
  for `frozen` already does.
- **Tests by a separate author** (ADR 0047), the test commit first.

## Consequences

- A rename across the domain, the application, the pages, the glossary
  and the docs, in one change, with the gates.
- The identity hash of every check changes once, which is already the
  case for the new definition format.
- The UI's state words for a check become `live`, `quarantined` and
  `removed`, each with one icon.
