# 66. Names in the code are the glossary's terms

- Status: Accepted
- Date: 2026-12-18
- Amends: [0064](0064-a-check-has-no-type-and-a-removed-check-is-removed.md)
  (its rename list: "`ThresholdState` becomes `CheckState`" is superseded
  here), [0048](0048-domain-driven-design.md) (one language: a glossary
  header's code name is the identifier)

## Context

ADR 0048 asks for one language: a domain term has one name, the same in
code, docs and answers, with no synonyms. The code and the glossary had
drifted apart:

- **ADR 0064's rename list collided.** It renamed `ThresholdState` to
  `CheckState`, but `CheckState` already exists: the enum `ok`,
  `pending`, `firing`. Carried out literally, two classes would have
  shared one name.
- **The glossary's terms differ from the code's names.** The glossary
  speaks of an *alert*, an *alert state*, a *check state* and a *series
  phase*; the code had `AlertState` (one group's alert, not its state),
  `ThresholdPhase`, `ThresholdState` and `ThresholdCheck` for the one
  kind of check, and `Check` for the protocol every deciding projection
  follows. A reader translating between the two is reading synonyms.
- **`CheckState` carries two concepts.** An alert's state is `ok` or
  `firing` and never `pending` (ADR 0028); a series' outward state can
  be `pending`. One three-valued enum serves both, so an alert in
  `pending` is representable although it never happens.
- **Helper and outside classes describe other classes' state.** The
  check's state (live, quarantined, dead) is `Section`, a class beside
  the view, and a series' state bound was the `SeriesState` protocol, a
  protocol with one implementation since ADR 0043.

## Options

1. **Keep the code's names and document the mapping** in the glossary
   ("alert state: see `CheckState`"). Cheap, but a mapping is a pair of
   synonyms, which ADR 0048 forbids, and every reader pays for the
   translation.
2. **Rename the code to the glossary's terms (chosen).** One commit per
   rename, after the moves of ADR 0065, so git still sees every moved
   file as a rename. No stored byte changes, because no class name is
   stored except an error's type name in `ErrorValue` (see Consequences)
   and the state codes are explicit tables.

## Decision

- **The renames, in this order**, one commit each:

  | step | old | new |
  |---|---|---|
  | 1 | `Check` (the protocol a store tells checks from other projections by, with `isinstance`) | `DecidingProjection` |
  | 2 | `AlertState` (one group's alert: its state and a series of the group that shows it) | `Alert` |
  | 3 | `SeriesState` (the protocol bounding `SeriesCheck[S]`) | removed; `SeriesCheck`'s type parameter is bound to the concrete series state class |
  | 4 | `ThresholdCheck` | `Check` |
  | 4 | `ThresholdPhase` | `SeriesPhase` |
  | 4 | `ThresholdState` | `SeriesState` |
  | 4 | `facts/domain/checks/threshold.py` | `facts/domain/checks/check.py` |
  | 4 | `config.py`'s `_threshold_check` | `_parse_check` |

  Why this order: each new name is free before the step that takes it.
  Step 1 frees `Check`, step 3 frees `SeriesState`, and step 4 takes
  both, so no two classes ever share a name in between. The protocol
  stays a protocol: test doubles that decide without being a
  `SeriesCheck` pass `isinstance` through it. Not renamed: string values
  and keys on the wire and on disk (`"ok"`, `"pending"`, `"firing"`,
  `"dead"`, `"section"`, the config's `"type": "threshold"`), the code
  tables `STATE_CODE`/`CODE_STATE` and `PHASE_CODE`/`CODE_PHASE`, and
  `threshold`, the check's parameter.
- **The alert state is two-valued** (carried out by the changes that
  follow the renames): `Alert.State` is `ok` or `firing`, nested in
  `Alert`, because an alert is never pending (ADR 0028) and an illegal
  state is then unrepresentable. Decoders refuse code 1 for an alert's
  state. Stored bytes are unchanged, because the state codes are
  explicit tables (`ok` 0, `firing` 2). A series' outward state is asked
  of its `SeriesPhase` (`SeriesState.firing`: the phase is firing or
  resolving), and today's three-valued `CheckState` is deleted. A
  three-valued series state comes back only if a measured use needs it,
  and then nested in `SeriesState`.
- **The check state is `Check.State`** (today's `Section`: live,
  quarantined, dead; values and HTTP keys unchanged), nested in `Check`.
- **Code style: inner types and closures.** Use nested types and
  closures wherever they fit; no helper or outside class that describes
  the state of another class. A type that is one class's state lives
  inside that class (`Alert.State`, `Check.State`, `Deliverer.State`,
  `Journal.Tail`); a function used by one function only is a closure
  inside it, not a module-level helper. A function shared by several, or
  a domain function an outer layer calls across the layer boundary
  (`owed`), stays at module level. Reviewers flag violations in new or
  touched code; existing code elsewhere is not rewritten in passing.
- **A glossary header's code name is the identifier**, from now on:
  "Series phase (`SeriesPhase`)" names the class a reader can search
  for, never a paraphrase.
- **The check is the extended finite state machine (eFSM) it already
  is**, said in those words: `SeriesPhase` is the finite state;
  `SeriesState`'s window (`since`, `count`) and its last seen time are
  the extended variables; the debounce, the resolve debounce and
  `max_gap` are the guards; the transition table is `TRANSITIONS` with
  its `PhaseEdge`s in `facts/domain/checks/phases.py`, the one place the
  transitions live. Wording only: no behaviour changes.
- **Acronyms in CapWords names are all capitals**, as PEP 8 says
  ("HTTPServerError is better than HttpServerError"): `HABatch`,
  `HAConfig`, `HAConfigApplied`, `HAConfigEntry`, `HALeaderChanged`,
  `HALeaderEntry`, `HALeaders`, `TTLDropEntry`, `WALCorrupted`, and
  `UDSNotifier` when it exists, not `HaLeaderChanged`, `WalCorrupted`,
  `TtlDropEntry`. A rename of its own, with no behaviour. The rule covers
  code names, docs, glossary headers and the event-storming map only;
  stored and wire strings (snake_case kinds, codes) stay as they are.

## Consequences

- No stored byte changes: the state codes are explicit tables, and no
  class name is stored except an error's type name in `ErrorValue`.
  Snapshots, the WAL, the audit and the HTTP answers read and write the
  same bytes before and after.
- That one exception follows a class name by construction: an error
  recorded in a fact (`ErrorValue.type`, in `CheckQuarantined` or
  `DeliveryFailing`) holds its exception's type name. It is matched
  once, against `DecisionMismatch` (`ingest/application/deciding.py`,
  `inert`), which keeps its name; everywhere else it is only shown. A
  renamed exception would record its new name from then on, and none of
  the renamed classes can reach these facts in practice: `WALCorrupted`
  is raised by the WAL reader, which neither a check's `apply` nor a
  notifier calls. No data directory is deployed (ADR 0042).
- The config's `"type": "threshold"` stays until checks are submitted as
  facts (ADR 0064), which drops `type` along with the next definition
  format.
- Docs and the comments in `gregoreo/` that said "threshold check" for
  the one kind of check now say "check"; where "threshold" names the
  config's `"type"` it stays.
- ADR bodies of earlier dates keep the names of their time; this ADR is
  where the old names map to the new ones.
- A wrong name found later is renamed everywhere in a change of its own,
  never documented as a synonym.
