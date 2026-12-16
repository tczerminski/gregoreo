# 57. The check language has a normative standard, and the standard is the test input

- Status: Accepted; the standard itself is a draft
- Date: 2026-12-16
- Builds on: [0044](0044-the-check-language-and-the-config-compiler.md)
  (the check language and the config compiler, as direction),
  [0043](0043-one-check-type.md) (one check type),
  [0036](0036-target-language-rust.md) (two implementations, the Python
  one as oracle), [0026](0026-config-from-the-repo-identity-and-config-applied.md)
  (identity is a hash of the definition)

## Context

ADR 0044 decided the direction of the check language: gregoreo's own
language, a tree of operators ending in the threshold phase machine, WAL
events as inputs, continuous aggregation, time only from facts. It named
three starting operators and left everything exact open: the canonical
form and what is hashed, what each operator does on arrival and when time
advances, how much state it may keep, what happens to a missing value,
and how two implementations are held to the same bits.

Those answers have to exist in one place before the first operator is
written, for three reasons:

- **Two implementations.** The Python reference and the Rust port must
  decide the same (ADR 0036). "Whatever Python does" is not a
  specification: it makes every accident of the reference normative, and
  gives the port nothing to be tested against but another program.
- **Identity.** A check's identity is a hash of its canonical definition
  (ADR 0026). The canonical form must be defined to the byte, or two
  implementations hash one check to two identities.
- **Replay.** A decision is compared with its recorded self on replay,
  and a difference quarantines the check. Semantics that are not written
  down cannot be versioned, and an unversioned change quarantines a
  fleet.

## Options

1. **ADRs only.** Each operator gets an ADR when it is built. Cost: the
   language is spread over a dozen records written at different times,
   none of which is the whole; rules that cut across operators (no value,
   time advance, exact sums) have no home.
2. **The Python reference is the specification.** Cost: as above; and a
   bug in the reference becomes the language.
3. **A standard document, with a separate conformance suite.** Cost: two
   things to keep in step. The suite becomes the real specification and
   the prose a comment on it.
4. **A standard document that is itself the test input.** Its diagrams,
   trees, refusals and state tables are cases with stable ids, extracted
   by a program and run by every implementation.

## Decision

Decided: option 4.

- **`docs/check-language.md` is the normative standard of the check
  language**, written in the manner of an IETF RFC: requirement words as
  in BCP 14, numbered sections, a registry of operators, security
  considerations, and appendices for open issues and rationale. Its
  normative text binds the Python reference and the Rust port alike.
- **It is a draft.** Only the phase machine it describes is implemented
  (ADR 0043). Its registry says, per operator, `planned` or
  `implemented`.
- **Proposals are marked.** Where the standard had to choose something
  not yet decided, the choice is written as normative in the body, so
  the document reads as one language, and listed in its appendix of open
  issues with the options, a recommendation and what a different answer
  would change. Confirming an issue removes it from the appendix;
  changing it changes the sections the appendix names.
- **The standard is the input to the tests of every implementation.** A
  conformance corpus is extracted from the file itself:
  - every marble diagram (the fence `marble` for what is implemented,
    `marble-planned` for what is not);
  - every canonical tree, with its expected identity;
  - every definition that must be refused, with its diagnostic code and
    JSON Pointer;
  - every step table: an operator's state before and after each event,
    and what it emitted.

  Each case has a stable id, in a comment line directly above its block.
  The Python reference and the Rust port must both pass every case whose
  operators are implemented; a planned case becomes required when its
  operator's status in the registry becomes `implemented`, and its
  `marble-planned` fence is renamed `marble` in the same change.
- **Rules for a case.** Its expected values are derived by hand in the
  document, never taken from gregoreo's output. It states its inputs
  completely. A floating-point expectation is exact, or states its
  rounding rule.
- **The id is in a comment, not on the fence.** The existing marble
  collector (`tests/test_marble_docs.py`) recognises only the bare fence
  `marble`, and a Markdown table has no fence. A comment line works for
  every kind of case and leaves the collector as it is, so the standard's
  executable marbles run today, in the fast gate, beside those of
  `docs/checks.md`.
- **The extractor is not written here.** The standard defines the
  formats (ABNF for the case comment, the marble rows, the step tables,
  the tree and refusal blocks) precisely enough for a test author to
  write it from the document alone.
- **A change of the language is a change of the standard**, in the same
  change as its code, with an ADR when it is a decision. A new operator
  enters through the registry, specified under the standard's fixed
  headings, with its cases.

## Consequences

- There is one place that says what a check means. ADR 0044 remains the
  record of why the language exists and of its direction; the standard
  is what an implementer reads.
- The marble diagrams of the standard that describe implemented
  behaviour run on every commit. The rest are drawn now and become tests
  as each operator lands, so an operator's tests exist before its code,
  written by neither its implementer nor the program under test (ADR
  0047).
- The standard carries identities for its example trees. Any change to
  the canonical form or to a semantics number changes them, in the same
  change, where a reviewer sees it.
- A behaviour with no case is visibly untested: the standard lists what
  its cases cannot state (limits, fuzzed bytes, batch boundaries, replay)
  and requires those of an implementation separately.
- The cost: the document is long, and a change of the language is now a
  change of prose, of cases and of code together. That is the intended
  friction.
- The open issues are not decided by this ADR. Each is confirmed or
  changed on its own; those that are architectural (the watermark, the
  acknowledgement fact, the causes of decisions not made by a sample)
  get their own ADRs.
