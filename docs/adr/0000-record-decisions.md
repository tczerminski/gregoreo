# 0. Record architecture decisions

- Status: Accepted
- Date: 2026-12-09

## Context

gregoreo is built in the open, for a blog series, and its value is as much in
*why* it is shaped this way as in the code. Reasons that live only in commit
messages or in someone's head get lost, and rejected options get proposed again.

## Decision

Every design decision gets an ADR here, `NNNN-kebab-title.md`, with context,
the options considered, the decision and its consequences. Code that embodies
a decision carries a short "why" comment next to it and may point to the ADR.
A decision that is replaced stays, marked *Superseded by NNNN*.

ADRs 0001-0013 were written on 2026-12-09 for decisions made before; their
dates are those of the commits that made them.

## Consequences

One more file per decision, written with the change it describes. A reader
can follow the history of the design, including the paths not taken.
