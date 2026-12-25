"""Where a notification `deliver` owes is in the audit: `AuditPosition`.

What is owed is the facts' machine to say (`Owed`, gregoreo/facts/domain/owed.py), the
same for `ingest`, `query` and `deliver`. This is what `deliver` adds to it: the place each
notification was read at. The sink gets it, and the journal writes it into the line as
evidence: with it a reader of the file finds the write of the audit that the line came from.
No start goes on from it (docs/adr/0083).

An audit position is a pair: the audit LSN of the write an
entry came in (the audit's LSN is its byte offset, `AuditFollower.last_offsets`)
and the entry's index within that write. It is stable because `audit.log`
is only appended to and a write is handed out only once it is whole, so the
same entry has the same position at every read, in every process.

Why a pair and not the entry's own LSN: one write holds the entries of
several LSNs, and one LSN several entries (a sample's transitions in several
checks), so neither alone names one entry. Why not the offset alone: a
write's entries share it.
"""

type AuditPosition = tuple[int, int]
