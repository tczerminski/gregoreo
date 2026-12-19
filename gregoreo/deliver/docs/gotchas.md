# Gotchas: deliver

Behaviour of `deliver` that is correct, deliberate, and still likely to
surprise you. Each entry says what you might expect, what happens instead,
why, and where the decision is recorded. A gotcha that spans packages stays
in the root [gotchas](../../../docs/gotchas.md).

## The journal

### A torn last line's notification is journaled again

- **You might expect:** a `deliver` killed mid-write to go on after the
  line it was writing.
- **What happens:** the torn line stays in the file, sealed with `\n` at
  the next open. A torn line is journaled again unless its JSON object was
  already whole; then it counts, and the seal only ends it. Otherwise a
  reader of the journal sees a fragment that is no JSON object, then the
  whole line.
- **Why:** a line is a notification exactly when its bytes parse as a JSON
  object; `\n` terminates a line, it does not commit one, so a whole object
  missing only its newline counts on every open alike. Rewriting a
  fragment would break the append-only rule, and appending without the
  seal would glue the next line onto it. At least once, never a lost or
  glued line.
- **Where:** `Journal.__init__` in
  `gregoreo/deliver/adapters/journal/journal.py`, [journal.md](journal.md),
  ADR [0065](../../../docs/adr/0065-one-directory-per-process.md).

### A deleted journal means the whole audit is journaled again

- **You might expect:** a fresh journal to start with what happens next.
- **What happens:** `deliver` resumes from the journal's last line, and an
  empty journal has none, so it journals every notification the audit
  holds, from its beginning.
- **Why:** there is no cursor file; the journal is the adapter's output
  and the only record of how far it went, and the audit is the truth it is
  rebuilt from. Deleting it loses nothing, at the cost of the replay.
- **Where:** `Deliverer.__init__` in
  `gregoreo/deliver/application/deliverer.py`, ADR
  [0065](../../../docs/adr/0065-one-directory-per-process.md).
