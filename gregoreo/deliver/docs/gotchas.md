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

### A deleted journal means all that the audit owes is journaled again

- **You might expect:** a fresh journal to start with what happens next.
- **What happens:** `deliver` resumes from the journal's last line, and an
  empty journal has none, so it journals every notification that the audit
  still owes, from its beginning. Those that a closing or a quarantine has
  superseded since are not written again.
- **Why:** there is no cursor file; the journal is the adapter's output
  and the only record of how far it went, and the audit is the truth it is
  rebuilt from. Deleting it loses nothing that is still to be told, at the
  cost of the replay.
- **Where:** `Deliverer.__init__` in
  `gregoreo/deliver/application/deliverer.py`, ADR
  [0065](../../../docs/adr/0065-one-directory-per-process.md).

### A journal kept across a replaced data directory skips notifications

- **You might expect:** `deliver` to notice that its journal came from
  another audit.
- **What happens:** nothing checks it today. An audit position is an
  offset and an index in `audit.log`, with no log id, so a journal kept
  while the data directory is replaced (a restore, a new shard, another
  `--data`) resumes at its old position in the new audit and silently
  skips every notification up to it.
- **Why:** the journal's lines carry the position only; the audit has no
  log id the journal could carry yet. Planned: each line carries the
  audit's log id, and a mismatch at open is refused (exit 65). Until then,
  a new data directory gets a new journal.
- **Where:** `Journal.__init__` in
  `gregoreo/deliver/adapters/journal/journal.py`, `AuditPosition` in
  `gregoreo/deliver/domain/audit_position.py`, ADR
  [0065](../../../docs/adr/0065-one-directory-per-process.md).

### A `deliver` that was down journals less than one that ran

- **You might expect:** the same journal whether `deliver` followed the audit
  all along or started an hour later.
- **What happens:** an alert fires at LSN 10 and its check is removed at LSN
  40. A `deliver` that polled in between journals both. One that reads both in
  one poll journals only the closing. The same goes for an alert that a
  quarantine superseded and for a notification that a `Delivered` names.
- **Why:** a poll is folded whole into `Owed` before anything of it is handed
  on, and only what is still owed goes out. The closing closes every alert of
  the check at the receiver, so an alert told just before it says nothing.
  What was handed on is not taken back.
- **Where:** `Deliverer.poll` in `gregoreo/deliver/application/deliverer.py`,
  ADR [0082](../../../docs/adr/0082-delivered-names-its-notifications.md).

### The journal is read as UTF-8 only

- **You might expect:** any line `json.loads` accepts to count as a line.
- **What happens:** each line is decoded as UTF-8 before it is parsed, and
  a line that is not UTF-8 is skipped, as a torn one is. A UTF-16 object
  that holds a position is no line.
- **Why:** `json.loads` on bytes guesses UTF-16 or UTF-32 from the byte
  pattern, so it would read a line no UTF-8 writer wrote, and resume from
  a position this journal never held. The journal is written in UTF-8, and
  read the same way.
- **Where:** `Journal.__init__` in
  `gregoreo/deliver/adapters/journal/journal.py`
  (`test_a_utf16_object_is_no_line`).

### A journal this writer did not write is refused

- **You might expect:** a last line that is JSON but not a notification
  line to be skipped, as a torn one is.
- **What happens:** the open is refused (`Journal.Refused`, "line N is not
  a notification"), no byte changes, a torn tail is not sealed, and
  `deliver` exits 65.
- **Why:** such a file is not this writer's journal; resuming from an
  earlier line, or from the start, would skip or repeat notifications
  without a word. What is no JSON at all (a torn line, invalid UTF-8, a
  number past Python's digit limit, nesting past its recursion limit) is
  skipped, as a crash can leave it.
- **Where:** `Journal.__init__` in
  `gregoreo/deliver/adapters/journal/journal.py`, [journal.md](journal.md).
