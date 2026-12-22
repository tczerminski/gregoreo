# 2. WAL record format: LSN is the byte offset, CRC covers LSN and type

- Status: Accepted
- Date: 2026-12-07
- Commits: 5628a1c

## Context

Recovery has to tell a write torn by a crash (expected, safe to cut off) from
corruption of acknowledged data (must not be silently dropped), and readers
need to address records.

## Options

- LSN as a sequence number, LSN implied by position, or LSN = byte offset
  stored in the record.
- CRC over the payload only, or over the payload, LSN and type.

## Decision

Header `CHECKSUM u32 | LEN u32 | LSN u64 | TYPE u8`, little endian. The LSN is
the record's own byte offset; the CRC is seeded with the LSN and type. Payloads
are capped at 64 KiB.

## Consequences

- Records are self-locating: a header whose LSN equals its position and whose
  CRC matches is a real record, not a coincidence. This is what lets recovery
  look past an invalid record for later valid ones (ADR 0003).
- A valid record copied to the wrong offset fails its CRC (it is refused
  by its stored LSN first: amended 2026-12-20, below).
- Readers can seek to an LSN without an index.
- The cap bounds what a corrupted length can make recovery read. 8 bytes per
  record go to the LSN.

## Amended 2026-12-20: which check refuses a record at the wrong offset

The consequence above names the CRC; the reader checks the stored LSN
first. A record is valid at an offset only if the LSN in its header equals
the LSN expected there, and that is checked before the payload is read. A
record copied whole to another offset still carries its old LSN, so this
check refuses it. The CRC is computed with the expected LSN, not the
stored one, so it would refuse the record only if its header's LSN were
rewritten to match the new offset as well. Both checks together make a
moved record invalid.
