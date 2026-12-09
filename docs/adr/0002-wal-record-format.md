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
- A valid record copied to the wrong offset fails its CRC.
- Readers can seek to an LSN without an index.
- The cap bounds what a corrupted length can make recovery read. 8 bytes per
  record go to the LSN.
