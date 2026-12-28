from dataclasses import dataclass

from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.checks import MalformedState
from gregoreo.facts.domain.checks.definition import CheckRemoved
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.domain.layout import Layout, went
from gregoreo.facts.infrastructure.layout_read import read_layout
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import Medium
from gregoreo.facts.infrastructure.open_log import LogNotCreated
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.domain.entities import IllegalFact


class LogKeptMoving(Exception):
    """`verify_log` gave up: the log moved under every pass it made, so none of
    them could finish, and none found damage it could pin on the log as it
    stood. The message says to run it again, and names the last pass's
    refusal (a damage hiding behind the movement is still named).

    Not a WALCorrupted: nothing is known to be damaged, and a caller that
    treats WALCorrupted as "page a human" must not page for a busy `ingest`.
    """


@dataclass(frozen=True)
class VerifyReport:
    """What `verify_log` read: `segments` retained segments, LSN [start, end).

    `end` is where the valid records end: a torn tail (a crash's, which the
    next start cuts) is accepted and not counted.

    `quarantined`: one line per check the read-only replay quarantined, made
    or obeyed, in the store's order: `<identity> quarantined at LSN <n>:
    <error type>: <message>`. A check that doesn't reproduce its record
    (DecisionMismatch, docs/adr/0049), or whose definition this release cannot
    run (InvalidDefinition), is a check's problem, not damage, so
    it is reported, not refused.

    `beyond_retention`: one line per fact that cites a definition whose segment
    retention deleted, in LSN order: `<identity> removed at LSN <n>: its definition
    at LSN <m> is beyond retention`, or `<identity> defined at LSN <n>: the
    definition it replaced at LSN <m> is beyond retention`. No damage, but said:
    what the fact cites could not be checked (docs/adr/0067).
    """

    segments: int
    start: int
    end: int
    quarantined: tuple[str, ...] = ()
    beyond_retention: tuple[str, ...] = ()


def verify_log(medium: Medium, *, retries: int = 3) -> VerifyReport:
    """Read the whole retained log as a full-read start does, then its hot tail as the next
    start does, changing nothing; WALCorrupted, naming the segment and the check, on any
    mismatch.

    `gregoreo verify` (docs/adr/0042, "`gregoreo verify`").
    A start reads the hot tail and checks every older segment by name, form
    and size only; this reads every one: its records, its chain hash, a
    `.col`'s physical hash, the catalog against them, every snapshot's scraping
    section, definitions in force and manifest against the replay up
    to it, each fact that ends a definition against the one it cites, the audit
    not leading the log, and the sections of the checks that the definitions in the
    log make: every one of the newest snapshot, and of the first snapshot those of
    the checks that ended since. The others' of an older snapshot are framed by
    the codec and held by the chain hash. It is the
    full read (`LogReader(full_read=True)`, the tests' oracle) under a
    read-only store, so it accepts what a full-read start accepts.

    Then the read of a start, the catalog and the hot tail, under a read-only store too: so
    no log is called sound that the next start refuses. The two reads take their state from
    different places. A full one takes the first snapshot from the oldest segment, a start from
    the hot tail's first, where it asks for the section of each check in force. Its refusal
    begins `as a start reads it: `. Options were asking every snapshot of the full read for
    what a start asks of its first (a copy of the rules, for snapshots that no start uses) or
    this. Cost: a start more, small beside the full read.

    What a start does and this does not: it writes to the audit what the audit lacks. So an
    `audit.log` put back from an older copy can stop a start that this let pass.

    `medium`: a read-only `DiskMedium` in production, which writes nothing
    and takes no lock, so this runs beside `ingest`. The logs it opens are
    read-only too, so no medium is written, the model's included.
    LogNotCreated when there is no log to verify: a medium that holds none
    of the log's files (no catalog, no audit log, no segment), or a log
    caught mid-creation (an unfinished segment 0, or a catalog and an audit
    log and no segment, with nothing cataloged). A medium that holds the
    log's other files but lost its segments is a log that lost data:
    WALCorrupted, as a start of it says. So is one with a catalog generation
    other than 0, which no creation writes, though it holds nothing
    (docs/adr/0078).

    Beside `ingest`, the log moves under the read: retention deletes the
    oldest segment, a compaction retires a `.seg`, a restart of `ingest`
    deletes an aborted `.col` or a stale catalog generation. Two rules:

    - A segment the pass opened, so read whole (an open file stays readable
      after its name goes), and whose file is gone at the end (the log's
      `gone`): the pass stands if the manifest read again now (a local read
      of the directory as it is) says a fact made it go: the segment lies
      below every one the log retains now (a RetentionForced deletes the
      oldest), or it is listed compacted where the pass read its `.seg` (a
      SegmentCompacted). Then the start's read follows, as after any full read.
      The full one is not made again: every pass beside a busy `ingest`
      meets this, retention and compaction run every hour, and a full read
      of a month's log takes longer than that. If that second read meets a
      file listed and then gone (a deletion in progress, `_MOVING`), it has
      no answer yet: the pass is read again, under the rule below.
      Otherwise WALCorrupted at once: no fact explains it (an operator's
      `rm`, the active segment's included: no fact deletes one).
    - A pass that fails with WALCorrupted or FileNotFoundError is read again
      only if the manifest, read locally before the pass and again after
      it, changed in presence or form, or a file went while it was read
      again, or the pass missed a file and the second local read accepts
      the directory as it is now (see the loop). After `retries` such
      passes, LogKeptMoving saying so and to run it again, with the last
      pass's refusal (`gregoreo verify` exits 75 for it, not 65).

    Options were trusting any segment that vanished (an operator's `rm`
    would pass as retention), refusing every pass that met a deletion
    (verify could never finish beside a busy `ingest`), or these: a segment
    the manifest lists is accepted as gone only when a durable fact says it
    went, and a file no manifest entry or fact needs only when a local start
    would accept the directory without it.
    """

    def _forms(gone: dict[int, tuple[str, bool]]) -> dict[int, bool]:
        """A pass's `gone` (start to name and form) as `went` takes it: start to
        whether the pass read the segment's `.col`. `went` (facts/domain/layout.py)
        is the one copy of the rule, which an alert's chart holds its reads to
        as well."""
        return {start: read_col for start, (_, read_col) in gone.items()}

    def _beyond(fact: Recorded[Bundle.Fact]) -> str:
        """The line of a fact whose cited definition retention deleted."""
        said, cited = (
            ("removed", "its definition")
            if isinstance(fact.event, CheckRemoved)
            else ("defined", "the definition it replaced")
        )
        return (
            f"{fact.event.identity} {said} at LSN {fact.lsn}: "
            f"{cited} at LSN {fact.context[0]} is beyond retention"
        )

    def _layout() -> Layout | object | None:
        """The log as a local start reads it now (`Layout`, read_layout); `_MOVING`
        if a file went while it read; None if it refuses the log.

        A local read (the hot tail, every older segment checked by name, form
        and size), not a full one: it is what the facts in the hot tail say, and
        it costs what a start costs, twice per pass at most.
        """
        try:
            return read_layout(LogReader(medium))
        except FileNotFoundError:
            return _MOVING
        except WALCorrupted:
            return None

    if retries < 1:
        raise ValueError(f"retries must be at least 1, not {retries}")

    # Nothing of the log at all: no log, and nothing acknowledged to lose. Any
    # file of the log there (its catalog, its audit log) and read-only
    # recovery decides, as a start would: a directory that lost every
    # segment beside a catalog of definitions is corruption (65) to both.
    # Options were "no segment" (what this was: `verify` said "no log",
    # exit 2, where `ingest` refused the same directory as corrupted, so a
    # wrapper tolerating 2 for shards not created yet passed over the
    # worst loss there is) or this.
    def _read(*, full_read: bool) -> tuple[VerifyReport, dict[int, tuple[str, bool]]]:
        """One read under a read-only store: the report and the segments it read
        whose file went since (LogReader.gone), or what refused it."""
        log = LogReader(medium, full_read=full_read)
        try:
            store = TimeSeriesStore(log)
            starts = log.replay_starts()
            # Checks alone: the store is given no other projection.
            quarantined = tuple(
                f"{q.identity} quarantined at LSN {q.lsn}: {q.error.type}: {q.error.message}"
                for q in store.quarantined
            )
            report = VerifyReport(
                len(starts),
                starts[0],
                log.replayed_to(),
                quarantined=quarantined,
                beyond_retention=tuple(map(_beyond, log.beyond_retention())),
            )
            return report, log.gone()
        except MalformedState as error:
            # As the composition root reports it (open_store_over): damage in a snapshot.
            raise WALCorrupted(f"snapshot: {error}") from error
        except IllegalFact as error:
            raise WALCorrupted(str(error)) from error
        finally:
            log.close()

    def _read_as_a_start() -> None:
        """The read the next start makes, or what refuses it. Its `gone` is not asked for: a
        read of the hot tail alone has none."""
        try:
            _read(full_read=False)
        except WALCorrupted as error:
            raise WALCorrupted(f"as a start reads it: {error}") from error

    if not medium.names():
        raise LogNotCreated("no log: the medium holds none of the log's files")
    before = _layout()
    # The last pass's refusal, named when every pass saw the log move.
    failure: Exception | None = None
    for _ in range(retries):
        try:
            report, gone = _read(full_read=True)
        except (WALCorrupted, FileNotFoundError) as error:
            failure = error
        else:
            if gone:
                after = _layout()
                first = gone[min(gone)][0]
                if after is _MOVING:
                    # A deletion in progress as the manifest was read again: no
                    # answer yet, so the pass is retried like one the log moved
                    # under. Options were reading the manifest again alone (a loop
                    # of its own, for the window of one unlink) or this.
                    failure = WALCorrupted(f"{first}: read, then gone while the log moved")
                    before = after
                    continue
                if not (isinstance(after, Layout) and went(_forms(gone), after)):
                    raise WALCorrupted(f"{first}: read, then gone, and no fact says it went")
                # What went is explained, so the start's read is compared with the log as it
                # is now: its refusal of a log that stands still since is damage.
                before = after
            # Also when files went: beside an `ingest` that compacts or deletes in each full
            # read, a log that no start opens would else be called sound every time.
            try:
                _read_as_a_start()
            except (WALCorrupted, FileNotFoundError) as error:
                failure = error
            else:
                return report
        after = _layout()
        # Explained, so read again, when:
        # - a file went while the manifest was read again (a deletion in
        #   progress);
        # - both reads succeeded (or only the second did) and they differ:
        #   a fact since then deleted or retired a segment;
        # - the pass missed a file it listed and the second read accepts the
        #   directory as it is now: a local start would. That is a writer
        #   deleting by its own rules without changing the manifest (a
        #   retire whose fact was read already, an aborted compaction's
        #   `.col`, a stale catalog generation; a restart of `ingest` during
        #   verify deletes the last two). An operator's `rm` of a file the
        #   manifest lists is still refused, by that second read.
        # A second read that refuses is no evidence: the pass's refusal
        # stands. Options for the missing file were the manifest alone (what
        # this did: a false corruption beside every restart of `ingest`),
        # also comparing the catalog generation (it misses the `.col` and
        # the retire) or this, at the cost of accepting an `rm` of a file no
        # fact or manifest entry needs, which a writer would delete anyway.
        missed = isinstance(failure, FileNotFoundError)
        if after is _MOVING or (after is not None and (after != before or missed)):
            # The next pass is compared with the log as it is now, not as it
            # was before this one: a pass that then fails on a log that
            # stood still is damage, raised by its own refusal at once, not
            # read a third time and reported as a log that kept moving.
            before = after
            continue
        if isinstance(failure, FileNotFoundError):
            raise WALCorrupted(
                f"{failure.filename}: listed, then missing when read, and no fact says it went"
            ) from failure
        raise failure
    # With the last refusal: beside a busy `ingest` every pass may see the log
    # move, and a real damage must still be named.
    raise LogKeptMoving(
        f"the log changed under verify {retries} times; run it again (the last pass: {failure})"
    )


# A local read that met a file listed and then gone: a deletion in progress,
# never equal to any manifest.
_MOVING = object()


__all__ = [
    "LogKeptMoving",
    "VerifyReport",
    "verify_log",
]
