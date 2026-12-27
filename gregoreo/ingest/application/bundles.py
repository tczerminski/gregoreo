"""A bundle that a client reports to a running store: `judge` before its record, `lsns_of` after.

What the store does in between, one record and what comes of it, is
`TimeSeriesStore.report_bundle` (docs/adr/0089, "A bundle at run time"). Nothing here writes.
"""

from collections.abc import Sequence

from gregoreo.facts.domain import Recorded
from gregoreo.facts.domain.bundle import Bundle, BundleRefusal
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.ingest.application.ports import Log
from gregoreo.ingest.domain.entities import Entities, Judged


def judge(
    bundle: Bundle, entities: Entities, log: Log, at: int
) -> Judged | tuple[BundleRefusal, ...]:
    """What `log` is to hold of the bundle, its facts at the time `at`; or why nothing of it."""
    judged = entities.judge(bundle, log.log_id, log.end(), at)
    if not isinstance(judged, Judged):
        return judged
    # Last, and here: how much one record holds is the log's layout, which the domain does not
    # know. Asked of what is written and not of what was sent, as what is so already takes no
    # room. Options were as many records as it takes, as a start does (a crash would leave a part
    # of a bundle, which its client was promised is whole or not there), to let `append_bundle`
    # raise (it does not know the places of the reports) or this. Cost: each fact is sized twice.
    over = log.fits([(fact, cited) for _, fact, cited in judged.written])
    if over is None:
        return judged
    place, *_ = judged.written[over]
    text = f"one record holds the {over} facts before this one, and not this one too"
    return (BundleRefusal(place, RefusalCode.TOO_LARGE, 0, text),)


def lsns_of(judged: Judged, record: Sequence[Recorded[Bundle.Fact]]) -> tuple[int, ...]:
    """For each report, in the order sent, the LSN of the fact that says what it asked for:
    the one just written in `record`, or the one that was in force; 0 for a removal of nothing."""
    written = {place: fact.lsn for (place, *_), fact in zip(judged.written, record, strict=True)}
    return tuple(lsn for _, lsn in sorted({**judged.known, **written}.items()))
