"""A bundle that a client reports to a running store: `judge` before its record, `lsns_of` after.

What the store does in between, one record and what comes of it, is
`TimeSeriesStore.report_bundle` (docs/adr/0089, "A bundle at run time"). Nothing here writes.
"""

from collections.abc import Sequence

from gregoreo.facts.domain import CheckDefined, Recorded
from gregoreo.facts.domain.bundle import Bundle, BundleRefusal
from gregoreo.facts.domain.checks import check_of
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.ingest.application.lives import Lives
from gregoreo.ingest.application.ports import Log
from gregoreo.ingest.domain.entities import Entities, Judged

# How many pairs of a check and a live series that it takes one bundle's definitions may bring.
# Each is a step and some 270 bytes on `ingest`'s one thread as the check begins, and again at
# every start (docs/bench/checks-cost.md), so a million are some 270 MB. It bounds the pairs and
# not the whole time, as finding the series costs too: 3 to 17 s for a million pairs, by the
# checks and the series there are, while a client waits ten. Options were no limit (2,570,000
# pairs took up to 14 s, and a host too small for them ends `ingest` once the bundle is durable,
# and at every start after it), a limit of the shard's pairs (a new series would have to be
# refused for the checks there are) or this. Cost: a check that takes more series than this
# cannot be defined at all. Bundles one after another, and series that come later, pass it
# (docs/adr/0089, "At most 1,000,000 pairs a bundle").
MAX_NEW_PAIRS = 1_000_000


def judge(
    bundle: Bundle, entities: Entities, lives: Lives, log: Log, at: int
) -> Judged | tuple[BundleRefusal, ...]:
    """What `log` is to hold of the bundle, its facts at the time `at`; or why nothing of it."""
    judged = entities.judge(bundle, log.log_id, log.end(), at)
    if not isinstance(judged, Judged):
        return judged

    def _too_many_pairs() -> int | None:
        """The place of the first definition with which the pairs pass the bound."""
        pairs = 0
        for place, fact, _ in judged.written:
            if isinstance(fact, CheckDefined):
                # Matched as `Lives.run` will match it, and counted from the definition: the
                # check made here is asked for its matcher and dropped. The option was the
                # builder that `Lives` has. It is asked once for each life, and a second asking
                # would build each check twice, one of them for no life.
                pairs += len(lives.taken(check_of(fact.definition)))
                if pairs > MAX_NEW_PAIRS:
                    return place
        return None

    # First what one record holds, and here: that is the log's layout, which the domain does not
    # know. Asked of what is written and not of what was sent, as what is so already takes no
    # room. Options were as many records as it takes (a crash would leave a part of a bundle,
    # which its client was promised is whole or not there), to let `append_bundle` raise (it
    # does not know the places of the reports) or this. Cost: each fact is sized twice.
    over = log.fits([(fact, cited) for _, fact, cited in judged.written])
    if over is not None:
        place, *_ = judged.written[over]
        text = f"one record holds the {over} facts before this one, and not this one too"
        return (BundleRefusal(place, RefusalCode.TOO_LARGE, 0, text),)
    # Then the pairs, and here: the domain knows no series. After the record, whose answer needs
    # the sizes alone: a check may walk many series and take none, so the bound does not end the
    # count, and 4,096 of them held `ingest` for 27.5 s to be refused for the record after all.
    # Cost: a client may divide a bundle for its size, and then hear of its pairs. Not asked at
    # a replay, or a shard whose series grew since would not start.
    if (place_over := _too_many_pairs()) is not None:
        text = (
            f"no room: a bundle may bring at most {MAX_NEW_PAIRS} pairs of a new check and a series"
            " that it takes; fewer checks to a bundle, or a narrower matcher, may pass"
        )
        return (BundleRefusal(place_over, RefusalCode.NO_ROOM, 0, text),)
    return judged


def lsns_of(judged: Judged, record: Sequence[Recorded[Bundle.Fact]]) -> tuple[int, ...]:
    """For each report, in the order sent, the LSN of the fact that says what it asked for:
    the one just written in `record`, or the one that was in force; 0 for a removal of nothing."""
    written = {place: fact.lsn for (place, *_), fact in zip(judged.written, record, strict=True)}
    return tuple(lsn for _, lsn in sorted({**judged.known, **written}.items()))
