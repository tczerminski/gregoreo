"""`LogWriter`'s lifecycle: a recovery that fails as it is finished."""

import itertools
from functools import cache

import pytest

from gregoreo.facts.domain import (
    Labels,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import compacted_name, segment_name
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.log_states import (
    DROP,
    WRITTEN,
    samples_of,
    starts,
    writer,
    written,
)
from tests.medium_tools import PortSpy, files, generations
from tests.stores import copied, memory_events

# --- a finish that fails ------------------------------------------------------------------


NEW_SERIES = (3, 6, 6.0)


@cache
def _to_repair() -> MemoryMedium:
    """A log with all that `finish_recovery` repairs: the last write's definition not
    in the catalog, a `.col` left of a job, and a torn tail in all three files."""
    medium = copied(written())
    log = writer(medium)
    for _ in log.recover()[1]:
        pass
    log.finish_recovery()
    series_id, t, value = NEW_SERIES
    defined = SeriesDefined(SeriesId(series_id), Labels.of({"__name__": "disk"}))
    write = LogWriter.encode([defined, SampleAppended(defined.series_id, Sample(t, value))])
    list(log.append_encoded([write]))
    log.begin_compaction(0)
    log.close()
    [catalog] = generations(medium)
    medium.replace(catalog, medium.content(catalog)[:-1])
    for name in (catalog, AUDIT, segment_name(starts()[-1])):
        medium.tear(name)
    return medium


def test_a_finish_that_failed_is_not_gone_on_with() -> None:
    # Half its repairs are made, and made again they would define a series twice:
    # no second try, and no write, until the log is recovered again.
    def failed_at(n: int) -> str | None:
        medium = copied(_to_repair())
        spy = PortSpy(medium)
        log = writer(spy)
        for _ in log.recover()[1]:
            pass
        spy.fail_at(n)
        failure = None
        try:
            log.finish_recovery()
        except OSError as error:
            before = files(medium)
            for refused in (lambda: log.finish_recovery(), lambda: log.append(DROP)):
                with pytest.raises(RuntimeError):
                    refused()
            assert files(medium) == before
            failure = str(error).removeprefix("[Errno 5] injected at ")
            for _ in log.recover()[1]:
                pass
            log.finish_recovery()
        else:
            spy.fail_at(0)
        assert compacted_name(0) not in medium.names()
        assert samples_of(log.replay(0)) == [*WRITTEN, NEW_SERIES]
        log.close()
        assert spy.left_open == []
        # And the next start finds a log like any other.
        assert samples_of(iter(memory_events(medium))) == [*WRITTEN, NEW_SERIES]
        return failure

    failures = list(itertools.takewhile(bool, map(failed_at, itertools.count(1))))
    active, [catalog] = segment_name(starts()[-1]), generations(_to_repair())
    assert failures == [
        f"cut_tail {catalog}",
        f"cut_tail {active}",
        f"cut_tail {AUDIT}",
        f"delete {compacted_name(0)}",
        f"append {catalog}",
    ]
