"""The log's layout as a local start reads it: `read_layout`, shared by the
chart's series reader and `verify_log`, which both hold a pass to it."""

from gregoreo.facts.domain.layout import Layout
from gregoreo.facts.infrastructure.tenant_log import TenantLog


def read_layout(log: TenantLog) -> Layout:
    """What `log`, a read-only TenantLog not recovered yet, reads as a local start:
    the manifest (each closed segment's start and form) and the active
    segment's start; `log` closed after. Raises what the read raises:
    FileNotFoundError for a file listed and then gone, WalCorrupted for a log
    it refuses, LogNotCreated for none.

    A local read, not a full one: it is what the facts in the hot tail say,
    and it costs what a start costs. `verify_log` reads it before and after
    each pass, the chart after a pass that failed or lost a file. The log is
    the caller's to build, so each builds it as it builds its passes.
    """
    try:
        for _ in log.recover()[1]:
            pass
        entries = tuple((e.start, e.compacted) for e in log.manifest())
        return Layout(entries, log.replay_starts()[-1])
    finally:
        log.close()
