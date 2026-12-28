"""`define`: checks put in force as a client of the port puts them, by bundles."""

from collections.abc import Sequence

from gregoreo.facts.domain.bundle import Bundle, BundleRefusal
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.ingest.application import TimeSeriesStore

# What one record is filled to: it holds 65,535 bytes, and each fact takes some 20 beside its
# definition.
_FILLED = 64_000


def define(store: TimeSeriesStore, checks: Sequence[Check]) -> None:
    """Define these checks, none of which the shard may have in another version. No start and no
    config does it (docs/adr/0089). They judge the samples written from here on.

    In as few bundles as hold them, since each is one record. RuntimeError if one is refused: a
    benchmark would go on to measure a shard without its checks."""

    def _report(bundled: Sequence[bytes]) -> None:
        reports = tuple(
            Bundle.Report(Bundle.FactKind.CHECK_DEFINED, 0, content) for content in bundled
        )
        for answer in store.report_bundle(Bundle(store.log_id, 0, reports)):
            if isinstance(answer, BundleRefusal):
                raise RuntimeError(f"a check was refused: {answer}")

    bundled: list[bytes] = []
    size = 0
    for definition in map(canonical, checks):
        cost = len(definition) + 32
        if bundled and size + cost > _FILLED:
            _report(bundled)
            bundled, size = [], 0
        bundled.append(definition)
        size += cost
    if bundled:
        _report(bundled)
