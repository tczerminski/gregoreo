from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class Layout:
    """The log as a local start reads it now: its manifest, each closed segment
    retained as (start, compacted), oldest first, and where the active
    segment starts (what "below every retained segment" is measured
    against; a roll changes both, by the entry it adds)."""

    entries: tuple[tuple[int, bool], ...]
    active: int


def went(gone: Mapping[int, bool], layout: Layout) -> bool:
    """Whether the log as it is now (`layout`) explains every segment a pass
    read and then found gone (start to whether it read the `.col`): it lies
    below every segment retained now (retention deletes the oldest, by a
    RetentionForced), or the pass read its `.seg` and it is listed compacted
    now (a SegmentCompacted, then the retire).

    Below, not merely unlisted: the active segment is in no manifest, and
    one removed by hand leaves a log that ends before it, whose manifest
    doesn't list it either. Options were "not listed" (such a loss would
    pass as retention) or this. `verify_log` holds its passes to it too.
    """
    listed = dict(layout.entries)
    oldest = min([*listed, layout.active])
    return all(
        start < oldest or (listed.get(start, False) and not read_col)
        for start, read_col in gone.items()
    )
