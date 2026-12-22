"""`bench corpus collect` against a real Prometheus and node_exporter (a short run).

The by-hand smoke at a 3 minute length found the happy path; this keeps the
two things a long run depends on under test: the flush on stop (every series
ends on the same timestamp) and a corpus that reads back.
"""

from pathlib import Path

import pytest

from bench.corpus import read_corpus
from bench.corpus_collect import collect

pytestmark = pytest.mark.containers


@pytest.mark.usefixtures("host_alias")
def test_a_short_collection_is_flushed_complete_and_reads_back(
    tmp_path: Path,
) -> None:
    out = tmp_path / "short.jsonl.zst"
    corpus = collect(out, interval_s=1, duration_s=20)
    assert read_corpus(out) == corpus
    assert len(corpus.series) > 100  # node_exporter alone serves about 640
    assert len({s.timestamps[-1] for s in corpus.series}) == 1  # the queue was flushed
    assert corpus.meta["duration_s"] == 20
    assert corpus.meta["duplicates"] == 0
    assert corpus.meta["gaps"] == []
    assert corpus.meta["ragged_edges"] == []
