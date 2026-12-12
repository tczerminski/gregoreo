"""The codec comparison against a real VictoriaMetrics (bench/corpus_compare.py).

`measure_vm` is covered without a container by a stub (tests/test_corpus_compare.py);
this runs it against the pinned single node, to see that the endpoints the
stub imitates exist and mean what the code assumes.

No ratio is asserted (the spec: no number is asserted); what is asserted is
that VictoriaMetrics took the data and has a size. If it stores a different
number of rows than were sent, the test prints the difference and does not
fail: "reported, not hidden". Run `-s` to see the numbers:

    uv run pytest -m containers --no-cov -s tests/containers/test_codec_corpus.py
"""

from pathlib import Path

import pytest

from bench.corpus_compare import DEFAULT_TARGETS, compare, measure_vm, render
from tests.test_corpus_compare import synthetic

pytestmark = pytest.mark.containers


def test_victoria_metrics_stores_the_corpus(host_alias):
    corpus = synthetic(50, 300)
    row = measure_vm(corpus)
    assert row.samples_sent == 15_000
    assert row.storage_bytes > 0
    print(
        f"\nVictoriaMetrics: sent {row.samples_sent}, rows {row.rows} "
        f"(difference {row.samples_sent - row.rows}); storage {row.storage_bytes} B, "
        f"indexdb {row.indexdb_bytes} B; {row.b_per_sample:.3f} B/sample, "
        f"{row.b_per_sample_with_index:.3f} with the index"
    )


CORPUS_DIR = Path(__file__).parents[2] / "bench" / "corpus"


def test_the_committed_corpora_replay_completely(host_alias, tmp_path):
    """Every committed corpus goes through `compare` with the default targets, and gregoreo holds every sample.

    `measure_gregoreo` already raises when a `.col` index counts fewer
    samples than the corpus has; this asserts it again from the result, so
    a refactor that dropped that check cannot go unseen. No ratio is
    asserted (the spec: no number is asserted).
    """
    corpora = sorted(CORPUS_DIR.glob("*.jsonl.zst"))
    if not corpora:
        pytest.skip("bench/corpus/ has no committed corpus yet")
    for path in corpora:
        result = compare(path, work=tmp_path / path.name)
        sent = result["corpus"]["samples"]
        assert [r["target"] for r in result["gregoreo"]] == list(DEFAULT_TARGETS)
        assert all(r["samples"] == sent for r in result["gregoreo"])
        assert result["victoria_metrics"]["samples_sent"] == sent
        print(f"\n{render(result)}")
