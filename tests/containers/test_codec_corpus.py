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

import pytest

from bench.corpus_compare import measure_vm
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
