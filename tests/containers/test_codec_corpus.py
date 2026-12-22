"""The codec comparison against a real VictoriaMetrics (bench/corpus_compare.py).

`measure_vm` is covered without a container by a stub (tests/test_corpus_compare.py);
this runs it against the pinned single node, to see that the endpoints the
stub imitates exist and mean what the code assumes.

No ratio is asserted (ADR 0041: no number is asserted). What is asserted:
VictoriaMetrics took the data and has a size, and its read-back holds every
sample sent, at its series and timestamp, and nothing else (`missing` and
`extra` are 0). Whether the values come back bit for bit is not asserted:
it depends on VictoriaMetrics' version, and the test prints it ("reported,
not hidden"), as it prints a `vm_rows` that differs from the samples sent.
Run `-s` to see the numbers:

    uv run pytest -m containers --no-cov -s tests/containers/test_codec_corpus.py
"""

import os
from pathlib import Path

import pytest

from bench.corpus_compare import DEFAULT_TARGETS, compare, measure_vm, render, write_report
from tests.test_corpus_compare import synthetic

pytestmark = pytest.mark.containers


@pytest.mark.usefixtures("host_alias")
def test_victoria_metrics_stores_the_corpus() -> None:
    corpus = synthetic(50, 300)
    row = measure_vm(corpus)
    assert row.samples_sent == 15_000
    assert row.storage_bytes > 0
    # The read-back reaches the real export, and VictoriaMetrics holds every
    # sample sent and nothing more. Whether values differ is reported, not asserted.
    back = row.read_back
    assert back is not None
    assert back.missing == 0
    assert back.extra == 0
    print(
        f"\nread back: {back.compared} compared, {back.values_differ} differ, "
        f"{back.missing} missing, {back.extra} extra, "
        f"{back.nan_payloads_unchecked} NaN payloads unchecked, {back.seconds:.1f} s"
    )
    print(
        f"\nVictoriaMetrics: sent {row.samples_sent}, rows {row.rows} "
        f"(difference {row.samples_sent - row.rows}); storage {row.storage_bytes} B, "
        f"indexdb {row.indexdb_bytes} B; {row.b_per_sample:.3f} B/sample, "
        f"{row.b_per_sample_with_index:.3f} with the index"
    )


CORPUS_DIR = Path(__file__).parents[2] / "bench" / "corpus"


def _no_corpus(directory: Path) -> None:
    """Skip locally; fail where CI sets GREGOREO_IT_REQUIRE_RUNTIME.

    Why: the nightly job exists to measure the committed corpora. If they
    are deleted or the glob stops matching, a skip would turn the job green
    having measured nothing; the same variable that stops a missing runtime
    from passing silently stops this.
    """
    reason = f"{directory} has no committed corpus yet"
    if os.environ.get("GREGOREO_IT_REQUIRE_RUNTIME") == "1":
        pytest.fail(f"GREGOREO_IT_REQUIRE_RUNTIME=1, but {reason}")
    pytest.skip(reason)


def test_no_corpus_skips_locally(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("GREGOREO_IT_REQUIRE_RUNTIME", raising=False)
    with pytest.raises(pytest.skip.Exception, match="no committed corpus"):
        _no_corpus(tmp_path)


def test_no_corpus_fails_where_the_runtime_is_required(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("GREGOREO_IT_REQUIRE_RUNTIME", "1")
    with pytest.raises(pytest.fail.Exception, match="no committed corpus"):
        _no_corpus(tmp_path)


@pytest.mark.usefixtures("host_alias")
def test_the_committed_corpora_replay_completely(tmp_path: Path) -> None:
    """Every committed corpus goes through `compare` with the default targets; both sides hold every sample.

    gregoreo: `measure_gregoreo` already raises when a `.col` index counts
    other than the corpus' samples; this asserts it again from the result, so
    a refactor that dropped that check cannot go unseen. VictoriaMetrics:
    its read-back has no sample missing and none extra. No ratio and no
    bit-exactness is asserted (ADR 0041: no number is asserted).
    """
    corpora = sorted(CORPUS_DIR.glob("*.jsonl.zst"))
    if not corpora:
        _no_corpus(CORPUS_DIR)
    for path in corpora:
        result = compare(path, work=tmp_path / path.name)
        sent = result["corpus"]["samples"]
        assert [r["target"] for r in result["gregoreo"]] == list(DEFAULT_TARGETS)
        assert all(r["samples"] == sent for r in result["gregoreo"])
        back = result["victoria_metrics"]["read_back"]
        assert (back["missing"], back["extra"]) == (0, 0), (path.name, back)
        # Into bench/results/ (gitignored): the nightly job uploads it.
        write_report(result)
        print(f"\n{render(result)}")
