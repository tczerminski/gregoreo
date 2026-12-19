"""bench/ingest_profile.py: where ingest's CPU goes on a remote write."""

from pathlib import Path

import pytest

from bench import ingest_profile


def test_bodies_split_each_scrape_into_requests_of_the_asked_size() -> None:
    # 5 series at 2 per request: requests of 2, 2 and 1, for each of 3 scrapes.
    assert len(ingest_profile.bodies(series=5, scrapes=3, per_request=2)) == 9


def test_each_series_has_four_labels_and_a_name() -> None:
    labels = ingest_profile.series_labels(60)
    assert all(len(pairs) == 4 and pairs[0][0] == "__name__" for pairs in labels)
    assert len(set(labels)) == 60  # every series distinct


def test_every_sample_is_written_and_every_share_is_found(tmp_path: Path) -> None:
    # The clock is past every scrape: none refused as from the future, so
    # append_batch writes them all and its share is a write's, not a refusal's.
    requests = ingest_profile.bodies(series=40, scrapes=2, per_request=20)
    stats, wall, written = ingest_profile.profile(requests, tmp_path)
    assert written == 80
    assert wall > 0
    shares = ingest_profile.shares(stats)
    assert set(shares) == {label for label, _, _ in ingest_profile.SHARES}
    assert all(0 < share <= 1.05 for share in shares.values())
    # The decode contains its parts, so its share is at least theirs.
    assert shares["decode_write_request"] >= shares["protobuf"]
    assert not list(tmp_path.iterdir())  # the data directory is gone


def test_main_prints_the_table_and_the_shares(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["--series", "30", "--scrapes", "2", "--per-request", "10", "--top", "3"]
    shares = ingest_profile.main(argv, tmp_path)
    out = capsys.readouterr().out
    assert "60 samples written" in out
    for label in shares:
        assert label in out


@pytest.mark.parametrize("argv", [["--series", "0"], ["--per-request", "-1"]])
def test_arguments_below_one_are_refused(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        ingest_profile.parse(argv)
