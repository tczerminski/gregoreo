"""The corpus format (bench/corpus.py): bit-exact round trips and refusals.

The reader is the one door into a codec comparison, so it either returns
exactly what was written or refuses with CorpusError; the fuzz test holds
it to "no other exception", as for the WAL decoders (docs/adr/0024).
"""

import contextlib
import hashlib
import json
from compression import zstd
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from bench.corpus import (
    CORPUS_VERSION,
    Corpus,
    CorpusError,
    CorpusSeries,
    bits_of,
    corpus_digest,
    read_corpus,
    value_of,
    write_corpus,
)

STALE = 0x7FF0000000000002  # Prometheus' stale marker: a NaN with this payload


def _sample_corpus() -> Corpus:
    neg_zero, inf = bits_of(-0.0), bits_of(float("inf"))
    return Corpus(
        meta={"interval_s": 15},
        series=(
            CorpusSeries(
                (("__name__", "up"), ("job", "n")),
                (1000, 16000, 31000),
                (bits_of(1.0), STALE, neg_zero),
            ),
            CorpusSeries((("__name__", "x"),), (1000,), (inf,)),
        ),
    )


def test_a_corpus_round_trips_bit_for_bit(tmp_path: Path) -> None:
    corpus = _sample_corpus()
    write_corpus(tmp_path / "c.jsonl.zst", corpus)
    back = read_corpus(tmp_path / "c.jsonl.zst")
    assert back == corpus
    assert back.series[0].bits[1] == STALE  # not quieted into a plain NaN
    assert corpus.samples() == 4


def test_the_file_is_one_zstd_frame_of_the_documented_lines(tmp_path: Path) -> None:
    write_corpus(tmp_path / "c", _sample_corpus())
    lines = zstd.decompress((tmp_path / "c").read_bytes()).decode().split("\n")
    assert json.loads(lines[0]) == {"corpus": CORPUS_VERSION, "meta": {"interval_s": 15}}
    assert json.loads(lines[1]) == {
        "labels": {"__name__": "up", "job": "n"},
        "t": [1000, 16000, 31000],
        "v": ["3ff0000000000000", "7ff0000000000002", "8000000000000000"],
    }
    assert lines[-1] == ""  # every line, the last too, ends with a newline


def test_value_and_bits_are_inverse_where_python_keeps_the_bits() -> None:
    assert value_of(bits_of(1.5)) == 1.5
    assert bits_of(-0.0) == 0x8000000000000000
    assert value_of(STALE) != value_of(STALE)  # a NaN


def test_the_digest_is_pinned_to_a_hand_computed_value() -> None:
    # One series {a="b"} with t=[1, 5], v=[1.0, stale]. The bytes below are
    # the layout of the module docstring written out by hand: u32 1 label;
    # u32 1, "a"; u32 1, "b"; u32 2 samples; i64 1, i64 5; u64 1.0, u64 stale.
    layout = bytes.fromhex(
        "01000000"
        "01000000"
        "61"
        "01000000"
        "62"
        "02000000"
        "0100000000000000"
        "0500000000000000"
        "000000000000f03f"
        "020000000000f07f"
    )
    corpus = Corpus(
        {"ignored": "meta"}, (CorpusSeries((("a", "b"),), (1, 5), (bits_of(1.0), STALE)),)
    )
    assert corpus_digest(corpus) == hashlib.sha256(layout).hexdigest()
    # And the literal, computed independently of this module.
    assert (
        corpus_digest(corpus) == "456452425dd32ea89152512cb0725cbbf308b82f324e0e713a5855b0c261666d"
    )


def test_the_digest_ignores_meta_and_sees_everything_else() -> None:
    base = _sample_corpus()
    other_meta = Corpus({"x": 1}, base.series)
    assert corpus_digest(other_meta) == corpus_digest(base)
    changed = Corpus(
        base.meta,
        (base.series[0], CorpusSeries(base.series[1].labels, (1001,), base.series[1].bits)),
    )
    assert corpus_digest(changed) != corpus_digest(base)


def test_the_empty_corpus_digest_is_the_sha256_of_no_bytes() -> None:
    assert corpus_digest(Corpus({}, ())) == hashlib.sha256(b"").hexdigest()
    assert corpus_digest(Corpus({}, ())) == (
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    )


def test_the_digest_counts_bytes_not_characters_and_pins_two_series() -> None:
    # Series 1 has no labels (sorts first). Series 2 has the label
    # "é" = "日本": 2 and 6 UTF-8 bytes but 1 and 2 characters, so an
    # implementation that writes character counts differs here. Written out
    # byte by byte, independently of corpus_digest.
    layout = bytes.fromhex(
        "00000000"  # series 1: no labels
        "01000000"  # one sample
        "0700000000000000"  # t = 7
        "0000000000000000"  # bits = 0
        "01000000"  # series 2: one label
        "02000000"
        "c3a9"  # name "é": 2 bytes
        "06000000"
        "e697a5e69cac"  # value "日本": 6 bytes
        "02000000"  # two samples
        "ffffffffffffffff"
        "0200000000000000"  # t = -1, 2
        "0000000000000080"
        "0500000000000000"  # bits = 1 << 63, 5
    )
    corpus = Corpus(
        {},
        (
            CorpusSeries((), (7,), (0,)),
            CorpusSeries((("é", "日本"),), (-1, 2), (1 << 63, 5)),
        ),
    )
    assert corpus_digest(corpus) == hashlib.sha256(layout).hexdigest()
    assert (
        corpus_digest(corpus) == "143b3fe75b530befa9fd5469d3585259f804ce2c1bdae76adcc7d15b3b262594"
    )


# --- refusals -------------------------------------------------------------

_HEADER = {"corpus": 1, "meta": {}}
_DEEP: object = "x"
for _ in range(200):
    _DEEP = [_DEEP]
_UP = {"labels": {"__name__": "up"}, "t": [1, 2], "v": ["3ff0000000000000"] * 2}


def _frame(*lines: object, newline: bool = True) -> bytes:
    text = "\n".join(line if isinstance(line, str) else json.dumps(line) for line in lines)
    return zstd.compress((text + ("\n" if newline else "")).encode())


def _series(**changes: object) -> dict[str, object]:
    return {**_UP, **changes}


_DAMAGED = {
    "version 2": (_frame({"corpus": 2, "meta": {}}), "version"),
    "version is a bool": (_frame({"corpus": True, "meta": {}}), "version"),
    "not zstd": (b"hello, not a frame", "zstd"),
    "truncated zstd frame": (_frame(_HEADER, _UP)[:-6], "zstd"),
    "bytes after the frame": (_frame(_HEADER) + b"x", "zstd"),
    "no newline at the end": (_frame(_HEADER, _UP, newline=False), "newline"),
    "empty file": (zstd.compress(b""), "empty"),
    "blank header line": (zstd.compress(b"\n"), "JSON"),
    "truncated line": (_frame(_HEADER, '{"labels": {"a": "b"}, "t": [1'), "JSON"),
    "blank line": (_frame(_HEADER, "", _UP), "JSON"),
    "NaN is not JSON": (_frame(_HEADER, '{"labels":{},"t":[NaN],"v":[]}'), "JSON"),
    "deeply nested": (_frame(_HEADER, "[" * 100_000), "JSON"),
    "not UTF-8": (zstd.compress(b'{"corpus":1,"meta":{}}\n\xff\n'), "UTF-8"),
    "meta with a lone surrogate": (
        _frame('{"corpus":1,"meta":{"a":"\\ud800"}}'),
        "UTF-8",
    ),
    "meta nested too deep": (_frame({"corpus": 1, "meta": {"x": _DEEP}}), "nested"),
    "header is a list": (_frame([1]), "header"),
    "header has extra key": (_frame({**_HEADER, "x": 1}), "header"),
    "meta is a list": (_frame({"corpus": 1, "meta": []}), "meta"),
    "series is a list": (_frame(_HEADER, [1]), "exactly"),
    "series lacks a key": (_frame(_HEADER, {"labels": {}, "t": []}), "exactly"),
    "labels is a list": (_frame(_HEADER, _series(labels=[])), "labels"),
    "t is not an array": (_frame(_HEADER, _series(t=1)), "arrays"),
    "label value is a number": (_frame(_HEADER, _series(labels={"a": 1})), "label"),
    "duplicate label name": (
        _frame(_HEADER, '{"labels":{"a":"1","a":"2"},"t":[1],"v":["0000000000000000"]}'),
        "repeats",
    ),
    "labels unsorted": (_frame(_HEADER, _series(labels={"b": "1", "a": "2"})), "sorted"),
    "lone surrogate in a label": (
        _frame(_HEADER, '{"labels":{"a":"\\ud800"},"t":[1],"v":["0000000000000000"]}'),
        "UTF-8",
    ),
    "hex of 15 digits": (
        _frame(_HEADER, _series(v=["3ff000000000000", "3ff0000000000000"])),
        "value",
    ),
    "hex of 17 digits": (
        _frame(_HEADER, _series(v=["03ff0000000000000", "3ff0000000000000"])),
        "value",
    ),
    "uppercase hex": (
        _frame(_HEADER, _series(v=["3FF0000000000000", "3ff0000000000000"])),
        "value",
    ),
    "hex with 0x": (_frame(_HEADER, _series(v=["0x3ff000000000000", "3ff0000000000000"])), "value"),
    "value is a number": (_frame(_HEADER, _series(v=[1.0, 2.0])), "value"),
    "timestamps not increasing": (_frame(_HEADER, _series(t=[5, 5])), "increase"),
    "timestamps decreasing": (_frame(_HEADER, _series(t=[6, 5])), "increase"),
    "timestamp is a float": (_frame(_HEADER, _series(t=[1.0, 2])), "int64"),
    "timestamp is a bool": (_frame(_HEADER, _series(t=[True, 2])), "int64"),
    "timestamp beyond int64": (_frame(_HEADER, _series(t=[1, 1 << 63])), "int64"),
    "t and v of different lengths": (_frame(_HEADER, _series(t=[1, 2, 3])), "length"),
    "series out of order": (
        _frame(_HEADER, _series(labels={"b": "1"}), _series(labels={"a": "1"})),
        "order",
    ),
    "duplicate series": (_frame(_HEADER, _UP, _UP), "order"),
    "empty series": (_frame(_HEADER, _series(t=[], v=[])), "empty"),
}


@pytest.mark.parametrize("damage", _DAMAGED)
def test_a_damaged_corpus_is_refused(tmp_path: Path, damage: str) -> None:
    data, message = _DAMAGED[damage]
    (tmp_path / "c").write_bytes(data)
    with pytest.raises(CorpusError, match=message):
        read_corpus(tmp_path / "c")


def test_a_corpus_without_series_is_valid(tmp_path: Path) -> None:
    (tmp_path / "c").write_bytes(_frame(_HEADER))
    assert read_corpus(tmp_path / "c") == Corpus({}, ())


def test_the_writer_refuses_what_the_reader_refuses(tmp_path: Path) -> None:
    ok = CorpusSeries((("a", "b"),), (1, 2), (0, 1))
    bad_series = [
        CorpusSeries((("b", "1"), ("a", "1")), (1,), (0,)),  # unsorted labels
        CorpusSeries((("a", "1"), ("a", "2")), (1,), (0,)),  # repeated name
        # Wrong types on purpose (here and the float below): the writer is
        # what refuses what its annotations rule out but a caller can pass.
        CorpusSeries((("a", 1),), (1,), (0,)),  # type: ignore[arg-type]  # not a string
        CorpusSeries((("a", "\ud800"),), (1,), (0,)),  # lone surrogate
        CorpusSeries((("a", "b"),), (1, 2), (0,)),  # lengths
        CorpusSeries((("a", "b"),), (), ()),  # empty
        CorpusSeries((("a", "b"),), (2, 1), (0, 0)),  # order of time
        CorpusSeries((("a", "b"),), (1 << 63,), (0,)),  # int64
        CorpusSeries((("a", "b"),), (1,), (1 << 64,)),  # u64
        CorpusSeries((("a", "b"),), (1,), (-1,)),
        CorpusSeries((("a", "b"),), (1,), (1.0,)),  # type: ignore[arg-type]  # a float is not bits
    ]
    for bad in bad_series:
        with pytest.raises(CorpusError):
            write_corpus(tmp_path / "c", Corpus({}, (bad,)))
    with pytest.raises(CorpusError, match="order"):  # two series, wrong order
        write_corpus(tmp_path / "c", Corpus({}, (ok, CorpusSeries((("a", "a"),), (1,), (0,)))))
    assert not (tmp_path / "c").exists()  # a refused corpus leaves no file


@pytest.mark.parametrize(
    ("meta", "message"),
    [
        ([], "object"),  # the reader: "meta must be an object"
        ({1: 2}, "string"),  # JSON would turn the key into "1"
        ({"a": "\ud800"}, "UTF-8"),  # serde_json rejects a lone surrogate
        ({"\ud800": 1}, "UTF-8"),
        ({"a": [{"b": ["\udfff"]}]}, "UTF-8"),
        ({"x": float("nan")}, "NaN"),
        ({"x": float("inf")}, "NaN"),
        ({"x": object()}, "JSON-native"),
        ({"x": _DEEP}, "nested"),
        ({"x": 10**5000}, "JSON"),  # beyond json's int digit limit
    ],
)
def test_the_writer_refuses_a_meta_the_reader_would_refuse(
    tmp_path: Path, meta: object, message: str
) -> None:
    with pytest.raises(CorpusError, match=message):
        # Not always a dict of str: the writer's refusal of it is under test.
        write_corpus(tmp_path / "c", Corpus(meta, ()))  # type: ignore[arg-type]
    assert not (tmp_path / "c").exists()


def test_the_writer_takes_a_tuple_in_meta_and_the_reader_returns_a_list(tmp_path: Path) -> None:
    write_corpus(tmp_path / "c", Corpus({"a": (1, None, True, 2.5)}, ()))
    assert read_corpus(tmp_path / "c").meta == {"a": [1, None, True, 2.5]}


def test_the_reader_refuses_a_frame_that_expands_beyond_the_cap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A real cap is gigabytes; shrunk here so the refusal is reachable.
    write_corpus(tmp_path / "c", _sample_corpus())
    monkeypatch.setattr("bench.corpus.MAX_EXPANDED", 10)
    with pytest.raises(CorpusError, match="expands"):
        read_corpus(tmp_path / "c")


# --- generated (st.text() never draws a lone surrogate, so the surrogate
# refusals above are covered by fixed cases, not by Hypothesis) -------------------------------------------------------------

_json = st.recursive(
    st.none() | st.booleans() | st.integers(-(1 << 70), 1 << 70) | st.text(),
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(st.text(), inner, max_size=3),
    max_leaves=8,
)
_labels = st.dictionaries(st.text(max_size=8), st.text(max_size=8), max_size=4)


@st.composite
def _corpora(draw: st.DrawFn) -> Corpus:
    label_maps = draw(st.lists(_labels, max_size=4, unique_by=lambda m: tuple(sorted(m.items()))))
    series: list[CorpusSeries] = []
    for labels in sorted(label_maps, key=lambda m: tuple(sorted(m.items()))):
        timestamps = draw(
            st.lists(st.integers(-(1 << 63), (1 << 63) - 1), min_size=1, max_size=20, unique=True)
        )
        timestamps.sort()
        bits = draw(
            st.lists(
                st.integers(0, (1 << 64) - 1), min_size=len(timestamps), max_size=len(timestamps)
            )
        )
        series.append(CorpusSeries(tuple(sorted(labels.items())), tuple(timestamps), tuple(bits)))
    return Corpus(draw(st.dictionaries(st.text(), _json, max_size=3)), tuple(series))


@given(_corpora())
def test_any_corpus_round_trips(tmp_path_factory: pytest.TempPathFactory, corpus: Corpus) -> None:
    path = tmp_path_factory.mktemp("corpus") / "c"
    write_corpus(path, corpus)
    back = read_corpus(path)
    assert back == corpus
    assert corpus_digest(back) == corpus_digest(corpus)


@given(data=st.binary(max_size=4096), as_zstd=st.booleans())
def test_the_reader_refuses_garbage_with_corpus_error_only(
    tmp_path_factory: pytest.TempPathFactory, data: bytes, *, as_zstd: bool
) -> None:
    path = tmp_path_factory.mktemp("garbage") / "c"
    path.write_bytes(zstd.compress(data) if as_zstd else data)
    with contextlib.suppress(CorpusError):
        read_corpus(path)


@given(_corpora(), st.data())
def test_a_damaged_valid_corpus_is_a_corpus_or_corpus_error(
    tmp_path_factory: pytest.TempPathFactory, corpus: Corpus, data: st.DataObject
) -> None:
    # Bytes near valid are the likely inputs; garbage rarely gets past the
    # first line. Damage the plain text (flip, cut, insert) and re-frame it.
    path = tmp_path_factory.mktemp("near") / "c"
    write_corpus(path, corpus)
    raw = bytearray(zstd.decompress(path.read_bytes()))
    at = data.draw(st.integers(0, len(raw) - 1))
    kind = data.draw(st.sampled_from(["flip", "cut", "insert"]))
    if kind == "flip":
        raw[at] = data.draw(st.integers(0, 255))
    elif kind == "cut":
        del raw[at:]
    else:
        raw[at:at] = data.draw(st.binary(min_size=1, max_size=4))
    path.write_bytes(zstd.compress(bytes(raw)))
    with contextlib.suppress(CorpusError):
        read_corpus(path)


@given(_corpora(), st.data())
def test_a_corrupted_frame_is_a_corpus_or_corpus_error(
    tmp_path_factory: pytest.TempPathFactory, corpus: Corpus, data: st.DataObject
) -> None:
    # The disk-corruption case: bytes of the compressed frame itself change,
    # which reaches the zstd error paths the plain-text damage cannot.
    path = tmp_path_factory.mktemp("frame") / "c"
    write_corpus(path, corpus)
    raw = bytearray(path.read_bytes())
    at = data.draw(st.integers(0, len(raw) - 1))
    raw[at] = data.draw(st.integers(0, 255))
    path.write_bytes(bytes(raw))
    with contextlib.suppress(CorpusError):
        read_corpus(path)
