"""The corpus format (bench/corpus.py): bit-exact round trips and refusals.

The reader is the one door into a codec comparison, so it either returns
exactly what was written or refuses with CorpusError; the fuzz test holds
it to "no other exception", as for the WAL decoders (docs/adr/0024).
"""

import contextlib
import json
from compression import zstd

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


def test_a_corpus_round_trips_bit_for_bit(tmp_path):
    corpus = _sample_corpus()
    write_corpus(tmp_path / "c.jsonl.zst", corpus)
    back = read_corpus(tmp_path / "c.jsonl.zst")
    assert back == corpus
    assert back.series[0].bits[1] == STALE  # not quieted into a plain NaN
    assert corpus.samples() == 4


def test_the_file_is_one_zstd_frame_of_the_documented_lines(tmp_path):
    write_corpus(tmp_path / "c", _sample_corpus())
    lines = zstd.decompress((tmp_path / "c").read_bytes()).decode().split("\n")
    assert json.loads(lines[0]) == {"corpus": CORPUS_VERSION, "meta": {"interval_s": 15}}
    assert json.loads(lines[1]) == {
        "labels": {"__name__": "up", "job": "n"},
        "t": [1000, 16000, 31000],
        "v": ["3ff0000000000000", "7ff0000000000002", "8000000000000000"],
    }
    assert lines[-1] == ""  # every line, the last too, ends with a newline


def test_value_and_bits_are_inverse_where_python_keeps_the_bits():
    assert value_of(bits_of(1.5)) == 1.5
    assert bits_of(-0.0) == 0x8000000000000000
    assert value_of(STALE) != value_of(STALE)  # a NaN


def test_the_digest_is_pinned_to_a_hand_computed_value():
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
    import hashlib

    corpus = Corpus(
        {"ignored": "meta"}, (CorpusSeries((("a", "b"),), (1, 5), (bits_of(1.0), STALE)),)
    )
    assert corpus_digest(corpus) == hashlib.sha256(layout).hexdigest()
    # And the literal, computed independently of this module.
    assert (
        corpus_digest(corpus) == "456452425dd32ea89152512cb0725cbbf308b82f324e0e713a5855b0c261666d"
    )


def test_the_digest_ignores_meta_and_sees_everything_else():
    base = _sample_corpus()
    other_meta = Corpus({"x": 1}, base.series)
    assert corpus_digest(other_meta) == corpus_digest(base)
    changed = Corpus(
        base.meta,
        (base.series[0], CorpusSeries(base.series[1].labels, (1001,), base.series[1].bits)),
    )
    assert corpus_digest(changed) != corpus_digest(base)
    assert corpus_digest(Corpus({}, ())) == corpus_digest(Corpus({}, ()))


# --- refusals -------------------------------------------------------------

_HEADER = {"corpus": 1, "meta": {}}
_UP = {"labels": {"__name__": "up"}, "t": [1, 2], "v": ["3ff0000000000000"] * 2}


def _frame(*lines, newline=True) -> bytes:
    text = "\n".join(line if isinstance(line, str) else json.dumps(line) for line in lines)
    return zstd.compress((text + ("\n" if newline else "")).encode())


def _series(**changes):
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
    "header is a list": (_frame([1]), "header"),
    "header has extra key": (_frame({**_HEADER, "x": 1}), "header"),
    "meta is a list": (_frame({"corpus": 1, "meta": []}), "meta"),
    "series is a list": (_frame(_HEADER, [1]), "exactly"),
    "series lacks a key": (_frame(_HEADER, {"labels": {}, "t": []}), "exactly"),
    "labels is a list": (_frame(_HEADER, _series(labels=[])), "labels"),
    "t is not an array": (_frame(_HEADER, _series(t=1)), "arrays"),
    "label value is a number": (_frame(_HEADER, _series(labels={"a": 1})), "labels"),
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
def test_a_damaged_corpus_is_refused(tmp_path, damage):
    data, message = _DAMAGED[damage]
    (tmp_path / "c").write_bytes(data)
    with pytest.raises(CorpusError, match=message):
        read_corpus(tmp_path / "c")


def test_a_corpus_without_series_is_valid(tmp_path):
    (tmp_path / "c").write_bytes(_frame(_HEADER))
    assert read_corpus(tmp_path / "c") == Corpus({}, ())


def test_the_writer_refuses_what_the_reader_refuses(tmp_path):
    ok = CorpusSeries((("a", "b"),), (1, 2), (0, 1))
    bad_series = [
        CorpusSeries((("b", "1"), ("a", "1")), (1,), (0,)),  # unsorted labels
        CorpusSeries((("a", "1"), ("a", "2")), (1,), (0,)),  # repeated name
        CorpusSeries((("a", 1),), (1,), (0,)),  # not a string
        CorpusSeries((("a", "\ud800"),), (1,), (0,)),  # lone surrogate
        CorpusSeries((("a", "b"),), (1, 2), (0,)),  # lengths
        CorpusSeries((("a", "b"),), (), ()),  # empty
        CorpusSeries((("a", "b"),), (2, 1), (0, 0)),  # order of time
        CorpusSeries((("a", "b"),), (1 << 63,), (0,)),  # int64
        CorpusSeries((("a", "b"),), (1,), (1 << 64,)),  # u64
        CorpusSeries((("a", "b"),), (1,), (-1,)),
        CorpusSeries((("a", "b"),), (1,), (1.0,)),  # a float is not bits
    ]
    for bad in bad_series:
        with pytest.raises(CorpusError):
            write_corpus(tmp_path / "c", Corpus({}, (bad,)))
    with pytest.raises(CorpusError, match="order"):  # two series, wrong order
        write_corpus(tmp_path / "c", Corpus({}, (ok, CorpusSeries((("a", "a"),), (1,), (0,)))))
    for meta in ({"x": float("nan")}, {"x": object()}):
        with pytest.raises(CorpusError, match="meta"):
            write_corpus(tmp_path / "c", Corpus(meta, ()))
    assert not (tmp_path / "c").exists()  # a refused corpus leaves no file


# --- generated -------------------------------------------------------------

_json = st.recursive(
    st.none() | st.booleans() | st.integers(-(1 << 70), 1 << 70) | st.text(),
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(st.text(), inner, max_size=3),
    max_leaves=8,
)
_labels = st.dictionaries(st.text(max_size=8), st.text(max_size=8), max_size=4)


@st.composite
def _corpora(draw):
    label_maps = draw(st.lists(_labels, max_size=4, unique_by=lambda m: tuple(sorted(m.items()))))
    series = []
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
def test_any_corpus_round_trips(tmp_path_factory, corpus):
    path = tmp_path_factory.mktemp("corpus") / "c"
    write_corpus(path, corpus)
    back = read_corpus(path)
    assert back == corpus
    assert corpus_digest(back) == corpus_digest(corpus)


@given(st.binary(max_size=4096), st.booleans())
def test_the_reader_refuses_garbage_with_corpus_error_only(tmp_path_factory, data, as_zstd):
    path = tmp_path_factory.mktemp("garbage") / "c"
    path.write_bytes(zstd.compress(data) if as_zstd else data)
    with contextlib.suppress(CorpusError):
        read_corpus(path)


@given(_corpora(), st.data())
def test_a_damaged_valid_corpus_is_a_corpus_or_corpus_error(tmp_path_factory, corpus, data):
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
