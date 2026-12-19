"""The readout label's wrapping, `wrapped()` in static/chart.js, fuzzed under
node (tests/js/wrapped_runner.js) with a monospace measure.

It is the hardest part of the script to read, and the label on a phone
rests on it. For texts and rooms drawn with a bias towards what breaks a
wrap (` · ` runs, a 200-character word, empty texts, a room of 0, a
negative or NaN room, a measure of 0):

- it ends, every time (an empty word in a room under 0 measured more than
  the room and was cut into empty pieces forever);
- no line is wider than the room unless it is one character, and a cut
  never splits a character (an emoji is two UTF-16 units: cut between
  them, each half draws as a replacement glyph);
- the lines read together give back the texts, but for the separators
  (spaces, ` · `) at the breaks;
- a part between ` · ` that fits the room is never split.

Opt-in with the other node tests (`-m js`).
"""

import json
import math
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from tests.hypothesis_profiles import examples

pytestmark = [
    pytest.mark.js,
    pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed"),
]

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "gregoreo" / "query" / "adapters" / "http" / "static" / "chart.js"
RUNNER = ROOT / "tests" / "js" / "wrapped_runner.js"


def run(cases: list[dict[str, Any]]) -> list[dict[str, Any]]:
    done = subprocess.run(
        ["node", str(RUNNER)],
        input=json.dumps({"script": str(SCRIPT), "cases": cases}),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    ran: list[dict[str, Any]] = json.loads(done.stdout)
    return ran


PARTS = [
    " · ",
    " · · ",
    "x" * 200,
    "",
    " ",
    "LSN 485",
    "2026-01-16 11:52:45 UTC+01:00 data",
    "0.30000000000000004",
    'temp{host="e"}',
    "OK → FIRING (sample)",
]
words = st.one_of(st.sampled_from(PARTS), st.text(st.characters(codec="utf-8"), max_size=12))
texts = st.lists(st.lists(words, max_size=6).map("".join), min_size=1, max_size=3)
rooms = st.one_of(
    st.sampled_from([0.0, -5.0, math.nan, 238.0, 6.62, 1.0]),
    st.floats(-50, 2000, allow_nan=False),
)
advances = st.one_of(st.sampled_from([0.0, 6.62, 5.5]), st.floats(0.1, 20))
cases = st.fixed_dictionaries({"texts": texts, "room": rooms, "advance": advances})

GAPS = re.compile(r"[\s·]+")


def units(text: str) -> int:
    """The text's length as JavaScript counts it: UTF-16 code units."""
    return len(text.encode("utf-16-le", "surrogatepass")) // 2


def bare(text: str) -> str:
    return GAPS.sub("", text)


@settings(max_examples=examples(15), deadline=None)
@given(st.lists(cases, min_size=1, max_size=40))
@example(
    [
        {
            "texts": ["0.30000000000000004 · 2026-01-16 11:52:45 UTC+01:00 data"],
            "room": 238.0,
            "advance": 6.62,
        }
    ]
)
@example([{"texts": [""], "room": -1.0, "advance": 6.62}])  # an empty word, a room under 0
@example([{"texts": ["x" * 200], "room": 0.0, "advance": 6.62}])
@example([{"texts": ["\U00010000" * 3], "room": 0.0, "advance": 6.62}])  # never half a character
@example([{"texts": ["a · b"], "room": math.nan, "advance": 6.62}])
@example([{"texts": ["a b c"], "room": 10.0, "advance": 0.0}])
def test_wrapping_ends_fits_its_room_keeps_its_text_and_its_parts(
    batch: list[dict[str, Any]],
) -> None:
    answers = run([{**c, "room": None if math.isnan(c["room"]) else c["room"]} for c in batch])
    for case, answer in zip(batch, answers, strict=True):
        assert "timeout" not in answer, ("never ends", case)
        assert "error" not in answer, (answer["error"], case)
        lines = answer["lines"]
        room, advance = case["room"], case["advance"]
        assert bare("".join(lines)) == bare("".join(case["texts"])), (case, lines)
        if math.isnan(room):
            continue
        for line in lines:
            assert units(line) * advance <= room + 1e-6 or len(line) == 1, (case, line)
        for text in case["texts"]:
            for part in text.split(" · "):
                if part.strip() and units(part) * advance <= room:
                    said = " ".join(part.split())
                    assert any(said in " ".join(line.split()) for line in lines), (
                        case,
                        part,
                        lines,
                    )
