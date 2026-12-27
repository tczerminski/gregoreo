"""The two evidence examples the docs show, made from real stores.

- `resolved`: `hot` over `temp` at 0.9 fired at 0.95 and resolved at 0.5 two
  minutes of data time later, read with the definition of that very version recorded.
  Whole in tests/fixtures/evidence-example.json; an excerpt of it may stand
  in gregoreo/query/application/evidence.py's docstring.
- `version_changed`: the same, with a definition that moved the open alert to
  threshold 0.8 before 0.5 resolved it, with only the 0.8 definition in the
  log (two identities, the definition's row, `"definition": null` for the version
  that has none there). In docs/adr/0045's JSON block.

tests/test_evidence_examples.py holds the docs to what these give. After a
change to the evidence's shape, regenerate both with

    uv run python -m tests.evidence_examples

which rewrites the fixture and prints the ADR's block to paste.
"""

import json
import sys
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from gregoreo.query.application.evidence import EvidenceAnswer, evidence
from tests.announcing import open_announcing_store
from tests.explain_store import WALL, A, Receipts, hot, shard_config
from tests.readers import open_explorer
from tests.stores import open_disk_store

FIXTURE = Path(__file__).parent / "fixtures" / "evidence-example.json"


def example(data: Path, threshold: float, opened: Any = open_disk_store) -> EvidenceAnswer:
    """`hot` fired at 0.95; `ingest` restarted with `hot(threshold)` a minute of
    wall time later; 0.5 resolved it; the episode's evidence, with only the
    second definition recorded. `opened`: who writes it. An alert goes on under a second
    definition only as the releases before wrote it."""
    with opened(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, WALL, 0.95)
    with opened(data, [hot(threshold)], Receipts(), lambda: WALL + 60_000) as store:
        store.append(A, WALL + 120_000, 0.5)
    with open_explorer(data, shard_config(hot(threshold))) as explorer:
        explorer.refresh()
        [episode] = explorer.view.episodes("hot")
        found = evidence(
            explorer.view,
            episode.check,
            episode.group_key,
            episode.opening_lsn,
            explorer.definition,
        )
    assert found is not None
    return found


def resolved(data: Path) -> EvidenceAnswer:
    return example(data, 0.9)


def version_changed(data: Path) -> EvidenceAnswer:
    return example(data, 0.8, open_announcing_store)


def pretty(found: Mapping[str, Any]) -> str:
    """As the docs show JSON: 2-space indent, a key per line, no trailing newline."""
    return json.dumps(found, indent=2)


if __name__ == "__main__":  # the regeneration: see the module docstring
    with tempfile.TemporaryDirectory() as root:
        FIXTURE.write_text(pretty(resolved(Path(root) / "one" / "data")) + "\n")
        sys.stdout.write(pretty(version_changed(Path(root) / "two" / "data")) + "\n")
