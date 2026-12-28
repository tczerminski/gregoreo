"""Checks for the tests of real processes, which take none from a config: `give` puts them in the
log while no `ingest` runs, `report` (tests/bundling.py) sends them to the port of one that does.

A test writes a check as a `File`, the few keys it needs; `check_from` makes the check.
"""

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.application.config import load_config
from tests.marble import debounce_of
from tests.stores import leave_in_force

type File = Mapping[str, Any]


def check_from(file: File) -> Check:
    """`type` is `threshold`, the only one; a `debounce` is a count or a time ("10s")."""
    its = dict(file)
    assert its.pop("type") == "threshold"
    if "debounce" in its:
        its["debounce"] = debounce_of(its["debounce"])
    return Check(**its)


def definitions_of(files: Sequence[File]) -> dict[str, bytes]:
    checks = [check_from(file) for file in files]
    return {check.name: canonical(check) for check in checks}


def give(config: Path, data: Path, *files: File) -> None:
    """These checks in force, and no others, in the log of `data`, a directory that is there.
    No `ingest` runs: a store of the test's own takes their bundle, under the settings of
    `config`."""
    with (
        DiskMedium(data, base_of) as medium,
        open_store(medium, load_config(config)) as store,
    ):
        leave_in_force(store, definitions_of(files))
