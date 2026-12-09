from collections.abc import Mapping
from dataclasses import dataclass
from typing import Self


@dataclass(frozen=True, slots=True)
class Labels:
    """Identity of a series: label pairs sorted by name, names unique."""

    pairs: tuple[tuple[str, str], ...]

    def __post_init__(self) -> None:
        if list(self.pairs) != sorted(dict(self.pairs).items()):
            raise ValueError("labels must be sorted by name with unique names")

    @classmethod
    def of(cls, labels: Mapping[str, str]) -> Self:
        return cls(tuple(sorted(labels.items())))
