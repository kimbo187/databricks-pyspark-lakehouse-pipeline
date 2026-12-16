"""Paths used by the pipeline."""

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class LakehousePaths:
    """Locations of the raw files and each lakehouse layer.

    Plain strings are used so that cloud paths such as ``/Volumes/...`` work too.
    """

    raw: str
    lakehouse: str

    @property
    def bronze(self) -> str:
        return f"{self.lakehouse}/bronze"

    @property
    def silver(self) -> str:
        return f"{self.lakehouse}/silver"

    @property
    def quarantine(self) -> str:
        return f"{self.lakehouse}/quarantine"

    @property
    def gold(self) -> str:
        return f"{self.lakehouse}/gold"


def default_paths() -> LakehousePaths:
    """Use ``data/`` in the current working directory."""
    root = Path.cwd() / "data"
    return LakehousePaths(raw=str(root / "raw"), lakehouse=str(root / "lakehouse"))
