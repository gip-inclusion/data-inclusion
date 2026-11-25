from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, Self

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.records import Record


@dataclass(frozen=True)
class Cluster:
    """Structures considered to be the same one.

    `scores` are aligned with `members`: the confidence, between 0 and 1,
    that each member belongs to the cluster.
    """

    members: tuple[str, ...]
    scores: tuple[float, ...]


class Matcher(Protocol):
    """What the rest of the package needs from a deduplication algorithm."""

    def fit(self, *, records: dict[str, Record], labels: list[dict]) -> None: ...

    def predict(self, *, records: dict[str, Record]) -> list[Cluster]: ...

    def save(self, *, path: Path) -> None: ...

    @classmethod
    def load(cls, *, path: Path, params: dict[str, Any]) -> Self: ...
