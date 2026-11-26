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


@dataclass(frozen=True)
class ScoredPair:
    """Two structures compared by a matcher, the smallest id first.

    `score` is the probability, between 0 and 1, that they are the same one.
    """

    left: str
    right: str
    score: float


class Matcher(Protocol):
    """What the rest of the package needs from a deduplication algorithm."""

    @property
    def params(self) -> dict[str, Any]:
        """What is stored next to the matcher's state, and given back to `load`."""
        ...

    @classmethod
    def new(cls, *, params: dict[str, Any]) -> Self:
        """A matcher with these parameters, to fit."""
        ...

    def fit(self, *, records: dict[str, Record], labels: list[dict]) -> None:
        """Learn from pairs labelled `match` or `distinct`.

        Labels must refer to structures that are in the records.
        """
        ...

    def score_pairs(self, *, records: dict[str, Record]) -> list[ScoredPair]:
        """Score the pairs worth comparing. Other pairs are not duplicates."""
        ...

    def cluster_pairs(
        self,
        *,
        pairs: list[ScoredPair],
        threshold: float | None = None,
    ) -> list[Cluster]:
        """Group scored pairs into clusters, at the matcher's threshold by default.

        Structures without duplicates are left out.
        """
        ...

    def predict(self, *, records: dict[str, Record]) -> list[Cluster]:
        """Score, then cluster."""
        ...

    def save(self, *, path: Path) -> None: ...

    @classmethod
    def load(cls, *, path: Path, params: dict[str, Any]) -> Self: ...
