"""What the package needs from a deduplication algorithm.

An algorithm provides two things: a function that fits a matcher on labels,
and the matcher it returns, which finds duplicates. Only the matcher is needed
in the pipeline.
"""

from dataclasses import dataclass
from itertools import combinations
from pathlib import Path
from typing import Any, Protocol, Self

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.records import Record

Pair = tuple[str, str]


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


def to_pairs(*, clusters: list[Cluster]) -> set[Pair]:
    """The pairs of structures that share a cluster, the smallest id first."""
    return {
        pair
        for cluster in clusters
        for pair in combinations(sorted(cluster.members), 2)
    }


class MissingThresholdError(Exception):
    """A matcher cannot cluster, or be saved, without a threshold."""


class Matcher(Protocol):
    """A fitted model, that finds duplicates among structures."""

    @property
    def params(self) -> dict[str, Any]:
        """What the model is made of and was fitted with.

        Kept next to its state, and given back to `load`.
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


class Fit(Protocol):
    """Learn from pairs labelled `match` or `distinct`.

    Labels must refer to structures that are in the records. `threshold` is
    the parameter a human or a search chooses: the score above which the
    matcher merges.
    """

    def __call__(
        self,
        *,
        records: dict[str, Record],
        labels: list[dict],
        threshold: float | None = None,
    ) -> Matcher: ...
