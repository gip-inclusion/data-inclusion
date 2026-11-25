import os
from pathlib import Path
from typing import Any, Self

import dedupe
import numpy as np

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import (
    Cluster,
    ScoredPair,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.records import Record

# dedupe scores pairs in worker processes, one per core of the machine by
# default. this leaves cores to the rest of the machine, for a small cost:
# only the scoring is parallel.
NUM_CORES = 4

# the type dedupe gives to scored pairs, for string ids
SCORES_DTYPE = np.dtype([("pairs", "U256", 2), ("score", "f4")])


class DedupeMatcher:
    """Blocking, scoring and clustering by the `dedupe` library."""

    def __init__(self, *, deduper: dedupe.StaticDedupe, threshold: float) -> None:
        self.deduper = deduper
        self.threshold = threshold

    def fit(self, *, records: dict[str, Record], labels: list[dict]) -> None:
        raise NotImplementedError

    def score_pairs(self, *, records: dict[str, Record]) -> list[ScoredPair]:
        scores = self.deduper.score(self.deduper.pairs(records))
        pairs = [
            ScoredPair(left=str(left), right=str(right), score=float(score))
            for (left, right), score in zip(
                scores["pairs"], scores["score"], strict=True
            )
        ]
        # dedupe keeps the scores in a temporary file
        filename = getattr(scores, "filename", None)
        del scores
        if filename is not None:
            os.remove(filename)
        return pairs

    def cluster_pairs(
        self,
        *,
        pairs: list[ScoredPair],
        threshold: float | None = None,
    ) -> list[Cluster]:
        if len(pairs) == 0:
            return []
        scores = np.array(
            [((pair.left, pair.right), pair.score) for pair in pairs],
            dtype=SCORES_DTYPE,
        )
        clusters = self.deduper.cluster(
            scores,
            threshold=self.threshold if threshold is None else threshold,
        )
        return [
            Cluster(
                members=tuple(str(member) for member in members),
                scores=tuple(float(confidence) for confidence in confidences),
            )
            for members, confidences in clusters
        ]

    def predict(self, *, records: dict[str, Record]) -> list[Cluster]:
        return self.cluster_pairs(pairs=self.score_pairs(records=records))

    def save(self, *, path: Path) -> None:
        raise NotImplementedError

    @classmethod
    def load(cls, *, path: Path, params: dict[str, Any]) -> Self:
        with path.open("rb") as file:
            deduper = dedupe.StaticDedupe(file, num_cores=NUM_CORES)
        return cls(deduper=deduper, threshold=params["threshold"])
