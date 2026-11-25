from pathlib import Path
from typing import Any, Self

import dedupe

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import Cluster
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.records import Record

# dedupe scores pairs in worker processes, one per core of the machine by
# default. this leaves cores to the rest of the machine, for a small cost:
# only the scoring is parallel.
NUM_CORES = 4


class DedupeMatcher:
    """Blocking, scoring and clustering by the `dedupe` library, as one unit."""

    def __init__(self, *, deduper: dedupe.StaticDedupe, threshold: float) -> None:
        self.deduper = deduper
        self.threshold = threshold

    def fit(self, *, records: dict[str, Record], labels: list[dict]) -> None:
        raise NotImplementedError

    def predict(self, *, records: dict[str, Record]) -> list[Cluster]:
        clusters = self.deduper.partition(data=records, threshold=self.threshold)
        return [
            Cluster(
                members=tuple(members),
                scores=tuple(float(score) for score in scores),
            )
            for members, scores in clusters
        ]

    def save(self, *, path: Path) -> None:
        raise NotImplementedError

    @classmethod
    def load(cls, *, path: Path, params: dict[str, Any]) -> Self:
        with path.open("rb") as file:
            deduper = dedupe.StaticDedupe(file, num_cores=NUM_CORES)
        return cls(deduper=deduper, threshold=params["threshold"])
