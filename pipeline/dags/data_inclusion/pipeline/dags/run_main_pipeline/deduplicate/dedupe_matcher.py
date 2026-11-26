import hashlib
import os
import random
from pathlib import Path
from typing import Any, Self

import datetimetype
import dedupe
import dedupe.variables
import numpy as np

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import labels as lbl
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

VARIABLES = {
    "String": dedupe.variables.String,
    "ShortString": dedupe.variables.ShortString,
    "LatLong": dedupe.variables.LatLong,
    "DateTime": datetimetype.DateTime,
}

# dedupe learns how to find candidate pairs on a sample of the structures.
# the memory it needs grows with the square of this size: 5000 structures
# take more than 13 GB
SAMPLE_SIZE = 2000

SEED = 0


class NotFittedError(Exception):
    pass


def _variable(field: dict[str, Any]) -> Any:
    options = {key: value for key, value in field.items() if key != "type"}
    return VARIABLES[field["type"]](**options)


def _sample(*, records: dict[str, Record]) -> dict[str, Record]:
    """About `SAMPLE_SIZE` records, the same ones from one run to the next."""
    rate = max(1, len(records) // SAMPLE_SIZE)
    return {
        id_: record
        for id_, record in records.items()
        # not `hash`, which changes from one process to the next
        if int(hashlib.md5(id_.encode()).hexdigest(), 16) % rate == 0
    }


class DedupeMatcher:
    """Blocking, scoring and clustering by the `dedupe` library."""

    def __init__(
        self,
        *,
        deduper: dedupe.StaticDedupe | dedupe.Dedupe | None,
        fields: list[dict[str, Any]],
        threshold: float | None,
        recall: float | None,
    ) -> None:
        self._deduper = deduper
        self.fields = fields
        self.threshold = threshold
        self.recall = recall

    @property
    def deduper(self) -> dedupe.StaticDedupe | dedupe.Dedupe:
        if self._deduper is None:
            raise NotFittedError
        return self._deduper

    @property
    def params(self) -> dict[str, Any]:
        return {
            "algorithm": "dedupe",
            "threshold": self.threshold,
            "recall": self.recall,
            "fields": self.fields,
            # what dedupe learnt to find candidate pairs. for information
            "predicates": [str(predicate) for predicate in self.deduper.predicates],
        }

    @classmethod
    def new(cls, *, params: dict[str, Any]) -> Self:
        return cls(
            deduper=None,
            fields=params["fields"],
            threshold=params["threshold"],
            recall=params["recall"],
        )

    def fit(self, *, records: dict[str, Record], labels: list[dict]) -> None:
        # dedupe draws the pairs it learns the blocking from. this does not
        # make a fit reproducible: dedupe also uses generators it seeds itself
        random.seed(SEED)
        np.random.seed(SEED)

        deduper = dedupe.Dedupe(
            [_variable(field) for field in self.fields],
            num_cores=NUM_CORES,
        )
        # the labels first: dedupe then takes their structures into account
        # without them being part of the sample
        deduper.mark_pairs(
            {
                value: [
                    (records[label["left"]], records[label["right"]])
                    for label in labels
                    if label["label"] == value
                ]
                # pairs labelled otherwise teach nothing to dedupe
                for value in (lbl.MATCH, lbl.DISTINCT)
            }
        )
        deduper.prepare_training(_sample(records=records))
        deduper.train(recall=self.recall)
        # frees the sample and the pairs
        deduper.cleanup_training()
        self._deduper = deduper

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
        with path.open("wb") as file:
            self.deduper.write_settings(file)

    @classmethod
    def load(cls, *, path: Path, params: dict[str, Any]) -> Self:
        with path.open("rb") as file:
            deduper = dedupe.StaticDedupe(file, num_cores=NUM_CORES)
        return cls(
            deduper=deduper,
            fields=params["fields"],
            threshold=params["threshold"],
            recall=params["recall"],
        )
