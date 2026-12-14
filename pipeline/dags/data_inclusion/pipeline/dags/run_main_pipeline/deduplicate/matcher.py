"""Finding duplicates with a model fitted by the `dedupe` library."""

import os
import pickle
from dataclasses import dataclass
from itertools import combinations
from pathlib import Path
from typing import Any, BinaryIO, Self

import dedupe
import numpy as np
from dedupe.variables.string import crfEd

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.preprocessing import (
    Record,
)

ALGORITHM = "dedupe"

# dedupe scores pairs in worker processes, one per core of the machine by
# default. this leaves cores to the rest of the machine, for a small cost:
# only the scoring is parallel.
NUM_CORES = 4

# pairs scored under this are left out of the clustering, where they count
# about as much as pairs that were never compared. together they can link
# tens of thousands of structures in one group, which dedupe clusters in one
# piece, in a memory that grows with the square of its size
SCORE_FLOOR = 0.05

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


def describe_variables(*, deduper: dedupe.StaticDedupe | dedupe.Dedupe) -> list[dict]:
    """The variables a model compares structures on, read from the model."""
    data_model = deduper.data_model

    variables = []
    # the field behind each column of the comparison of two records
    column_fields = []
    for variable in data_model.field_variables:
        description = {
            "type": variable.type,
            "field": variable.field,
            "has_missing": variable.has_missing,
        }
        # the comparator dedupe uses for names when asked for `crf`
        if isinstance(getattr(variable, "comparator", None), type(crfEd)):
            description["crf"] = True
        variables.append(description)
        column_fields += [variable.field] * len(variable)

    for indices in data_model._interaction_indices:
        variables.append(
            {
                "type": "Interaction",
                "fields": list(dict.fromkeys(column_fields[i] for i in indices)),
            }
        )
    return variables


def write_settings(
    *,
    deduper: dedupe.StaticDedupe | dedupe.Dedupe,
    file: BinaryIO,
) -> None:
    """What `dedupe.StaticDedupe` reads a model from: its variables, its
    classifier and its blocking rules.

    Like `dedupe.Dedupe.write_settings`, which a loaded model does not have.
    """
    pickle.dump(deduper.data_model, file)
    pickle.dump(deduper.classifier, file)
    pickle.dump(deduper.predicates, file)


class DedupeMatcher:
    """A fitted model, that finds duplicates among structures.

    Blocking, scoring and clustering are done by the `dedupe` library.
    """

    def __init__(
        self,
        *,
        deduper: dedupe.StaticDedupe | dedupe.Dedupe,
        threshold: float | None,
    ) -> None:
        self.deduper = deduper
        self.threshold = threshold

    @property
    def params(self) -> dict[str, Any]:
        """What the model is made of and was fitted with.

        Kept next to its state, and given back to `load`.
        """
        return {
            "algorithm": ALGORITHM,
            "threshold": self.threshold,
            "variables": describe_variables(deduper=self.deduper),
            # the rules that say which structures are compared
            "predicates": [str(predicate) for predicate in self.deduper.predicates],
        }

    def score_pairs(self, *, records: dict[str, Record]) -> list[ScoredPair]:
        """Score the pairs worth comparing. Other pairs are not duplicates."""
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
        """Group scored pairs into clusters, at the matcher's threshold by default.

        Structures without duplicates are left out.
        """
        threshold = self.threshold if threshold is None else threshold
        if threshold is None:
            raise MissingThresholdError(
                "no threshold to cluster at: the matcher has none, and none was given"
            )
        pairs = [pair for pair in pairs if pair.score >= SCORE_FLOOR]
        if len(pairs) == 0:
            return []
        # the type dedupe gives to scored pairs, wide enough for the longest
        # id: a narrower one would cut ids without a word
        width = max(len(id_) for pair in pairs for id_ in (pair.left, pair.right))
        scores = np.array(
            [((pair.left, pair.right), pair.score) for pair in pairs],
            dtype=np.dtype([("pairs", f"U{width}", 2), ("score", "f4")]),
        )
        clusters = self.deduper.cluster(scores, threshold=threshold)
        return [
            Cluster(
                members=tuple(str(member) for member in members),
                scores=tuple(float(confidence) for confidence in confidences),
            )
            for members, confidences in clusters
        ]

    def predict(self, *, records: dict[str, Record]) -> list[Cluster]:
        """Score, then cluster."""
        return self.cluster_pairs(pairs=self.score_pairs(records=records))

    def save(self, *, path: Path) -> None:
        with path.open("wb") as file:
            write_settings(deduper=self.deduper, file=file)

    @classmethod
    def load(cls, *, path: Path, params: dict[str, Any]) -> Self:
        # the variables and what was learnt are in the file: of the params,
        # only those that the file does not hold are used
        with path.open("rb") as file:
            deduper = dedupe.StaticDedupe(file, num_cores=NUM_CORES)
        return cls(deduper=deduper, threshold=params["threshold"])
