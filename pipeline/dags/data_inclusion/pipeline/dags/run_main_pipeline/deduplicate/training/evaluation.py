"""Measuring how well a matcher finds duplicates, against the labels.

A matcher is judged on pairs it did not learn from: the labels are split in
folds, and each fold is judged by a matcher fitted on the others. As in
production, the matcher works on the whole dataset; the labelled pairs are
then read off its clusters.
"""

import random
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from itertools import combinations

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import (
    Cluster,
    DedupeMatcher,
    Pair,
    ScoredPair,
    to_pairs,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.preprocessing import (
    Record,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import (
    labels as lbl,
)

DEFAULT_THRESHOLDS = (0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9)
DEFAULT_FOLDS = 5

# 95% confidence
Z = 1.959964


def wilson(*, successes: int, total: int) -> tuple[float, float]:
    """The Wilson interval of a proportion. Without observations, anything goes."""
    if total == 0:
        return (0.0, 1.0)
    proportion = successes / total
    denominator = 1 + Z**2 / total
    centre = (proportion + Z**2 / (2 * total)) / denominator
    half = (
        Z
        * (proportion * (1 - proportion) / total + Z**2 / (4 * total**2)) ** 0.5
        / denominator
    )
    return (max(0.0, centre - half), min(1.0, centre + half))


@dataclass(frozen=True)
class Counts:
    """Labelled pairs, by what they are and what the matcher says.

    `tp`: duplicates that are merged. `fp`: distinct structures that are merged.
    `fn`: duplicates that are not merged. `tn`: distinct structures, not merged.
    """

    tp: int = 0
    fp: int = 0
    fn: int = 0
    tn: int = 0

    def __add__(self, other: Counts) -> Counts:
        return Counts(
            tp=self.tp + other.tp,
            fp=self.fp + other.fp,
            fn=self.fn + other.fn,
            tn=self.tn + other.tn,
        )

    @property
    def precision(self) -> float | None:
        merged = self.tp + self.fp
        return None if merged == 0 else self.tp / merged

    @property
    def precision_interval(self) -> tuple[float, float]:
        return wilson(successes=self.tp, total=self.tp + self.fp)

    @property
    def recall(self) -> float | None:
        duplicates = self.tp + self.fn
        return None if duplicates == 0 else self.tp / duplicates

    @property
    def recall_interval(self) -> tuple[float, float]:
        return wilson(successes=self.tp, total=self.tp + self.fn)

    @property
    def f_half(self) -> float | None:
        """Like F1, with precision counting twice as much as recall."""
        denominator = 1.25 * self.tp + 0.25 * self.fn + self.fp
        return None if denominator == 0 else 1.25 * self.tp / denominator


@dataclass(frozen=True)
class Result:
    """How a matcher did on labelled pairs."""

    counts: Counts = Counts()
    # the same, for each pair of sources, in alphabetical order
    by_sources: dict[tuple[str, str], Counts] = field(default_factory=dict)
    unsure_merged: int = 0
    # the labelled pairs the matcher merges, whatever their label
    merged: frozenset[Pair] = frozenset()
    # for each clustering of the dataset behind this result, the number of
    # clusters of each size
    sizes: tuple[Counter, ...] = ()

    def clusters_above(self, size: int) -> int:
        """The number of clusters above a size, in the worst clustering."""
        return max(
            (
                sum(
                    count
                    for cluster_size, count in sizes.items()
                    if cluster_size > size
                )
                for sizes in self.sizes
            ),
            default=0,
        )

    @property
    def largest_cluster(self) -> int:
        return max((max(sizes, default=0) for sizes in self.sizes), default=0)


def pool(*, results: list[Result]) -> Result:
    by_sources: dict[tuple[str, str], Counts] = {}
    for result in results:
        for sources, counts in result.by_sources.items():
            by_sources[sources] = by_sources.get(sources, Counts()) + counts
    return Result(
        counts=sum((result.counts for result in results), start=Counts()),
        by_sources=by_sources,
        unsure_merged=sum(result.unsure_merged for result in results),
        merged=frozenset().union(*(result.merged for result in results)),
        sizes=sum((result.sizes for result in results), start=()),
    )


def same_siret_pairs(*, records: dict[str, Record]) -> set[Pair]:
    """What the simplest rule merges: structures that share a SIRET."""
    ids_by_siret: dict[str, list[str]] = {}
    for id_, record in records.items():
        if record["siret"] is not None:
            ids_by_siret.setdefault(record["siret"], []).append(id_)
    return {
        pair for ids in ids_by_siret.values() for pair in combinations(sorted(ids), 2)
    }


def measure(
    *,
    labels: list[dict],
    records: dict[str, Record],
    merged_pairs: set[Pair],
    clusters: list[Cluster] | None = None,
) -> Result:
    """Compare labels with the pairs a matcher merges.

    `unsure` pairs do not count as right or wrong: they are only counted when
    merged.
    """
    by_sources: dict[tuple[str, str], Counts] = {}
    unsure_merged = 0
    merged = set()
    for label in labels:
        pair = lbl.key(label)
        is_merged = pair in merged_pairs
        if is_merged:
            merged.add(pair)
        if label["label"] == lbl.UNSURE:
            unsure_merged += is_merged
            continue
        is_match = label["label"] == lbl.MATCH
        counts = Counts(
            tp=int(is_match and is_merged),
            fp=int(not is_match and is_merged),
            fn=int(is_match and not is_merged),
            tn=int(not is_match and not is_merged),
        )
        sources = tuple(sorted(records[id_]["source"] for id_ in pair))
        by_sources[sources] = by_sources.get(sources, Counts()) + counts
    return Result(
        counts=sum(by_sources.values(), start=Counts()),
        by_sources=by_sources,
        unsure_merged=unsure_merged,
        merged=frozenset(merged),
        sizes=()
        if clusters is None
        else (Counter(len(cluster.members) for cluster in clusters),),
    )


def split(*, labels: list[dict], n_folds: int, seed: int = 0) -> list[list[dict]]:
    """Split labels in folds, so that no structure is in two folds.

    Labels that share a structure, directly or through other labels, stay
    together. Each fold gets about as many pairs of each label.
    """
    parents: dict[str, str] = {}

    def find(id_: str) -> str:
        parents.setdefault(id_, id_)
        while parents[id_] != id_:
            parents[id_] = parents[parents[id_]]
            id_ = parents[id_]
        return id_

    for label in labels:
        parents[find(label["left"])] = find(label["right"])

    groups: dict[str, list[dict]] = {}
    for label in sorted(labels, key=lbl.key):
        groups.setdefault(find(label["left"]), []).append(label)

    # the largest groups first, the others at random
    ordered = sorted(groups.values(), key=lambda group: lbl.key(group[0]))
    random.Random(seed).shuffle(ordered)
    ordered.sort(key=len, reverse=True)

    folds: list[list[dict]] = [[] for _ in range(n_folds)]
    for group in ordered:
        value = Counter(label["label"] for label in group).most_common(1)[0][0]
        fold = min(
            folds,
            key=lambda fold: (
                sum(label["label"] == value for label in fold),
                len(fold),
            ),
        )
        fold.extend(group)
    return folds


@dataclass(frozen=True)
class Blocking:
    """What a matcher compares. A pair it does not compare is never merged."""

    # the number of pairs compared in the dataset
    pairs: int = 0
    # the labelled pairs among them, whatever their label
    compared: frozenset[Pair] = frozenset()


def blocking(*, labels: list[dict], scored_pairs: list[ScoredPair]) -> Blocking:
    labelled = {lbl.key(label) for label in labels}
    return Blocking(
        pairs=len(scored_pairs),
        compared=frozenset(
            (pair.left, pair.right)
            for pair in scored_pairs
            if (pair.left, pair.right) in labelled
        ),
    )


@dataclass(frozen=True)
class Evaluation:
    # the number of labels of each value that were used
    labels: Counter
    # labels left out, because one of their structures is not in the dataset
    missing: int
    # the labelled pairs that were used, whatever their label
    pairs: frozenset[Pair]
    n_folds: int
    # by threshold: matchers fitted on the other folds
    candidates: dict[float, Result]
    # the same before the folds are added up: by threshold, one result per fold
    folds: dict[float, tuple[Result, ...]]
    # what the candidates compare. the most pairs of any fold, and the
    # labelled pairs every fold compares
    candidates_blocking: Blocking
    # the model in production, and all the pairs it merges in the dataset
    committed: Result
    committed_pairs: frozenset[Pair]
    committed_blocking: Blocking
    baseline: Result


def run(
    *,
    records: dict[str, Record],
    labels: list[dict],
    fit: Callable[..., DedupeMatcher],
    committed: DedupeMatcher,
    thresholds: tuple[float, ...] = DEFAULT_THRESHOLDS,
    n_folds: int = DEFAULT_FOLDS,
    seed: int = 0,
    log: Callable[[str], None] = lambda message: None,
) -> Evaluation:
    """Judge every threshold on held-out labels.

    There is one fit per fold: thresholds are tried on the scores of that fit.
    """
    usable = [
        label
        for label in labels
        if label["left"] in records and label["right"] in records
    ]

    log("committed model")
    committed_scored_pairs = committed.score_pairs(records=records)
    committed_clusters = committed.cluster_pairs(pairs=committed_scored_pairs)
    committed_pairs = to_pairs(clusters=committed_clusters)

    folds = split(labels=usable, n_folds=n_folds, seed=seed)
    results: dict[float, list[Result]] = {}
    blockings = []
    for index, held_out in enumerate(folds):
        training = [
            label
            for other in folds
            if other is not held_out
            for label in other
            if label["label"] != lbl.UNSURE
        ]
        log(f"fold {index + 1}/{n_folds}")
        matcher = fit(records=records, labels=training)
        scored_pairs = matcher.score_pairs(records=records)
        log(f"{len(scored_pairs)} pairs scored")
        blockings.append(blocking(labels=usable, scored_pairs=scored_pairs))
        for threshold in thresholds:
            clusters = matcher.cluster_pairs(pairs=scored_pairs, threshold=threshold)
            results.setdefault(threshold, []).append(
                measure(
                    labels=held_out,
                    records=records,
                    merged_pairs=to_pairs(clusters=clusters),
                    clusters=clusters,
                )
            )

    return Evaluation(
        labels=Counter(label["label"] for label in usable),
        missing=len(labels) - len(usable),
        pairs=frozenset(lbl.key(label) for label in usable),
        n_folds=n_folds,
        candidates={
            key: pool(results=fold_results) for key, fold_results in results.items()
        },
        folds={key: tuple(fold_results) for key, fold_results in results.items()},
        candidates_blocking=Blocking(
            pairs=max((fold.pairs for fold in blockings), default=0),
            compared=frozenset.intersection(*(fold.compared for fold in blockings))
            if blockings
            else frozenset(),
        ),
        committed=measure(
            labels=usable,
            records=records,
            merged_pairs=committed_pairs,
            clusters=committed_clusters,
        ),
        committed_pairs=frozenset(committed_pairs),
        committed_blocking=blocking(
            labels=usable,
            scored_pairs=committed_scored_pairs,
        ),
        baseline=measure(
            labels=usable,
            records=records,
            merged_pairs=same_siret_pairs(records=records),
        ),
    )
