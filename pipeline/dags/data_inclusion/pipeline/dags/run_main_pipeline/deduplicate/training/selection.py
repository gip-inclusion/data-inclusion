"""Choosing the parameters of a model, and comparing it with the previous one."""

import random
from dataclasses import dataclass

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import Pair
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import (
    labels as lbl,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training.evaluation import (  # noqa: E501
    Result,
    pool,
)

# a false duplicate hides a structure, a missed one only shows it twice
PRECISION_TARGET = 0.98

GAINED = "gained"
LOST = "lost"
# beyond this many pairs gained or lost, a human only checks some of them
DEFAULT_DIFF_SIZE = 200


class NoQualifyingParametersError(Exception):
    pass


def select(
    *,
    candidates: dict[float, Result],
    target: float = PRECISION_TARGET,
) -> float:
    """The threshold that finds the most duplicates, among those that are
    precise enough.

    Precise enough: the lower bound of the precision interval reaches the
    target. Between equals, the most precise, then the lowest threshold.
    """
    qualifying = {
        key: result
        for key, result in candidates.items()
        if result.counts.precision is not None
        # without a known duplicate there is no recall to rank on
        and result.counts.recall is not None
        and result.counts.precision_interval[0] >= target
    }
    if len(qualifying) == 0:
        best = max(
            (result.counts.precision_interval[0] for result in candidates.values()),
            default=0.0,
        )
        raise NoQualifyingParametersError(
            f"no threshold reaches a precision of {target}:"
            f" the best lower bound is {best:.3f}"
        )

    def rank(threshold: float) -> tuple:
        counts = qualifying[threshold].counts
        return (counts.recall, counts.precision_interval[0], -threshold)

    return max(qualifying, key=rank)


@dataclass(frozen=True)
class OutOfFold:
    """What a model is worth when its threshold is chosen without looking at
    the labels it is judged on."""

    result: Result
    # the threshold chosen for each fold, from the others
    thresholds: tuple[float, ...]


def out_of_fold(
    *,
    folds: dict[float, tuple[Result, ...]],
    target: float = PRECISION_TARGET,
) -> OutOfFold | None:
    """Judge each fold at the threshold the other folds select.

    `select` picks a threshold on the results it is then reported with: among
    several candidates, the one that passes is partly the one these labels
    favour. Here no label serves both to choose and to judge. It costs no
    fit: the folds are those of the evaluation.

    `folds` holds, by threshold, the result of each fold. When the other
    folds select nothing, the highest threshold is taken, the most cautious.
    """
    n_folds = min((len(results) for results in folds.values()), default=0)
    if n_folds < 2:
        return None

    thresholds, results = [], []
    for index in range(n_folds):
        others = {
            threshold: pool(
                results=[
                    result
                    for other, result in enumerate(fold_results)
                    if other != index
                ]
            )
            for threshold, fold_results in folds.items()
        }
        try:
            threshold = select(candidates=others, target=target)
        except NoQualifyingParametersError:
            threshold = max(folds)
        thresholds.append(threshold)
        results.append(folds[threshold][index])
    return OutOfFold(result=pool(results=results), thresholds=tuple(thresholds))


def usable_labels(*, labels: list[dict], ids: set[str]) -> list[dict]:
    """The labels a model can learn from."""
    return [
        label
        for label in labels
        if label["label"] != lbl.UNSURE
        and label["left"] in ids
        and label["right"] in ids
    ]


def diff(
    *,
    old: frozenset[Pair] | set[Pair],
    new: frozenset[Pair] | set[Pair],
) -> dict[str, list[Pair]]:
    """The pairs a new model merges and the old one did not, and the reverse."""
    return {GAINED: sorted(new - old), LOST: sorted(old - new)}


def diff_batch(
    *,
    changes: dict[str, list[Pair]],
    labelled: set[Pair],
    size: int = DEFAULT_DIFF_SIZE,
    seed: int = 0,
) -> list[dict]:
    """A batch for the `label` command: the pairs gained and lost that have no
    label yet, or a random sample of each when there are many."""
    rng = random.Random(seed)
    batch = []
    for stratum in [GAINED, LOST]:
        eligible = [pair for pair in changes[stratum] if pair not in labelled]
        pairs = rng.sample(eligible, k=min(size, len(eligible)))
        batch += [
            {"left": left, "right": right, "stratum": stratum}
            for left, right in sorted(pairs)
        ]
    return batch
