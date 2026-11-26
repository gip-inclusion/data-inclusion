"""Choosing the parameters of a model, and comparing it with the previous one."""

import random

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import Pair
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import (
    labels as lbl,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training.evaluation import (  # noqa: E501
    Result,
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
    candidates: dict[tuple[float, float], Result],
    target: float = PRECISION_TARGET,
) -> tuple[float, float]:
    """The (recall, threshold) that finds the most duplicates, among those
    that are precise enough.

    Precise enough: the lower bound of the precision interval reaches the
    target. Between equals, the most precise, then the lowest threshold.
    """
    qualifying = {
        key: result
        for key, result in candidates.items()
        if result.counts.precision is not None
        and result.counts.precision_interval[0] >= target
    }
    if len(qualifying) == 0:
        best = max(
            (result.counts.precision_interval[0] for result in candidates.values()),
            default=0.0,
        )
        raise NoQualifyingParametersError(
            f"no parameters reach a precision of {target}:"
            f" the best lower bound is {best:.3f}"
        )

    def rank(key: tuple[float, float]) -> tuple:
        recall, threshold = key
        counts = qualifying[key].counts
        return (counts.recall, counts.precision_interval[0], -threshold, -recall)

    return max(qualifying, key=rank)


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
