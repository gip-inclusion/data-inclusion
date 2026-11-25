"""Choosing the pairs of structures worth showing to a human."""

import random
from itertools import combinations

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import (
    Cluster,
    ScoredPair,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.records import Record

# pairs the model puts in the same cluster: measures its precision
MERGED = "merged"
# pairs the model compared and did not merge, with a score that is not low:
# where its mistakes and its missed duplicates are most likely
GREY_ZONE = "grey_zone"
# pairs with the same SIRET that the model did not merge: the baseline rule
# disagrees with the model
SAME_SIRET = "same_siret"

DEFAULT_SIZES = {MERGED: 300, GREY_ZONE: 150, SAME_SIRET: 50}
DEFAULT_GREY_ZONE_MIN_SCORE = 0.2


def draw(
    *,
    records: dict[str, Record],
    scored_pairs: list[ScoredPair],
    clusters: list[Cluster],
    labelled: set[tuple[str, str]],
    sizes: dict[str, int] = DEFAULT_SIZES,
    grey_zone_min_score: float = DEFAULT_GREY_ZONE_MIN_SCORE,
    seed: int = 0,
) -> list[dict]:
    """Draw a batch of pairs to annotate, at random within each stratum.

    Pairs already labelled are left out, and a pair is drawn at most once. The
    same inputs and seed always give the same batch.
    """
    merged_pairs = {
        pair
        for cluster in clusters
        for pair in combinations(sorted(cluster.members), 2)
    }
    scores = {(pair.left, pair.right): pair.score for pair in scored_pairs}

    ids_by_siret: dict[str, list[str]] = {}
    for id_, record in records.items():
        if record["siret"] is not None:
            ids_by_siret.setdefault(record["siret"], []).append(id_)

    candidates = {
        MERGED: merged_pairs,
        GREY_ZONE: {
            pair
            for pair, score in scores.items()
            if score >= grey_zone_min_score and pair not in merged_pairs
        },
        SAME_SIRET: {
            pair
            for ids in ids_by_siret.values()
            for pair in combinations(sorted(ids), 2)
            if pair not in merged_pairs
        },
    }

    rng = random.Random(seed)
    drawn: set[tuple[str, str]] = set()
    batch = []
    for stratum in [MERGED, GREY_ZONE, SAME_SIRET]:
        eligible = sorted(candidates[stratum] - labelled - drawn)
        pairs = rng.sample(eligible, k=min(sizes[stratum], len(eligible)))
        drawn.update(pairs)
        batch += [
            {
                "left": left,
                "right": right,
                "stratum": stratum,
                # pairs the model did not compare have no score
                "score": scores.get((left, right)),
            }
            for left, right in sorted(pairs)
        ]
    return batch
