from typing import Any

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import preprocessing
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import (
    Cluster,
    DedupeMatcher,
)


def to_rows(*, clusters: list[Cluster]) -> list[dict]:
    """One row per structure that has at least one duplicate.

    Clusters are numbered from 1, in the order of their first member. The
    number only tells clusters apart within one run: it says nothing about a
    cluster, and the same cluster can get another number on the next run.
    """
    duplicates = sorted(
        (
            sorted(zip(cluster.members, cluster.scores, strict=True))
            for cluster in clusters
            if len(cluster.members) > 1
        ),
        key=lambda members: members[0][0],
    )
    return [
        {
            "structure_id": member,
            "cluster_id": str(number),
            "score": float(score),
        }
        for number, members in enumerate(duplicates, start=1)
        for member, score in members
    ]


def deduplicate(
    *,
    data: list[dict[str, Any]],
    matcher: DedupeMatcher,
    exclusions: preprocessing.Exclusions = preprocessing.Exclusions(),
) -> list[dict]:
    """Group the structures that are the same one.

    Takes structures with the columns of `preprocessing.INPUT_COLUMNS`, and returns
    one row (`structure_id`, `cluster_id`, `score`) per structure that has at
    least one duplicate.
    """
    prepared = preprocessing.prepare(structures=data, exclusions=exclusions)
    # a matcher needs at least a pair to work on
    if len(prepared) < 2:
        return []
    return to_rows(clusters=matcher.predict(records=prepared))
