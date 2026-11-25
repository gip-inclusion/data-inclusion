from itertools import combinations

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import Cluster


def to_rows(*, clusters: list[Cluster]) -> list[dict]:
    """One row per structure that has at least one duplicate.

    The cluster id is the smallest id among the members, so that it does not
    change between runs as long as that member stays in the cluster.
    """
    rows = [
        {
            "structure_id": member,
            "cluster_id": min(cluster.members),
            "score": float(score),
        }
        for cluster in clusters
        if len(cluster.members) > 1
        for member, score in zip(cluster.members, cluster.scores, strict=True)
    ]
    return sorted(rows, key=lambda row: (row["cluster_id"], row["structure_id"]))


def to_pairs(*, rows: list[dict]) -> set[tuple[str, str]]:
    """Unordered pairs of structures that share a cluster, smallest id first."""
    members_by_cluster: dict[str, list[str]] = {}
    for row in rows:
        members_by_cluster.setdefault(row["cluster_id"], []).append(row["structure_id"])
    return {
        pair
        for members in members_by_cluster.values()
        for pair in combinations(sorted(members), 2)
    }
