from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import clusters
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import Cluster


def test_to_rows():
    rows = clusters.to_rows(
        clusters=[
            Cluster(members=("c", "a", "b"), scores=(0.7, 0.8, 0.9)),
            Cluster(members=("z",), scores=(1.0,)),
            Cluster(members=("y", "x"), scores=(0.6, 0.6)),
        ]
    )

    assert rows == [
        {"structure_id": "a", "cluster_id": "a", "score": 0.8},
        {"structure_id": "b", "cluster_id": "a", "score": 0.9},
        {"structure_id": "c", "cluster_id": "a", "score": 0.7},
        {"structure_id": "x", "cluster_id": "x", "score": 0.6},
        {"structure_id": "y", "cluster_id": "x", "score": 0.6},
    ]


def test_to_rows_does_not_depend_on_order():
    cluster = Cluster(members=("b", "a"), scores=(0.9, 0.8))
    other = Cluster(members=("d", "c"), scores=(0.7, 0.6))

    assert clusters.to_rows(clusters=[cluster, other]) == clusters.to_rows(
        clusters=[
            Cluster(members=("c", "d"), scores=(0.6, 0.7)),
            Cluster(members=("a", "b"), scores=(0.8, 0.9)),
        ]
    )


def test_to_rows_without_clusters():
    assert clusters.to_rows(clusters=[]) == []


def test_to_pairs():
    rows = clusters.to_rows(
        clusters=[
            Cluster(members=("c", "a", "b"), scores=(0.7, 0.8, 0.9)),
            Cluster(members=("y", "x"), scores=(0.6, 0.6)),
        ]
    )

    assert clusters.to_pairs(rows=rows) == {
        ("a", "b"),
        ("a", "c"),
        ("b", "c"),
        ("x", "y"),
    }
