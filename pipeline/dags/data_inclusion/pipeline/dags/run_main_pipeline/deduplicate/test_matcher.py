from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import (
    Cluster,
    to_pairs,
)


def test_to_pairs():
    clusters = [
        Cluster(members=("c", "a", "b"), scores=(0.7, 0.8, 0.9)),
        Cluster(members=("y", "x"), scores=(0.6, 0.6)),
        Cluster(members=("z",), scores=(1.0,)),
    ]

    assert to_pairs(clusters=clusters) == {
        ("a", "b"),
        ("a", "c"),
        ("b", "c"),
        ("x", "y"),
    }
