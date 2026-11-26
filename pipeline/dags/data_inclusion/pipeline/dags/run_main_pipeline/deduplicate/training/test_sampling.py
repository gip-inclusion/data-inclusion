from collections import Counter

import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import (
    Cluster,
    ScoredPair,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.training import (
    sampling,
)


@pytest.fixture
def inputs():
    """30 structures. The model merges them 3 by 3 into 10 clusters, and
    compared every structure with the next one."""
    ids = [f"s{index:02}" for index in range(30)]
    return {
        # the same siret for every 5 structures
        "records": {
            id_: {"siret": f"siret-{index // 5}"} for index, id_ in enumerate(ids)
        },
        "clusters": [
            Cluster(members=tuple(ids[start : start + 3]), scores=(0.9, 0.9, 0.9))
            for start in range(0, 30, 3)
        ],
        "scored_pairs": [
            ScoredPair(left=left, right=right, score=0.9 if index % 3 != 2 else 0.4)
            for index, (left, right) in enumerate(zip(ids, ids[1:]))
        ],
    }


def test_draw(inputs):
    batch = sampling.draw(
        **inputs,
        labelled=set(),
        sizes={sampling.MERGED: 10, sampling.GREY_ZONE: 5, sampling.SAME_SIRET: 4},
    )

    assert Counter(pair["stratum"] for pair in batch) == {
        sampling.MERGED: 10,
        sampling.GREY_ZONE: 5,
        sampling.SAME_SIRET: 4,
    }
    # a pair is drawn once, with its ids in order
    assert len({(pair["left"], pair["right"]) for pair in batch}) == len(batch)
    assert all(pair["left"] < pair["right"] for pair in batch)

    merged = {
        frozenset(pair)
        for cluster in inputs["clusters"]
        for pair in [cluster.members[:2], cluster.members[1:], cluster.members[::2]]
    }
    for pair in batch:
        is_merged = frozenset((pair["left"], pair["right"])) in merged
        assert is_merged == (pair["stratum"] == sampling.MERGED)
        if pair["stratum"] == sampling.GREY_ZONE:
            assert pair["score"] == 0.4
        if pair["stratum"] == sampling.SAME_SIRET:
            left, right = (inputs["records"][pair[side]] for side in ("left", "right"))
            assert left["siret"] == right["siret"]


def test_draw_is_deterministic(inputs):
    sizes = {sampling.MERGED: 10, sampling.GREY_ZONE: 5, sampling.SAME_SIRET: 4}

    first = sampling.draw(**inputs, labelled=set(), sizes=sizes, seed=1)
    second = sampling.draw(**inputs, labelled=set(), sizes=sizes, seed=1)
    other = sampling.draw(**inputs, labelled=set(), sizes=sizes, seed=2)

    assert first == second
    assert first != other


def test_draw_leaves_out_labelled_pairs(inputs):
    everything = {
        stratum: 1000
        for stratum in [sampling.MERGED, sampling.GREY_ZONE, sampling.SAME_SIRET]
    }
    full = sampling.draw(**inputs, labelled=set(), sizes=everything)
    labelled = {(pair["left"], pair["right"]) for pair in full[::2]}

    batch = sampling.draw(**inputs, labelled=labelled, sizes=everything)

    assert {(pair["left"], pair["right"]) for pair in batch} == {
        (pair["left"], pair["right"]) for pair in full
    } - labelled


def test_draw_grey_zone_min_score(inputs):
    batch = sampling.draw(
        **inputs,
        labelled=set(),
        sizes={sampling.MERGED: 0, sampling.GREY_ZONE: 1000, sampling.SAME_SIRET: 0},
        grey_zone_min_score=0.5,
    )

    assert batch == []


def test_draw_ignores_structures_without_siret(inputs):
    records = {id_: {"siret": None} for id_ in inputs["records"]}

    batch = sampling.draw(
        **{**inputs, "records": records},
        labelled=set(),
        sizes={sampling.MERGED: 0, sampling.GREY_ZONE: 0, sampling.SAME_SIRET: 1000},
    )

    assert batch == []
