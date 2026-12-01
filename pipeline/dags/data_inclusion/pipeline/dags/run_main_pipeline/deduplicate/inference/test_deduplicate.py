import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import bundle, records
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.inference.deduplicate import (  # noqa: E501
    InvalidResultsError,
    deduplicate,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import Cluster


def test_deduplicate(fake_matcher_factory, structure_factory):
    matcher = fake_matcher_factory(
        clusters=[
            Cluster(members=("b", "a"), scores=(0.9, 0.8)),
            Cluster(members=("c",), scores=(1.0,)),
        ]
    )

    rows = deduplicate(
        data=[structure_factory(id=id_) for id_ in ["a", "b", "c"]],
        matcher=matcher,
    )

    assert rows == [
        {"structure_id": "a", "cluster_id": "a", "score": 0.8},
        {"structure_id": "b", "cluster_id": "a", "score": 0.9},
    ]


def test_deduplicate_gives_prepared_records_to_the_matcher(
    fake_matcher_factory, structure_factory
):
    matcher = fake_matcher_factory(clusters=[])

    deduplicate(
        data=[
            structure_factory(id="a", nom="  Le Pônt "),
            structure_factory(id="b"),
            structure_factory(id="no-name", nom=None),
            structure_factory(id="too-long-id"),
        ],
        matcher=matcher,
        exclusions=records.Exclusions(max_id_length=7),
    )

    assert sorted(matcher.received) == ["a", "b"]
    assert matcher.received["a"]["nom"] == "le pont"


@pytest.mark.parametrize(
    "ids",
    [
        pytest.param([], id="no structure"),
        pytest.param(["a"], id="one structure"),
    ],
)
def test_deduplicate_without_enough_structures(
    fake_matcher_factory, structure_factory, ids
):
    matcher = fake_matcher_factory(clusters=[])

    rows = deduplicate(
        data=[structure_factory(id=id_) for id_ in ids],
        matcher=matcher,
    )

    assert rows == []
    assert matcher.received is None


# The committed model must keep merging these two records of the same
# structure. Ported from pipeline/dbt/macros/udfs/deduplicate/test_deduplicate.py
STRUCTURES = [
    {
        "id": "dora-29259c03-03c6-4a7a-979a-29e97ce1e1a3",
        "source": "dora",
        "siret": "31801050100092",
        "nom": "LE PONT",
        "commune": "Mâcon",
        "code_postal": "71000",
        "code_insee": "71270",
        "adresse": "80 Rue de Lyon",
        "longitude": 4.823484,
        "latitude": 46.298757,
        "courriel": "",
        "date_maj": "2024-02-23",
    },
    {
        "id": "emplois-de-linclusion-3b2c8e75-d0f0-425f-b224-b4987e7b2d4d",
        "source": "emplois-de-linclusion",
        "siret": "31801050100092",
        "nom": "LE PONT",
        "commune": "Mâcon",
        "code_postal": "71000",
        "code_insee": "71270",
        "adresse": "80 Rue de Lyon",
        "longitude": 4.823484,
        "latitude": 46.298757,
        "courriel": "",
        "date_maj": "2023-12-19",
    },
]


@pytest.mark.parametrize(
    "telephones",
    [
        pytest.param(["", ""], id="empty"),
        pytest.param([None, "03 85 39 00 00"], id="mixed-null"),
    ],
)
def test_deduplicate_with_the_committed_model(telephones):
    model = bundle.load()

    rows = deduplicate(
        data=[
            {
                **structure,
                "telephone": telephone,
                "site_web": None,
                "_has_valid_address": True,
            }
            for structure, telephone in zip(STRUCTURES, telephones, strict=True)
        ],
        matcher=model.matcher,
        exclusions=model.exclusions,
    )

    assert rows == [
        {
            "structure_id": "dora-29259c03-03c6-4a7a-979a-29e97ce1e1a3",
            "cluster_id": "dora-29259c03-03c6-4a7a-979a-29e97ce1e1a3",
            "score": pytest.approx(0.99, abs=0.02),
        },
        {
            "structure_id": (
                "emplois-de-linclusion-3b2c8e75-d0f0-425f-b224-b4987e7b2d4d"
            ),
            "cluster_id": "dora-29259c03-03c6-4a7a-979a-29e97ce1e1a3",
            "score": pytest.approx(0.99, abs=0.02),
        },
    ]


@pytest.mark.parametrize(
    ("clusters", "message"),
    [
        pytest.param(
            [
                Cluster(members=("a", "b"), scores=(0.9, 0.9)),
                Cluster(members=("b", "c"), scores=(0.9, 0.9)),
            ],
            "1 structures are in several clusters",
            id="a structure in two clusters",
        ),
        pytest.param(
            [Cluster(members=("a", "b"), scores=(0.9, float("nan")))],
            "1 rows have no score",
            id="a missing score",
        ),
    ],
)
def test_deduplicate_refuses_invalid_results(
    fake_matcher_factory, structure_factory, clusters, message
):
    with pytest.raises(InvalidResultsError, match=message):
        deduplicate(
            data=[structure_factory(id=id_) for id_ in ["a", "b", "c"]],
            matcher=fake_matcher_factory(clusters=clusters),
        )
