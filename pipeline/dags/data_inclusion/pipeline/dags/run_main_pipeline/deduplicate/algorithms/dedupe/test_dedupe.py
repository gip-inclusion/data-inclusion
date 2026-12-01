import random

import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import (
    algorithms,
    bundle,
    records,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.algorithms.dedupe import (  # noqa: E501
    fitting,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import (
    MissingThresholdError,
    ScoredPair,
    to_pairs,
)

WORDS = [
    "association",
    "centre",
    "maison",
    "espace",
    "accueil",
    "solidarite",
    "emploi",
    "insertion",
    "jeunes",
    "familles",
    "quartier",
    "relais",
    "atelier",
    "chantier",
    "mission",
    "service",
]
STREETS = ["de la gare", "du moulin", "des lilas", "victor hugo", "de paris", "du port"]
N_ORGANISATIONS = 60


@pytest.fixture
def structures(structure_factory):
    """Made-up organisations, each one known from two sources."""
    rng = random.Random(0)
    structures = []
    for index in range(N_ORGANISATIONS):
        department = rng.randint(1, 95)
        organisation = {
            "nom": " ".join(rng.sample(WORDS, k=3)),
            "adresse": f"{rng.randint(1, 99)} rue {rng.choice(STREETS)}",
            "commune": f"ville {department}",
            "code_postal": f"{department:02}000",
            "code_insee": f"{department:02}001",
            "siret": f"{rng.randint(10**13, 10**14 - 1)}",
            "latitude": rng.uniform(42, 50),
            "longitude": rng.uniform(-4, 8),
            "telephone": f"01 {rng.randint(10, 99)} {rng.randint(10, 99)} 00 00",
            "courriel": f"contact@organisation{index}.example",
            "site_web": f"https://organisation{index}.example",
        }
        structures += [
            structure_factory(**organisation, id=f"dora--{index:02}", source="dora"),
            structure_factory(
                **{
                    **organisation,
                    # the same one, as entered by someone else
                    "nom": organisation["nom"].upper(),
                    "siret": None if index % 3 == 0 else organisation["siret"],
                    "telephone": None,
                },
                id=f"soliguide--{index:02}",
                source="soliguide",
                date_maj="2025-06-01",
            ),
        ]
    return structures


@pytest.fixture
def training_labels():
    return [
        {
            "left": f"dora--{index:02}",
            "right": f"soliguide--{index:02}",
            "label": "match",
        }
        for index in range(0, N_ORGANISATIONS, 2)
    ] + [
        {
            "left": f"dora--{index:02}",
            "right": f"soliguide--{index + 2:02}",
            "label": "distinct",
        }
        for index in range(0, N_ORGANISATIONS - 2, 2)
    ]


def test_fit_save_load_predict(structures, training_labels, tmp_path):
    prepared = records.prepare(structures=structures)
    exclusions = records.Exclusions(max_id_length=100, sources=("odspep",))
    fit = algorithms.fit_function(algorithm="dedupe")
    assert fit is fitting.fit

    matcher = fit(
        records=prepared,
        labels=training_labels,
        threshold=0.5,
    )
    fitted_pairs = to_pairs(clusters=matcher.predict(records=prepared))

    # the organisations it did not learn from are found too
    expected = {
        (f"dora--{index:02}", f"soliguide--{index:02}")
        for index in range(N_ORGANISATIONS)
    }
    assert len(fitted_pairs & expected) >= 0.8 * N_ORGANISATIONS
    assert len(fitted_pairs - expected) <= 0.1 * N_ORGANISATIONS

    bundle.save(
        matcher=matcher,
        exclusions=exclusions,
        metadata={"dataset": {"key": "somewhere"}},
        path=tmp_path,
    )
    loaded = bundle.load(path=tmp_path)

    assert to_pairs(clusters=loaded.matcher.predict(records=prepared)) == fitted_pairs
    assert loaded.exclusions == exclusions
    # a loaded model says the same about itself as the fitted one
    assert loaded.params == bundle.to_params(matcher=matcher, exclusions=exclusions)
    assert loaded.params == bundle.to_params(
        matcher=loaded.matcher,
        exclusions=exclusions,
    )
    assert loaded.params["algorithm"] == "dedupe"
    assert loaded.params["threshold"] == 0.5
    assert loaded.metadata == {
        "dataset": {"key": "somewhere"},
        "versions": bundle.installed_versions(),
    }


def test_fit_is_reproducible(structures, training_labels):
    prepared = records.prepare(structures=structures)

    first, second = (
        fitting.fit(records=prepared, labels=training_labels, threshold=0.5)
        for _ in range(2)
    )

    assert first.params == second.params
    assert first.score_pairs(records=prepared) == second.score_pairs(records=prepared)


def test_fitted_blocking_rules(structures, training_labels):
    matcher = fitting.fit(
        records=records.prepare(structures=structures),
        labels=training_labels,
    )

    # the rules of a model are those of the code it was fitted with
    assert matcher.params["predicates"] == [
        str(rule) for rule in fitting.blocking_rules()
    ]
    assert matcher.params["predicates"][:2] == [
        "SimplePredicate: (wholeFieldPredicate, siret)",
        "(SimplePredicate: (wholeFieldPredicate, siren),"
        " SimplePredicate: (wholeFieldPredicate, code_postal))",
    ]


def test_fitted_variables(structures, training_labels):
    matcher = fitting.fit(
        records=records.prepare(structures=structures),
        labels=training_labels,
    )

    variables = matcher.params["variables"]

    assert variables[0] == {
        "type": "String",
        "field": "nom",
        "has_missing": False,
        "crf": True,
    }
    assert variables[1] == {"type": "Set", "field": "nom_mots", "has_missing": True}
    assert variables[4] == {"type": "LatLong", "field": "location", "has_missing": True}
    assert variables[8] == {
        "type": "Exact",
        "field": "code_insee_verifie",
        "has_missing": True,
    }
    assert variables[9] == {"type": "Exact", "field": "siren", "has_missing": True}
    assert variables[10] == {"type": "Exact", "field": "siret", "has_missing": True}
    assert variables[13] == {"type": "Set", "field": "domaines", "has_missing": True}
    assert variables[14] == {"type": "Exact", "field": "source", "has_missing": False}
    assert [variable["field"] for variable in variables[:15]] == [
        "nom",
        "nom_mots",
        "commune",
        "adresse",
        "location",
        "code_postal",
        "code_insee",
        "code_postal_verifie",
        "code_insee_verifie",
        "siren",
        "siret",
        "telephone",
        "courriel",
        "domaines",
        "source",
    ]
    assert variables[15:] == [
        {
            "type": "Interaction",
            "fields": ["commune", "adresse", "location", "code_postal", "code_insee"],
        },
        {"type": "Interaction", "fields": ["nom_mots", "adresse"]},
        {"type": "Interaction", "fields": ["nom_mots", "code_insee_verifie"]},
    ]


def test_cluster_pairs_without_threshold(structures, training_labels):
    matcher = fitting.fit(
        records=records.prepare(structures=structures),
        labels=training_labels,
    )

    with pytest.raises(MissingThresholdError):
        matcher.cluster_pairs(pairs=[ScoredPair(left="a", right="b", score=0.9)])


def test_cluster_pairs_keeps_long_ids(structures, training_labels):
    matcher = fitting.fit(
        records=records.prepare(structures=structures),
        labels=training_labels,
        threshold=0.5,
    )
    left, right = "a" * 300, "b" * 300

    clusters = matcher.cluster_pairs(
        pairs=[ScoredPair(left=left, right=right, score=0.9)]
    )

    assert [sorted(cluster.members) for cluster in clusters] == [[left, right]]
