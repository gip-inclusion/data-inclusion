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
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import to_pairs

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
            "courriel": f"contact{index}@example.org",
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
        recall=1.0,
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
    assert loaded.params["recall"] == 1.0
    assert len(loaded.params["predicates"]) > 0
    assert loaded.metadata == {
        "dataset": {"key": "somewhere"},
        "versions": bundle.installed_versions(),
    }


def test_fitted_variables(structures, training_labels):
    matcher = fitting.fit(
        records=records.prepare(structures=structures),
        labels=training_labels,
        recall=1.0,
    )

    variables = matcher.params["variables"]

    assert variables[0] == {
        "type": "String",
        "field": "nom",
        "has_missing": False,
        "crf": True,
    }
    assert variables[3] == {"type": "LatLong", "field": "location", "has_missing": True}
    assert [variable["field"] for variable in variables[:12]] == [
        "nom",
        "commune",
        "adresse",
        "location",
        "code_postal",
        "code_insee",
        "siren",
        "siret",
        "telephone",
        "courriel",
        "source",
        "date_maj",
    ]
    assert variables[12:] == [
        {"type": "Interaction", "fields": ["siret", "siren"]},
        {
            "type": "Interaction",
            "fields": ["commune", "adresse", "location", "code_postal", "code_insee"],
        },
    ]
