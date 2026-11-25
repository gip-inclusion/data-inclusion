from datetime import date

import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import records


def test_prepare(structure_factory):
    structure = structure_factory(
        nom="  Le Pônt ",
        commune=" Mâcon",
        adresse="80 Rue de Lyon ",
        courriel="Contact@Example.org",
    )

    assert records.prepare(structures=[structure]) == {
        "dora-1": {
            "id": "dora-1",
            "source": "dora",
            "nom": "le pont",
            "commune": "mâcon",
            "adresse": "80 rue de lyon",
            "location": [46.298757, 4.823484],
            "code_postal": "71000",
            "code_insee": "71270",
            "siret": "31801050100092",
            "siren": "318010501",
            "telephone": "03 85 39 00 00",
            "courriel": "contact@example.org",
            "date_maj": "2024-02-23",
        }
    }


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        pytest.param(
            {"commune": "", "adresse": "  ", "courriel": "", "code_postal": ""},
            {"commune": None, "adresse": None, "courriel": None, "code_postal": None},
            id="empty strings are missing values",
        ),
        pytest.param(
            {"commune": float("nan"), "code_insee": float("nan")},
            {"commune": None, "code_insee": None},
            id="nan are missing values",
        ),
        pytest.param(
            {"latitude": None, "longitude": None},
            {"location": [0.0, 0.0]},
            id="missing coordinates",
        ),
        pytest.param(
            {"latitude": float("nan"), "longitude": 4.8},
            {"location": [0.0, 4.8]},
            id="nan coordinate",
        ),
        pytest.param(
            {"siret": None},
            {"siret": None, "siren": None},
            id="missing siret",
        ),
        pytest.param(
            {"siret": ""},
            {"siret": None, "siren": None},
            id="empty siret",
        ),
        pytest.param(
            {"telephone": "0385390000"},
            {"telephone": "03 85 39 00 00"},
            id="phone is formatted",
        ),
        pytest.param({"telephone": "abc"}, {"telephone": None}, id="invalid phone"),
        pytest.param({"telephone": ""}, {"telephone": None}, id="empty phone"),
        pytest.param({"telephone": None}, {"telephone": None}, id="missing phone"),
        pytest.param(
            {"date_maj": date(2024, 2, 23)},
            {"date_maj": "2024-02-23"},
            id="date as an iso string",
        ),
        pytest.param({"date_maj": None}, {"date_maj": None}, id="missing date"),
    ],
)
def test_prepare_values(structure_factory, overrides, expected):
    prepared = records.prepare(structures=[structure_factory(**overrides)])

    assert {field: prepared["dora-1"][field] for field in expected} == expected


@pytest.mark.parametrize(
    ("overrides", "exclusions", "kept"),
    [
        pytest.param({}, records.Exclusions(), True, id="kept by default"),
        pytest.param({"nom": None}, records.Exclusions(), False, id="no name"),
        pytest.param(
            {"id": "x" * 10},
            records.Exclusions(max_id_length=10),
            True,
            id="id at the length limit",
        ),
        pytest.param(
            {"id": "x" * 11},
            records.Exclusions(max_id_length=10),
            False,
            id="id above the length limit",
        ),
        pytest.param(
            {"source": "mednum"},
            records.Exclusions(sources=("mednum",)),
            False,
            id="excluded source",
        ),
    ],
)
def test_prepare_exclusions(structure_factory, overrides, exclusions, kept):
    prepared = records.prepare(
        structures=[structure_factory(**overrides)],
        exclusions=exclusions,
    )

    assert (len(prepared) == 1) is kept


def test_input_columns(structure_factory):
    assert sorted(structure_factory()) == sorted(records.INPUT_COLUMNS)
