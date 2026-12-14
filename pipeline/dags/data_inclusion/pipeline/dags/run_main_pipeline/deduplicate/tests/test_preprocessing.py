from datetime import date

import pytest

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import preprocessing


def test_prepare(structure_factory):
    structure = structure_factory(
        nom="  Le Pônt ",
        commune=" Mâcon",
        adresse="80 Rue de Lyon ",
        courriel="Contact@Example.org",
    )

    assert preprocessing.prepare(structures=[structure]) == {
        "dora-1": {
            "id": "dora-1",
            "source": "dora",
            "nom": "le pont",
            "nom_mots": ("pont",),
            "commune": "mâcon",
            "adresse": "80 rue de lyon",
            "location": [46.298757, 4.823484],
            "code_postal": "71000",
            "code_insee": "71270",
            "code_postal_verifie": "71000",
            "code_insee_verifie": "71270",
            "siret": "31801050100092",
            "siren": "318010501",
            "telephone": "03 85 39 00 00",
            "courriel": "contact@example.org",
            "domaines": ("example.org",),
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
            {"location": [0.0, 0.0]},
            id="one coordinate without the other is no location",
        ),
        pytest.param(
            {"latitude": 46.3, "longitude": None},
            {"location": [0.0, 0.0]},
            id="a latitude without a longitude",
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
            {"nom": "Maison de l'Emploi du Mâconnais", "commune": "Mâcon"},
            {"nom_mots": ("emploi", "maconnais", "maison")},
            id="name words, without the short ones",
        ),
        pytest.param(
            {"nom": "CCAS de Mâcon - Antenne Saint-Clément", "commune": "Mâcon"},
            {"nom_mots": ("antenne", "ccas", "clement", "saint")},
            id="name words, without those of the commune",
        ),
        pytest.param(
            {"nom": "Mairie de Saint-Clément", "commune": "Saint-Clément"},
            {"nom_mots": ("mairie",)},
            id="name words, with a commune in several words",
        ),
        pytest.param(
            {"nom": "Les Restos du Cœur pour les jeunes", "commune": "Mâcon"},
            {"nom_mots": ("coeur", "jeunes", "restos")},
            id="name words, without those of the language",
        ),
        pytest.param(
            {"nom": "Centre social Est", "commune": "Mâcon"},
            {"nom_mots": ("centre", "est", "social")},
            id="name words, with those saying what the structure is",
        ),
        pytest.param(
            {"nom": "Mâcon", "commune": "Mâcon"},
            {"nom_mots": None},
            id="a name with nothing but the commune",
        ),
        pytest.param(
            {"nom": "Le Pont", "commune": None},
            {"nom_mots": ("pont",)},
            id="name words without a commune",
        ),
        pytest.param(
            {"_has_valid_address": False},
            {
                "code_postal": "71000",
                "code_insee": "71270",
                "code_postal_verifie": None,
                "code_insee_verifie": None,
            },
            id="the codes of an address that is not verified are only as typed",
        ),
        pytest.param(
            {"_has_valid_address": None},
            {"code_postal_verifie": None, "code_insee_verifie": None},
            id="an address is not verified when nothing says so",
        ),
        pytest.param(
            {"telephone": "+33385390000"},
            {"telephone": "+33385390000"},
            id="phone is left as it comes",
        ),
        pytest.param({"telephone": ""}, {"telephone": None}, id="empty phone"),
        pytest.param({"telephone": None}, {"telephone": None}, id="missing phone"),
        pytest.param(
            {"courriel": " Contact@Le-Pont.example ", "site_web": None},
            {"courriel": "contact@le-pont.example", "domaines": ("le-pont.example",)},
            id="email domain",
        ),
        pytest.param(
            {"courriel": "le.pont@gmail.com", "site_web": None},
            {"courriel": "le.pont@gmail.com", "domaines": None},
            id="the domain of a mail provider is no information",
        ),
        pytest.param(
            {"courriel": "not an email", "site_web": None},
            {"courriel": "not an email", "domaines": None},
            id="email without a domain",
        ),
        pytest.param(
            {
                "courriel": None,
                "site_web": "https://WWW.Le-Pont.example/antenne/macon?x=1",
            },
            {"domaines": ("le-pont.example",)},
            id="website domain",
        ),
        pytest.param(
            {"courriel": None, "site_web": "le-pont.example/contact"},
            {"domaines": ("le-pont.example",)},
            id="website without a scheme",
        ),
        pytest.param(
            {"courriel": None, "site_web": "https://fr-fr.facebook.com/lepont"},
            {"domaines": None},
            id="a page on a platform is no information",
        ),
        pytest.param(
            {"courriel": "contact@le-pont.example", "site_web": "www.le-pont.example"},
            {"domaines": ("le-pont.example",)},
            id="email and website on the same domain",
        ),
        pytest.param(
            {"courriel": "contact@mairie.example", "site_web": "le-pont.example"},
            {"domaines": ("le-pont.example", "mairie.example")},
            id="email and website on two domains",
        ),
        pytest.param(
            {"courriel": None, "site_web": ""},
            {"domaines": None},
            id="neither email nor website",
        ),
        pytest.param(
            {"date_maj": date(2024, 2, 23)},
            {"date_maj": "2024-02-23"},
            id="date as an iso string",
        ),
        pytest.param({"date_maj": None}, {"date_maj": None}, id="missing date"),
    ],
)
def test_prepare_values(structure_factory, overrides, expected):
    prepared = preprocessing.prepare(structures=[structure_factory(**overrides)])

    assert {field: prepared["dora-1"][field] for field in expected} == expected


@pytest.mark.parametrize(
    ("overrides", "exclusions", "kept"),
    [
        pytest.param({}, preprocessing.Exclusions(), True, id="kept by default"),
        pytest.param({"nom": None}, preprocessing.Exclusions(), False, id="no name"),
        pytest.param(
            {"nom": "   "}, preprocessing.Exclusions(), False, id="blank name"
        ),
        pytest.param(
            {"nom": "🙂"},
            preprocessing.Exclusions(),
            False,
            id="a name that is empty once cleaned",
        ),
        pytest.param(
            {"id": "x" * 10},
            preprocessing.Exclusions(max_id_length=10),
            True,
            id="id at the length limit",
        ),
        pytest.param(
            {"id": "x" * 11},
            preprocessing.Exclusions(max_id_length=10),
            False,
            id="id above the length limit",
        ),
        pytest.param(
            {"source": "mednum"},
            preprocessing.Exclusions(sources=("mednum",)),
            False,
            id="excluded source",
        ),
    ],
)
def test_prepare_exclusions(structure_factory, overrides, exclusions, kept):
    prepared = preprocessing.prepare(
        structures=[structure_factory(**overrides)],
        exclusions=exclusions,
    )

    assert (len(prepared) == 1) is kept


def test_input_columns(structure_factory):
    assert sorted(structure_factory()) == sorted(preprocessing.INPUT_COLUMNS)
