"""The only preprocessing of structures, shared by training and inference."""

import math
from dataclasses import dataclass
from datetime import date
from typing import Any

import phonenumbers
from unidecode import unidecode

Record = dict[str, Any]

# what a structure must provide
INPUT_COLUMNS = [
    "id",
    "source",
    "nom",
    "commune",
    "adresse",
    "latitude",
    "longitude",
    "code_postal",
    "code_insee",
    "siret",
    "telephone",
    "courriel",
    "date_maj",
]


@dataclass(frozen=True)
class Exclusions:
    """Structures left out of the deduplication."""

    max_id_length: int | None = None
    sources: tuple[str, ...] = ()


# what the next model will be fitted without. a model in use applies the
# exclusions it was fitted with, which are kept in its params
EXCLUSIONS = Exclusions(max_id_length=256)


def _is_missing(value: Any) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))


def _clean(value: Any) -> str | None:
    if _is_missing(value):
        return None
    return value.lower().strip()


def _format_phonenumber(value: Any) -> str | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = phonenumbers.parse(value, "FR")
    except phonenumbers.phonenumberutil.NumberParseException:
        return None
    return phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.NATIONAL)


def _coordinate(value: Any) -> float:
    return 0.0 if _is_missing(value) else float(value)


def _prepare_one(structure: dict[str, Any]) -> Record:
    nom = _clean(structure["nom"])
    siret = None if _is_missing(structure["siret"]) else structure["siret"]
    date_maj = structure["date_maj"]

    record = {
        "id": structure["id"],
        "source": structure["source"],
        "nom": _clean(unidecode(nom)),
        "commune": _clean(structure["commune"]),
        "adresse": _clean(structure["adresse"]),
        # missing coordinates are (0.0, 0.0), which dedupe treats as missing
        "location": [
            _coordinate(structure["latitude"]),
            _coordinate(structure["longitude"]),
        ],
        "code_postal": structure["code_postal"],
        "code_insee": structure["code_insee"],
        "siret": siret,
        # including the SIREN helps the algorithm converge
        "siren": None if siret is None else siret[:9],
        "telephone": _format_phonenumber(structure["telephone"]),
        "courriel": _clean(structure["courriel"]),
        "date_maj": date_maj.isoformat() if isinstance(date_maj, date) else date_maj,
    }

    # dedupe does not handle empty values, only None
    return {
        field: None if _is_missing(value) or value == "" else value
        for field, value in record.items()
    }


def prepare(
    *,
    structures: list[dict[str, Any]],
    exclusions: Exclusions = Exclusions(),
) -> dict[str, Record]:
    """Turn structures into the records the matchers work on, keyed by id.

    Structures without a name are left out, as well as the excluded ones.
    """
    records = {}
    for structure in structures:
        if _is_missing(structure["nom"]):
            continue
        if (
            exclusions.max_id_length is not None
            and len(structure["id"]) > exclusions.max_id_length
        ):
            continue
        if structure["source"] in exclusions.sources:
            continue
        records[structure["id"]] = _prepare_one(structure)
    return records
