"""The only preprocessing of structures, shared by training and inference."""

import math
import re
from dataclasses import dataclass
from datetime import date
from typing import Any
from urllib.parse import urlsplit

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
    "site_web",
    "date_maj",
    # whether the address was found by the geocoding, which then sets the codes
    "_has_valid_address",
]


@dataclass(frozen=True)
class Exclusions:
    """Structures left out of the deduplication."""

    max_id_length: int | None = None
    sources: tuple[str, ...] = ()


# what the next model will be fitted without. a model in use applies the
# exclusions it was fitted with, which are kept in its params
EXCLUSIONS = Exclusions(max_id_length=256)


# domains anyone can get an address on: sharing one says nothing
MAIL_PROVIDERS = frozenset(
    {
        "aol.com",
        "bbox.fr",
        "free.fr",
        "gmail.com",
        "gmx.fr",
        "googlemail.com",
        "hotmail.com",
        "hotmail.fr",
        "icloud.com",
        "laposte.net",
        "live.com",
        "live.fr",
        "msn.com",
        "neuf.fr",
        "numericable.fr",
        "orange.fr",
        "outlook.com",
        "outlook.fr",
        "proton.me",
        "protonmail.com",
        "sfr.fr",
        "wanadoo.fr",
        "yahoo.com",
        "yahoo.fr",
        "ymail.com",
    }
)


# sites anyone can get a page on: being on the same one says nothing
WEB_PLATFORMS = (
    "facebook.com",
    "google.com",
    "helloasso.com",
    "instagram.com",
    "linkedin.com",
    "linktr.ee",
    "twitter.com",
    "x.com",
    "youtube.com",
)


WORD = re.compile(r"[a-z0-9]+")
# "de", "la", "du": too short to say anything
MIN_WORD_LENGTH = 3
# words of the language, not of a name. not those saying what kind of
# structure it is ("centre", "association"): two structures at the same
# address differ by them. not "est" either, which is also the east
STOP_WORDS = frozenset(
    {
        "aux",
        "avec",
        "ces",
        "chez",
        "dans",
        "des",
        "entre",
        "les",
        "leur",
        "leurs",
        "nos",
        "notre",
        "par",
        "pour",
        "que",
        "qui",
        "sans",
        "ses",
        "sous",
        "sur",
        "une",
        "vers",
        "vos",
        "votre",
    }
)


def _is_missing(value: Any) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))


def _clean(value: Any) -> str | None:
    if _is_missing(value):
        return None
    return value.lower().strip()


def _name_words(*, nom: str | None, commune: str | None) -> tuple[str, ...] | None:
    """The words of a name that say who the structure is.

    Not those of its commune, which every structure of the place can have in
    its name, nor the short ones, nor those of the language.
    """
    if nom is None:
        return None
    dropped = set(STOP_WORDS)
    if commune is not None:
        dropped.update(WORD.findall(unidecode(commune)))
    words = {
        word
        for word in WORD.findall(nom)
        if len(word) >= MIN_WORD_LENGTH and word not in dropped
    }
    return tuple(sorted(words)) or None


def _email_domain(value: str | None) -> str | None:
    """What two structures of the same organisation often share.

    Not the domain of a mail provider, which unrelated structures share too.
    """
    if value is None or "@" not in value:
        return None
    domain = value.rpartition("@")[2]
    return None if domain in MAIL_PROVIDERS else domain


def _website_domain(value: str | None) -> str | None:
    """Where the site of a structure is, whatever the page.

    Not a platform, which unrelated structures have a page on too.
    """
    if value is None:
        return None
    domain = urlsplit(value if "://" in value else f"//{value}").hostname
    if domain is None:
        return None
    domain = domain.removeprefix("www.")
    if any(
        domain == platform or domain.endswith(f".{platform}")
        for platform in WEB_PLATFORMS
    ):
        return None
    return domain


def _domains(*domains: str | None) -> tuple[str, ...] | None:
    """The domains of a structure, together: the email of a structure is often
    on the domain of the site of its duplicate."""
    known = tuple(sorted({domain for domain in domains if domain is not None}))
    return known or None


def _location(*, latitude: Any, longitude: Any) -> list[float]:
    """Where a structure is, or (0.0, 0.0), which dedupe treats as missing.

    One coordinate without the other is no location: with a zero for the
    missing one, it would be a point on the equator or the Greenwich meridian.
    """
    if _is_missing(latitude) or _is_missing(longitude):
        return [0.0, 0.0]
    return [float(latitude), float(longitude)]


def _prepare_one(structure: dict[str, Any]) -> Record:
    nom = _clean(unidecode(_clean(structure["nom"])))
    commune = _clean(structure["commune"])
    siret = None if _is_missing(structure["siret"]) else structure["siret"]
    date_maj = structure["date_maj"]
    courriel = _clean(structure["courriel"])
    has_valid_address = structure["_has_valid_address"]
    is_verified = not _is_missing(has_valid_address) and bool(has_valid_address)

    record = {
        "id": structure["id"],
        "source": structure["source"],
        "nom": nom,
        "nom_mots": _name_words(nom=nom, commune=commune),
        "commune": commune,
        "adresse": _clean(structure["adresse"]),
        "location": _location(
            latitude=structure["latitude"],
            longitude=structure["longitude"],
        ),
        "code_postal": structure["code_postal"],
        "code_insee": structure["code_insee"],
        # the codes of a verified address have no typo: two different ones
        # are two different places. the others are only known as typed
        "code_postal_verifie": structure["code_postal"] if is_verified else None,
        "code_insee_verifie": structure["code_insee"] if is_verified else None,
        "siret": siret,
        # including the SIREN helps the algorithm converge
        "siren": None if siret is None else siret[:9],
        # already formatted, like every other field, by the models upstream
        "telephone": structure["telephone"],
        "courriel": courriel,
        "domaines": _domains(
            _email_domain(courriel),
            _website_domain(_clean(structure["site_web"])),
        ),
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
        record = _prepare_one(structure)
        # a name can be empty once cleaned: spaces, or characters without a
        # latin equivalent. two such names would be compared as the same one
        if record["nom"] is None:
            continue
        records[structure["id"]] = record
    return records
