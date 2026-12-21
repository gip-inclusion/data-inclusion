import json
from datetime import datetime

import fsspec
import polars as pl
import pytest

from data_inclusion.api.inclusion_data import commands
from data_inclusion.schema import v1

structure_data = {
    **v1.Structure(
        id="dora--1",
        source="dora",
        nom="Structure 1",
        date_maj=datetime(2025, 1, 1),
        code_insee="59350",
    ).model_dump(),
    "_has_valid_address": True,
    "_is_closed": False,
}

service_data = {
    **v1.Service(
        id="dora--1",
        source="dora",
        description="." * 100,
        structure_id="dora--1",
        code_insee="59350",
        nom="Service 1",
        date_maj=datetime(2025, 1, 1),
    ).model_dump(),
    "_has_valid_address": True,
    "score_qualite": 0.9,
}


@pytest.mark.parametrize(
    ("structure_data", "expected_empty"),
    [
        (structure_data, False),
        # schema violation (date_maj is not a date)
        ({**structure_data, "date_maj": "not-a-date"}, True),
        # valid schema, but structure flagged as closed
        ({**structure_data, "_is_closed": True}, True),
        # valid schema, but not an actual city code
        ({**structure_data, "code_insee": "00000"}, True),
    ],
)
def test_prepare_load_structures(structure_data, expected_empty):
    structures_df, services_df = commands.prepare_load(
        cities_df=pl.DataFrame([{"code": "59350"}]),
        structures_df=pl.DataFrame([structure_data]),
        services_df=pl.DataFrame([service_data]),
    )
    assert structures_df.is_empty() is expected_empty

    # if the structure is invalid, all its services should be also be filtered
    assert services_df.is_empty() is expected_empty


@pytest.mark.parametrize(
    ("service_data", "expected_empty"),
    [
        (service_data, False),
        # schema violation (date_maj is not a date)
        ({**service_data, "date_maj": "not-a-date"}, True),
        # valid schema, but not an actual city code
        ({**service_data, "code_insee": "00000"}, True),
        # remote service without address: null code_insee is allowed
        (
            {
                **service_data,
                "code_insee": None,
                "adresse": None,
                "commune": None,
                "code_postal": None,
                "latitude": None,
                "longitude": None,
                "_has_valid_address": False,
                "modes_accueil": [v1.ModeAccueil.A_DISTANCE.value],
            },
            False,
        ),
        # presentiel without city code: rejected
        (
            {
                **service_data,
                "code_insee": None,
                "adresse": None,
                "commune": None,
                "code_postal": None,
                "latitude": None,
                "longitude": None,
                "_has_valid_address": False,
                "modes_accueil": [v1.ModeAccueil.EN_PRESENTIEL.value],
            },
            True,
        ),
        # hybrid presentiel + distance without city code: rejected
        (
            {
                **service_data,
                "code_insee": None,
                "_has_valid_address": False,
                "modes_accueil": [
                    v1.ModeAccueil.EN_PRESENTIEL.value,
                    v1.ModeAccueil.A_DISTANCE.value,
                ],
            },
            True,
        ),
    ],
)
def test_prepare_load_services(service_data, expected_empty):
    structures_df, services_df = commands.prepare_load(
        cities_df=pl.DataFrame([{"code": "59350"}]),
        structures_df=pl.DataFrame([structure_data]),
        services_df=pl.DataFrame([service_data]),
    )
    assert not structures_df.is_empty()
    assert services_df.is_empty() is expected_empty


@pytest.fixture
def bucket_path(tmp_path):
    """A local directory laid out like the datalake bucket, with 2 runs."""
    bucket_path = tmp_path / "bucket"
    for run in [
        "2026-12-20/scheduled__2026-12-20T14:00:00+00:00",
        "2026-12-20/scheduled__2026-12-20T19:00:00+00:00",
    ]:
        for filename in ["structures.parquet", "services.parquet"]:
            path = bucket_path / "data" / "marts" / run / "v1" / filename
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
    return bucket_path


def test_get_latest_dataset(bucket_path):
    # the pointer wins, even though a more recent run exists
    run = "data/marts/2026-12-20/scheduled__2026-12-20T14:00:00+00:00"
    pointer_path = bucket_path / commands.LATEST_KEY
    pointer_path.parent.mkdir()
    pointer_path.write_text(json.dumps({"path": run}))

    assert commands.get_latest_dataset(
        fs=fsspec.filesystem("file"), bucket_name=str(bucket_path)
    ) == str(bucket_path / run / "v1")


def test_get_latest_dataset_without_pointer(bucket_path):
    with pytest.raises(FileNotFoundError):
        commands.get_latest_dataset(
            fs=fsspec.filesystem("file"), bucket_name=str(bucket_path)
        )
