import re

import numpy as np
import pandas as pd
import pytest
import sqlalchemy as sa
from psycopg.adapt import PyFormat, Transformer
from sqlalchemy.dialects.postgresql import JSONB

from data_inclusion.pipeline.common.pg import _sanitize_for_json

# same driver as the engine of the airflow postgres hook, used by `to_pg`
DIALECT = sa.make_url("postgresql+psycopg://").get_dialect()()
JSONB_BIND = DIALECT.type_descriptor(JSONB()).bind_processor(DIALECT)
NAN_TOKEN = re.compile(r"(?<=[:,\[])\s*NaN(?=[,\}\]])")


def to_jsonb_text(value) -> str:
    """Serialize like a `to_pg` insert does: sqlalchemy wraps, psycopg dumps."""
    assert JSONB_BIND is not None, "the dialect has no bind processor for jsonb"
    wrapped = JSONB_BIND(value)
    dumped = Transformer().get_dumper(wrapped, PyFormat.AUTO).dump(wrapped)
    assert dumped is not None
    return bytes(dumped).decode()


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (float("nan"), None),
        (float("inf"), None),
        (np.nan, None),
        (pd.NA, None),
        (None, None),
        ("keep", "keep"),
        ({"a": np.nan, "b": [1, np.nan]}, {"a": None, "b": [1, None]}),
    ],
)
def test_sanitize_for_json(value, expected):
    assert _sanitize_for_json(value) == expected


def test_unsanitized_nan_is_not_postgres_compatible_json():
    # control: without sanitizing, the driver does emit the NaN token
    assert NAN_TOKEN.search(to_jsonb_text({"latitude": np.nan, "longitude": 1.0}))


def test_sanitize_for_json_produces_postgres_compatible_json():
    df = pd.DataFrame(
        [
            {"latitude": np.nan, "longitude": 1.0},
            {"latitude": pd.NA, "nested": {"score": np.nan}},
        ]
    )
    for row in df.apply(
        lambda row: _sanitize_for_json(row.to_dict()),
        axis="columns",
    ):
        assert not NAN_TOKEN.search(to_jsonb_text(row))
