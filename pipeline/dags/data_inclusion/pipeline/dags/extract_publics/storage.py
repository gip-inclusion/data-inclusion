import json

import polars as pl
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from airflow.providers.postgres.hooks import postgres

SCHEMA = "public_intermediate"
TABLE = "int__extracted_profiles_v1"


def read_services(pg_hook: postgres.PostgresHook) -> pl.DataFrame:
    return pg_hook.get_df(
        sql="""
            SELECT publics_precisions
            FROM public_intermediate.int__union_services_v1
        """,
        df_type="polars",
        infer_schema_length=None,
    )


def read_extractions(pg_hook: postgres.PostgresHook) -> pl.DataFrame | None:
    """Return the existing extractions, if any.

    A missing table or one with a former layout is to be rebuilt from scratch.
    """
    inspector = sa.inspect(pg_hook.get_sqlalchemy_engine())

    if not inspector.has_table(table_name=TABLE, schema=SCHEMA):
        return None

    columns = inspector.get_columns(table_name=TABLE, schema=SCHEMA)
    if "output__profils" not in {column["name"] for column in columns}:
        return None

    extractions_df = pg_hook.get_df(
        sql="""
            SELECT
                input__publics_precisions,
                output__profils::TEXT AS "output__profils",
                extracted_at,
                model,
                prompt_hash,
                run_id
            FROM public_intermediate.int__extracted_profiles_v1
        """,
        df_type="polars",
        infer_schema_length=None,
    )

    # read as text: polars would otherwise pad the profiles with null keys
    return extractions_df.with_columns(
        pl.Series(
            name="output__profils",
            values=[
                json.loads(profils) for profils in extractions_df["output__profils"]
            ],
            dtype=pl.Object,
        )
    )


def write_extractions(
    pg_hook: postgres.PostgresHook,
    extractions_df: pl.DataFrame,
) -> None:
    with pg_hook.get_sqlalchemy_engine().begin() as conn:
        extractions_df.write_database(
            table_name=f"{SCHEMA}.{TABLE}",
            connection=conn,
            if_table_exists="replace",
            engine_options={"dtype": {"output__profils": postgresql.JSONB}},
        )
