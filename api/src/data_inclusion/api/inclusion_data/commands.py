import json
import logging
from pathlib import Path

import fsspec
import numpy as np
import polars as pl
import sqlalchemy as sqla
from sqlalchemy import orm

from data_inclusion.api.decoupage_administratif.models import Commune
from data_inclusion.api.inclusion_data import models
from data_inclusion.api.inclusion_data.services import (
    build_search_index,
    build_thematique_aliases,
)
from data_inclusion.api.valideur import services
from data_inclusion.schema import v1

logger = logging.getLogger(__name__)

# Pointer to the latest complete dataset, written by the pipeline once all the
# files of a run have been uploaded. Its content is `{"path": "<key>"}`.
#
# It lives in a `0000-00-00` directory, next to the day directories (`2026-12-20`,
# etc.) : `data/marts/` keeps containing nothing but date-like directories, and this
# one sorts *before* all the others, so that clients listing the days are not affected.
LATEST_KEY = "data/marts/0000-00-00/latest.json"


def get_latest_dataset(fs: fsspec.AbstractFileSystem, bucket_name: str) -> str:
    """Return the path to the latest complete dataset.

    Datasets are laid out as `<bucket_name>/data/marts/<day>/<run>/v1/<file>`.

    The pipeline uploads the files of a run one after the other, so the latest
    run is incomplete while it is being exported. The pipeline therefore
    publishes a pointer to the latest complete run, which is read here.
    """
    pointer = json.loads(fs.cat_file(f"{bucket_name}/{LATEST_KEY}"))

    return f"{bucket_name}/{pointer['path']}/v1"


def prepare_load(
    cities_df: pl.DataFrame,
    structures_df: pl.DataFrame,
    services_df: pl.DataFrame,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    if structures_df.is_empty():
        raise ValueError("Structures list is empty.")

    if services_df.is_empty():
        raise ValueError("Services list is empty.")

    # remove closed structures according to sirene
    structures_df = structures_df.filter(~pl.col("_is_closed"))
    # drop unknown city codes; null is allowed (e.g. fully remote services)
    city_codes = cities_df.get_column("code").implode()
    structures_df = structures_df.filter(
        pl.col("code_insee").is_null() | pl.col("code_insee").is_in(city_codes)
    )
    # remove structures with validation errors
    structures_df = structures_df.join(
        other=pl.DataFrame(
            data=(
                row_dict["id"]
                for row_dict in structures_df.iter_rows(named=True)
                for _ in services.list_errors(model=v1.Structure, data=[{**row_dict}])
            ),
            schema={"structure_id": pl.String},
        ),
        left_on="id",
        right_on="structure_id",
        how="anti",
    )
    # exclude orphaned services
    services_df = services_df.join(
        other=structures_df,
        left_on="structure_id",
        right_on="id",
        how="semi",
    )
    # unknown city codes are dropped; null code_insee is kept only for
    # non-presentiel services (e.g. fully remote / a-distance)
    is_presentiel = (
        pl.col("modes_accueil")
        .cast(pl.List(pl.String), strict=False)
        .fill_null([])
        .list.contains(v1.ModeAccueil.EN_PRESENTIEL.value)
    )
    services_df = services_df.filter(
        pl.col("code_insee").is_in(city_codes)
        | (pl.col("code_insee").is_null() & ~is_presentiel)
    )
    # remove services with validation errors
    services_df = services_df.join(
        other=pl.from_dicts(
            data=(
                row_dict["id"]
                for row_dict in services_df.iter_rows(named=True)
                for _ in services.list_errors(model=v1.Service, data=[{**row_dict}])
            ),
            schema={"service_id": pl.String},
        ),
        left_on="id",
        right_on="service_id",
        how="anti",
    )
    # compute quality score for structures
    # as the average of their services quality scores
    structures_df = structures_df.join(
        other=structures_df.join(
            other=services_df.select(["structure_id", "score_qualite"]),
            left_on="id",
            right_on="structure_id",
            how="left",
        )
        .group_by("id")
        .agg(
            score_qualite=pl.col("score_qualite").mean().round(2).fill_null(0.0),
        ),
        on="id",
        how="left",
    )
    return structures_df, services_df


setup_sql = """
    -- prevent this transaction from lasting too long
    -- it will fail rather than blocking other transactions
    SET LOCAL lock_timeout = '5s';

    DROP SCHEMA IF EXISTS load_tmp CASCADE;
    DROP SCHEMA IF EXISTS load_old CASCADE;

    CREATE SCHEMA load_tmp;
    CREATE SCHEMA load_old;

    CREATE TABLE load_tmp.api__structures_v1 (LIKE public.api__structures_v1 INCLUDING ALL);
    CREATE TABLE load_tmp.api__services_v1   (LIKE public.api__services_v1   INCLUDING ALL);
"""  # noqa: E501

swap_sql = """
    -- prevent this transaction from lasting too long
    -- it will fail rather than blocking other transactions
    SET LOCAL lock_timeout = '5s';

    -- drop foreign keys that point to one of the old tables
    ALTER TABLE public.api__services_v1
        DROP CONSTRAINT fk_api__services_v1__structure_id__api__structures_v1;

    -- swap both structures and services tables
    -- using SET SCHEMA over RENAME in order to keep indexes names consistent
    -- with the sqlalchemy models managed by alembic
    ALTER TABLE public.api__structures_v1      SET SCHEMA load_old;
    ALTER TABLE public.api__services_v1        SET SCHEMA load_old;
    ALTER TABLE load_tmp.api__structures_v1    SET SCHEMA public;
    ALTER TABLE load_tmp.api__services_v1      SET SCHEMA public;

    -- recreate foreign keys that point to the new tables
    ALTER TABLE public.api__services_v1
        ADD CONSTRAINT fk_api__services_v1__structure_id__api__structures_v1
        FOREIGN KEY (structure_id)
        REFERENCES public.api__structures_v1 (id)
        ON DELETE CASCADE;
"""


def apply_load(
    engine: sqla.Engine,
    structures_df: pl.DataFrame,
    services_df: pl.DataFrame,
):
    with engine.connect() as conn:
        logger.info("Setting up staging tables...")
        conn.execute(sqla.text(setup_sql))
        conn.commit()

        logger.info("Loading data into staging tables...")
        for model, df in [
            (models.Structure, structures_df),
            (models.Service, services_df),
        ]:
            # compute the list of columns to insert
            # ignoring server computed columns
            columns_list = [
                c
                for c in model.__table__.columns
                if c.server_default is None
                and c.name
                not in ["cluster_best_duplicate", "doublons", "search_vector"]
            ]

            df = df.to_pandas().replace({np.nan: None})

            # decode arbitrary json data with pandas
            # polars doesn't support this
            if "_extra" in df.columns:
                df = df.assign(
                    extra=df["_extra"].apply(
                        lambda x: json.loads(x) if x is not None else None
                    )
                )

            df = df.sort_values(by="id", ascending=True)
            df = df[[c.name for c in columns_list]]
            df.to_sql(
                name=model.__tablename__,
                schema="load_tmp",
                con=conn,
                if_exists="append",
                index=False,
                dtype={column.name: column.type for column in columns_list},
            )
        conn.commit()

        # Analyze before swapping to have accurate statistics right away
        logger.info("Analyzing staging tables...")
        conn.execute(sqla.text("ANALYZE load_tmp.api__structures_v1"))
        conn.execute(sqla.text("ANALYZE load_tmp.api__services_v1"))
        conn.commit()

        # The following requires an exclusive lock (because of the swap).
        # Keep it minimal and commit right after !
        logger.info("Swapping staging tables with production tables...")
        conn.execute(sqla.text(swap_sql))
        conn.commit()

        structures_count = conn.execute(
            sqla.select(sqla.func.count()).select_from(models.Structure)
        )
        services_count = conn.execute(
            sqla.select(sqla.func.count()).select_from(models.Service)
        )
        logger.info(f"{structures_count.scalar()} structures loaded.")
        logger.info(f"{services_count.scalar()} services loaded.")

    logger.info("Vacuuming...")
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
        for model in [models.Structure, models.Service]:
            connection.execute(sqla.text(f"VACUUM ANALYZE {model.__tablename__}"))


def load(db_session: orm.Session, path: Path):
    # use engine for fine-grained control over transactions
    engine = db_session.get_bind().engine

    structures_df = pl.read_parquet(path / "structures.parquet")
    services_df = pl.read_parquet(path / "services.parquet")

    with engine.connect() as conn:
        cities_df = pl.read_database(sqla.select(Commune.code), connection=conn)

    structures_df, services_df = prepare_load(
        cities_df=cities_df,
        structures_df=structures_df,
        services_df=services_df,
    )

    apply_load(
        engine=engine,
        structures_df=structures_df,
        services_df=services_df,
    )

    build_thematique_aliases(db_session=db_session)
    build_search_index(db_session=db_session)
