import logging
import os
import subprocess
import tarfile
import tempfile
from pathlib import Path

import click
import pandas as pd
import pendulum
import pyarrow as pa
import pyarrow.parquet as pq
import s3fs
import sentry_sdk
import sqlalchemy as sqla
from sentry_sdk.integrations.logging import LoggingIntegration
from sqlalchemy.dialects.postgresql import ARRAY

from data_inclusion.api import auth
from data_inclusion.api.analytics.models import ANALYTICS_EVENTS_TABLES
from data_inclusion.api.config import settings
from data_inclusion.api.core import db
from data_inclusion.api.decoupage_administratif.commands import import_communes
from data_inclusion.api.inclusion_data.commands import load
from data_inclusion.api.inclusion_schema.commands import seed

logger = logging.getLogger(__name__)

ANALYTICS_EXPORT_CHUNK_SIZE = 10_000

sentry_sdk.init(
    dsn=settings.SENTRY_DSN,
    environment=settings.ENV,
    integrations=[LoggingIntegration(level=None, event_level=logging.ERROR)],
)


@click.group()
@click.version_option()
@click.option("--verbose", "-v", count=True)
@click.pass_context
def cli(ctx: click.Context, verbose: int):
    """api management commands"""
    logging.basicConfig(level=[logging.INFO, logging.INFO, logging.DEBUG][verbose])

    if ctx.obj is None:
        ctx.obj = ctx.with_resource(db.SessionLocal())


@cli.command(name="generate-token")
@click.argument("email", type=click.STRING)
@click.option(
    "--scope",
    "scopes",
    multiple=True,
    help="Add a scope to the token (can be used multiple times, defaults to 'api')",
)
@click.option(
    "--allowed-host",
    "allowed_hosts",
    multiple=True,
    help="Add an allowed host for widget tokens (can be used multiple times)",
)
@click.option(
    "--expires-in",
    type=click.IntRange(min=1),
    metavar="DAYS",
    help="Expire the token after this number of days (default: 5 years)",
)
def _generate_token_for_user(
    email: str,
    scopes: list[str],
    allowed_hosts: list[str],
    expires_in: int | None,
):
    """Generate a token associated with the given email.

    Scopes are `api`, `admin` and `widget`. Without `--scope`, the token gets
    the `widget` scope if `--allowed-host` is given, `api` otherwise.

    \b
    Examples:
        # basic token
        data-inclusion-api generate-token user@example.com
        # admin token (explicit scopes replace the default)
        data-inclusion-api generate-token admin@example.com --scope api --scope admin
        # widget token for a given host (or "*" for all hosts)
        data-inclusion-api generate-token widget@example.com --allowed-host example.com
        # token expiring after 30 days
        data-inclusion-api generate-token user@example.com --expires-in 30
    """
    scopes_list = list(scopes) if scopes else None
    allowed_hosts_list = list(allowed_hosts) if allowed_hosts else None
    click.echo(
        auth.create_access_token(
            subject=email,
            scopes=scopes_list,
            allowed_hosts=allowed_hosts_list,
            expires_in_days=expires_in,
        )
    )


def get_path(value: str | None) -> Path:
    """Get a valid local path to the target dataset."""

    if value is not None and Path(value).exists():
        return Path(value).absolute()

    s3fs_client = s3fs.S3FileSystem(
        endpoint_url=settings.AWS_ENDPOINT_URL,
        key=settings.AWS_ACCESS_KEY_ID,
        secret=settings.AWS_SECRET_ACCESS_KEY,
    )

    if value is None:
        value = str(Path(settings.DATALAKE_BUCKET_NAME) / "data" / "marts")
        value = sorted(s3fs_client.ls(value))[-1]  # latest day
        value = sorted(s3fs_client.ls(value))[-1]  # latest run
        value = str(Path(value) / "v1")

        logger.info(f"Using {value}")

    if value.startswith(settings.DATALAKE_BUCKET_NAME):
        if not s3fs_client.exists(value):
            raise ValueError(f"Path does not exist in S3: {value}")

        tmpdir = tempfile.TemporaryDirectory(delete=False)
        local_path = Path(tmpdir.name) / value
        s3fs_client.get(value, str(local_path), recursive=True)
        return local_path

    raise ValueError(
        f"""Path must be a local path or start with
        the bucket name: {settings.DATALAKE_BUCKET_NAME}"""
    )


@sentry_sdk.monitor(
    monitor_slug="load-inclusion-data",
    monitor_config={
        "schedule": {"type": "crontab", "value": "30 5-22 * * *"},
        "checkin_margin": 60,
        "max_runtime": 60,
        "failure_issue_threshold": 1,
        "recovery_threshold": 1,
        "timezone": "Europe/Paris",
    },
)
@cli.command(name="load-inclusion-data")
@click.option(
    "--path",
    callback=lambda ctx, param, value: get_path(value),
)
@click.pass_obj
def _load_inclusion_data(db_session, path: Path):
    load(db_session=db_session, path=path)

    # if the dataset has been downloaded from s3
    if tempfile.gettempdir() in path.parents:
        path.rmdir()


@cli.command(name="seed-schema")
@click.pass_obj
def _seed_schema(db_session):
    seed(db_session)


def columns_from(table: str):
    fields = []
    for column in db.Base.metadata.tables[table].columns:
        sql_type = column.type
        # arrays & dicts
        if isinstance(sql_type, sqla.TypeDecorator):
            sql_type = sql_type.impl
        if isinstance(sql_type, ARRAY):
            arrow_type = pa.list_(pa.string())
        elif isinstance(sql_type, sqla.Boolean):
            arrow_type = pa.bool_()
        elif isinstance(sql_type, sqla.Integer):
            arrow_type = pa.int64()
        elif isinstance(sql_type, sqla.Float):
            arrow_type = pa.float64()
        elif isinstance(sql_type, sqla.DateTime):
            arrow_type = pa.timestamp("us", tz="UTC")
        else:
            arrow_type = pa.string()
        fields.append((column.name, arrow_type))
    return fields


def stream_table_to_parquet(engine: sqla.Engine, table: str, path: Path) -> int:
    schema = pa.schema(columns_from(table))
    row_count = 0
    writer = pq.ParquetWriter(path, schema)
    try:
        with engine.connect().execution_options(stream_results=True) as conn:
            for chunk in pd.read_sql(
                sqla.text(f"SELECT * FROM {table}"),
                conn,
                chunksize=ANALYTICS_EXPORT_CHUNK_SIZE,
            ):
                if chunk.empty:
                    continue
                chunk["id"] = chunk["id"].astype(str).where(chunk["id"].notna())
                writer.write_table(
                    pa.Table.from_pandas(
                        chunk,
                        schema=schema,
                        preserve_index=False,
                    )
                )
                row_count += len(chunk)
    finally:
        writer.close()
    return row_count


@sentry_sdk.monitor(
    monitor_slug="export-analytics",
    monitor_config={
        "schedule": {"type": "crontab", "value": "45 2 * * *"},
        "checkin_margin": 60,
        "max_runtime": 60,
        "failure_issue_threshold": 1,
        "recovery_threshold": 1,
        "timezone": "Europe/Paris",
    },
)
@cli.command(name="export-analytics")
def _export_analytics():
    if (stack := os.environ.get("STACK")) is not None and stack.startswith("scalingo"):
        subprocess.run("dbclient-fetcher pgsql", shell=True, check=True)

    engine = sqla.create_engine(settings.DATABASE_URL)
    s3fs_client = s3fs.S3FileSystem()

    with tempfile.TemporaryDirectory() as tmpdir:
        os.chdir(tmpdir)
        for table in ANALYTICS_EVENTS_TABLES:
            rows = stream_table_to_parquet(engine, table, Path(f"{table}.parquet"))
            logger.info(f"Exported {table} ({rows} rows)")

        archive_filename = "analytics.tar.gz"
        with tarfile.open(archive_filename, "w:gz") as tar:
            for table in ANALYTICS_EVENTS_TABLES:
                tar.add(f"{table}.parquet")

        key = str(
            Path(settings.DATALAKE_BUCKET_NAME)
            / "data"
            / "api"
            / pendulum.now().date().isoformat()
            / pendulum.now().isoformat()
            / archive_filename
        )
        logger.info(f"Storing to {key}")
        s3fs_client.put_file(str(archive_filename), key)


@cli.command(name="import-communes")
def _import_communes():
    """Import the communes from the Decoupage Administratif API"""
    import_communes()


if __name__ == "__main__":
    cli()


@sentry_sdk.monitor(
    monitor_slug="truncate-analytics",
    monitor_config={
        "schedule": {"type": "crontab", "value": "0 0 * * *"},
        "checkin_margin": 60,
        "max_runtime": 60,
        "failure_issue_threshold": 1,
        "recovery_threshold": 1,
        "timezone": "Europe/Paris",
    },
)
@cli.command(name="truncate-analytics")
def _truncate_analytics():
    for table in ANALYTICS_EVENTS_TABLES:
        with db.SessionLocal() as db_session:
            rows_deleted = db_session.execute(
                sqla.text(
                    f"DELETE FROM {table} "
                    "WHERE created_at < NOW() - INTERVAL '13 months';"
                )
            )
            logger.info(f"Deleted {rows_deleted.rowcount} rows from {table}")
            db_session.commit()
