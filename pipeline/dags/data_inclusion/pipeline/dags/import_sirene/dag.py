from airflow.sdk import chain, dag, task

from data_inclusion.pipeline.common import dags, dbt, tasks
from data_inclusion.pipeline.dags.import_sirene import constants


@task.virtualenv(
    requirements="requirements/tasks/requirements.txt",
    system_site_packages=False,
    venv_cache_path="/tmp/",
)
def import_file(url: str, schema: str, table: str, columns: list[str]):
    import shutil
    import tempfile
    import urllib.request

    import pandas as pd
    from pyarrow import parquet

    from airflow.providers.postgres.hooks import postgres

    pg_hook = postgres.PostgresHook(postgres_conn_id="pg")

    # The files are too large to fit in memory: the file is downloaded to disk,
    # then read and inserted batch by batch.
    with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp_file:
        # the timeout applies to each read, so that a stalled download fails
        with urllib.request.urlopen(url=url, timeout=60) as response:
            shutil.copyfileobj(fsrc=response, fdst=tmp_file)
        tmp_file.flush()

        batches = parquet.ParquetFile(tmp_file.name).iter_batches(
            batch_size=50_000,
            columns=columns,
        )

        with pg_hook.get_sqlalchemy_engine().begin() as conn:
            for i, batch in enumerate(batches):
                # arrow dtypes keep the column types stable across batches,
                # whatever the values (e.g. a batch with only nulls)
                batch.to_pandas(types_mapper=pd.ArrowDtype).to_sql(
                    schema=schema,
                    name=table,
                    con=conn,
                    if_exists="replace" if i == 0 else "append",
                    index=False,
                )


# This dag should run during the night
# Based on the historic of publications on data.gouv.fr,
# the data is usually updated in the first week of the month.
EVERY_MONTH_ON_THE_10TH_AT_10_30_PM = "30 22 10 * *"


@dag(
    schedule=EVERY_MONTH_ON_THE_10TH_AT_10_30_PM,
    max_active_tasks=1,
    **dags.common_args(),
)
def import_sirene():
    dbt_build_staging = dbt.dbt_task.override(
        task_id="dbt_build_staging",
    )(
        command="build",
        select="path:models/staging/sirene",
    )

    schema = "sirene"

    chain(
        tasks.create_schema(name=schema),
        [
            import_file.override(task_id=f"import_{table}")(
                url=file["url"],
                schema=schema,
                table=table,
                columns=file["columns"],
            )
            for table, file in constants.FILES.items()
        ],
        dbt_build_staging,
    )


import_sirene()
