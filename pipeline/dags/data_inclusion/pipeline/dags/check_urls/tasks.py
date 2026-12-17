from airflow.sdk import task


@task.virtualenv(
    requirements="requirements/tasks/requirements.txt",
    system_site_packages=False,
    venv_cache_path="/tmp/",
)
def int__resultats_urls_v1():
    """Check the URLs of the structures and services that are due.

    This only reads and saves: the logic is in `runner.run`.

    The results table has one row per URL, those that are no longer given
    included for a while, and is replaced by each run. It is read
    by the `int__urls_verifiees_v1` model, which decides what to publish. When the
    run fails, the table is left as it was.
    """
    import dataclasses
    import datetime
    import os

    import polars as pl
    import sqlalchemy as sa

    from airflow.providers.postgres.hooks import postgres

    from data_inclusion.pipeline.dags.check_urls import runner, scheduling

    pg_hook = postgres.PostgresHook(postgres_conn_id="pg")
    engine = pg_hook.get_sqlalchemy_engine()

    # not from `int__union_urls_v1`, which also has `lien_source`
    rows = pg_hook.get_records(
        sql="""
            SELECT site_web FROM public_intermediate.int__union_structures_v1
            UNION
            SELECT accessibilite_lieu FROM public_intermediate.int__union_structures_v1
            UNION
            SELECT lien_mobilisation FROM public_intermediate.int__union_services_v1
        """,
    )
    urls = [url for (url,) in rows if url is not None]

    known_states = []
    # it does not exist on the first run
    if sa.inspect(engine).has_table(
        "int__resultats_urls_v1", schema="public_intermediate"
    ):
        known_states_df = pg_hook.get_df(
            sql="SELECT * FROM public_intermediate.int__resultats_urls_v1",
            df_type="polars",
            infer_schema_length=None,
        )
        known_states = [
            scheduling.UrlState(**row) for row in known_states_df.to_dicts()
        ]

    states, summary = runner.run(
        urls=urls,
        known_states=known_states,
        now=datetime.datetime.now(tz=datetime.UTC),
        # separated by spaces
        probe_urls=(
            os.environ.get("CHECK_URLS_PROBE_URLS", "").split() or runner.PROBE_URLS
        ),
    )
    print(summary)

    # the types are set explicitly: a column can be empty
    states_df = pl.DataFrame(
        data=[dataclasses.asdict(state) for state in states],
        schema={
            "input_url": pl.String,
            "cleaned_url": pl.String,
            "resolved_url": pl.String,
            "final_url": pl.String,
            "status_code": pl.Int64,
            "error": pl.String,
            "certificate_error": pl.String,
            "last_checked_at": pl.Datetime(time_zone="UTC"),
            "last_success_at": pl.Datetime(time_zone="UTC"),
            "first_failure_at": pl.Datetime(time_zone="UTC"),
            "failure_count": pl.Int64,
            "last_seen_at": pl.Datetime(time_zone="UTC"),
        },
    )

    with engine.begin() as conn:
        states_df.write_database(
            table_name="public_intermediate.int__resultats_urls_v1",
            connection=conn,
            if_table_exists="replace",
        )
