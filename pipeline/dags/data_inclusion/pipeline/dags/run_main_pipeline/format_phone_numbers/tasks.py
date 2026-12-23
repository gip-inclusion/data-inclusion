from airflow.sdk import task


@task.virtualenv(
    requirements="requirements/tasks/requirements.txt",
    system_site_packages=False,
    venv_cache_path="/tmp/",
)
def int__telephones_v1():
    """Format the phone numbers of the structures and contacts.

    This only reads and saves: the logic is in `formatting`.

    This is not incremental: every distinct value is formatted on every run and
    the table is replaced, so that a change of the rules or of the phonenumbers
    library applies at once.

    The table has one row per distinct value given by the providers. It is read
    by the `int__contacts_v1` and `int__structures_v1` models.
    """
    import polars as pl

    from airflow.providers.postgres.hooks import postgres

    from data_inclusion.pipeline.dags.run_main_pipeline.format_phone_numbers import (
        formatting,
    )

    pg_hook = postgres.PostgresHook(postgres_conn_id="pg")

    # UNION makes the values distinct: the models join on them
    rows = pg_hook.get_records(
        sql="""
            SELECT telephone FROM public_intermediate.int__union_structures_v1
            UNION
            SELECT telephone FROM public_intermediate.int__union_contacts_v1
        """,
    )
    values = [value for (value,) in rows if value is not None]

    # the types are set explicitly: a column can be empty
    results_df = pl.DataFrame(
        data=formatting.format_phone_numbers(values=values),
        schema={
            "input_telephone": pl.String,
            "telephone": pl.String,
            "is_french_mobile": pl.Boolean,
        },
    )

    # no phone number is logged
    print(
        f"{len(results_df)} distinct values,"
        f" {results_df['telephone'].null_count()} rejected,"
        f" {results_df['is_french_mobile'].sum()} french mobiles"
    )

    with pg_hook.get_sqlalchemy_engine().begin() as conn:
        results_df.write_database(
            table_name="public_intermediate.int__telephones_v1",
            connection=conn,
            if_table_exists="replace",
        )
