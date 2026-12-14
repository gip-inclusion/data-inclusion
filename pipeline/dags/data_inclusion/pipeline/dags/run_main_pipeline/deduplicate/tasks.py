from datetime import timedelta

from airflow.sdk import task


@task.virtualenv(
    requirements="requirements/tasks/requirements.txt",
    system_site_packages=False,
    venv_cache_path="/tmp/",
    # it takes minutes. a worker process that hangs must fail the run
    execution_timeout=timedelta(hours=1),
)
def int__resultats_deduplication_v1():
    """Deduplicate the structures of the `int__structures_v1` model.

    Unlike other steps, this one is not incremental: duplicates can only be
    found by looking at all the structures, so it runs on the entire dataset
    and the results table is replaced on every run.

    The table has one row per structure that has at least one duplicate. It is
    read by the `int__doublons_structures_v1` model, built right after.
    """
    import multiprocessing

    import polars as pl

    from airflow.providers.postgres.hooks import postgres

    from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate import (
        bundle,
        inference,
        preprocessing,
    )

    # dedupe scores pairs in worker processes. airflow runs this function from
    # a script without a `__main__` guard: with the default start method of
    # python 3.14 (forkserver), every worker would run the whole script again.
    # forked workers do not. this only applies to the process of this task.
    #
    # a forked worker only keeps the thread that forked it: if another thread
    # held a lock at that moment, the worker can wait for it forever. so
    # nothing that starts threads runs before the structures are deduplicated:
    # they are read without polars, which is only used to write the results.
    multiprocessing.set_start_method("fork", force=True)

    pg_hook = postgres.PostgresHook(postgres_conn_id="pg")

    # the flag is set by the geocoding, as in the marts
    flag = "_has_valid_address"
    columns = ", ".join(
        f"structures.{column}"
        for column in preprocessing.INPUT_COLUMNS
        if column != flag
    )
    rows = pg_hook.get_records(
        sql=f"""
            SELECT
                {columns},
                COALESCE(adresses.{flag}, FALSE) AS {flag}
            FROM public_intermediate.int__structures_v1 AS structures
            LEFT JOIN public_intermediate.int__adresses_v1 AS adresses
                ON structures.adresse_id = adresses.id
        """,
    )
    # in the order of the query: the flag last
    names = [
        *(column for column in preprocessing.INPUT_COLUMNS if column != flag),
        flag,
    ]
    structures = [dict(zip(names, row, strict=True)) for row in rows]

    model = bundle.load()

    results = inference.deduplicate(
        data=structures,
        matcher=model.matcher,
        exclusions=model.exclusions,
    )

    # the columns are set explicitly, so that the table is the same on every
    # run, even without results
    results_df = pl.DataFrame(
        data=results,
        schema={
            "structure_id": pl.String,
            "cluster_id": pl.String,
            "score": pl.Float64,
        },
    )

    print(
        f"{len(structures)} structures,"
        f" {results_df['cluster_id'].n_unique()} clusters,"
        f" {len(results_df)} structures with duplicates"
    )

    with pg_hook.get_sqlalchemy_engine().begin() as conn:
        results_df.write_database(
            table_name="public_intermediate.int__resultats_deduplication_v1",
            connection=conn,
            if_table_exists="replace",
        )
