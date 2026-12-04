from airflow.sdk import Variable, task

from data_inclusion.pipeline.dags.extract_publics import constants

ENV_VARS = {
    "ANTHROPIC_API_KEY": Variable.get("ANTHROPIC_API_KEY"),
    "MLFLOW_TRACKING_URI": Variable.get("MLFLOW_TRACKING_URI"),
    "MLFLOW_TRACKING_USERNAME": constants.MLFLOW_TRACKING_USERNAME,
    "MLFLOW_TRACKING_PASSWORD": Variable.get("MLFLOW_TRACKING_PASSWORD", ""),
    "MLFLOW_EXPERIMENT_NAME": constants.EXPERIMENT_NAME,
}


@task.virtualenv(
    requirements="requirements/tasks/requirements.txt",
    system_site_packages=False,
    venv_cache_path="/tmp/",
)
def init():
    import mlflow
    from mlflow.genai import datasets

    from data_inclusion.pipeline.dags.extract_publics import constants

    try:
        datasets.get_dataset(name=constants.DATASET_NAME)
    except mlflow.MlflowException:
        datasets.create_dataset(name=constants.DATASET_NAME)


@task.virtualenv(
    requirements="requirements/tasks/requirements.txt",
    system_site_packages=False,
    venv_cache_path="/tmp/",
    env_vars=ENV_VARS,
    # a retry would create, and pay for, another batch
    retries=0,
)
def submit_extractions(incremental: bool, limit: int | None = None) -> dict | None:
    """Create the batch extracting the new inputs, if any, up to the limit."""
    from airflow.providers.postgres.hooks import postgres

    from data_inclusion.pipeline.dags.extract_publics import (
        constants,
        extraction,
        model,
        storage,
    )

    pg_hook = postgres.PostgresHook(postgres_conn_id="pg")

    inputs = model.select_inputs(
        services_df=storage.read_services(pg_hook=pg_hook),
        existing_df=storage.read_extractions(pg_hook=pg_hook) if incremental else None,
        limit=limit,
    )

    if len(inputs) == 0:
        print("No new data, skipping.")
        return None

    return {
        "batch_id": extraction.submit(inputs=inputs),
        # what the batch was created with, whatever is deployed when it ends
        "model": constants.DEFAULT_MODEL,
        "prompt_hash": extraction.PROMPT_HASH,
    }


# runs outside of the tasks virtualenv, hence the anthropic client only
@task.sensor(
    mode="reschedule",
    poke_interval=60,
    # batches expire after 24 hours
    timeout=25 * 60 * 60,
)
def wait_for_extractions(submission: dict | None) -> bool:
    import anthropic

    if submission is None:
        return True

    client = anthropic.Anthropic(api_key=Variable.get("ANTHROPIC_API_KEY"))
    batch = client.messages.batches.retrieve(message_batch_id=submission["batch_id"])
    print(f"Batch {batch.id} is {batch.processing_status}: {batch.request_counts}")

    return batch.processing_status == "ended"


@task.virtualenv(
    requirements="requirements/tasks/requirements.txt",
    system_site_packages=False,
    venv_cache_path="/tmp/",
    env_vars=ENV_VARS,
)
def int__extracted_profiles_v1(
    incremental: bool,
    submission: dict | None,
    run_id: str | None = None,
):
    """Load the extractions of the ended batch."""
    import mlflow

    from airflow.providers.postgres.hooks import postgres

    from data_inclusion.pipeline.dags.extract_publics import (
        constants,
        extraction,
        model,
        storage,
    )

    if submission is None:
        print("No batch submitted, skipping.")
        return

    pg_hook = postgres.PostgresHook(postgres_conn_id="pg")

    extractions_df = storage.read_extractions(pg_hook=pg_hook) if incremental else None

    # the batch results only identify their input by a key: get back the inputs
    # that could have been submitted, i.e. all the remaining ones
    inputs = model.select_inputs(
        services_df=storage.read_services(pg_hook=pg_hook),
        existing_df=extractions_df,
    )

    with mlflow.context(tags={"workflow": constants.PROMPT_RUN_ALIAS}):
        extractions = extraction.collect(
            batch_id=submission["batch_id"],
            inputs=inputs,
        )

    results_df = model.int__extracted_profiles(
        extractions=extractions,
        model=submission["model"],
        prompt_hash=submission["prompt_hash"],
        run_id=run_id,
        existing_df=extractions_df,
    )

    if results_df is not None:
        print(results_df)

        storage.write_extractions(pg_hook=pg_hook, extractions_df=results_df)


@task.virtualenv(
    requirements="requirements/tasks/requirements.txt",
    system_site_packages=False,
    venv_cache_path="/tmp/",
    env_vars=ENV_VARS,
)
def eval():
    from data_inclusion.pipeline.dags.extract_publics import evaluation

    results_df = evaluation.eval()

    print(results_df)
