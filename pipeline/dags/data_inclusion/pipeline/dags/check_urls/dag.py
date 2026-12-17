from airflow.sdk import chain, dag

from data_inclusion.pipeline.common import dags, dbt
from data_inclusion.pipeline.dags.check_urls import tasks


@dag(
    schedule="@hourly",
    **dags.common_args(use_sentry=True),
)
def check_urls():
    """Check the links of the structures and services.

    For now this shadows the check made by `run_main_pipeline` (`int__urls_v1`):
    nothing in the marts depends on it.
    """
    chain(
        tasks.int__resultats_urls_v1(),
        dbt.dbt_task.override(task_id="int__urls_verifiees_v1")(
            command="build",
            select="int__urls_verifiees_v1",
        ),
    )


check_urls()
