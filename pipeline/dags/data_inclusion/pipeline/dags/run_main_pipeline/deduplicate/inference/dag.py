from airflow.sdk import dag

from data_inclusion.pipeline.common import dags
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.inference import tasks


@dag(
    # not on the hour: `run_main_pipeline` then rebuilds the tables this reads
    schedule="30 3 * * *",
    **dags.common_args(use_sentry=True),
)
def shadow_deduplicate_structures():
    """Temporary: runs the deduplication out of postgres next to the pipeline.

    Its results are not used yet: `run_main_pipeline` still deduplicates with
    `processings.deduplicate`. Once the results are trusted, the task replaces
    that function in `run_main_pipeline` and this dag is removed.
    """
    tasks.int__resultats_deduplication_v1()


shadow_deduplicate_structures()
