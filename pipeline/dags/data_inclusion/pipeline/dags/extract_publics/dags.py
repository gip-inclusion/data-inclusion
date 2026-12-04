from airflow.sdk import chain, dag

from data_inclusion.pipeline.common import dags
from data_inclusion.pipeline.dags.extract_publics import tasks

# TODO: remove this arbitrary limit
# There is currently too many inputs to process at once, which might be too costly
# Incremental runs process the remaining inputs.
EXTRACTIONS_LIMIT = 500


@dag(
    schedule=None,
    **dags.common_args(use_sentry=True),
)
def eval_profiles_extractions():
    chain(
        tasks.init(),
        tasks.eval(),
    )


@dag(
    schedule=None,
    **dags.common_args(use_sentry=True),
)
def refresh_profiles_extractions():
    submission = tasks.submit_extractions(
        incremental=True,
        limit=EXTRACTIONS_LIMIT,
    )

    chain(
        tasks.init(),
        submission,
        tasks.wait_for_extractions(submission=submission),
        tasks.int__extracted_profiles_v1(incremental=True, submission=submission),
    )


eval_profiles_extractions()
refresh_profiles_extractions()
