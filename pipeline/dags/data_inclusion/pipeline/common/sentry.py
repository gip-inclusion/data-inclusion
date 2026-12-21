import os

import sentry_sdk
from sentry_sdk.types import Event, Hint

from airflow.sdk import Context


def before_send(event: Event, hint: Hint) -> Event:
    if (
        "exception" in event
        and "values" in event["exception"]
        and event["exception"]["values"]
    ):
        exception_str = (
            # Virtualenv tasks run in a subprocess: the original exception object is
            # not accessible. Airflow raises an `AirflowException` instead, with the
            # original exception message appended:
            # 'value': 'Process returned non-zero exit status 1.\n<original message>'
            # We keep the last line of that string.
            event["exception"]["values"][0].get("value", "exception").split("\n")[-1]
        )
        tags = event.get("tags", {})
        dag = tags.get("dag_id")
        task = tags.get("task_id")
        if dag and task:
            exception_str = f"{dag=} {task=} : {exception_str}"
        event["exception"]["values"][0]["type"] = exception_str
    return event


def init(context: Context) -> None:
    dsn = os.getenv("AIRFLOW__SENTRY__SENTRY_DSN")
    if not dsn:
        return
    if not sentry_sdk.is_initialized():
        sentry_sdk.init(
            dsn=dsn,
            release=os.getenv("AIRFLOW__SENTRY__RELEASE"),
            traces_sample_rate=float(
                os.getenv("AIRFLOW__SENTRY__TRACES_SAMPLE_RATE", "0.1")
            ),
            before_send=before_send,
            data_collection={"stack_frame_variables": {"mode": "denylist"}},
        )

    with sentry_sdk.new_scope() as scope:
        dag_id = context.get("dag").dag_id
        task_id = context.get("task_instance").task_id
        task_instance = context.get("task_instance")
        commit_sha = os.getenv("AIRFLOW__SENTRY__RELEASE", None)
        scope.set_tag("dag_id", dag_id)
        scope.set_tag("task_id", task_id)

        # Fine-tune the fingerprint to force de-grouping issues if not from
        # the same DAG
        scope.fingerprint = ["{{ default }}", dag_id]
        scope.set_context(
            "custom",
            {
                "airflow_logs_url": task_instance.log_url,
                "github_commit_url": (
                    "https://github.com/gip-inclusion/"
                    f"data-inclusion/commit/{commit_sha}"
                ),
            },
        )

        sentry_sdk.capture_exception(context.get("exception"))
        sentry_sdk.flush(timeout=5)
