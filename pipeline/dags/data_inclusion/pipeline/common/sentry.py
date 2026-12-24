import functools
import os

import sentry_sdk
from sentry_sdk.types import Event, Hint

from airflow.providers.standard.operators.python import PythonVirtualenvOperator
from airflow.sdk import Context

GITHUB_REPOSITORY_URL = "https://github.com/gip-inclusion/data-inclusion"

# first line of the exception raised by airflow when a virtualenv task fails
SUBPROCESS_FAILURE_PREFIX = "Process returned non-zero exit status"

# failure of a task killed or timed out: airflow gives no exception object
NO_EXCEPTION = "task failed without an exception"

# Sentry drops the events that are too large (1 MB), without any error on our side.
# The sdk does not truncate messages, and some are huge: sqlalchemy errors hold
# the whole statement, e.g. several MB for a multi-row insert.
MAX_MESSAGE_LENGTH = 8_000
TRUNCATED_SUFFIX = "... (truncated)"


def truncate(message: str) -> str:
    """Keep the start of a message: the kind of error, before its details."""
    if len(message) <= MAX_MESSAGE_LENGTH:
        return message
    return message[: MAX_MESSAGE_LENGTH - len(TRUNCATED_SUFFIX)] + TRUNCATED_SUFFIX


def raised_exception(event: Event) -> dict | None:
    """The exception raised by the task: the last one of the chain, if any."""
    exceptions = event.get("exception", {}).get("values") or []
    return exceptions[-1] if exceptions else None


def clean_subprocess_message(event: Event, hint: Hint) -> Event:
    """Event processor keeping the original message of a failed virtualenv task.

    Virtualenv tasks run in a subprocess: the original exception object is not
    accessible. Airflow raises an `AirflowException` instead, with the original
    exception message appended:

        Process returned non-zero exit status 1.\\n<original message>

    The first line is the same for every failure: it is dropped.
    """
    exception = raised_exception(event=event)
    if exception is None:
        return event
    value = exception.get("value") or ""
    # a virtualenv task can fail otherwise, e.g. before the subprocess starts
    if value.startswith(SUBPROCESS_FAILURE_PREFIX):
        exception["value"] = value.split("\n", 1)[-1]
    return event


def truncate_messages(event: Event, hint: Hint) -> Event:
    """Event processor keeping the event small enough to be accepted by sentry.

    All the exceptions of the chain are truncated: a cause can be as large as
    the exception raised by the task.
    """
    for exception in event.get("exception", {}).get("values") or []:
        if isinstance(exception.get("value"), str):
            exception["value"] = truncate(message=exception["value"])
    return event


def issue_title(dag_id: str, task_id: str, description: str | None) -> str:
    """Title of the issue in sentry, shared by all the reports of a failed task."""
    return f"{dag_id}.{task_id} : {description}"


def rename_event(event: Event, hint: Hint, *, dag_id: str, task_id: str) -> Event:
    """Event processor naming the exception of a failed task after that task.

    The type of the exception is the title of the issue in sentry.
    """
    exception = raised_exception(event=event)
    if exception is not None:
        exception["type"] = issue_title(
            dag_id=dag_id,
            task_id=task_id,
            description=exception.get("type"),
        )
    return event


def github_commit_url() -> str | None:
    """Link to the deployed commit, the release being its sha."""
    commit_sha = os.getenv("AIRFLOW__SENTRY__RELEASE")
    if not commit_sha:
        return None
    return f"{GITHUB_REPOSITORY_URL}/commit/{commit_sha}"


def client_options(dsn: str) -> dict:
    """Options of the sentry client reporting the failed tasks."""
    return {
        "dsn": dsn,
        "release": os.getenv("AIRFLOW__SENTRY__RELEASE"),
        "environment": os.getenv("AIRFLOW_VAR_ENVIRONMENT"),
        # Local variables are not sent: for virtualenv tasks, the frames are
        # the ones of airflow, holding the task arguments and the environment.
        "data_collection": {"stack_frame_variables": False},
    }


def report_task_failure(context: Context) -> None:
    """Report a failed task to sentry.

    To be used as the `on_failure_callback` of a task: airflow calls it once the
    task has failed for good, with the context of the task. See `dags.common_args`.

    Not called by airflow when the process of the task is killed (e.g. out of
    memory): such a failure is not reported.
    """
    dsn = os.getenv("AIRFLOW__SENTRY__SENTRY_DSN")
    if not dsn:
        return
    if not sentry_sdk.is_initialized():
        sentry_sdk.init(**client_options(dsn=dsn))

    with sentry_sdk.new_scope() as scope:
        dag_id = context.get("dag").dag_id
        task_id = context.get("task_instance").task_id
        task_instance = context.get("task_instance")

        scope.set_tag("dag_id", dag_id)
        scope.set_tag("task_id", task_id)
        scope.set_context(
            "custom",
            {
                "airflow_logs_url": task_instance.log_url,
                "github_commit_url": github_commit_url(),
            },
        )
        # Processors are scoped to this report: they work whoever initialized the
        # sdk, and leave the events captured elsewhere untouched.
        if isinstance(context.get("task"), PythonVirtualenvOperator):
            scope.add_event_processor(clean_subprocess_message)
        scope.add_event_processor(truncate_messages)
        scope.add_event_processor(
            functools.partial(rename_event, dag_id=dag_id, task_id=task_id)
        )

        exception = context.get("exception")
        if isinstance(exception, BaseException):
            # the task raised: for a virtualenv task, always `AirflowException`
            failure_type = type(exception).__name__
        else:
            # the task was killed or timed out: airflow gives no exception object
            failure_type = NO_EXCEPTION

        # one issue per task and type of failure
        scope.fingerprint = [dag_id, task_id, failure_type]

        if isinstance(exception, BaseException):
            # reported with its stack trace
            sentry_sdk.capture_exception(exception)
        else:
            # reported as a message: airflow gives nothing, or a string at best
            reason = truncate(message=str(exception or NO_EXCEPTION))
            sentry_sdk.capture_message(
                issue_title(dag_id=dag_id, task_id=task_id, description=reason),
                level="error",
            )
        sentry_sdk.flush(timeout=5)
