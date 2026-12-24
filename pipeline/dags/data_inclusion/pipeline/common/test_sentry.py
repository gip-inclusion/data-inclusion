import copy
import json
from types import SimpleNamespace
from typing import cast

import pytest
import sentry_sdk
from sentry_sdk.envelope import Envelope
from sentry_sdk.transport import Transport
from sentry_sdk.types import Event

from airflow.providers.standard.operators.python import (
    PythonOperator,
    PythonVirtualenvOperator,
)
from airflow.sdk import BaseOperator, Context
from airflow.sdk.exceptions import AirflowException

from data_inclusion.pipeline.common import sentry

DSN = "https://public@sentry.invalid/1"


@pytest.fixture
def sent_events(monkeypatch):
    """Events the sdk sends, captured by a transport instead of the network."""
    events = []

    class CapturingTransport(Transport):
        def capture_envelope(self, envelope: Envelope) -> None:
            events.extend(
                item.payload.json for item in envelope.items if item.type == "event"
            )

    client = sentry_sdk.Client(
        **sentry.client_options(dsn=DSN),
        transport=CapturingTransport,
        # keep the test process free of the sdk global patches
        default_integrations=False,
        auto_enabling_integrations=False,
    )
    monkeypatch.setenv("AIRFLOW__SENTRY__SENTRY_DSN", DSN)
    with sentry_sdk.isolation_scope() as scope:
        scope.set_client(client)
        yield events
    client.close()


def some_callable():
    pass


def make_context(
    exception: BaseException | str | None,
    task: BaseOperator | None = None,
) -> Context:
    return cast(
        "Context",
        {
            "dag": SimpleNamespace(dag_id="some_dag"),
            "task": task or PythonOperator(task_id="t", python_callable=some_callable),
            "task_instance": SimpleNamespace(
                task_id="some_task",
                log_url="http://airflow/some_log",
            ),
            "exception": exception,
        },
    )


def make_event(exceptions: list[dict[str, str]]) -> Event:
    return {"exception": {"values": exceptions}}


def rename_event(event: Event) -> Event:
    return sentry.rename_event(
        event=event,
        hint={},
        dag_id="some_dag",
        task_id="some_task",
    )


SUBPROCESS_MESSAGE = "Process returned non-zero exit status 1.\nfirst line\nsecond line"


def test_clean_subprocess_message_keeps_the_original_message():
    event = sentry.clean_subprocess_message(
        event=make_event(
            exceptions=[{"type": "AirflowException", "value": SUBPROCESS_MESSAGE}]
        ),
        hint={},
    )

    assert event == make_event(
        exceptions=[{"type": "AirflowException", "value": "first line\nsecond line"}]
    )


@pytest.mark.parametrize(
    "event",
    [
        pytest.param(
            make_event(exceptions=[{"type": "AirflowException", "value": "other"}]),
            id="other message",
        ),
        pytest.param({"message": "hello"}, id="no exception"),
    ],
)
def test_clean_subprocess_message_keeps_other_events(event):
    expected = copy.deepcopy(event)

    assert sentry.clean_subprocess_message(event=event, hint={}) == expected


def test_truncate_messages_truncates_all_the_exceptions_of_a_chain():
    huge = "some error " + "x" * sentry.MAX_MESSAGE_LENGTH

    event = sentry.truncate_messages(
        event=make_event(
            exceptions=[
                {"type": "KeyError", "value": huge},
                {"type": "ValueError", "value": huge},
            ]
        ),
        hint={},
    )

    for exception in event["exception"]["values"]:
        assert len(exception["value"]) == sentry.MAX_MESSAGE_LENGTH
        assert exception["value"].startswith("some error xxx")
        assert exception["value"].endswith("... (truncated)")


@pytest.mark.parametrize(
    "event",
    [
        pytest.param(
            make_event(
                exceptions=[
                    {"type": "ValueError", "value": "x" * sentry.MAX_MESSAGE_LENGTH}
                ]
            ),
            id="message at the limit",
        ),
        pytest.param(make_event(exceptions=[{"type": "ValueError"}]), id="no message"),
        pytest.param({"message": "hello"}, id="no exception"),
    ],
)
def test_truncate_messages_keeps_other_events(event):
    expected = copy.deepcopy(event)

    assert sentry.truncate_messages(event=event, hint={}) == expected


def test_rename_event_names_the_last_exception_of_a_chain():
    event = rename_event(
        event=make_event(
            exceptions=[
                {"type": "KeyError", "value": "'some cause'"},
                {"type": "ValueError", "value": "some error"},
            ]
        )
    )

    assert event == make_event(
        exceptions=[
            {"type": "KeyError", "value": "'some cause'"},
            {
                "type": "some_dag.some_task : ValueError",
                "value": "some error",
            },
        ]
    )


def test_rename_event_keeps_events_without_exception():
    assert rename_event(event={"message": "hello"}) == {"message": "hello"}


def test_github_commit_url(monkeypatch):
    monkeypatch.setenv("AIRFLOW__SENTRY__RELEASE", "abc123")

    assert sentry.github_commit_url() == (
        "https://github.com/gip-inclusion/data-inclusion/commit/abc123"
    )


def test_github_commit_url_without_release(monkeypatch):
    monkeypatch.delenv("AIRFLOW__SENTRY__RELEASE", raising=False)

    assert sentry.github_commit_url() is None


def test_report_task_failure_reports_the_exception(sent_events):
    sentry.report_task_failure(context=make_context(exception=ValueError("some error")))

    [event] = sent_events
    assert event["tags"] == {"dag_id": "some_dag", "task_id": "some_task"}
    assert event["fingerprint"] == ["some_dag", "some_task", "ValueError"]
    [exception] = event["exception"]["values"]
    assert exception["type"] == "some_dag.some_task : ValueError"
    assert exception["value"] == "some error"


def test_report_task_failure_does_not_send_local_variables(sent_events):
    def fail():
        some_variable = object()
        raise ValueError(f"some error with {type(some_variable).__name__}")

    try:
        fail()
    except ValueError as exception:
        sentry.report_task_failure(context=make_context(exception=exception))

    [event] = sent_events
    [exception] = event["exception"]["values"]
    frames = exception["stacktrace"]["frames"]
    assert [frame["function"] for frame in frames][-1] == "fail"
    assert not any("vars" in frame for frame in frames)


def test_report_task_failure_reports_a_virtualenv_failure(sent_events):
    sentry.report_task_failure(
        context=make_context(
            exception=AirflowException(SUBPROCESS_MESSAGE),
            task=PythonVirtualenvOperator(task_id="t", python_callable=some_callable),
        )
    )

    [event] = sent_events
    [exception] = event["exception"]["values"]
    assert exception["type"] == "some_dag.some_task : AirflowException"
    assert exception["value"] == "first line\nsecond line"


def test_report_task_failure_truncates_a_huge_virtualenv_failure(sent_events):
    # e.g. a sqlalchemy error, holding the whole statement of a multi-row insert
    statement = "[SQL: INSERT INTO some_table VALUES " + "(%s, %s), " * 500_000
    sentry.report_task_failure(
        context=make_context(
            exception=AirflowException(
                "Process returned non-zero exit status 1.\n"
                f"(psycopg.OperationalError) some error\n{statement}"
            ),
            task=PythonVirtualenvOperator(task_id="t", python_callable=some_callable),
        )
    )

    [event] = sent_events
    [exception] = event["exception"]["values"]
    assert exception["type"] == "some_dag.some_task : AirflowException"
    assert exception["value"].startswith("(psycopg.OperationalError) some error\n")
    assert len(exception["value"]) == sentry.MAX_MESSAGE_LENGTH
    assert len(json.dumps(event)) < 100_000


def test_report_task_failure_keeps_the_message_of_other_tasks(sent_events):
    sentry.report_task_failure(
        context=make_context(exception=AirflowException(SUBPROCESS_MESSAGE))
    )

    [event] = sent_events
    [exception] = event["exception"]["values"]
    assert exception["value"] == SUBPROCESS_MESSAGE


def test_report_task_failure_leaves_other_events_untouched(sent_events):
    sentry.report_task_failure(context=make_context(exception=ValueError("some error")))
    sentry_sdk.capture_exception(KeyError("some other error"))

    [_, event] = sent_events
    assert "tags" not in event
    [exception] = event["exception"]["values"]
    assert exception["type"] == "KeyError"


@pytest.mark.parametrize(
    ("exception", "expected_reason"),
    [
        pytest.param(None, "task failed without an exception", id="nothing"),
        pytest.param("Task killed externally", "Task killed externally", id="string"),
    ],
)
def test_report_task_failure_reports_a_failure_without_exception(
    sent_events, exception, expected_reason
):
    sentry.report_task_failure(context=make_context(exception=exception))

    [event] = sent_events
    assert event["tags"] == {"dag_id": "some_dag", "task_id": "some_task"}
    assert event["fingerprint"] == [
        "some_dag",
        "some_task",
        "task failed without an exception",
    ]
    assert event["level"] == "error"
    assert event["message"] == f"some_dag.some_task : {expected_reason}"
