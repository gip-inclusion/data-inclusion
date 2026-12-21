from sentry_sdk.types import Event

from data_inclusion.pipeline.common.sentry import before_send


def make_event(tags: dict[str, str] | None = None) -> Event:
    event: Event = {
        "exception": {
            "values": [
                {
                    "type": "AirflowException",
                    "value": "Process failed\nname 'SomeException' is not defined",
                }
            ]
        }
    }
    if tags is not None:
        event["tags"] = tags
    return event


def test_before_send_names_the_exception_after_the_dag_and_task():
    event = before_send(
        event=make_event(tags={"dag_id": "some_dag", "task_id": "some_task"}),
        hint={},
    )

    assert "exception" in event
    assert event["exception"]["values"][0]["type"] == (
        "dag='some_dag' task='some_task' : name 'SomeException' is not defined"
    )


def test_before_send_keeps_events_without_tags():
    event = before_send(event=make_event(), hint={})

    assert "exception" in event
    assert event["exception"]["values"][0]["type"] == (
        "name 'SomeException' is not defined"
    )


def test_before_send_keeps_events_without_exception():
    assert before_send(event={"message": "hello"}, hint={}) == {"message": "hello"}
