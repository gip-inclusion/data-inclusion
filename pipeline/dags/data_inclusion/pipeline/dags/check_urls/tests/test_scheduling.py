from datetime import UTC, datetime, timedelta

import pytest

from data_inclusion.pipeline.dags.check_urls import scheduling
from data_inclusion.pipeline.dags.check_urls.checker import CheckResult
from data_inclusion.pipeline.dags.check_urls.scheduling import UrlState

NOW = datetime(2026, 1, 31, tzinfo=UTC)


def make_state(url="https://example.fr", **kwargs) -> UrlState:
    return UrlState(**{"input_url": url, "cleaned_url": url, **kwargs})


SUCCESS = CheckResult(status_code=200, resolved_url="https://www.example.fr/")
UNREACHABLE = CheckResult(error="timeout")
GONE = CheckResult(status_code=404, error="status 404")


@pytest.mark.parametrize(
    ("failure_count", "days", "expected"),
    [
        (0, 29, False),
        (0, 30, True),
        (1, 3, False),
        (1, 4, True),
        (2, 4, True),
        (3, 6, False),
        (3, 7, True),
    ],
)
def test_is_due(failure_count, days, expected):
    state = make_state(
        failure_count=failure_count, last_checked_at=NOW - timedelta(days=days)
    )

    assert scheduling.is_due(state=state, now=NOW) is expected


def test_is_due_when_never_checked():
    assert scheduling.is_due(state=make_state(), now=NOW)


def test_malformed_url_is_never_due():
    assert not scheduling.is_due(state=make_state(cleaned_url=None), now=NOW)


def test_group_by_host():
    a1, a2 = "https://a.fr/1", "http://www.a.fr/2"
    b = "https://b.fr/"
    sub = "https://sub.a.fr/"

    # without the duplicate
    assert scheduling.group_by_host([a1, b, a2, sub, a1]) == [[a1, a2], [b], [sub]]


def test_a_failure_keeps_the_last_url_that_worked():
    state = scheduling.apply_result(state=make_state(), result=SUCCESS, now=NOW)
    state = scheduling.apply_result(state=state, result=GONE, now=NOW)

    assert state.resolved_url == "https://www.example.fr/"
    assert state.status_code == 404
    assert state.last_success_at == NOW


def test_failures_then_success():
    state = make_state()
    for days in [0, 4, 8]:
        state = scheduling.apply_result(
            state=state, result=UNREACHABLE, now=NOW + timedelta(days=days)
        )

    assert state.failure_count == 3
    assert state.first_failure_at == NOW
    assert state.last_checked_at == NOW + timedelta(days=8)

    state = scheduling.apply_result(state=state, result=SUCCESS, now=NOW)

    assert state.failure_count == 0
    assert state.first_failure_at is None
    assert state.error is None
