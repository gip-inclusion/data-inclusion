"""Which URLs are due, and how the result of a check changes the state of a URL.

Nothing here reads the clock: the current time is always a parameter.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta

from furl import furl

from data_inclusion.pipeline.dags.check_urls.checker import CheckResult

# also in the `int__urls_verifiees_v1` model, which removes the links
MAX_FAILURES = 3

RECHECK_VALID_AFTER = timedelta(days=30)
# a link is removed after 3 failures over at least 7 days: 3 days is too short
RECHECK_FAILING_AFTER = timedelta(days=4)
RECHECK_REMOVED_AFTER = timedelta(days=7)


@dataclass(frozen=True, kw_only=True)
class UrlState:
    """What is known about a URL: a row of the results table.

    Attributes:
        input_url: The URL as given by the provider. It identifies the row.
        cleaned_url: The URL to check. None when the URL is malformed: it is then
            never checked.
        resolved_url: The URL to publish, from the last check that succeeded.
        final_url: From the last check, see `CheckResult`.
        status_code: From the last check, see `CheckResult`.
        error: From the last check, see `CheckResult`.
        certificate_error: From the last check, see `CheckResult`.
        last_checked_at: None when the URL has not been checked yet.
        last_success_at: None when no check ever succeeded.
        first_failure_at: The first failure since the last success. None when the
            last check succeeded.
        failure_count: The number of failures since the last success.
        last_seen_at: The date of the last run in which the URL was given by a
            provider.
    """

    input_url: str
    cleaned_url: str | None
    resolved_url: str | None = None
    final_url: str | None = None
    status_code: int | None = None
    error: str | None = None
    certificate_error: str | None = None
    last_checked_at: datetime | None = None
    last_success_at: datetime | None = None
    first_failure_at: datetime | None = None
    failure_count: int = 0
    last_seen_at: datetime | None = None


def get_host(url: str) -> str:
    """Return the host of a URL, without `www.`: both are usually the same site."""
    return furl(url).host.removeprefix("www.")


def is_due(state: UrlState, now: datetime) -> bool:
    """Tell whether a URL must be checked.

    New URLs are due at once, and malformed ones never. For the others, the delay
    since the last check depends on whether the URL is valid, failing, or has
    failed enough times to be removed.
    """
    if state.cleaned_url is None:
        return False
    if state.last_checked_at is None:
        return True
    if state.failure_count >= MAX_FAILURES:
        return state.last_checked_at + RECHECK_REMOVED_AFTER <= now
    if state.failure_count > 0:
        return state.last_checked_at + RECHECK_FAILING_AFTER <= now
    return state.last_checked_at + RECHECK_VALID_AFTER <= now


def group_by_host(urls: Iterable[str]) -> list[list[str]]:
    """Group URLs by host, without duplicates."""
    hosts = {}
    for url in dict.fromkeys(urls):
        hosts.setdefault(get_host(url), []).append(url)
    return list(hosts.values())


def apply_result(state: UrlState, result: CheckResult, now: datetime) -> UrlState:
    """Return the state of a URL after a check.

    A success forgets the previous failures. A failure adds to them, and keeps the
    resolved URL and the date of the last success.
    """
    if result.error is None:
        return UrlState(
            input_url=state.input_url,
            cleaned_url=state.cleaned_url,
            resolved_url=result.resolved_url,
            final_url=result.final_url,
            status_code=result.status_code,
            error=None,
            certificate_error=result.certificate_error,
            last_checked_at=now,
            last_success_at=now,
            first_failure_at=None,
            failure_count=0,
            last_seen_at=state.last_seen_at,
        )
    return UrlState(
        input_url=state.input_url,
        cleaned_url=state.cleaned_url,
        # the last one that worked
        resolved_url=state.resolved_url,
        final_url=result.final_url,
        status_code=result.status_code,
        error=result.error,
        certificate_error=result.certificate_error,
        last_checked_at=now,
        last_success_at=state.last_success_at,
        first_failure_at=state.first_failure_at or now,
        failure_count=state.failure_count + 1,
        last_seen_at=state.last_seen_at,
    )
