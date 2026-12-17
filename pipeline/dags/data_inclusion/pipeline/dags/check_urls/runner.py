"""A run: clean all the URLs, then check those that are due.

Nothing here reads or writes the database: see the task.
"""

import asyncio
import collections
import dataclasses
from collections.abc import Collection, Iterable, Mapping
from datetime import datetime, timedelta

from data_inclusion.pipeline.dags.check_urls import checker, cleaning, scheduling
from data_inclusion.pipeline.dags.check_urls.checker import CheckResult
from data_inclusion.pipeline.dags.check_urls.scheduling import UrlState

# a run looks like an outage when more than this share of the hosts is
# unreachable. About 8% of them really are
OUTAGE_RATIO = 0.25
# requested when a run looks like an outage: if none answers, the problem is ours
PROBE_URLS = (
    "https://www.service-public.fr/",
    "https://www.data.gouv.fr/",
    "https://www.wikipedia.org/",
)
# the state of a URL that is no longer given is kept this long: a link that comes
# back, e.g. after a partial extraction of its source, is still known to be dead
KEEP_ABSENT_FOR = timedelta(days=30)


class OutageError(Exception):
    """The network is down on our side: the results of the run cannot be trusted."""


@dataclasses.dataclass(kw_only=True)
class Summary:
    """The figures of a run, printed in the logs of the task.

    Attributes:
        total: The number of URLs given, malformed ones included.
        malformed: The number of malformed URLs. They are never checked.
        due: The number of URLs to check in this run.
        hosts: The number of hosts of the due URLs.
        unreachable_hosts: The number of hosts that gave no response at all.
        unchecked: The number of due URLs without a result, left for the next run.
        outcomes: The number of checked URLs per status or type of error.
        absent: The number of URLs that are no longer given, and still kept.
    """

    total: int
    malformed: int
    due: int
    hosts: int
    unreachable_hosts: int
    unchecked: int
    outcomes: collections.Counter[str]
    absent: int

    def __str__(self) -> str:
        return "\n".join(
            [
                f"{self.total} URLs, {self.malformed} malformed",
                f"{self.due} URLs due on {self.hosts} hosts, "
                f"{self.unreachable_hosts} unreachable",
                *(f"  {name}: {count}" for name, count in self.outcomes.most_common()),
                f"  left for the next run: {self.unchecked}",
                f"{self.absent} URLs no longer given, kept for now",
            ]
        )


def get_unreachable_hosts(results: Mapping[str, CheckResult]) -> set[str]:
    """Return the hosts of which no URL got a response, whatever the status.

    Args:
        results: The result of each checked URL.
    """
    has_responded = {}
    for url, result in results.items():
        host = scheduling.get_host(url)
        has_responded[host] = (
            has_responded.get(host, False) or result.status_code is not None
        )
    return {host for host, responded in has_responded.items() if not responded}


def is_outage(
    results: Mapping[str, CheckResult],
    *,
    probe_urls: Collection[str],
    timeout: float,
    allowed_addresses: Collection[str] = (),
) -> bool:
    """Tell whether the network is down on our side.

    A run looks like an outage when more than `OUTAGE_RATIO` of the checked hosts
    are unreachable. It is one when none of the probe URLs answers either:
    otherwise these hosts really are down, and rejecting the run would reject the
    next ones too, for the same reason.

    Args:
        results: The result of each checked URL.
        probe_urls: URLs of sites that are known to work. Without any, a run that
            looks like an outage is one.
        timeout: In seconds, for the request of a probe.
        allowed_addresses: See `checker.fetch`.
    """
    hosts = {scheduling.get_host(url) for url in results}
    unreachable_hosts = get_unreachable_hosts(results)
    if len(unreachable_hosts) <= OUTAGE_RATIO * len(hosts):
        return False

    probes = asyncio.run(
        checker.check_hosts(
            [[url] for url in probe_urls],
            timeout=timeout,
            allowed_addresses=allowed_addresses,
        )
    )
    if any(probe.status_code is not None for probe in probes.values()):
        print(
            f"{len(unreachable_hosts)} of {len(hosts)} hosts are unreachable, "
            "but the probes answer: the results are kept."
        )
        return False
    return True


def run(
    *,
    urls: Iterable[str],
    known_states: Iterable[UrlState],
    now: datetime,
    timeout: float = checker.TIMEOUT,
    probe_urls: Collection[str] = PROBE_URLS,
    allowed_addresses: Collection[str] = (),
) -> tuple[list[UrlState], Summary]:
    """Check the URLs that are due, and return the state of all the URLs.

    URLs that are not due, or were left for the next run, keep their state. So do
    those that are no longer given, for `KEEP_ABSENT_FOR`: they are not checked.

    Args:
        urls: The URLs currently given by the providers.
        known_states: The states returned by the previous run.
        now: The date of all the checks of the run.
        timeout: In seconds, for one request, redirects included.
        probe_urls: See `is_outage`.
        allowed_addresses: See `checker.fetch`.

    Returns:
        The state of each URL, those kept while absent included, and the summary
        of the run.

    Raises:
        OutageError: The problem is probably on our side. Nothing is returned, so
            that no link is counted as failing because of us.
    """
    cleaned = {url: cleaning.clean(url) for url in urls}

    states = {}
    known = {state.input_url: state for state in known_states}
    for input_url, cleaned_url in cleaned.items():
        state = known.get(input_url)
        # a URL that is now cleaned differently starts over
        if state is None or state.cleaned_url != cleaned_url:
            state = UrlState(input_url=input_url, cleaned_url=cleaned_url)
        states[input_url] = dataclasses.replace(state, last_seen_at=now)

    absent = [
        state
        for state in known.values()
        if state.input_url not in states
        and state.last_seen_at is not None
        and now < state.last_seen_at + KEEP_ABSENT_FOR
    ]

    # those never checked first, then those checked the longest ago: on a host that
    # is left after a few timeouts, the URLs that already failed would otherwise
    # be checked again before the others are checked at all
    due = sorted(
        (state for state in states.values() if scheduling.is_due(state=state, now=now)),
        key=lambda state: (
            state.last_checked_at is not None,
            state.last_checked_at or now,
        ),
    )
    hosts = scheduling.group_by_host(state.cleaned_url for state in due)
    print(f"{len(due)} URLs to check, on {len(hosts)} hosts")

    results = asyncio.run(
        checker.check_hosts(hosts, timeout=timeout, allowed_addresses=allowed_addresses)
    )

    # some URLs have no result: they stay due
    checks = [
        (state, results[state.cleaned_url])
        for state in due
        if state.cleaned_url in results
    ]
    if is_outage(
        results,
        probe_urls=probe_urls,
        timeout=timeout,
        allowed_addresses=allowed_addresses,
    ):
        raise OutageError(
            "Too many hosts are unreachable, and the probes do not answer: "
            "the problem is on our side."
        )

    for state, result in checks:
        states[state.input_url] = scheduling.apply_result(
            state=state, result=result, now=now
        )

    summary = Summary(
        total=len(cleaned),
        malformed=sum(url is None for url in cleaned.values()),
        due=len(due),
        hosts=len(hosts),
        unreachable_hosts=len(get_unreachable_hosts(results)),
        unchecked=len(due) - len(checks),
        outcomes=collections.Counter(
            # without the details of the error, e.g. `ConnectError`
            (result.error or f"success {result.status_code}").split(":")[0]
            for _, result in checks
        ),
        absent=len(absent),
    )

    return [*states.values(), *absent], summary
