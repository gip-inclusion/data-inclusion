import asyncio
import dataclasses
import threading
from datetime import UTC, datetime, timedelta

import pytest

from data_inclusion.pipeline.dags.check_urls import runner
from data_inclusion.pipeline.dags.check_urls.checker import CheckResult
from data_inclusion.pipeline.dags.check_urls.scheduling import UrlState

NOW = datetime(2026, 1, 31, tzinfo=UTC)


@pytest.fixture
def base_url(server_factory):
    """The URL of a local server that runs in a thread, beside the runner."""
    server = server_factory(gone=(404, None), moved=(301, "/new"))
    loop = asyncio.new_event_loop()
    started = threading.Event()
    stop = asyncio.Event()
    urls = []

    async def serve():
        async with server.run() as url:
            urls.append(url)
            started.set()
            await stop.wait()

    thread = threading.Thread(target=loop.run_until_complete, args=[serve()])
    thread.start()
    started.wait(timeout=5)
    yield urls[0]
    loop.call_soon_threadsafe(stop.set)
    thread.join(timeout=5)
    loop.close()


# nothing listens on this address
UNREACHABLE_URL = "http://127.0.0.1:1/"
# the addresses of the local server, and of the hosts that do not answer
LOCAL = [f"127.0.0.{i}" for i in range(1, 61)]


def run(urls, known_states=(), timeout=5, probe_urls=(), allowed_addresses=LOCAL):
    states, summary = runner.run(
        urls=urls,
        known_states=known_states,
        now=NOW,
        timeout=timeout,
        probe_urls=probe_urls,
        allowed_addresses=allowed_addresses,
    )
    return {state.input_url: state for state in states}, summary


def test_run(base_url):
    ok, gone, moved = f"{base_url}/ok", f"{base_url}/gone", f"{base_url}/moved"

    states, summary = run([ok, gone, moved, "néant"])

    assert states.keys() == {ok, gone, moved, "néant"}
    assert states[ok].resolved_url == ok
    assert states[ok].last_success_at == NOW
    assert states[gone].failure_count == 1
    assert states[moved].resolved_url == f"{base_url}/new"
    assert states["néant"] == UrlState(
        input_url="néant", cleaned_url=None, last_seen_at=NOW
    )

    assert (summary.total, summary.malformed) == (4, 1)
    assert (summary.due, summary.hosts, summary.unreachable_hosts) == (3, 1, 0)
    assert summary.outcomes == {"success 200": 2, "status 404": 1}
    assert summary.unchecked == 0
    assert "status 404: 1" in str(summary)


def test_run_with_known_states(base_url):
    def make_state(path, days, **kwargs):
        return UrlState(
            **{
                "input_url": f"{base_url}/{path}",
                "cleaned_url": f"{base_url}/{path}",
                "last_checked_at": NOW - timedelta(days=days),
                **kwargs,
            }
        )

    recent = make_state("recent", days=1)
    old = make_state("old", days=40)
    cleaned_differently = make_state("other", days=1, cleaned_url="https://a.fr")
    absent = make_state("absent", days=1, last_seen_at=NOW - timedelta(days=29))
    absent_for_long = make_state(
        "old-absent", days=40, last_seen_at=NOW - timedelta(days=30)
    )
    # from a table written before `last_seen_at`
    absent_never_seen = make_state("unseen", days=1)

    states, summary = run(
        [recent.input_url, old.input_url, cleaned_differently.input_url],
        known_states=[
            recent,
            old,
            cleaned_differently,
            absent,
            absent_for_long,
            absent_never_seen,
        ],
    )

    assert (summary.total, summary.due, summary.absent) == (3, 2, 1)
    assert states[recent.input_url] == dataclasses.replace(recent, last_seen_at=NOW)
    assert states[old.input_url].last_checked_at == NOW
    assert states[cleaned_differently.input_url].last_checked_at == NOW
    assert states[old.input_url].last_seen_at == NOW
    # kept as it was, and not checked
    assert states[absent.input_url] == absent
    assert absent_for_long.input_url not in states
    assert absent_never_seen.input_url not in states


def test_run_dead_url_that_comes_back_is_still_dead(base_url):
    url = f"{base_url}/gone"
    dead = UrlState(
        input_url=url,
        cleaned_url=url,
        last_checked_at=NOW - timedelta(days=2),
        first_failure_at=NOW - timedelta(days=10),
        failure_count=3,
        last_seen_at=NOW - timedelta(days=2),
    )

    states_without, _ = run([], known_states=[dead])
    states, summary = run([url], known_states=states_without.values())

    assert summary.due == 0
    assert states[url] == dataclasses.replace(dead, last_seen_at=NOW)


def test_run_urls_without_a_result_stay_due(base_url):
    # the host is left after 3 timeouts
    urls = [f"{base_url}/slow{i}" for i in range(5)]

    states, summary = run(urls, timeout=0.1, probe_urls=[f"{base_url}/ok"])

    assert summary.outcomes == {"timeout": 3}
    assert summary.unreachable_hosts == 1
    assert summary.unchecked == 2
    assert states[urls[-1]].last_checked_at is None


def test_run_checks_first_the_urls_checked_the_longest_ago(base_url):
    def make_failing(path, days):
        return UrlState(
            input_url=f"{base_url}/{path}",
            cleaned_url=f"{base_url}/{path}",
            last_checked_at=NOW - timedelta(days=days),
            first_failure_at=NOW - timedelta(days=days),
            failure_count=1,
        )

    # the host is left after 3 timeouts
    failing = [make_failing(f"slow{i}", days=5 + i) for i in range(4)]
    never_checked = [f"{base_url}/a", f"{base_url}/b"]

    states, summary = run(
        [*(state.input_url for state in failing), *never_checked],
        known_states=failing,
        timeout=0.1,
        probe_urls=[f"{base_url}/ok"],
    )

    assert summary.outcomes == {"success 200": 2, "timeout": 3}
    assert [states[url].failure_count for url in never_checked] == [0, 0]
    # the most recent of those that failed is left for the next run
    assert [states[state.input_url].failure_count for state in failing] == [1, 2, 2, 2]


SUCCESS = CheckResult(status_code=200)
UNREACHABLE = CheckResult(error="timeout")
GONE = CheckResult(status_code=404, error="status 404")


def make_results(hosts, result, *, urls_per_host=1):
    return {
        f"https://site{host}.fr/{i}": result
        for host in hosts
        for i in range(urls_per_host)
    }


def test_get_unreachable_hosts():
    results = {
        **make_results([1], UNREACHABLE, urls_per_host=2),
        # these sites answer
        **make_results([2], GONE),
        **make_results([3], SUCCESS),
        # one answer is enough, and `www.` is the same host
        "https://site4.fr/a": UNREACHABLE,
        "https://www.site4.fr/b": SUCCESS,
    }

    assert runner.get_unreachable_hosts(results) == {"site1.fr"}


@pytest.mark.parametrize(
    ("results", "expected"),
    [
        (make_results(range(60), UNREACHABLE), True),
        (
            make_results(range(30), UNREACHABLE)
            | make_results(range(30, 100), SUCCESS),
            True,
        ),
        # a few hosts are enough
        (make_results(range(2), UNREACHABLE), True),
        (
            make_results(range(25), UNREACHABLE)
            | make_results(range(25, 100), SUCCESS),
            False,
        ),
        (make_results(range(60), GONE), False),
        # a large site counts once
        (
            make_results(range(60), SUCCESS)
            | make_results([60], UNREACHABLE, urls_per_host=500),
            False,
        ),
        ({}, False),
    ],
)
def test_is_outage_when_the_probes_do_not_answer(results, expected):
    is_outage = runner.is_outage(
        results, probe_urls=[UNREACHABLE_URL], timeout=5, allowed_addresses=LOCAL
    )

    assert is_outage is expected


def test_is_outage_without_probes():
    results = make_results(range(2), UNREACHABLE)

    assert runner.is_outage(results, probe_urls=[], timeout=5)


def test_is_not_outage_when_a_probe_answers(base_url):
    results = make_results(range(60), UNREACHABLE)

    assert not runner.is_outage(
        results,
        probe_urls=[UNREACHABLE_URL, f"{base_url}/gone"],
        timeout=5,
        allowed_addresses=LOCAL,
    )


# nothing listens on these addresses
@pytest.mark.parametrize("hosts", [3, 60])
def test_run_fails_on_an_outage(hosts):
    urls = [f"http://127.0.0.{i}:1/" for i in range(1, hosts + 1)]

    with pytest.raises(runner.OutageError):
        run(urls, probe_urls=[UNREACHABLE_URL])


def test_run_saves_unreachable_hosts_when_a_probe_answers(base_url):
    # otherwise the next runs would be rejected too
    urls = [f"http://127.0.0.{i}:1/" for i in range(1, 61)]

    states, summary = run(urls, probe_urls=[f"{base_url}/ok"])

    assert summary.unreachable_hosts == 60
    assert {state.failure_count for state in states.values()} == {1}


def test_run_private_address_is_a_failure(base_url):
    private, ok = "http://10.0.0.1/", f"{base_url}/ok"

    # its host counts as unreachable: the probe is requested
    states, summary = run([private, f"{ok}?1", f"{ok}?2", f"{ok}?3"], probe_urls=[ok])

    assert summary.unreachable_hosts == 1
    assert states[private].failure_count == 1
    assert states[private].error.startswith("PrivateAddressError")
    assert summary.outcomes == {"success 200": 3, "PrivateAddressError": 1}


def test_run_without_urls():
    states, summary = run([])

    assert states == {}
    assert summary.total == 0
