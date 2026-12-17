import asyncio
import ssl

import pytest

from data_inclusion.pipeline.dags.check_urls import checker

# the address of the local server
LOCAL = ["127.0.0.1"]


def fetch(server, path, *, context=None, timeout=5, allowed_addresses=LOCAL):
    """Request a local server. Return the result and the URL of the server."""

    async def run():
        async with server.run(context=context) as base:
            result = await checker.fetch(
                url=f"{base}/{path}",
                timeout=timeout,
                allowed_addresses=allowed_addresses,
            )
            return result, base

    return asyncio.run(run())


@pytest.mark.parametrize("status", [200, 401, 403, 429, 500, 503])
def test_success(server_factory, status):
    server = server_factory(page=(status, None))

    result, base = fetch(server, "page")

    assert result == checker.CheckResult(
        status_code=status, resolved_url=f"{base}/page", final_url=f"{base}/page"
    )
    assert server.user_agents == {checker.USER_AGENT}


@pytest.mark.parametrize("status", [404, 410])
def test_gone(server_factory, status):
    result, _ = fetch(server_factory(page=(status, None)), "page")

    assert result.status_code == status
    assert result.error == f"status {status}"


@pytest.mark.parametrize(
    ("first", "second", "resolved"),
    [
        (301, 308, "c"),
        (301, 302, "b"),
        (302, 301, "a"),
        (307, 303, "a"),
    ],
)
def test_redirects(server_factory, first, second, resolved):
    server = server_factory(a=(first, "/b"), b=(second, "/c"))

    result, base = fetch(server, "a")

    assert result.error is None
    assert result.resolved_url == f"{base}/{resolved}"
    assert result.final_url == f"{base}/c"


def test_redirect_to_a_missing_page(server_factory):
    server = server_factory(a=(301, "/b"), b=(404, None))

    result, _ = fetch(server, "a")

    assert result.error == "status 404"


@pytest.mark.parametrize(
    ("location", "error"),
    [
        ("/a", "TooManyRedirects"),
        ("app://open", "UnsupportedProtocol"),
        # not errors of httpx
        ("https://xn--a.fr/", "InvalidCodepoint"),
        ("http://127.0.0.1:99999/", "ExceptionGroup"),
    ],
)
def test_redirect_that_leads_nowhere(server_factory, location, error):
    result, _ = fetch(server_factory(a=(302, location)), "a")

    assert result.error.startswith(error)


@pytest.mark.parametrize(
    ("url", "error"),
    [
        ("https://xn--a.fr/", "InvalidCodepoint"),
        ("https://xn--.fr/", "IDNAError"),
        ("http://127.0.0.1:99999/", "ExceptionGroup"),
    ],
)
def test_error_that_is_not_from_httpx(url, error):
    result = asyncio.run(checker.fetch(url=url, timeout=5, allowed_addresses=LOCAL))

    assert result.status_code is None
    assert result.error.startswith(error)


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1/",
        "http://127.1/",
        "http://10.0.0.1/",
        "http://192.168.1.1/",
        # the metadata of the cloud providers
        "http://169.254.169.254/latest/meta-data/",
        "http://169.254.42.42/conf",
        "http://0.0.0.0/",
        "http://[::1]/",
        "http://[::ffff:10.0.0.1]/",
        # a name with a private address
        "http://localhost/",
    ],
)
def test_private_address_is_not_requested(url):
    result = asyncio.run(checker.fetch(url=url, timeout=5))

    assert result.status_code is None
    assert result.error.startswith("PrivateAddressError")


def test_local_server_is_not_requested_unless_allowed(server_factory):
    server = server_factory()

    result, _ = fetch(server, "page", allowed_addresses=[])

    assert result.error.startswith("PrivateAddressError")
    assert server.requests == []


def test_redirect_to_a_private_address_is_not_followed(server_factory):
    # nothing listens there: a connection error would tell that it was requested
    server = server_factory(a=(301, "http://127.0.0.2:1/"))

    result, _ = fetch(server, "a")

    assert server.requests == ["/a"]
    assert result.status_code is None
    assert result.error.startswith("PrivateAddressError")


def test_timeout(server_factory):
    result, _ = fetch(server_factory(), "slow", timeout=0.1)

    assert result == checker.CheckResult(error="timeout")


def test_connection_error():
    # nothing listens on this port
    result = asyncio.run(
        checker.fetch(url="http://127.0.0.1:1/", timeout=5, allowed_addresses=LOCAL)
    )

    assert result.status_code is None
    assert result.error.startswith("ConnectError")


def test_invalid_certificate(server_factory, self_signed_context):
    server = server_factory(a=(301, "/b"))

    result, base = fetch(server, "a", context=self_signed_context)

    assert result.error is None
    assert "self-signed" in result.certificate_error
    # the redirect is not trusted
    assert result.resolved_url == f"{base}/a"
    assert result.final_url == f"{base}/b"


def test_connection_is_tried_again_once(server_factory, self_signed_context):
    handshakes = []

    def refuse_first(*args):
        handshakes.append(args)
        if len(handshakes) == 1:
            return ssl.ALERT_DESCRIPTION_INTERNAL_ERROR

    self_signed_context.sni_callback = refuse_first
    try:
        result, _ = fetch(server_factory(), "page", context=self_signed_context)
    finally:
        self_signed_context.sni_callback = None

    assert result.error is None


def check_hosts(server, hosts, *, timeout=5):
    """Check paths of a local server, as if each list was a host."""

    async def run():
        async with server.run() as base:
            results = await checker.check_hosts(
                [[f"{base}/{path}" for path in paths] for paths in hosts],
                timeout=timeout,
                allowed_addresses=LOCAL,
            )
            return [url.removeprefix(f"{base}/") for url in results]

    return asyncio.run(run())


def test_one_request_at_a_time_per_host(server_factory):
    server = server_factory()

    assert check_hosts(server, [["a", "b", "c", "d"]]) == ["a", "b", "c", "d"]
    assert server.requests == ["/a", "/b", "/c", "/d"]
    assert server.max_active == 1


def test_hosts_are_checked_concurrently_up_to_the_limit(server_factory):
    server = server_factory()
    count = checker.CONCURRENCY * 2

    assert len(check_hosts(server, [[str(i)] for i in range(count)])) == count
    assert 1 < server.max_active <= checker.CONCURRENCY


def test_error_on_a_host_does_not_stop_the_others(server_factory):
    server = server_factory(bad=(302, "https://xn--a.fr/"))
    hosts = [["bad"], *([str(i)] for i in range(5))]

    assert len(check_hosts(server, hosts)) == 6
    assert len(server.requests) == 6


def test_host_is_left_after_timeouts_in_a_row(server_factory):
    paths = ["slow1", "slow2", "ok", "slow3", "slow4", "slow5", "never"]

    # the last one has no result
    assert check_hosts(server_factory(), [paths], timeout=0.1) == paths[:-1]
