"""Checks URLs over HTTP.

A check fails when the page is gone (404, 410) or when there is no response at
all. Any other status is a success: a 403, a 429 or a 500 does not tell that the
link is dead.

Hosts are checked concurrently, but the URLs of a host one after the other, so
that no site gets many requests at once.

Only public addresses are requested: a URL or a redirect must not make us request
our own services.
"""

import asyncio
import functools
import ipaddress
import itertools
from collections.abc import Collection, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import httpx

USER_AGENT = "data-inclusion-bot/1.0 (+https://data.inclusion.gouv.fr/)"

# in seconds, for one request, redirects included
TIMEOUT = 10.0
# number of hosts checked at the same time. With 100, a quarter of the URLs timed
# out for no reason: the network could not keep up
CONCURRENCY = 20
# number of threads for name resolution. A lookup that hangs keeps its thread after
# the timeout of its request, for up to 30 s: with as many threads as hosts, the
# lookups of the next hosts would wait behind it, and time out
RESOLVER_THREADS = CONCURRENCY * 5
# number of hosts between two progress messages
PROGRESS_INTERVAL = 1000
# a host that times out this many times in a row is left for the next run
MAX_TIMEOUTS = 3

GONE = {404, 410}
PERMANENT_REDIRECTS = {301, 308}


@dataclass(frozen=True, kw_only=True)
class CheckResult:
    """The outcome of a check.

    Attributes:
        status_code: The status of the last response, after the redirects. None
            without a response.
        resolved_url: The URL to publish, after the permanent redirects only. None
            without a response.
        final_url: The URL of the last response, after all the redirects. None
            without a response.
        error: Why the check failed. None on a success.
        certificate_error: Why the certificate is invalid. This alone is not a
            failure.
    """

    status_code: int | None = None
    resolved_url: str | None = None
    final_url: str | None = None
    error: str | None = None
    certificate_error: str | None = None


def get_resolved_url(url: str, response: httpx.Response) -> str:
    """Return where the permanent redirects of a response lead.

    It stops at the first temporary redirect: what comes after it can change.
    Without a permanent redirect first, this is the requested URL.
    """
    for redirect, target in itertools.pairwise([*response.history, response]):
        if redirect.status_code not in PERMANENT_REDIRECTS:
            break
        url = str(target.url)
    return url


class PrivateAddressError(Exception):
    """The host of a request has an address that is not public."""


async def refuse_private_addresses(
    request: httpx.Request, *, allowed_addresses: Collection[str]
) -> None:
    """Raise when the host of a request has an address that is not public.

    Called by httpx before each request, those that follow a redirect included.
    The name is resolved here, then again by the connection: a name that changes
    its answer in between is not caught.

    Args:
        request: The request that is about to be sent.
        allowed_addresses: Addresses that are requested even though they are not
            public.

    Raises:
        PrivateAddressError: The request must not be sent.
    """
    host = request.url.host
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, None)
    except OSError:
        # the name does not resolve: the request fails by itself
        return
    for address in {info[4][0] for info in infos}:
        if address in allowed_addresses:
            continue
        if not ipaddress.ip_address(address).is_global:
            raise PrivateAddressError(f"{host} has the address {address}")


async def fetch(
    url: str,
    *,
    timeout: float,
    allowed_addresses: Collection[str] = (),
    certificate_error: str | None = None,
) -> CheckResult:
    """Request a URL and follow its redirects. Errors are never raised.

    When the certificate is invalid, the URL is requested again without verifying
    it.

    Args:
        url: The URL to request.
        timeout: In seconds, for one request, redirects included.
        allowed_addresses: See `refuse_private_addresses`. Only for the tests,
            which request a local server.
        certificate_error: Only for the second request: it turns the verification
            off, and is recorded in the result.
    """
    client = httpx.AsyncClient(
        headers={"User-Agent": USER_AGENT},
        follow_redirects=True,
        event_hooks={
            "request": [
                functools.partial(
                    refuse_private_addresses, allowed_addresses=allowed_addresses
                )
            ]
        },
        # the timeout is on the whole request instead
        timeout=None,
        # working sites sometimes refuse a first connection
        transport=httpx.AsyncHTTPTransport(verify=certificate_error is None, retries=1),
    )
    try:
        # the body is not read
        async with (
            asyncio.timeout(timeout),
            client,
            client.stream(method="GET", url=url) as response,
        ):
            return CheckResult(
                status_code=response.status_code,
                # without a valid certificate, redirects are not trusted: they often
                # lead to a default page of the hosting company
                resolved_url=(
                    get_resolved_url(url=url, response=response)
                    if certificate_error is None
                    else url
                ),
                final_url=str(response.url),
                error=(
                    f"status {response.status_code}"
                    if response.status_code in GONE
                    else None
                ),
                certificate_error=certificate_error,
            )
    except TimeoutError:
        return CheckResult(error="timeout", certificate_error=certificate_error)
    except Exception as exc:
        # not only those of httpx: an odd host or port, in the URL or in a redirect,
        # raises other ones. Raising here would stop the checks of all the hosts
        error = f"{type(exc).__name__}: {exc}"

    if certificate_error is None and "CERTIFICATE_VERIFY_FAILED" in error:
        return await fetch(
            url=url,
            timeout=timeout,
            allowed_addresses=allowed_addresses,
            certificate_error=error,
        )

    return CheckResult(error=error, certificate_error=certificate_error)


async def check_host(
    urls: Iterable[str], *, timeout: float, allowed_addresses: Collection[str] = ()
) -> dict[str, CheckResult]:
    """Check the URLs of a host one after the other.

    After `MAX_TIMEOUTS` timeouts in a row, the next URLs are not requested and are
    missing from the results: the host is probably down, and would take a long
    time to check.
    """
    results = {}
    timeouts = 0
    for url in urls:
        results[url] = await fetch(
            url=url, timeout=timeout, allowed_addresses=allowed_addresses
        )
        timeouts = timeouts + 1 if results[url].error == "timeout" else 0
        if timeouts == MAX_TIMEOUTS:
            break
    return results


async def check_hosts(
    hosts: Collection[Iterable[str]],
    *,
    timeout: float = TIMEOUT,
    allowed_addresses: Collection[str] = (),
) -> dict[str, CheckResult]:
    """Check URLs grouped by host, with at most `CONCURRENCY` hosts at the same time.

    URLs that were not requested are missing from the results: see `check_host`.
    """
    # name resolution runs in the threads of the default pool, which can be smaller
    # than the number of hosts
    asyncio.get_running_loop().set_default_executor(
        ThreadPoolExecutor(max_workers=RESOLVER_THREADS)
    )
    semaphore = asyncio.Semaphore(CONCURRENCY)
    results = {}
    checked_hosts = 0

    async def check(urls: Iterable[str]) -> None:
        nonlocal checked_hosts
        async with semaphore:
            results.update(
                await check_host(
                    urls=urls, timeout=timeout, allowed_addresses=allowed_addresses
                )
            )
        checked_hosts += 1
        if checked_hosts % PROGRESS_INTERVAL == 0:
            print(f"{checked_hosts}/{len(hosts)} hosts checked")

    async with asyncio.TaskGroup() as group:
        for urls in hosts:
            group.create_task(check(urls))

    return results
