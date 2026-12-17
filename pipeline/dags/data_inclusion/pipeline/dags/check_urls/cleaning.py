"""Repairs the URLs of the providers, or rejects them.

Only the scheme is repaired, because it can be done safely. Anything else that is
wrong makes the URL malformed. Nothing here uses the network.
"""

import re
from urllib.parse import urlsplit

import httpx

# the scheme, possibly repeated or with typos: `https://`, `http:/`, `https//`,
# `https:`, `https://https://`, `http:// `
SCHEME = re.compile(r"^(?:https?(?::/*|/{2,})\s*)+", flags=re.IGNORECASE)
OTHER_SCHEME = re.compile(r"^[a-z][a-z0-9+.-]*://", flags=re.IGNORECASE)
SEVERAL_URLS = re.compile(r"\s(?:https?:|www\.)", flags=re.IGNORECASE)
# at least two labels, once the accents are encoded (`lucé.fr`, `xn--luc-dma.fr`)
HOST = re.compile(r"^[a-z0-9_-]+(?:\.[a-z0-9_-]+)+\.?$", flags=re.IGNORECASE)


def clean(raw: str) -> str | None:
    """Return the cleaned URL, or None when it is malformed.

    A repeated or misspelled scheme is repaired, and a missing one is taken to be
    `https://`: almost all sites support it. These are malformed:
    other schemes than http and https, several URLs in one value, email
    addresses, and hosts that are not a domain name.
    """
    value = raw.strip()

    match = SCHEME.match(value)
    if match is not None:
        # when there are several, the last one is the closest to the host
        scheme = re.findall(r"https?", match[0].lower())[-1]
        rest = value[match.end() :]
    elif OTHER_SCHEME.match(value):
        return None
    else:
        scheme = "https"
        rest = value

    if SEVERAL_URLS.search(rest):
        return None

    try:
        # the same normalisation as the request of the checker: what is already
        # escaped is kept as given, since decoding it could change the address
        url = str(httpx.URL(f"{scheme}://{rest}"))
        parts = urlsplit(url)
    except ValueError, httpx.InvalidURL:
        return None

    if parts.username is not None or parts.password is not None:
        # most likely an email address
        return None

    if parts.hostname is None or not HOST.match(parts.hostname):
        return None

    return url
