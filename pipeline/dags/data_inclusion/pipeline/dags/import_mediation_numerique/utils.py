import httpx


def extract(url: str, token: str, **kwargs) -> bytes:
    headers = {"Authorization": f"Bearer {token}"}
    # the api builds the whole export before sending the first byte, which can
    # take longer than the 5 seconds httpx waits for by default
    timeout = httpx.Timeout(timeout=10.0, read=120.0)
    response = httpx.get(url, headers=headers, timeout=timeout)
    response.raise_for_status()
    return response.content
