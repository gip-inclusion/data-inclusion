import pytest

from data_inclusion.pipeline.dags.check_urls.cleaning import clean


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("https://example.fr", "https://example.fr"),
        ("http://example.fr", "http://example.fr"),
        (" https://example.fr ", "https://example.fr"),
        ("HTTP://example.fr", "http://example.fr"),
        ("Https://example.fr/Page", "https://example.fr/Page"),
        ("https//example.fr", "https://example.fr"),
        ("http:/example.fr", "http://example.fr"),
        ("https:example.fr", "https://example.fr"),
        ("https://https://example.fr", "https://example.fr"),
        ("http://https://example.fr", "https://example.fr"),
        ("http://http//example.fr", "http://example.fr"),
        ("http:// www.example.fr", "http://www.example.fr"),
        ("https://www.lucé.fr/a", "https://www.xn--luc-dma.fr/a"),
        ("https://www.xn--luc-dma.fr/a", "https://www.xn--luc-dma.fr/a"),
        ("https://example.fr/é", "https://example.fr/%C3%A9"),
        ("https://example.fr/a b", "https://example.fr/a%20b"),
        ("https://example.fr/a?b=1&a=2#/route", "https://example.fr/a?b=1&a=2#/route"),
        ("https://example.fr/?q=é à", "https://example.fr/?q=%C3%A9%20%C3%A0"),
        # what the provider already escaped, and the query, are kept as given
        ("https://example.fr/caf%E9/x", "https://example.fr/caf%E9/x"),
        ("https://example.fr/a%2Fb", "https://example.fr/a%2Fb"),
        ("https://example.fr?x=%E9", "https://example.fr?x=%E9"),
        ("https://example.fr/?q=a%20b", "https://example.fr/?q=a%20b"),
        ("https://example.fr/?q=a+b", "https://example.fr/?q=a+b"),
        ("https://example.fr/?a=1;b=2", "https://example.fr/?a=1;b=2"),
        ("https://example.fr/?token=abc==", "https://example.fr/?token=abc=="),
        (
            "https://example.fr/?url=https://b.fr",
            "https://example.fr/?url=https://b.fr",
        ),
        ("https://example.fr/a/../b", "https://example.fr/b"),
    ],
)
def test_clean_url_with_a_scheme(raw, expected):
    assert clean(raw) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("www.example.fr", "https://www.example.fr"),
        ("example.fr:8080/x", "https://example.fr:8080/x"),
        ("https.example.fr", "https://https.example.fr"),
    ],
)
def test_clean_url_without_a_scheme(raw, expected):
    assert clean(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "",
        " ",
        "https://",
        "néant",
        "ftp://ftp.example.com",
        "mailto:a@b.fr",
        "a@b.fr",
        "https://a@b.fr",
        "www.a.fr / www.b.fr",
        "https://a.fr/x https://b.fr/y",
        "https://exa mple.fr",
        "https://example..fr",
        "https://example.fr:port",
        "https://example.fr/a\tb",
    ],
)
def test_clean_malformed_url(raw):
    assert clean(raw) is None
