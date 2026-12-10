import logging

import jwt
import pytest
import sentry_sdk
from sentry_sdk.transport import Transport

from data_inclusion.api.app import init_sentry

TOKEN = jwt.encode(
    payload={"sub": "some-user"},
    key="some-secret-that-is-long-enough-for-hs256",
    algorithm="HS256",
)


class CapturingTransport(Transport):
    def __init__(self, options):
        super().__init__(options)
        self.payloads = {}

    def capture_envelope(self, envelope):
        for item in envelope.items:
            self.payloads[item.headers["type"]] = item.payload.get_bytes().decode()


@pytest.fixture
def sentry_payloads(settings):
    init_sentry(
        settings=settings,
        dsn="https://key@sentry.invalid/1",
        transport=CapturingTransport,
        traces_sample_rate=1.0,
        profile_session_sample_rate=0.0,
    )
    yield sentry_sdk.get_client().transport.payloads
    sentry_sdk.get_global_scope().set_client(None)


@pytest.mark.parametrize(
    "env",
    [
        pytest.param("prod", marks=pytest.mark.settings(ENV="prod")),
        pytest.param("staging", marks=pytest.mark.settings(ENV="staging")),
    ],
)
def test_sentry_is_set_up_in_deployed_envs(app, env):
    assert sentry_sdk.get_client().options["environment"] == env


def test_tokens_are_not_sent_to_sentry(sentry_payloads):
    with sentry_sdk.start_span(name=f"GET /widget?token={TOKEN}") as span:
        span.set_attribute("url.full", f"http://testserver/widget?token={TOKEN}")
        logging.getLogger(__name__).error("Invalid token %s", TOKEN)
    sentry_sdk.flush()

    assert sentry_payloads.keys() == {"event", "span"}
    for payload in sentry_payloads.values():
        assert TOKEN not in payload
        assert "[Filtered]" in payload
