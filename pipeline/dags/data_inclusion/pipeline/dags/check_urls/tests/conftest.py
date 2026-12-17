import asyncio
import contextlib
import datetime
import ssl

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec


class LocalServer:
    """A local HTTP server. `routes` maps a path to a status and a location.

    Paths that start with `/slow` never answer.
    """

    def __init__(self, *, routes: dict[str, tuple[int, str | None]]) -> None:
        self.routes = routes
        self.requests = []
        self.user_agents = set()
        self.active = 0
        self.max_active = 0

    async def handle(self, reader, writer):
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode()
            path = head.split(" ")[1]
            self.requests.append(path)
            for line in head.splitlines():
                if line.lower().startswith("user-agent:"):
                    self.user_agents.add(line.split(":", maxsplit=1)[1].strip())

            if path.startswith("/slow"):
                # until the client gives up
                await reader.read()
                return

            await asyncio.sleep(0.01)
            status, location = self.routes.get(path, (200, None))
            headers = f"Location: {location}\r\n" if location else ""
            writer.write(
                f"HTTP/1.1 {status} X\r\n{headers}"
                "Content-Length: 0\r\nConnection: close\r\n\r\n".encode()
            )
            await writer.drain()
        except asyncio.IncompleteReadError, ConnectionError:
            pass
        finally:
            self.active -= 1
            writer.close()

    @contextlib.asynccontextmanager
    async def run(self, *, context: ssl.SSLContext | None = None):
        server = await asyncio.start_server(
            self.handle, host="127.0.0.1", port=0, ssl=context
        )
        port = server.sockets[0].getsockname()[1]
        scheme = "https" if context else "http"
        try:
            yield f"{scheme}://127.0.0.1:{port}"
        finally:
            server.close()


@pytest.fixture
def server_factory():
    def factory(**routes) -> LocalServer:
        return LocalServer(routes={f"/{path}": route for path, route in routes.items()})

    return factory


@pytest.fixture(scope="session")
def self_signed_context(tmp_path_factory):
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "localhost")])
    now = datetime.datetime.now(tz=datetime.UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .sign(key, hashes.SHA256())
    )
    path = tmp_path_factory.mktemp("certificate") / "localhost.pem"
    path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        + certificate.public_bytes(serialization.Encoding.PEM)
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(path)
    return context
