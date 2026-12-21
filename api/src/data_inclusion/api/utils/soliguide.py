import functools
import logging
from typing import Annotated

import httpx2
import sqlalchemy as sqla

import fastapi

from data_inclusion.api.config import settings
from data_inclusion.api.core import db
from data_inclusion.api.inclusion_data import models

logger = logging.getLogger(__name__)

MAX_LOGGED_BODY_LENGTH = 500


def log_error(response: httpx2.Response) -> None:
    if not response.is_error:
        return

    # hooks are called before the body is read
    response.read()
    # the body of an error is not necessarily json, and can be a whole html page
    logger.error(
        f"Soliguide answered {response.status_code} "
        f"to {response.request.method} {response.request.url}: "
        f"{response.text[:MAX_LOGGED_BODY_LENGTH]}"
    )


class SoliguideAPIClient:
    def __init__(self, transport: httpx2.BaseTransport | None = None) -> None:
        self.client = httpx2.Client(
            transport=transport,
            base_url=settings.SOLIGUIDE_API_URL,
            headers={"Authorization": f"JWT {settings.SOLIGUIDE_API_TOKEN}"},
            event_hooks={"response": [log_error]},
            # soliguide answers in less than 500ms 99% of the time. The calls are
            # made in background tasks and are rare enough to wait for the slow ones.
            timeout=3,  # seconds
        )

    def retrieve_place(self, place_id: str) -> None:
        """Notify soliguide that one of its places has been viewed."""
        self.client.get(f"/place/{place_id}")


@functools.cache
def get_soliguide_client() -> SoliguideAPIClient:
    """Return a client shared by all requests.

    The underlying http client is thread-safe and pools its connections : sharing
    it lets close calls to soliguide reuse a connection, and avoids creating a
    client for each request.
    """
    return SoliguideAPIClient()


def is_allowed_user(request: fastapi.Request) -> bool:
    if not request.user.is_authenticated:
        return False

    if not (
        request.user.username.startswith("dora-")
        # les-emplois API token, not the widget token
        or request.user.username == "les-emplois-2025-04-10"
    ):
        return False

    return True


def notify_soliguide_dependency(
    request: fastapi.Request,
    soliguide_client: Annotated[
        SoliguideAPIClient, fastapi.Depends(get_soliguide_client)
    ],
    background_tasks: fastapi.BackgroundTasks,
    db_session=fastapi.Depends(db.get_session),
):
    match request.url.path.strip("/").split("/"):
        case ["api", "v1", "structures", id] if id.startswith("soliguide--"):
            place_id = id.split("--", 1)[1]
        case ["api", "v1", "services", id] if id.startswith("soliguide--"):
            service_instance = db_session.scalar(
                sqla.select(models.Service).filter(models.Service.id == id)
            )
            if service_instance is None:
                return
            place_id = service_instance.structure_id.split("--", 1)[1]
        case _:
            return

    logger.info(f"Notifying soliguide for place_id={place_id}")
    background_tasks.add_task(soliguide_client.retrieve_place, place_id=place_id)
