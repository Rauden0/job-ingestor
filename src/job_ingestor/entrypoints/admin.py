import secrets
from typing import Annotated

from dishka.integrations.fastapi import FromDishka, inject
from fastapi import Header, HTTPException, status

from job_ingestor.infrastructure.settings import Settings


def require_admin_key(settings: Settings, provided: str | None) -> None:
    """Fails closed: without a configured key only ADMIN_AUTH_DISABLED=true lets a call in."""
    expected = settings.admin_key()
    if expected is None and settings.admin_auth_disabled:
        return
    if (
        expected is None
        or provided is None
        or not secrets.compare_digest(provided.encode(), expected.encode())
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail={"error": "InvalidApiKey"}
        )


@inject
async def admin_only(
    settings: FromDishka[Settings], x_api_key: Annotated[str | None, Header()] = None
) -> None:
    require_admin_key(settings, x_api_key)
