from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Annotated, Any, Literal

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials

from .documents import ApiKeyDocument
from .lib.account_deletion import suppressed
from .lib.api_keys import authenticate_api_key
from .lib.firebase_auth import bearer_scheme, verified_identity

API_KEY_HEADER_NAME = "X-API-Key"

api_key_header = APIKeyHeader(name=API_KEY_HEADER_NAME, auto_error=False)


async def _authenticate(
    request: Request,
    api_key: Annotated[str | None, Depends(api_key_header)],
) -> ApiKeyDocument:
    # FastAPI reuses this result within a request, so multiple permission checks
    # authenticate the key and count its use only once.
    db = request.app.state.firestore
    doc = await authenticate_api_key(db, api_key)
    if doc is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key",
        )
    return doc


def require_api_scope(scope: str = "default") -> Callable[[ApiKeyDocument], Awaitable[str]]:
    """Build an endpoint dependency requiring a named API-key scope."""
    async def verify_scope(
        doc: Annotated[ApiKeyDocument, Depends(_authenticate)],
    ) -> str:
        if scope not in doc.scopes:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"API key missing required scope: {scope}",
            )
        return doc.key_id

    # Lets docs tooling and tests find which scope a route enforces.
    verify_scope.required_scope = scope  # type: ignore[attr-defined]
    return verify_scope


def scope_responses(scope: str) -> dict[int | str, dict[str, Any]]:
    """OpenAPI ``responses`` for an endpoint that requires *scope*.

    Pass to a route or router alongside ``require_api_scope(scope)`` so the
    generated docs say which scope a caller's key needs.
    """
    return {
        401: {"description": "Missing or invalid API key"},
        403: {"description": f"API key lacks the `{scope}` scope"},
    }


verify_api_key = require_api_scope()


async def verify_admin_api_key(
    doc: Annotated[ApiKeyDocument, Depends(_authenticate)],
) -> str:
    if not doc.is_admin:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin API key required",
        )
    return doc.key_id


RequireApiKey = Annotated[str, Depends(verify_api_key)]
RequireAdminApiKey = Annotated[str, Depends(verify_admin_api_key)]


@dataclass(frozen=True)
class Caller:
    kind: Literal["admin", "user"]
    identity: str

    @property
    def actor(self) -> str:
        return f"{self.kind}:{self.identity}"


async def verify_admin_or_user(
    request: Request,
    api_key: Annotated[str | None, Depends(api_key_header)],
    authorization: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)],
) -> Caller:
    """FastAPI dependency: resolve *who* is calling, admin API key or Firebase user.

    An API key always takes precedence and never falls back to the bearer
    token if invalid. Callers must separately enforce "a user may only act on
    their own DID" since this dependency cannot see the request body.
    """
    if api_key is not None:
        # Revocation takes effect outside this service. Do not rely on a cached admin bit.
        doc = await authenticate_api_key(request.app.state.firestore, api_key, require_fresh=True)
        if doc is None:
            raise HTTPException(status_code=401, detail="Invalid or missing API key")
        if not doc.is_admin:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Admin API key required",
            )
        return Caller("admin", doc.key_id)
    uid, auth_time = verified_identity(authorization)
    db = getattr(request.app.state, "firestore", None)
    if db is None:
        raise HTTPException(status_code=503, detail="Firestore unavailable")
    if await suppressed(db, uid, auth_time):
        raise HTTPException(status_code=401, detail="Account unavailable or session expired")
    return Caller("user", uid)


RequireAdminOrUser = Annotated[Caller, Depends(verify_admin_or_user)]
