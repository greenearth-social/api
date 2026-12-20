"""Scoped service access to another user's feed preferences, previews and history.

The same operations as the Firebase-authenticated ``/api/feeds`` routes in
``feed_transparency``, for a service acting on a user's behalf: an API key with
the ``user-config`` scope names the user in the path.

GET   /users/{did}/feeds                      — recent feed loads (summary)
GET   /users/{did}/feeds/loads/{id}           — one load's pipeline detail + posts
GET   /users/{did}/feeds/preferences          — the user's feed preferences
PATCH /users/{did}/feeds/preferences/{feed}   — update one feed's controls
POST  /users/{did}/feeds/{feed}/preview       — preview a feed with unsaved settings
GET   /users/{did}/feeds/previews/{id}        — one preview's detail
POST  /users/{did}/feeds/{feed}/previews/{id}/accept
                                              — after a save, the next load shows the preview
"""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Request, Response

from ..lib.account_deletion import suppressed

from ..lib.user_preferences import get_preferences_for_user, patch_preferences_for_user
from ..models_feed_transparency import (
    AcceptedFeedPreviewResponse,
    AcceptFeedPreviewRequest,
    FeedDetailResponse,
    FeedListResponse,
    FeedPreferences,
    FeedPreviewResponse,
    PreferencesResponse,
)
from ..security import require_api_scope, scope_responses
from .feed_transparency import (
    accept_preview_for_user,
    create_preview_for_user,
    get_feed_detail_for_user,
    get_preview_for_user,
    list_feeds_for_user,
)

async def check_account(request: Request, user_did: str) -> None:
    if await suppressed(request.app.state.firestore, user_did):
        raise HTTPException(status_code=409, detail="Account deletion in progress")


router = APIRouter(
    prefix="/users",
    tags=["user-preferences"],
    dependencies=[Depends(require_api_scope("user-config")), Depends(check_account)],
    responses=scope_responses("user-config"),
)

TargetUserDid = Annotated[
    str,
    Path(
        min_length=7,
        max_length=2048,
        pattern=r"^did:[a-z0-9]+:[A-Za-z0-9._:%-]+$",
        description="Full DID of the user whose preferences are being accessed",
    ),
]


@router.get(
    "/{user_did}/feeds/preferences",
    response_model=PreferencesResponse,
    response_model_exclude_none=True,
)
async def get_user_preferences(request: Request, user_did: TargetUserDid) -> PreferencesResponse:
    """Read the target user's public feed controls, or defaults for a missing user.

    Requires an API key granted the `user-config` scope.
    """
    return await get_preferences_for_user(request.app.state.firestore, user_did)


@router.patch(
    "/{user_did}/feeds/preferences/{feed_name}",
    response_model=FeedPreferences,
    response_model_exclude_none=True,
    responses={404: {"description": "Unknown feed, or a feed without user controls"}},
)
async def patch_user_preferences(
    request: Request,
    user_did: TargetUserDid,
    feed_name: str,
    body: FeedPreferences,
) -> FeedPreferences:
    """Update the target user's controls with all the side effects of a user save.

    Requires an API key granted the `user-config` scope.
    """
    return await patch_preferences_for_user(request.app.state.firestore, user_did, feed_name, body)


@router.get("/{user_did}/feeds", response_model=FeedListResponse)
async def list_user_feeds(request: Request, user_did: TargetUserDid) -> FeedListResponse:
    """The target user's recent feed loads, for showing why posts were served.

    Requires an API key granted the `user-config` scope.
    """
    return await list_feeds_for_user(request.app.state.firestore, user_did)


@router.get(
    "/{user_did}/feeds/loads/{request_id}",
    response_model=FeedDetailResponse,
    responses={404: {"description": "No such feed load for this user"}},
)
async def get_user_feed_detail(
    request: Request, response: Response, user_did: TargetUserDid, request_id: str
) -> FeedDetailResponse:
    """One feed load's posts with the pipeline metadata explaining each.

    Requires an API key granted the `user-config` scope.
    """
    detail = await get_feed_detail_for_user(request.app.state.firestore, user_did, request_id)
    response.headers["Cache-Control"] = "private, no-store"
    return detail


@router.post(
    "/{user_did}/feeds/{feed_name}/preview",
    response_model=FeedPreviewResponse,
    responses={404: {"description": "Unknown feed, or a feed without user controls"}},
)
async def create_user_feed_preview(
    request: Request, user_did: TargetUserDid, feed_name: str, body: FeedPreferences
) -> FeedPreviewResponse:
    """Generate a preview of the target user's feed with unsaved settings.

    Requires an API key granted the `user-config` scope.
    """
    return await create_preview_for_user(request, user_did, feed_name, body)


@router.get(
    "/{user_did}/feeds/previews/{request_id}",
    response_model=FeedDetailResponse,
    responses={404: {"description": "No such unexpired preview for this user"}},
)
async def get_user_feed_preview(
    request: Request, response: Response, user_did: TargetUserDid, request_id: str
) -> FeedDetailResponse:
    """One preview's posts with the pipeline metadata explaining each.

    Requires an API key granted the `user-config` scope.
    """
    detail = await get_preview_for_user(request, user_did, request_id)
    response.headers["Cache-Control"] = "private, no-store"
    return detail


@router.post(
    "/{user_did}/feeds/{feed_name}/previews/{request_id}/accept",
    response_model=AcceptedFeedPreviewResponse,
    response_model_exclude_none=True,
    responses={
        404: {"description": "Unknown feed, or no such unexpired preview for this user"},
        409: {"description": "The preview doesn't match these settings, or settings changed"},
    },
)
async def accept_user_feed_preview(
    request: Request,
    user_did: TargetUserDid,
    feed_name: str,
    request_id: str,
    body: AcceptFeedPreviewRequest,
) -> AcceptedFeedPreviewResponse:
    """Stage a preview for its feed's next load, once its settings are saved.

    Saving is a separate PATCH to the preferences, made first: accepting checks
    the saved settings match the preview's and answers 409 if they don't. The
    user's next load of the feed then opens on the posts they were shown.

    Requires an API key granted the `user-config` scope.
    """
    return await accept_preview_for_user(request, user_did, feed_name, request_id, body)
