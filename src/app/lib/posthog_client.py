"""PostHog analytics client wrapper.

When ``GE_POSTHOG_API_KEY`` is not set the global client is ``None`` and
all calls are silent no-ops — callers never need to guard against a missing
client.

Event names follow camelCase, matching the Bluesky interaction event names
(e.g. ``interactionLike``, ``clickthroughItem``) forwarded from sendInteractions.

PostHog events emitted:
  feedLoaded       — one per getFeedSkeleton call (drives DAU/MAU/session counts).
                     Carries ``requested_limit`` and ``has_cursor``, which
                     together stand in for the traffic source: each surface in
                     the Bluesky app asks for a different number of posts.
  <interaction>    — behavioural events forwarded from sendInteractions
                     e.g. interactionLike, clickthroughItem, requestMore
  feedSettingsState — observed Settings state for a presumed-pinned user,
                      captured on classification, Settings visits, and saves.
  redirectClicked  — UTM click counting. Keyed on the ``redirect_service``
                     pseudo-user rather than a real DID: the click happens
                     before we know who it was.
  slateGenerated   — one per ``POST /slate/generate`` call (the partner-facing
                     single-call pipeline). Keyed on the user DID the slate was
                     generated for, like feedLoaded, and carries the caller's
                     ``feed_name`` and ``api_key_id``, whether it was a
                     settings ``preview``, and ``served_from`` (``generated``,
                     ``last_load`` or ``preview``).

Every event carries three annotations, applied by :func:`annotate_event_properties`:

  surface         — which producer emitted the event. The frontend writes to the
                    same PostHog project and stamps ``greenearth_web``; this
                    service stamps ``greenearth_api``. Filter on it whenever an
                    insight should cover one producer rather than both.
  schema_version  — version of *this surface's* event schema. It is scoped to
                    the surface, so it is only meaningful alongside it — the
                    frontend versions its own schema independently. Bump it when
                    an existing event's properties change shape in a way that
                    would break a saved insight.
  endpoint        — the API endpoint handling the request that emitted the
                    event (``get_feed_skeleton``, ``slate_generate``, …), so
                    feed traffic served to Bluesky and feed traffic served
                    through the partner API are never confused. Absent on
                    events emitted outside a request.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime

from posthog import Posthog
from posthog.feature_flag_evaluations import FeatureFlagEvaluations

from .internal_users import is_internal
from .request_context import get_endpoint

logger = logging.getLogger(__name__)

_posthog_client: Posthog | None = None

FAIL_FAST_FLAG = "fail-fast-feed"
LLM_CG_FLAG = "llm-cg"
REQUEST_LESS_HEAVY_RANKER_FLAG = "request-less-heavy-ranker"

EVENT_SURFACE = "greenearth_api"
EVENT_SCHEMA_VERSION = 1


def annotate_event_properties(properties: dict) -> dict:
    """Return *properties* stamped with the surface and schema version.

    The annotations are applied last so a caller-supplied property can never
    overwrite them — ``surface`` partitions this service's events from the
    frontend's inside a shared PostHog project, and an event that could quietly
    reassign itself to another producer would corrupt every insight built on it.
    """
    annotated = {
        **properties,
        "surface": EVENT_SURFACE,
        "schema_version": EVENT_SCHEMA_VERSION,
    }
    # Only stamped on a request path: an event emitted from startup or a
    # script has no endpoint, and writing null would read as a real value.
    endpoint = get_endpoint()
    if endpoint is not None:
        annotated["endpoint"] = endpoint
    return annotated


def user_identity_properties(user_did: str, username: str | None) -> dict:
    """Return the properties that identify the user on an event.

    ``distinct_id`` stays the DID — it is Bluesky's stable identifier and
    survives a rename, so keying on the handle would fork a person every time
    they change it. The handle is instead what a human reads: ``$set`` populates
    the PostHog person display name (``$set``, not ``$set_once``, so a rename
    propagates), and ``user_handle`` mirrors it onto the event so an insight can
    break down by handle without joining to the person.

    ``username`` may be ``None`` when the handle couldn't be resolved, in which
    case the handle is left out — writing a null would erase a handle PostHog
    already has over what is usually a transient directory failure.

    ``is_internal`` is always set on the person, from ``internal_users.json``.
    Flag evaluation sends it too, but only as an input, which PostHog does not
    store; setting it here is what makes it a person property that flag
    conditions and insights can select.
    """
    person: dict[str, object] = {"is_internal": is_internal(user_did)}
    if username is None:
        return {"$set": person}
    person["username"] = username
    return {"$set": person, "user_handle": username}


def set_posthog_client(client: Posthog | None) -> None:
    global _posthog_client
    _posthog_client = client


def get_posthog_client() -> Posthog | None:
    return _posthog_client


def init_posthog_client(api_key: str, host: str, *, secret_key: str | None = None) -> Posthog:
    """Build the PostHog client.

    With *secret_key* (the project's secret API key, read access to feature
    flags), the SDK polls flag definitions every 30 s and evaluates flags in
    process. Without it, every ``evaluate_flags`` call is a ``/flags`` request,
    which sits on the feed request path. Flags that cannot be evaluated
    locally (for example, ones that need person properties we do not send) still
    fall back to a remote call, so local evaluation never changes a result.
    """
    if secret_key:
        return Posthog(project_api_key=api_key, host=host, secret_key=secret_key)
    return Posthog(project_api_key=api_key, host=host)


def track_session(
    client: Posthog | None,
    user_did: str,
    username: str | None,
    feed_name: str,
    timestamp: datetime,
    *,
    requested_limit: int,
    has_cursor: bool,
) -> None:
    """Capture a feedLoaded event and update the user's person properties.

    ``username`` may be ``None`` when the handle couldn't be resolved. The
    event is still captured — it's keyed on the DID — but the person property
    is left alone rather than set to null, so a transient resolution failure
    doesn't erase a handle PostHog already has.

    ``requested_limit`` is the ``limit`` the client asked for and
    ``has_cursor`` whether the request was paginated. Together they are the
    closest thing we have to a traffic source: the Bluesky app requests
    different page sizes from different surfaces (the feed tab, the discover
    row, a feed preview), so the limit identifies where a load came from and
    the cursor separates a first page from scroll-through.
    """
    if client is None:
        return
    properties: dict[str, object] = {
        "feed_name": feed_name,
        "requested_limit": requested_limit,
        "has_cursor": has_cursor,
        **user_identity_properties(user_did, username),
    }
    client.capture(
        distinct_id=user_did,
        event="feedLoaded",
        properties=annotate_event_properties(properties),
        timestamp=timestamp,
    )


def track_slate_generated(
    client: Posthog | None,
    *,
    user_did: str,
    feed_name: str,
    api_key_id: str,
    requested_limit: int,
    has_cursor: bool,
    generators: list[str],
    rankers: list[str] | None,
    external_candidate_count: int,
    item_count: int,
    served_from: str,
    preview: bool,
    timestamp: datetime,
) -> None:
    """Capture a slateGenerated event for one ``POST /slate/generate`` call.

    Keyed on the user DID like ``feedLoaded`` so a person seen through both
    Bluesky and a partner surface stays one PostHog person. No handle is
    attached: resolving it would cost a directory round-trip on a latency-
    sensitive path, and the partner knows who their user is.
    """
    if client is None:
        return
    properties: dict[str, object] = {
        "feed_name": feed_name,
        "api_key_id": api_key_id,
        "requested_limit": requested_limit,
        "has_cursor": has_cursor,
        "generators": generators,
        "rankers": rankers,
        "external_candidate_count": external_candidate_count,
        "item_count": item_count,
        "served_from": served_from,
        "preview": preview,
    }
    client.capture(
        distinct_id=user_did,
        event="slateGenerated",
        properties=annotate_event_properties(properties),
        timestamp=timestamp,
    )


def track_interaction(
    client: Posthog | None,
    user_did: str,
    event: str,
    feed_name: str,
    item_uri: str | None,
    timestamp: datetime,
    username: str | None = None,
    heavy_ranker_score: float | None = None,
    author_did: str | None = None,
) -> None:
    """Capture a Bluesky interaction event.

    ``event`` should already be camelCase (e.g. ``interactionLike``) per the
    module-level event naming convention -- callers pass through the event
    name as-is, no case conversion happens here.

    ``username`` is the caller's handle, carried so interaction events identify
    the user the same way ``feedLoaded`` does. It is optional and best-effort:
    an unresolved handle costs the identity properties, never the event.

    ``heavy_ranker_score`` contains only actual model output before median
    imputation. Both it and ``author_did`` are null when unavailable.
    """
    if client is None:
        return
    properties: dict = {
        "feed_name": feed_name,
        "heavy_ranker_score": heavy_ranker_score,
        "author_did": author_did,
    }
    if item_uri:
        properties["item_uri"] = item_uri
    properties.update(user_identity_properties(user_did, username))
    client.capture(
        distinct_id=user_did,
        event=event,
        properties=annotate_event_properties(properties),
        timestamp=timestamp,
    )


def track_redirect(
    client: Posthog | None,
    slug: str,
    to: str,
    utm_params: dict[str, str],
) -> None:
    """Capture a redirectClicked event for UTM click counting."""
    if client is None:
        return
    client.capture(
        distinct_id="redirect_service",
        event="redirectClicked",
        properties=annotate_event_properties({"slug": slug, "to": to, **utm_params}),
    )


def evaluate_feature_flags(
    client: Posthog | None,
    user_did: str,
    flag_keys: list[str],
) -> FeatureFlagEvaluations | None:
    """Evaluate flags once; callers default to False when no snapshot is available.

    ``is_internal`` (from ``app/internal_users.json``) is sent as a person
    property, so flags can target the team with a condition the SDK evaluates
    locally. A flag the SDK cannot evaluate locally falls back to PostHog, which
    sees the same property.
    """
    if client is None:
        return None
    try:
        # Leave access to each use site so $feature_flag_called reflects usage.
        return client.evaluate_flags(
            user_did,
            flag_keys=flag_keys,
            person_properties={"is_internal": is_internal(user_did)},
        )
    except Exception:
        logger.warning("PostHog feature flag evaluation failed for %s", user_did)
        return None


def llm_cg_enabled(client: Posthog | None, user_did: str) -> bool:
    """Whether the prompt-based (LLM) candidate generator is open to *user_did*.

    Gated by the ``llm-cg`` flag, rolled out to the internal cohort while the
    feature is in beta. Off unless PostHog says otherwise, so a missing key can
    never open it by accident. ``GE_LLM_CG_OPEN=true`` opens it to every user
    of the instance, for local development only.
    """
    if os.environ.get("GE_LLM_CG_OPEN", "").lower() == "true":
        return True
    flags = evaluate_feature_flags(client, user_did, [LLM_CG_FLAG])
    return bool(flags.get_flag(LLM_CG_FLAG)) if flags is not None else False


def request_less_heavy_ranker_enabled(client: Posthog | None, user_did: str) -> bool:
    """Enable requestLess ranking only for an explicitly enabled boolean flag."""
    try:
        flags = evaluate_feature_flags(client, user_did, [REQUEST_LESS_HEAVY_RANKER_FLAG])
        return flags is not None and flags.get_flag(REQUEST_LESS_HEAVY_RANKER_FLAG) is True
    except Exception:
        logger.warning("PostHog requestLess heavy-ranker flag access failed for %s", user_did)
        return False
