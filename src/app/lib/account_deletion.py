"""Server-only per-DID deletion state, outside the recursively deleted user tree."""

from google.cloud.firestore import AsyncClient

COLLECTION = "account_deletions"


async def read_state(db: AsyncClient, did: str) -> dict:
    return (await db.collection(COLLECTION).document(did).get()).to_dict() or {}


def blocked(state: dict, issued_at: float | None = None) -> bool:
    """Allow fresh activity after completion, but reject older sessions and replays."""
    if not state:
        return False
    if state.get("paused") is not False or state.get("phase") != "complete":
        return True
    return issued_at is not None and issued_at <= state["cutoff"]


async def suppressed(db: AsyncClient, did: str, issued_at: float | None = None) -> bool:
    return blocked(await read_state(db, did), issued_at)
