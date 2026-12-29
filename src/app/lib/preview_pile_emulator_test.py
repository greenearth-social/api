"""Opt-in preview-pile round trip against a local Firestore emulator only."""

import logging
import os
from datetime import timedelta
from uuid import uuid4

import pytest
import pytest_asyncio
from google.auth.credentials import AnonymousCredentials
from google.cloud.firestore import AsyncClient
from google.cloud.firestore_v1._helpers import encode_dict
from google.cloud.firestore_v1.types import document

from .firestore import USERS_COLLECTION, user_doc_id
from .preview_pile import (
    MAX_PILE_BYTES,
    PREVIEW_PILES_SUBCOLLECTION,
    build_pile,
    estimated_size,
    read_pile,
    store_pile,
)
from .preview_pile_test import FEED, GENERATED_AT, USER_DID, _inputs, make_capture

pytestmark = pytest.mark.asyncio

logger = logging.getLogger(__name__)

PATH_SEGMENTS = [USERS_COLLECTION, user_doc_id(USER_DID), PREVIEW_PILES_SUBCOLLECTION, FEED]


def _pile_ref(db: AsyncClient):
    return (
        db.collection(USERS_COLLECTION)
        .document(user_doc_id(USER_DID))
        .collection(PREVIEW_PILES_SUBCOLLECTION)
        .document(FEED)
    )


@pytest_asyncio.fixture
async def pile_db(monkeypatch):
    emulator_host = os.environ.get("FIRESTORE_PILE_TEST_EMULATOR_HOST")
    if not emulator_host:
        pytest.skip("Set FIRESTORE_PILE_TEST_EMULATOR_HOST to run local emulator tests")
    # Never inherit the application's project/database or accidentally use live
    # credentials. A unique demo project also isolates simultaneous test runs.
    monkeypatch.setenv("FIRESTORE_EMULATOR_HOST", emulator_host)
    db = AsyncClient(
        project=f"demo-preview-pile-{uuid4().hex[:12]}",
        database="(default)",
        credentials=AnonymousCredentials(),
    )
    try:
        yield db
    finally:
        await _pile_ref(db).delete()
        db.close()


async def test_a_200_candidate_pile_round_trips_through_the_emulator(pile_db, caplog):
    pile = build_pile(make_capture(200), user_did=USER_DID, feed_name=FEED, inputs=_inputs())
    assert pile is not None

    assert await store_pile(pile_db, pile) == "stored"
    read = await read_pile(pile_db, USER_DID, FEED, now=GENERATED_AT + timedelta(minutes=1))

    assert read is not None
    assert len(read.candidates) == 200
    assert [c.embedding for c in read.candidates] == [c.embedding for c in pile.candidates]
    assert read.expires_at == pile.expires_at
    assert read == pile

    # The stored size: the re-read fields encoded as Firestore protobuf values.
    snapshot = await _pile_ref(pile_db).get()
    stored_bytes = document.Document.pb(
        document.Document(fields=encode_dict(snapshot.to_dict()))
    ).ByteSize()
    estimate = estimated_size(pile.model_dump(), path_segments=PATH_SEGMENTS)
    with caplog.at_level(logging.INFO):
        logger.info("Preview pile stored_bytes=%d estimated_size=%d", stored_bytes, estimate)
    assert estimate < MAX_PILE_BYTES
