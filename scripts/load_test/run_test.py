"""Tests for run.py's feed checks, which run before any request is sent."""

import argparse
import json

import pytest

from load_test import run


def _args(tmp_path, feed: str) -> argparse.Namespace:
    users = tmp_path / "users.json"
    users.write_text(json.dumps({"users": [{"did": "did:plc:a"}, {"did": "did:plc:b"}]}))
    return argparse.Namespace(
        users=str(users),
        target="bridgeu",
        feed=feed,
        seed=1,
        rate=10,
        duration=1,
        concurrency=1,
        mean_pages=1,
        force=False,
        dry_run=True,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "feed", ["bridgeu", "passthrough", "da", "bridgeu:50,passthrough:50", "bridgeu:50,da:50"]
)
async def test_bridgeu_target_accepts_its_load_test_feeds(tmp_path, feed):
    await run.run(_args(tmp_path, feed))


@pytest.mark.asyncio
@pytest.mark.parametrize("feed", ["unknown", "your-feed", "da:50,your-feed:50"])
async def test_bridgeu_target_rejects_other_feeds(tmp_path, feed):
    with pytest.raises(SystemExit, match="--target bridgeu"):
        await run.run(_args(tmp_path, feed))
