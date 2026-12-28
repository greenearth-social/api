#!/usr/bin/env python3
"""Profile request-time DiD scoring under a burst of candidates.

Starts a local mock of the DiD API with a fixed latency, points the real client
at it, and scores a batch of synthetic candidates through score_candidates()
under pyinstrument. Needs no GE_DID_API_KEY and uses no quota. If requests queue
on our side, elapsed time grows with the number of candidates; if not, it stays
near the mock latency (issue #250 was the first kind).

    pipenv run python scripts/profile_did.py --candidates 500

Output: an HTML flame chart under ./profiles/ and a wall-clock summary.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from aiohttp import web

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

_MOCK_PORT = 8099
_MOCK_LATENCY_SECONDS = 0.2


async def _mock_score(request: web.Request) -> web.Response:
    body = await request.json()
    await asyncio.sleep(_MOCK_LATENCY_SECONDS)
    scores = dict.fromkeys(body["attributes"], 0.5)
    return web.json_response({"scores": [scores] * len(body["texts"]), "model": body["model"]})


async def _start_mock_server() -> web.AppRunner:
    app = web.Application()
    app.router.add_post("/api/v1/score", _mock_score)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", _MOCK_PORT)
    await site.start()
    return runner


async def _main_async(n_candidates: int, profile_dir: Path) -> None:
    os.environ.setdefault("GE_DID_API_KEY", "local-mock-key")
    os.environ["GE_DID_HOST"] = f"http://127.0.0.1:{_MOCK_PORT}"

    runner = await _start_mock_server()

    from pyinstrument import Profiler

    from app.lib.did import close_did_client
    from app.lib.perspective import score_candidates
    from app.models import CandidatePost

    candidates = [
        CandidatePost(
            at_uri=f"at://profile/synthetic/{i}",
            content=f"Synthetic profiling candidate #{i} with enough text to score.",
            language="en",
            score=0.0,
            minilm_l12_embedding=None,
            generator_name="profile_did",
        )
        for i in range(n_candidates)
    ]

    profiler = Profiler(interval=0.001, async_mode="enabled")
    profiler.start()
    start = time.monotonic()
    scores = await score_candidates(candidates)
    elapsed = time.monotonic() - start
    profiler.stop()

    await close_did_client()
    await runner.cleanup()

    profile_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    output_path = profile_dir / f"{ts}-did-{n_candidates}candidates.html"
    output_path.write_text(profiler.output_html())

    scored = sum(1 for s in scores.values() if s is not None)
    print(f"candidates={n_candidates} scored={scored} elapsed_s={elapsed:.2f}")
    print(f"mean_s_per_candidate={elapsed / n_candidates:.4f}")
    print(
        f"mock_latency_s={_MOCK_LATENCY_SECONDS} "
        f"(fully-parallel floor: ~{_MOCK_LATENCY_SECONDS:.2f}s)"
    )
    print(f"profile written to {output_path}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--candidates", type=int, default=500,
        help="Number of synthetic candidates to score concurrently (default: 500)",
    )
    parser.add_argument(
        "--profile-dir", type=Path, default=Path("profiles"),
        help="Directory to write the pyinstrument HTML report to (default: ./profiles)",
    )
    args = parser.parse_args()
    asyncio.run(_main_async(args.candidates, args.profile_dir))


if __name__ == "__main__":
    main()
