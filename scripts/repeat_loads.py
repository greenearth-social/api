#!/usr/bin/env python3
"""Compare each user's back-to-back feed sessions (read-only Firestore).

For every pair of consecutive sessions by the same user on the same feed,
reports how far apart they were, whether the earlier session went past the
first page, and how many of the later session's top 30 posts the earlier one
also had. Sized the repeat-load reuse in #660.

Usage:
    cd api
    pipenv run python scripts/repeat_loads.py --env prod --hours 16

Cost: there is no collection-group index on ``feed_activity.last_render_at``
or ``feed_snapshots.generated_at``, so finding recently active users scans
every ``feed_activity`` document (~1.4M in prod on 2026-12-01, about $0.80 of
reads). The per-user snapshot reads are small by comparison.

Requires application-default credentials with Firestore read access.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime, timedelta

PROJECT_ID = "greenearth-471522"
TOP_N = 30
# Sessions longer than this many items went past the first page (30 items).
PAGED_ITEMS = 40
GAP_BUCKETS: list[tuple[float, str]] = [
    (30, "<=30s"),
    (120, "30s-2m"),
    (600, "2m-10m"),
    (1800, "10m-30m"),
    (float("inf"), ">30m"),
]

Session = tuple[datetime, Sequence[str]]
# Per gap bucket: pairs, earlier_paged, overlap_sum, overlap_half.
BucketStats = dict[str, float]


def gap_bucket(seconds: float) -> str:
    return next(label for limit, label in GAP_BUCKETS if seconds <= limit)


def compare_sessions(sessions_by_user_feed: Iterable[Sequence[Session]]) -> dict[str, BucketStats]:
    """Per gap bucket: pairs, earlier-session-paged count, and summed top-N overlap."""
    stats: dict[str, BucketStats] = {label: defaultdict(float) for _, label in GAP_BUCKETS}
    for sessions in sessions_by_user_feed:
        ordered = sorted(sessions, key=lambda s: s[0])
        for (t0, earlier), (t1, later) in zip(ordered, ordered[1:], strict=False):
            bucket = stats[gap_bucket((t1 - t0).total_seconds())]
            later_top = set(later[:TOP_N])
            overlap = len(set(earlier[:TOP_N]) & later_top) / max(1, len(later_top))
            bucket["pairs"] += 1
            bucket["earlier_paged"] += len(earlier) > PAGED_ITEMS
            bucket["overlap_sum"] += overlap
            bucket["overlap_half"] += overlap >= 0.5
    return stats


def format_stats(stats: dict[str, BucketStats]) -> list[str]:
    lines = []
    for _, label in GAP_BUCKETS:
        c = stats[label]
        if not c["pairs"]:
            continue
        lines.append(
            f"{label:>8} pairs={int(c['pairs']):5d}"
            f" earlier_went_past_page_1={c['earlier_paged'] / c['pairs']:.0%}"
            f" mean_top{TOP_N}_overlap={c['overlap_sum'] / c['pairs']:.0%}"
            f" overlap>=50%={c['overlap_half'] / c['pairs']:.0%}"
        )
    return lines


def active_users(db, since: datetime, page_size: int = 2000) -> set[str]:
    """Users with a feed render since *since*, from a paged scan of ``feed_activity``."""
    users: set[str] = set()
    last = None
    while True:
        query = (
            db.collection_group("feed_activity")
            .select(["last_render_at"])
            .order_by("__name__")
            .limit(page_size)
        )
        if last is not None:
            query = query.start_after(last)
        page = list(query.stream())
        for doc in page:
            rendered = (doc.to_dict() or {}).get("last_render_at")
            if rendered and rendered >= since:
                users.add(doc.reference.parent.parent.id)
        if len(page) < page_size:
            return users
        last = page[-1]


def user_sessions(
    db, users: Iterable[str], since: datetime
) -> dict[tuple[str, str], list[Session]]:
    from google.cloud import firestore

    sessions: dict[tuple[str, str], list[Session]] = defaultdict(list)
    for user in users:
        query = (
            db.collection("users")
            .document(user)
            .collection("feed_snapshots")
            .where(filter=firestore.FieldFilter("generated_at", ">=", since))
        )
        for snap in query.select(["generated_at", "items", "feed_name"]).stream():
            data = snap.to_dict() or {}
            sessions[(user, data.get("feed_name") or "")].append(
                (data["generated_at"], data.get("items") or [])
            )
    return sessions


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--env", default="prod", choices=["prod", "stage"])
    parser.add_argument("--hours", type=float, default=16)
    args = parser.parse_args()

    from google.cloud import firestore

    db = firestore.Client(project=PROJECT_ID, database=f"greenearth-{args.env}")
    since = datetime.now(UTC) - timedelta(hours=args.hours)
    users = active_users(db, since)
    sessions = user_sessions(db, users, since)
    n_sessions = sum(map(len, sessions.values()))
    print(f"active users={len(users)} sessions={n_sessions} user_feeds={len(sessions)}")
    for line in format_stats(compare_sessions(sessions.values())):
        print(line)


if __name__ == "__main__":
    main()
