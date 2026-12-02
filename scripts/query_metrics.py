#!/usr/bin/env python3
"""Summarize one api metric from Cloud Monitoring over a time window.

Prints one row per label combination: n, mean and bucket-bound percentiles
for distributions, or the sum for counters. Used to check a deploy and to
size performance work (#602) without building a dashboard first.

Usage:
    cd api
    pipenv run python scripts/query_metrics.py feed.request.duration_ms \\
        --by surface page --where 'metric.labels.traffic="real"'
    pipenv run python scripts/query_metrics.py firestore.op.duration_ms \\
        --start 2026-12-01T05:00:00Z --by op --where 'metric.labels.page="first"'
    pipenv run python scripts/query_metrics.py eventloop.lag_ms --hours 1 --by resource.task_id
    pipenv run python scripts/query_metrics.py feed.ready_slate.shadow_age_seconds \\
        --by basis --buckets

METRIC is the name after ``custom.googleapis.com/greenearth-api/``. ``--by``
takes metric labels (``op``, ``page``) or resource labels (``resource.task_id``).
Percentiles are bucket upper bounds, so ``p95<=300`` means the 95th percentile
falls in the bucket ending at 300.

Requires ``gcloud`` authenticated with read access to Cloud Monitoring.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta

PROJECT_ID = "greenearth-471522"
METRIC_PREFIX = "custom.googleapis.com/greenearth-api/"
MONITORING_URL = f"https://monitoring.googleapis.com/v3/projects/{PROJECT_ID}/timeSeries"


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def group_by_field(label: str) -> str:
    """Map a ``--by`` label to its Monitoring ``groupByFields`` path."""
    if label.startswith("resource."):
        return "resource.labels." + label.removeprefix("resource.").removeprefix("labels.")
    return f"metric.labels.{label}"


def build_params(
    metric: str,
    env: str,
    start: datetime,
    end: datetime,
    by: list[str],
    where: list[str],
) -> list[tuple[str, str]]:
    """Query parameters that sum *metric* over [start, end) into one point per group."""
    flt = f'metric.type="{METRIC_PREFIX}{metric}" AND resource.labels.namespace="{env}"'
    for clause in where:
        flt += f" AND {clause}"
    params = [
        ("filter", flt),
        ("interval.startTime", start.strftime("%Y-%m-%dT%H:%M:%SZ")),
        ("interval.endTime", end.strftime("%Y-%m-%dT%H:%M:%SZ")),
        # One alignment period spanning the whole window. A fixed period such
        # as a day snaps to period boundaries and would include data from
        # before --start.
        ("aggregation.alignmentPeriod", f"{int((end - start).total_seconds())}s"),
        ("aggregation.perSeriesAligner", "ALIGN_DELTA"),
        ("aggregation.crossSeriesReducer", "REDUCE_SUM"),
    ]
    params += [("aggregation.groupByFields", group_by_field(label)) for label in by]
    return params


def fetch_series(params: list[tuple[str, str]]) -> list[dict]:
    token = subprocess.check_output(["gcloud", "auth", "print-access-token"], text=True).strip()
    series: list[dict] = []
    page_token = None
    while True:
        query = params + ([("pageToken", page_token)] if page_token else [])
        request = urllib.request.Request(
            f"{MONITORING_URL}?{urllib.parse.urlencode(query)}",
            headers={"Authorization": f"Bearer {token}"},
        )
        with urllib.request.urlopen(request) as response:
            body = json.load(response)
        series += body.get("timeSeries", [])
        page_token = body.get("nextPageToken")
        if not page_token:
            return series


def percentile_bound(distribution: dict, q: float) -> float | None:
    """Upper bound of the bucket holding the *q* quantile (``inf`` for the overflow bucket)."""
    count = int(distribution.get("count", 0))
    if not count:
        return None
    bounds = distribution["bucketOptions"].get("explicitBuckets", {}).get("bounds", [])
    seen = 0
    for i, bucket_count in enumerate(int(c) for c in distribution.get("bucketCounts", [])):
        seen += bucket_count
        if seen >= q * count:
            return bounds[i] if i < len(bounds) else float("inf")
    return None


def bucket_histogram(distribution: dict) -> str:
    bounds = distribution["bucketOptions"].get("explicitBuckets", {}).get("bounds", [])
    return " ".join(
        f"<={bounds[i] if i < len(bounds) else 'inf'}:{c}"
        for i, c in enumerate(int(c) for c in distribution.get("bucketCounts", []))
        if c
    )


def group_key(series: dict, by: list[str]) -> str:
    values = []
    for label in by:
        if label.startswith("resource."):
            values.append(series["resource"]["labels"].get(label.split(".")[-1], "-"))
        else:
            values.append(series["metric"].get("labels", {}).get(label, "-"))
    return " ".join(values) or "(all)"


def format_rows(series: list[dict], by: list[str], *, buckets: bool = False) -> list[str]:
    """One line per group, largest count first. Empty distributions are skipped."""
    rows: list[tuple[int, str]] = []
    for s in series:
        value = s["points"][0]["value"]
        key = group_key(s, by)
        if "distributionValue" in value:
            dist = value["distributionValue"]
            n = int(dist.get("count", 0))
            if not n:
                continue
            line = (
                f"{key:<48} n={n:<7} mean={dist.get('mean', 0):8.1f}"
                f" p50<={percentile_bound(dist, 0.5)} p90<={percentile_bound(dist, 0.9)}"
                f" p95<={percentile_bound(dist, 0.95)} p99<={percentile_bound(dist, 0.99)}"
            )
            if buckets:
                line += "\n    " + bucket_histogram(dist)
        else:
            n = int(value.get("int64Value", value.get("doubleValue", 0)))
            line = f"{key:<48} sum={n}"
        rows.append((n, line))
    return [line for _, line in sorted(rows, key=lambda row: -row[0])]


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("metric")
    parser.add_argument("--env", default="prod", choices=["prod", "stage"])
    parser.add_argument(
        "--start", help="ISO time, e.g. 2026-12-01T05:00:00Z (default: --hours before --end)"
    )
    parser.add_argument("--end", help="ISO time (default: now)")
    parser.add_argument("--hours", type=float, default=12)
    parser.add_argument("--by", nargs="*", default=[], help="labels to group by")
    parser.add_argument(
        "--where", action="append", default=[], help="extra Monitoring filter clause"
    )
    parser.add_argument(
        "--buckets", action="store_true", help="also print each group's bucket counts"
    )
    args = parser.parse_args()

    end = parse_time(args.end) if args.end else datetime.now(UTC).replace(microsecond=0)
    start = parse_time(args.start) if args.start else end - timedelta(hours=args.hours)
    series = fetch_series(build_params(args.metric, args.env, start, end, args.by, args.where))
    print(
        f"# {args.metric} {args.env} {start:%m-%d %H:%M}–{end:%m-%d %H:%M}Z {' '.join(args.where)}"
    )
    for line in format_rows(series, args.by, buckets=args.buckets):
        print(f"  {line}")


if __name__ == "__main__":
    main()
