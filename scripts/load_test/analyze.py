#!/usr/bin/env python3
"""Analyze a load-test run (issue api#189).

Reports client-side latency/error stats from the generator's JSONL output,
then prints a deep-link to the Cloud Monitoring dashboard (with the run
window pre-set) for server-side signals — Cloud Monitoring metrics and
Cloud Run logs, comparing load-test traffic against real traffic over the
run window. See ``monitoring/README.md`` for the dashboard playbook.

This script deliberately reads **nothing from Firestore** — all cohort/DID
context it needs is stamped on every record in the results file — so it can be
run after scripts/load_test/cleanup.py has already removed the test data.

Run from the api/ directory:

    pipenv run python scripts/load_test/analyze.py --results results.jsonl \
        --environment stage
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
from collections import defaultdict
from datetime import UTC, datetime, timedelta

import httpx
from rich.console import Console
from rich.table import Table

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # scripts/

from load_test.lib import (
    CLOUD_RUN_SERVICES,
    GCP_PROJECT,
    dashboard_url,
    gcloud_env,
    percentiles,
)

console = Console()


def _read_records(paths: list[str]) -> list[dict]:
    records: list[dict] = []
    for path in paths:
        with open(path) as f:
            for line in f:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
    if not records:
        raise SystemExit("No records found in results file(s)")
    return records


def _window(records: list[dict], pad_min: float) -> tuple[datetime, datetime]:
    times = [datetime.fromisoformat(r["ts"]) for r in records if r.get("ts")]
    start = min(times) - timedelta(minutes=pad_min)
    end = max(times) + timedelta(minutes=pad_min)
    return start, end


def _client_summary(records: list[dict]) -> None:
    console.print("\n[bold]Client-side latency by feed × phase × cohort[/bold]")
    table = Table(box=None)
    table.add_column("feed")
    table.add_column("phase")
    table.add_column("cohort")
    table.add_column("count", justify="right")
    table.add_column("errors", justify="right")
    table.add_column("p50", justify="right")
    table.add_column("p95", justify="right")
    table.add_column("p99", justify="right")

    groups: dict[tuple[str, str, str], list[dict]] = defaultdict(list)
    for r in records:
        phase = r.get("phase", "?")
        operation = r.get("operation")
        if phase == "page" and operation in {"cached", "generate"}:
            phase = f"page/{operation}"
        groups[(r.get("feed", "?"), phase, r.get("cohort", "?"))].append(r)

    for feed, phase, cohort in sorted(groups):
        rows = groups[(feed, phase, cohort)]
        errors = sum(1 for r in rows if r.get("status") != 200 or r.get("error"))
        successful = [
            r["latency_ms"] for r in rows if r.get("status") == 200 and not r.get("error")
        ]
        lat = percentiles(successful) if successful else {}
        table.add_row(
            feed,
            phase,
            cohort,
            str(len(rows)),
            str(errors),
            f"{lat[50]:.0f}" if lat else "—",
            f"{lat[95]:.0f}" if lat else "—",
            f"{lat[99]:.0f}" if lat else "—",
        )
    console.print(table)

    first_pages = [
        r
        for r in records
        if r.get("phase") == "initial" and r.get("status") == 200 and not r.get("error")
    ]
    if first_pages and all("num_items" in r for r in first_pages):
        empty = sum(r["num_items"] == 0 for r in first_pages)
        short = sum(0 < r["num_items"] <= 5 for r in first_pages)
        fill = [
            r["num_items"] / r["requested_items"]
            for r in first_pages
            if r.get("requested_items", 0) > 0
        ]
        if fill:
            console.print(f"Mean first-page fill {sum(fill) / len(fill):.1%}")
        console.print(
            f"First pages: empty {empty}/{len(first_pages)}, 1–5 items {short}/{len(first_pages)}"
        )

    interactions = [r for r in records if r.get("accepted_items") is not None]
    if interactions:
        sent = sum(r["num_items"] for r in interactions)
        accepted = sum(r["accepted_items"] for r in interactions)
        console.print(f"Interactions in responses with counts: sent {sent}, accepted {accepted}")

    total = len(records)
    errors = sum(1 for r in records if r.get("status") != 200 or r.get("error"))
    timeouts = sum(str(r.get("error", "")).endswith("Timeout") for r in records)
    client_errors = sum(r.get("status") == 0 for r in records) - timeouts
    bad_requests = sum(400 <= (r.get("status") or 0) < 500 for r in records)
    server_errors = sum(500 <= (r.get("status") or 0) < 600 for r in records)
    console.print(
        f"[dim]total requests {total}, errors {errors} "
        f"({errors / total:.1%}), 4xx {bad_requests}, 5xx {server_errors}, "
        f"timeouts {timeouts}, other client errors {client_errors}[/dim]"
    )


# OTel resource attribute service.namespace (set to the environment in
# metrics.py) surfaces as this monitored-resource label in Cloud Monitoring.
# It separates stage from prod, which share the project and the metric type.
ENV_RESOURCE_LABEL = "namespace"
METRIC_PREFIX = "custom.googleapis.com/greenearth-api"

# The percentiles to pull, mapped to Cloud Monitoring cross-series reducers.
# feed.render.duration_ms is exported as a CUMULATIVE DISTRIBUTION, and the
# ALIGN_PERCENTILE_* *aligners* reject that metric kind. Instead we align with
# ALIGN_DELTA (valid on cumulative → a per-period delta distribution) and take
# the percentile with a REDUCE_PERCENTILE_* *reducer*, which accepts
# distribution-typed series. It's all server-side, so we never reconstruct the
# distribution client-side (no cumulative double-counting, no mean-of-means);
# and reducing merges the per-instance distributions before taking the
# percentile, rather than averaging per-instance percentiles.
_PERCENTILE_REDUCERS = {
    50: "REDUCE_PERCENTILE_50",
    95: "REDUCE_PERCENTILE_95",
    99: "REDUCE_PERCENTILE_99",
}


def build_percentile_request(
    monitoring_v3,
    project: str,
    metric_type: str,
    env: str,
    interval,
    percentile: int,
    alignment_seconds: int,
):
    """Build a ListTimeSeries request for one percentile, grouped by traffic class.

    Each series is aligned with ALIGN_DELTA over the whole window (converting the
    cumulative distribution to a single delta distribution per series), then
    reduced across series (e.g. per-instance) within each ``traffic`` label to the
    requested percentile. Filtered to one environment so stage and prod — which
    write the same metric type to the same project — are never mixed.
    """
    reducer = getattr(monitoring_v3.Aggregation.Reducer, _PERCENTILE_REDUCERS[percentile])
    aggregation = monitoring_v3.Aggregation(
        alignment_period={"seconds": alignment_seconds},
        per_series_aligner=monitoring_v3.Aggregation.Aligner.ALIGN_DELTA,
        cross_series_reducer=reducer,
        group_by_fields=["metric.label.traffic"],
    )
    return monitoring_v3.ListTimeSeriesRequest(
        name=f"projects/{project}",
        filter=f'metric.type = "{metric_type}" AND resource.labels.{ENV_RESOURCE_LABEL} = "{env}"',
        interval=interval,
        aggregation=aggregation,
        view=monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
    )


def _server_metrics(project: str, env: str, start: datetime, end: datetime) -> None:
    try:
        from google.cloud import monitoring_v3
    except ImportError:
        console.print("[yellow]google-cloud-monitoring not installed; skipping metrics.[/yellow]")
        return

    client = monitoring_v3.MetricServiceClient()
    interval = monitoring_v3.TimeInterval(
        {
            "start_time": {"seconds": int(start.timestamp())},
            "end_time": {"seconds": int(end.timestamp())},
        }
    )
    # One alignment bucket spanning the whole window: each series collapses to a
    # single aligned percentile point.
    alignment_seconds = max(60, int((end - start).total_seconds()))
    metric = f"{METRIC_PREFIX}/feed.render.duration_ms"

    console.print(
        f"\n[bold]Server-side feed.render.duration_ms by traffic class[/bold] [dim]({env})[/dim]"
    )

    # traffic -> {percentile -> value}
    by_traffic: dict[str, dict[int, float]] = defaultdict(dict)
    try:
        for percentile in _PERCENTILE_REDUCERS:
            request = build_percentile_request(
                monitoring_v3, project, metric, env, interval, percentile, alignment_seconds
            )
            for series in client.list_time_series(request=request):
                traffic = series.metric.labels.get("traffic", "(unlabeled)")
                if series.points:
                    # Mean across aligned points (usually one) for this series.
                    vals = [p.value.double_value for p in series.points]
                    by_traffic[traffic][percentile] = sum(vals) / len(vals)
    except Exception as exc:  # pragma: no cover - network dependent
        console.print(f"[yellow]Cloud Monitoring query failed: {exc}[/yellow]")
        return

    if not by_traffic:
        console.print(
            "[yellow]No feed.render.duration_ms series in the window "
            f"(check the '{ENV_RESOURCE_LABEL}' resource label matches '{env}').[/yellow]"
        )
        return

    table = Table(box=None)
    table.add_column("traffic")
    table.add_column("p50", justify="right")
    table.add_column("p95", justify="right")
    table.add_column("p99", justify="right")
    for traffic in sorted(by_traffic):
        vals = by_traffic[traffic]
        table.add_row(
            traffic,
            f"{vals.get(50, 0):.0f}",
            f"{vals.get(95, 0):.0f}",
            f"{vals.get(99, 0):.0f}",
        )
    console.print(table)


def _server_logs(service: str, project: str, start: datetime, end: datetime) -> None:
    console.print("\n[bold]Cloud Run log counts in the window[/bold]")
    base_filter = (
        f'resource.type="cloud_run_revision" '
        f'resource.labels.service_name="{service}" '
        f'timestamp>="{start.isoformat()}" timestamp<="{end.isoformat()}"'
    )
    for label, extra in (
        ("errors (severity>=ERROR)", "severity>=ERROR"),
        ("slow_es_query", 'textPayload=~"slow_es_query"'),
    ):
        try:
            out = subprocess.check_output(
                [
                    "gcloud",
                    "logging",
                    "read",
                    f"{base_filter} {extra}",
                    "--project",
                    project,
                    "--format",
                    "value(timestamp)",
                    "--limit",
                    "1000",
                ],
                text=True,
                env=gcloud_env(),
            )
            count = len([ln for ln in out.splitlines() if ln.strip()])
            console.print(f"  {label}: [bold]{count}[/bold]")
        except subprocess.CalledProcessError as exc:  # pragma: no cover
            console.print(f"  {label}: [yellow]query failed ({exc})[/yellow]")


# Labels of the BridgEU metrics queried below, copied from bridg-eu's
# api/src/app/lib/metrics.py. Names differ between metrics there (``op`` vs
# ``operation``, ``result`` vs ``outcome``), so check that file before editing a
# query. analyze_test.py fails if a query uses a label not listed here.
BRIDGEU_METRIC_LABELS: dict[str, frozenset[str]] = {
    "bridgeu_feed_phase_duration_seconds": frozenset({"feed", "page", "operation", "traffic"}),
    "bridgeu_da_query_duration_seconds": frozenset({"feed"}),
    "bridgeu_mysky_request_duration_seconds": frozenset({"op"}),
    "bridgeu_da_fallbacks_total": frozenset({"feed", "kind", "reason"}),
    "bridgeu_feed_posts_by_generator_total": frozenset({"feed", "page", "generator"}),
    "bridgeu_mysky_degraded_total": frozenset({"stage", "component"}),
    "bridgeu_interactions_total": frozenset({"result"}),
}


def bridgeu_queries(window: str) -> dict[str, str]:
    """PromQL for the BridgEU summary, keyed by the label printed for each."""
    phases = 'bridgeu_feed_phase_duration_seconds_bucket{traffic="load_test"}'
    return {
        "Test feed p95 (seconds)": (
            f"histogram_quantile(0.95, sum by (le, feed, page, operation) "
            f"(increase({phases}{window})))"
        ),
        "DA lookup p95 (seconds)": (
            f"histogram_quantile(0.95, sum by (le, feed) "
            f"(increase(bridgeu_da_query_duration_seconds_bucket{window})))"
        ),
        "MySky call p95 (seconds)": (
            f"histogram_quantile(0.95, sum by (le, op) "
            f"(increase(bridgeu_mysky_request_duration_seconds_bucket{window})))"
        ),
        "DA fallbacks": f"sum by (feed, reason) (increase(bridgeu_da_fallbacks_total{window}))",
        "Posts by source": (
            f"sum by (feed, generator) (increase(bridgeu_feed_posts_by_generator_total{window}))"
        ),
        "MySky degraded slates": (
            f"sum by (stage, component) (increase(bridgeu_mysky_degraded_total{window}))"
        ),
        "Interactions": f"sum by (result) (increase(bridgeu_interactions_total{window}))",
    }


def _bridgeu_metrics(url: str, start: datetime, end: datetime) -> None:
    seconds = max(1, math.ceil((end - start).total_seconds()))
    queries = bridgeu_queries(f"[{seconds}s]")
    console.print(
        "\n[bold]BridgEU Prometheus[/bold] "
        "(only test feed p95 is filtered to load-test traffic)"
    )
    with httpx.Client(timeout=10) as client:
        for label, query in queries.items():
            try:
                response = client.get(
                    f"{url.rstrip('/')}/api/v1/query",
                    params={"query": query, "time": end.timestamp()},
                )
                response.raise_for_status()
                results = response.json()["data"]["result"]
                for result in results:
                    labels = ", ".join(f"{k}={v}" for k, v in result["metric"].items())
                    console.print(f"{label} {labels}: {result['value'][1]}")
                if not results:
                    console.print(f"{label}: no samples")
            except (httpx.HTTPError, ValueError, KeyError):
                console.print(f"[yellow]{label}: Prometheus query failed[/yellow]")


def run(args: argparse.Namespace) -> None:
    entries = _read_records(args.results)
    sessions = [r for r in entries if r.get("type") == "session"]
    starts = [r for r in entries if r.get("type") == "session_start"]
    records = [r for r in entries if r.get("type") not in {"session", "session_start"}]
    if not records:
        raise SystemExit("No HTTP requests in results")
    start, end = _window(records, args.pad_min)
    if args.start:
        start = datetime.fromisoformat(args.start)
    if args.end:
        end = datetime.fromisoformat(args.end)
    console.print(
        f"[dim]Window: {start.astimezone(UTC).isoformat()} → "
        f"{end.astimezone(UTC).isoformat()}[/dim]"
    )

    _client_summary(records)
    if starts and sessions:
        first = min(datetime.fromisoformat(row["ts"]) for row in starts)
        end_of_sessions = max(datetime.fromisoformat(row["ts"]) for row in sessions)
        seconds = (end_of_sessions - first).total_seconds()
        queue = percentiles([row["queue_ms"] for row in starts])
        if seconds > 0:
            console.print(
                f"Over {seconds:.1f}s: {len(starts) * 60 / seconds:.1f} started and "
                f"{len(sessions) * 60 / seconds:.1f} completed sessions/min, "
                f"{len(records) / seconds:.1f} HTTP requests/s, "
                f"session queue p95 {queue[95]:.1f} ms"
            )

    url = dashboard_url(args.environment, start, end)
    if url:
        console.print(f"\n[bold]Dashboard (run window pre-set):[/bold] {url}")
    else:
        console.print(
            "\n[yellow]No dashboard ID recorded for this environment — "
            "run monitoring/deploy.sh first.[/yellow]"
        )

    if args.no_server:
        return
    if prometheus_url := getattr(args, "prometheus_url", None):
        _bridgeu_metrics(prometheus_url, start, end)
    _server_metrics(args.project, args.environment, start, end)
    _server_logs(CLOUD_RUN_SERVICES[args.environment], args.project, start, end)


def main() -> None:
    parser = argparse.ArgumentParser(description="Analyze a Green Earth load-test run")
    parser.add_argument("--results", nargs="+", required=True, help="JSONL file(s) from run.py")
    parser.add_argument(
        "--environment",
        "--env",
        dest="environment",
        choices=["stage", "prod"],
        default="stage",
    )
    parser.add_argument("--prometheus-url", help="BridgEU Prometheus base URL")
    parser.add_argument("--project", default=GCP_PROJECT)
    parser.add_argument("--start", help="ISO override for window start")
    parser.add_argument("--end", help="ISO override for window end")
    parser.add_argument("--pad-min", type=float, default=2.0, help="Padding around results window")
    parser.add_argument("--no-server", action="store_true", help="Client-side only")
    args = parser.parse_args()
    run(args)


if __name__ == "__main__":
    main()
