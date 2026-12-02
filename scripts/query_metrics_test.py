from datetime import UTC, datetime

from query_metrics import build_params, format_rows, group_by_field, percentile_bound


def distribution(bounds, counts, mean=0.0):
    return {
        "count": str(sum(counts)),
        "mean": mean,
        "bucketOptions": {"explicitBuckets": {"bounds": bounds}},
        "bucketCounts": [str(c) for c in counts],
    }


def series(labels, value, resource=None):
    return {
        "metric": {"labels": labels},
        "resource": {"labels": resource or {}},
        "points": [{"value": value}],
    }


def test_group_by_field_maps_metric_and_resource_labels():
    assert group_by_field("op") == "metric.labels.op"
    assert group_by_field("resource.task_id") == "resource.labels.task_id"
    assert group_by_field("resource.labels.task_id") == "resource.labels.task_id"


def test_build_params_uses_one_alignment_period_for_the_window():
    params = dict(
        build_params(
            "feed.request.duration_ms",
            "prod",
            datetime(2026, 12, 1, 5, tzinfo=UTC),
            datetime(2026, 12, 1, 7, tzinfo=UTC),
            ["surface"],
            ['metric.labels.traffic="real"'],
        )
    )

    assert params["aggregation.alignmentPeriod"] == "7200s"
    assert params["aggregation.groupByFields"] == "metric.labels.surface"
    assert params["filter"] == (
        'metric.type="custom.googleapis.com/greenearth-api/feed.request.duration_ms"'
        ' AND resource.labels.namespace="prod" AND metric.labels.traffic="real"'
    )


def test_percentile_bound_returns_the_bucket_upper_bound():
    dist = distribution([10, 20, 50], [5, 3, 1, 1])

    assert percentile_bound(dist, 0.5) == 10
    assert percentile_bound(dist, 0.8) == 20
    assert percentile_bound(dist, 0.9) == 50
    assert percentile_bound(dist, 1.0) == float("inf")


def test_percentile_bound_of_an_empty_distribution_is_none():
    assert percentile_bound(distribution([10], [0, 0]), 0.5) is None


def test_format_rows_orders_by_count_and_skips_empty_groups():
    rows = format_rows(
        [
            series(
                {"op": "get_user"}, {"distributionValue": distribution([10, 20], [1, 0, 0], 4.0)}
            ),
            series(
                {"op": "snapshot_merge"},
                {"distributionValue": distribution([10, 20], [0, 3, 0], 15.0)},
            ),
            series({"op": "unused"}, {"distributionValue": distribution([10, 20], [0, 0, 0])}),
        ],
        ["op"],
    )

    assert len(rows) == 2
    assert rows[0].startswith("snapshot_merge")
    assert "n=3" in rows[0]
    assert "p50<=20" in rows[0]


def test_format_rows_sums_counters_and_reads_resource_labels():
    rows = format_rows(
        [series({}, {"int64Value": "42"}, resource={"task_id": "abc"})],
        ["resource.task_id"],
    )

    assert rows == [f"{'abc':<48} sum=42"]
