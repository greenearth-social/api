from datetime import UTC, datetime, timedelta

from repeat_loads import compare_sessions, format_stats, gap_bucket

T0 = datetime(2026, 12, 1, 12, tzinfo=UTC)


def posts(*ids):
    return [f"at://post/{i}" for i in ids]


def test_gap_bucket_edges():
    assert gap_bucket(30) == "<=30s"
    assert gap_bucket(31) == "30s-2m"
    assert gap_bucket(600) == "2m-10m"
    assert gap_bucket(10_000) == ">30m"


def test_compare_sessions_pairs_consecutive_sessions_in_time_order():
    sessions = [
        # Deliberately out of order: pairs are formed after sorting by time.
        (T0 + timedelta(seconds=20), posts(1, 2, 3, 5)),
        (T0, posts(1, 2, 3, 4)),
        (T0 + timedelta(minutes=45), posts(7, 8)),
    ]

    stats = compare_sessions([sessions])

    assert stats["<=30s"]["pairs"] == 1
    assert stats["<=30s"]["overlap_sum"] == 0.75
    assert stats["<=30s"]["overlap_half"] == 1
    assert stats[">30m"]["pairs"] == 1
    assert stats[">30m"]["overlap_sum"] == 0


def test_compare_sessions_counts_earlier_sessions_that_paged():
    long_session = posts(*range(60))

    stats = compare_sessions([[(T0, long_session), (T0 + timedelta(minutes=5), posts(1))]])

    assert stats["2m-10m"]["earlier_paged"] == 1


def test_format_stats_skips_empty_buckets():
    stats = compare_sessions([[(T0, posts(1)), (T0 + timedelta(seconds=10), posts(1))]])

    lines = format_stats(stats)

    assert len(lines) == 1
    assert "pairs=    1" in lines[0]
    assert "mean_top30_overlap=100%" in lines[0]
