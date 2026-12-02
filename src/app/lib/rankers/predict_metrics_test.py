"""Per-invocation outcomes for the shared ranker pipeline."""

import asyncio
from unittest.mock import create_autospec

import httpx
import pytest
from elastic_transport import ConnectionTimeout
from opentelemetry.sdk.metrics.export import (
    HistogramDataPoint,
    InMemoryMetricReader,
    NumberDataPoint,
)

from ...models import CandidatePost, RankedCandidate, RankModelSpec, RankPredictRequest, RankPredictResult
from .. import metrics as metrics_module
from ..metrics import MetricCollector
from ..request_context import reset_endpoint, reset_traffic, set_endpoint, set_traffic
from . import predict as predict_module
from .base import Ranker, RankerError, RankerExecutionError, RankerResult, RankerTimeoutError


@pytest.fixture
def ranker_metrics(monkeypatch):
    reader = InMemoryMetricReader()
    collector = MetricCollector._from_reader(reader, service_name="ranker-test", env="test")
    monkeypatch.setattr(metrics_module, "_metric_collector", collector)
    endpoint_token = set_endpoint("get_feed_skeleton")
    traffic_token = set_traffic("real")
    try:
        yield collector, reader
    finally:
        reset_traffic(traffic_token)
        reset_endpoint(endpoint_token)
        collector._provider.shutdown()


def _request():
    return RankPredictRequest(
        user_did="did:plc:test",
        models=[RankModelSpec(name="perspective", weight=1)],
        candidates=[CandidatePost(at_uri="at://post/a")],
    )


def _result(*, empty=False):
    rankings = [] if empty else [RankedCandidate(at_uri="at://post/a", rank=1, rank_score=0.8)]
    return RankerResult(model="perspective", result=RankPredictResult(rankings=rankings))


def _assert_outcomes(reader, expected):
    exported = reader.get_metrics_data()
    assert exported is not None
    metrics = {
        metric.name: metric.data.data_points
        for resource in exported.resource_metrics
        for scope in resource.scope_metrics
        for metric in scope.metrics
    }
    assert set(metrics) == {"rank.model.outcome_count", "rank.model.duration_ms"}
    labels = {"endpoint": "get_feed_skeleton", "traffic": "real"}
    outcomes = metrics["rank.model.outcome_count"]
    assert len(outcomes) == len(expected)
    for point in outcomes:
        assert isinstance(point, NumberDataPoint)
        assert point.value == 1
        assert point.attributes is not None
        model_name, role = point.attributes["model_name"], point.attributes["role"]
        assert point.attributes == {
            **labels, "model_name": model_name, "role": role, "outcome": expected[(model_name, role)]
        }
    durations = metrics["rank.model.duration_ms"]
    assert len(durations) == len(expected)
    duration_keys = set()
    for point in durations:
        assert isinstance(point, HistogramDataPoint)
        assert point.count == 1
        assert point.sum >= 0
        assert point.attributes is not None
        duration_keys.add((point.attributes["model_name"], point.attributes["role"]))
        assert point.attributes == {
            **labels, "model_name": point.attributes["model_name"], "role": point.attributes["role"]
        }
    assert duration_keys == set(expected)


def _assert_single_outcome(reader, outcome, *, required=True):
    _assert_outcomes(reader, {("perspective", "required" if required else "diagnostic"): outcome})


@pytest.mark.asyncio
@pytest.mark.parametrize("empty", [False, True])
async def test_successful_ranker_records_one_success_including_empty_results(ranker_metrics, empty):
    _, reader = ranker_metrics
    result = _result(empty=empty)
    ranker = create_autospec(Ranker, instance=True)
    ranker.predict.return_value = result
    request = _request()

    actual = await predict_module._run_one(None, request.user_did, request, "perspective", ranker, required=True)

    assert actual is result
    _assert_single_outcome(reader, "success")


@pytest.mark.asyncio
@pytest.mark.parametrize("inactive_first", [False, True])
@pytest.mark.parametrize("outcome", ["success", "error", "timeout", "deadline"])
async def test_zero_weight_ranker_records_diagnostic_outcome_without_failing_request(
    ranker_metrics, monkeypatch, inactive_first, outcome
):
    _, reader = ranker_metrics
    result = _result()
    active = create_autospec(Ranker, instance=True)
    active.predict.return_value = result
    cancelled = asyncio.Event()

    async def diagnose(*_args):
        if outcome == "error":
            raise RuntimeError("diagnostic service unavailable")
        if outcome == "timeout":
            raise TimeoutError("diagnostic dependency deadline")
        if outcome == "deadline":
            try:
                await asyncio.Future()
            finally:
                cancelled.set()
        return result.model_copy(update={"model": "heavy_ranker"})

    inactive = create_autospec(Ranker, instance=True)
    inactive.predict.side_effect = diagnose
    if outcome == "deadline":
        monkeypatch.setattr(predict_module, "RANK_MODEL_TIMEOUT_SEC", 0.01)
    monkeypatch.setattr(
        predict_module, "get_ranker", {"perspective": active, "heavy_ranker": inactive}.get
    )
    request = _request()
    request.models.append(RankModelSpec(name="heavy_ranker", weight=0))
    if inactive_first:
        request.models.reverse()

    actual = await predict_module.run_predict(request, es=None)

    assert actual == result.result
    active.predict.assert_awaited_once_with(None, request.user_did, request.candidates)
    inactive.predict.assert_awaited_once_with(None, request.user_did, request.candidates)
    if outcome == "deadline":
        assert cancelled.is_set()
    # Diagnostic failures remain visible without polluting required-call rates.
    _assert_outcomes(reader, {
        ("perspective", "required"): "success",
        ("heavy_ranker", "diagnostic"): "timeout" if outcome == "deadline" else outcome,
    })


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        TimeoutError("dependency deadline"),
        httpx.ReadTimeout("HTTP deadline"),
        ConnectionTimeout("Elasticsearch deadline"),
        RankerTimeoutError("perspective", "wrapped dependency timeout"),
    ],
)
async def test_dependency_timeouts_record_one_timeout_and_propagate(ranker_metrics, error):
    _, reader = ranker_metrics
    ranker = create_autospec(Ranker, instance=True)
    ranker.predict.side_effect = error
    request = _request()

    with pytest.raises(RankerTimeoutError) as raised:
        await predict_module._run_one(None, request.user_did, request, "perspective", ranker, required=True)

    if isinstance(error, RankerTimeoutError):
        assert raised.value is error
    else:
        assert raised.value.__cause__ is error
    _assert_single_outcome(reader, "timeout")


@pytest.mark.asyncio
async def test_ranker_deadline_records_timeout_after_cancelling_work(ranker_metrics, monkeypatch):
    _, reader = ranker_metrics
    cancelled = asyncio.Event()

    async def hang(*args):
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    monkeypatch.setattr(predict_module, "RANK_MODEL_TIMEOUT_SEC", 0.01)
    ranker = create_autospec(Ranker, instance=True)
    ranker.predict.side_effect = hang
    request = _request()

    with pytest.raises(RankerTimeoutError):
        await predict_module._run_one(None, request.user_did, request, "perspective", ranker, required=True)

    assert cancelled.is_set()
    _assert_single_outcome(reader, "timeout")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        ValueError("malformed response"),
        RankerExecutionError("perspective", "upstream failed"),
        RankerError("ranking cannot be completed"),
    ],
)
async def test_ranker_errors_record_one_error_and_preserve_failure(ranker_metrics, error):
    _, reader = ranker_metrics
    ranker = create_autospec(Ranker, instance=True)
    ranker.predict.side_effect = error
    request = _request()

    with pytest.raises((RankerError, RankerExecutionError)) as raised:
        await predict_module._run_one(None, request.user_did, request, "perspective", ranker, required=True)

    if isinstance(error, (RankerError, RankerExecutionError)):
        assert raised.value is error
    else:
        assert raised.value.__cause__ is error
    _assert_single_outcome(reader, "error")


@pytest.mark.asyncio
@pytest.mark.parametrize("required", [False, True])
async def test_parent_cancellation_records_cancelled_instead_of_timeout(ranker_metrics, required):
    _, reader = ranker_metrics
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def hang(*args):
        started.set()
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    ranker = create_autospec(Ranker, instance=True)
    ranker.predict.side_effect = hang
    request = _request()
    task = asyncio.create_task(
        predict_module._run_one(None, request.user_did, request, "perspective", ranker, required=required)
    )
    try:
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert task.cancelled()
        assert cancelled.is_set()
        _assert_single_outcome(reader, "cancelled", required=required)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("fails", [False, True])
async def test_outcome_recording_failure_does_not_change_ranker_result(ranker_metrics, monkeypatch, fails):
    collector, _ = ranker_metrics
    record = collector.record

    def fail_outcome_metric(name, value, **labels):
        if name == "rank.model.outcome_count":
            raise RuntimeError("metrics unavailable")
        record(name, value, **labels)

    monkeypatch.setattr(collector, "record", fail_outcome_metric)
    error = RankerExecutionError("perspective", "original failure")
    result = _result()
    ranker = create_autospec(Ranker, instance=True)
    ranker.predict.side_effect = error if fails else None
    ranker.predict.return_value = result
    request = _request()

    if fails:
        with pytest.raises(RankerExecutionError) as raised:
            await predict_module._run_one(None, request.user_did, request, "perspective", ranker, required=True)
        assert raised.value is error
    else:
        actual = await predict_module._run_one(None, request.user_did, request, "perspective", ranker, required=True)
        assert actual is result
