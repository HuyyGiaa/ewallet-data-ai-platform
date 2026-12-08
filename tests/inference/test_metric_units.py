"""OD-1/OD-2/OD-3: histogram units, experiment labels and Feature API timing.

The services export through the Prometheus reader. Before these checks every latency
histogram used OpenTelemetry's millisecond-style default boundaries, so a 30 ms request
landed in the ``le="5.0"`` bucket and every p95 read about 4.75 s.
"""

from __future__ import annotations

import asyncio
import unittest
from unittest.mock import patch

from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from ai_platform.inference.ab_telemetry import SCORE_BUCKETS, OpenTelemetryABTelemetry
from ai_platform.inference.feature_app import (
    OpenTelemetryFeatureTelemetry,
    create_feature_app,
)
from ai_platform.inference.observability import (
    FRESHNESS_BUCKETS_SECONDS,
    LATENCY_BUCKETS_SECONDS,
    OpenTelemetryBackendTelemetry,
    OpenTelemetryHooks,
)
from ai_platform.inference.schemas import ExperimentAttribution, ModelPrediction
from tests.inference.test_feature_api import Reader, body
from tests.inference.test_service_and_app import asgi_request


class MeterHarness(unittest.TestCase):
    def setUp(self):
        self.reader = InMemoryMetricReader()
        provider = MeterProvider(metric_readers=[self.reader])
        patcher = patch("opentelemetry.metrics.get_meter", provider.get_meter)
        patcher.start()
        self.addCleanup(patcher.stop)

    def points(self, name):
        data = self.reader.get_metrics_data()
        return [p for r in data.resource_metrics for s in r.scope_metrics for m in s.metrics
                if m.name == name for p in m.data.data_points]

    def assert_seconds_histogram(self, name, seconds):
        """The sample lies in a sub-second bucket, not in the 0-5 bucket."""
        (point,) = self.points(name)
        self.assertEqual(tuple(LATENCY_BUCKETS_SECONDS), tuple(point.explicit_bounds))
        index = next(i for i, bound in enumerate(point.explicit_bounds) if seconds <= bound)
        self.assertEqual(1, point.bucket_counts[index])
        self.assertLess(point.explicit_bounds[index], 0.1)


class LatencyUnitsTest(MeterHarness):
    def test_fraud_request_latency_uses_second_buckets(self):
        hooks = OpenTelemetryHooks()
        with patch("time.perf_counter", side_effect=[10.0, 10.03]), hooks.request(correlation_id="c"):
            pass
        self.assert_seconds_histogram("fraud_inference_stage_latency_seconds", 0.03)

    def test_backend_latency_and_freshness_use_second_buckets(self):
        telemetry = OpenTelemetryBackendTelemetry()
        with patch("time.perf_counter", side_effect=[1.0, 1.02]), telemetry.operation("kserve", "infer"):
            pass
        telemetry.record_feast_freshness(3600.0)
        self.assert_seconds_histogram("backend_client_latency_seconds", 0.02)
        (fresh,) = self.points("feast_feature_freshness_seconds")
        self.assertEqual(tuple(FRESHNESS_BUCKETS_SECONDS), tuple(fresh.explicit_bounds))


def _attribution(experiment, assigned="hgb-candidate", served="hgb-candidate", fallback=False):
    return ExperimentAttribution(experiment_id=experiment, assigned_arm=assigned, served_arm=served,
                                 model_version="5", fallback=fallback)


def _prediction(probability=0.42, label=0):
    return ModelPrediction(model_name="fraud-detector", model_version="5",
                           fraud_probability=probability, fraud_prediction=label)


class ExperimentTelemetryTest(MeterHarness):
    def test_every_series_carries_the_experiment(self):
        telemetry = OpenTelemetryABTelemetry("exp-iso")
        telemetry.record(_attribution("exp-iso"), latency_seconds=0.04, prediction=_prediction(label=1))
        telemetry.record_candidate_failure("hgb-candidate", "model_timeout")
        telemetry.record_availability("hgb-candidate", True)
        for name in ("fraud_ab_requests_total", "fraud_ab_positive_predictions_total", "fraud_ab_model_latency_seconds",
                     "fraud_ab_score", "fraud_ab_candidate_failures_total", "fraud_ab_readiness_checks_total"):
            self.assertEqual({"exp-iso"}, {p.attributes["experiment"] for p in self.points(name)}, name)
        self.assert_seconds_histogram("fraud_ab_model_latency_seconds", 0.04)
        (score,) = self.points("fraud_ab_score")
        self.assertEqual(SCORE_BUCKETS, tuple(score.explicit_bounds))
        self.assertEqual(1, score.bucket_counts[8])  # 0.42 lies in (0.40, 0.45]

    def test_production_and_experiment_series_stay_apart(self):
        OpenTelemetryABTelemetry("fraud-production").record(
            _attribution("fraud-production", "hgb-champion", "hgb-champion"), latency_seconds=0.02,
            prediction=_prediction())
        OpenTelemetryABTelemetry("exp-iso").record(_attribution("exp-iso"), latency_seconds=0.02,
                                                   prediction=_prediction())
        latency = {p.attributes["experiment"]: p.count for p in self.points("fraud_ab_model_latency_seconds")}
        self.assertEqual({"fraud-production": 1, "exp-iso": 1}, latency)

    def test_fallback_and_failure_keep_assigned_and_served_apart(self):
        telemetry = OpenTelemetryABTelemetry("exp-iso")
        telemetry.record(_attribution("exp-iso", served="rf-control", fallback=True), latency_seconds=0.02,
                         prediction=_prediction())
        telemetry.record(_attribution("exp-iso", served="rf-control", fallback=True), latency_seconds=0.02,
                         prediction=None)
        rows = {(p.attributes["assigned_arm"], p.attributes["served_arm"], p.attributes["fallback"],
                 p.attributes["outcome"]): p.value for p in self.points("fraud_ab_requests_total")}
        self.assertEqual({("hgb-candidate", "rf-control", "true", "success"): 1,
                          ("hgb-candidate", "rf-control", "true", "error"): 1}, rows)


class FeatureApiTimingTest(MeterHarness):
    def post(self, payload):
        app = create_feature_app(reader=Reader(), telemetry=OpenTelemetryFeatureTelemetry())
        return asyncio.run(asgi_request(app, "POST", "/v1/features/lookup", payload, None))

    def test_lookup_is_counted_and_timed_in_seconds(self):
        self.post(body())
        (count,) = self.points("feature_api_requests_total")
        self.assertEqual(({"outcome": "success"}, 1), (dict(count.attributes), count.value))
        (latency,) = self.points("feature_api_request_latency_seconds")
        self.assertEqual(tuple(LATENCY_BUCKETS_SECONDS), tuple(latency.explicit_bounds))

    def test_rejected_request_is_counted_without_a_zero_latency_sample(self):
        self.post(body(feature_names=[]))
        (count,) = self.points("feature_api_requests_total")
        self.assertEqual({"outcome": "invalid_request"}, dict(count.attributes))
        self.assertEqual([], self.points("feature_api_request_latency_seconds"))
