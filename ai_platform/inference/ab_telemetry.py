"""Prometheus-facing metrics for the model experiment.

Series are labelled by experiment, arm, model version and cohort only, so cardinality
is fixed by the configuration. ``initialize`` creates every series at zero when the
router starts: Prometheus ``increase()`` treats the first sample of a new series as
its baseline, so without it the first requests after each (re)start would be lost,
and a leak to a 0 % arm could hide in them. A restart resets the counters to zero,
which ``increase()`` handles as a counter reset. Scores go into a histogram: distribution comparison
needs no per-request data, and no transaction or user identifier is exported.
"""

from __future__ import annotations

from ai_platform.inference.ab_router import ABTelemetry, NoopABTelemetry
from ai_platform.inference.schemas import ExperimentAttribution, ModelPrediction


LATENCY_BUCKETS_S = (0.0025, 0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1.0, 2.5)
SCORE_BUCKETS = tuple(round(0.1 * step, 1) for step in range(1, 10))


class OpenTelemetryABTelemetry:
    """Per-arm counters and histograms through the OpenTelemetry meter."""

    def __init__(self) -> None:
        from opentelemetry import metrics

        meter = metrics.get_meter("ewallet.fraud_ab")
        self._requests = meter.create_counter("fraud_ab_requests_total")
        self._failures = meter.create_counter("fraud_ab_candidate_failures_total")
        self._positive = meter.create_counter("fraud_ab_positive_predictions_total")
        # Explicit buckets: the OTel defaults (0, 5, 10, ... 10000) put every sub-second latency and every
        # probability in one bucket, which makes a p95 comparison or a score distribution meaningless.
        self._latency = meter.create_histogram(
            "fraud_ab_model_latency_seconds", unit="s", explicit_bucket_boundaries_advisory=LATENCY_BUCKETS_S
        )
        self._score = meter.create_histogram("fraud_ab_score", explicit_bucket_boundaries_advisory=SCORE_BUCKETS)
        self._available = meter.create_counter("fraud_ab_readiness_checks_total")
        self._new_units = meter.create_counter("fraud_ab_new_units_total")
        self._mismatches = meter.create_counter("fraud_ab_version_mismatches_total")
        self._experiment = ""

    def initialize(self, experiment_id: str, versions, control: str) -> None:
        """Create every valid series of this experiment at zero."""
        self._experiment = experiment_id
        for arm in versions:
            self._new_units.add(0, {"experiment": experiment_id, "arm": arm})
            self._mismatches.add(0, {"experiment": experiment_id, "arm": arm})
            self._failures.add(0, {"experiment": experiment_id, "arm": arm, "error_code": "none"})
            for served in versions:
                if served != arm and served != control:
                    continue  # only a fallback to the control serves another arm
                for cohort in ("new", "sticky"):
                    for outcome, version in (("success", versions[served]), ("error", "none")):
                        self._requests.add(0, {
                            "experiment": experiment_id, "assigned_arm": arm, "served_arm": served,
                            "model_version": version, "fallback": str(served != arm).lower(),
                            "outcome": outcome, "cohort": cohort,
                        })

    def record_new_unit(self, experiment_id: str, arm: str) -> None:
        """Count one unit assigned for the first time."""
        self._new_units.add(1, {"experiment": experiment_id, "arm": arm})

    def record_version_mismatch(self, experiment_id: str, arm: str) -> None:
        """Count one response carrying another model version than the arm's."""
        self._mismatches.add(1, {"experiment": experiment_id, "arm": arm})

    def record(
        self,
        attribution: ExperimentAttribution,
        *,
        latency_seconds: float,
        prediction: ModelPrediction | None,
    ) -> None:
        """Count one served or failed prediction."""
        labels = {
            "experiment": attribution.experiment_id,
            "assigned_arm": attribution.assigned_arm,
            "served_arm": attribution.served_arm,
            "model_version": attribution.model_version,
            "fallback": str(attribution.fallback).lower(),
            "outcome": "success" if prediction else "error",
            "cohort": attribution.cohort,
        }
        self._requests.add(1, labels)
        if prediction is None:
            return
        served = {"experiment": attribution.experiment_id, "served_arm": attribution.served_arm,
                  "model_version": attribution.model_version}
        self._latency.record(latency_seconds, served)
        self._score.record(prediction.fraud_probability, served)
        if prediction.fraud_prediction == 1:
            self._positive.add(1, served)

    def record_candidate_failure(self, arm: str, code: str) -> None:
        """Count a candidate failure that the control then covered."""
        self._failures.add(1, {"experiment": self._experiment, "arm": arm, "error_code": code})

    def record_availability(self, arm: str, available: bool) -> None:
        """Count one readiness result per arm."""
        self._available.add(1, {"arm": arm, "available": str(available).lower()})


def default_ab_telemetry() -> ABTelemetry:
    """Return OpenTelemetry metrics, or a no-op when the SDK is absent."""
    try:
        return OpenTelemetryABTelemetry()
    except ImportError:
        return NoopABTelemetry()
