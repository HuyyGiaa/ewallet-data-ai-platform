"""A/B statistics and the traffic summary."""

from __future__ import annotations

import pytest

from ops.experiments.ab_stats import average_precision, classification_report, percentile, split_check
from ops.experiments.ml_ab_traffic import run_traffic, summarise


def test_split_check_accepts_noise_and_rejects_a_real_skew():
    assert split_check({"a": 905, "b": 95}, {"a": 90, "b": 10}).within_tolerance
    assert not split_check({"a": 700, "b": 300}, {"a": 90, "b": 10}).within_tolerance


def test_any_traffic_on_a_zero_weight_arm_is_a_leak():
    assert not split_check({"a": 999, "b": 1}, {"a": 100, "b": 0}).within_tolerance


def test_average_precision_matches_a_hand_computed_case():
    assert average_precision([1, 0, 1, 0], [0.9, 0.8, 0.7, 0.1]) == pytest.approx((1 + 2 / 3) / 2)


def test_average_precision_treats_ties_as_one_step():
    assert average_precision([1, 0], [0.5, 0.5]) == pytest.approx(0.5)


def test_report_counts_errors_exactly():
    report = classification_report([1, 1, 0, 0], [0.9, 0.2, 0.8, 0.1], [1, 0, 1, 0])
    assert (report["precision"], report["recall"], report["false_positives"]) == (0.5, 0.5, 1)


def test_percentile_is_nearest_rank():
    assert percentile([1, 2, 3, 4], 0.5) == 2


def fake_send(payload):
    arm = "model-b" if payload["user_id"] in {"u1"} else "model-a"
    version = {"model-a": "1", "model-b": "2"}[arm]
    return 200, {"model_version": version, "fraud_probability": 0.2,
                 "experiment": {"assigned_arm": arm, "served_arm": arm, "fallback": False}}


def test_summary_keeps_failures_and_detects_sticky_users():
    entities = [{"user_id": f"u{i}", "transaction_id": f"t{i}"} for i in range(4)]
    records = run_traffic(fake_send, entities, 2)
    records.append({"user_id": "u9", "status": 503, "latency_seconds": 0.1, "assigned_arm": None,
                    "served_arm": None, "model_version": None, "fallback": None, "fraud_probability": None})
    summary = summarise(records, {"model-a": 75, "model-b": 25})
    assert summary["total_requests"] == 9
    assert summary["failed_requests"] == 1
    assert summary["non_sticky_users"] == 0
    assert summary["version_leaks"] == 0
    assert summary["arms"]["model-b"]["requests"] == 2


def test_user_on_two_arms_is_reported():
    rows = [{"user_id": "u", "status": 200, "latency_seconds": 0.1, "assigned_arm": arm, "served_arm": arm,
             "model_version": version, "fallback": False, "fraud_probability": 0.1}
            for arm, version in (("model-a", "1"), ("model-b", "2"))]
    assert summarise(rows, {"model-a": 50, "model-b": 50})["non_sticky_users"] == 1


def test_ml_ab_script_refuses_cloud_actions_without_approval():
    import subprocess

    result = subprocess.run(["scripts/experiments/ml_ab.sh", "deploy"], capture_output=True, text=True)
    assert result.returncode == 1
    assert "EXP_APPROVED" in result.stderr


def snapshot_row(user, kind="payment", merchant="m"):
    return {"transaction_id": f"t-{user}", "user_id": user, "account_id": "a", "device_id": "d",
            "merchant_id": merchant, "type": kind, "amount": 10.5, "channel": "app"}


def test_entities_use_real_ids_once_per_user_and_never_invent_a_counterparty():
    from ops.experiments.fraud_entities import entity_rows

    rows = entity_rows(
        [snapshot_row("u1"), snapshot_row("u1"), snapshot_row("u2", "transfer"),
         snapshot_row("u3", "payment", None), snapshot_row("u4", "deposit", None)],
        "2026-06-01T00:00:00Z",
    )
    assert [row["user_id"] for row in rows] == ["u1", "u4"]
    assert rows[0]["merchant_id"] == "m" and rows[1]["merchant_id"] is None


def test_verification_keeps_rejection_counts():
    from ops.experiments.fraud_entities import verify

    usable, statuses = verify([{"id": 1}, {"id": 2}], lambda e: (200, {}) if e["id"] == 1 else (424, {}))
    assert usable == [{"id": 1}]
    assert statuses == {"200": 1, "424": 1}


def test_concurrent_prepare_keeps_input_order_and_outcomes():
    from ops.experiments.fraud_entities import prepare

    stamp = "2026-05-31T23:00:00Z"
    full = {"user_behavior": stamp, "account_behavior": stamp, "device_behavior": stamp, "merchant_behavior": None}
    entities = [{"user_id": f"u{i}", "merchant_id": None} for i in range(20)]
    reader = lambda e: None if e["user_id"] == "u3" else ({**full, "user_behavior": None} if e["user_id"] == "u5" else full)
    serial, serial_outcomes = prepare(entities, reader)
    parallel, parallel_outcomes = prepare(entities, reader, workers=8)
    assert parallel == serial and parallel_outcomes == serial_outcomes
    assert parallel_outcomes == {"fitted": 18, "missing_view": 1, "preflight_failed": 1}
    assert parallel[0]["event_timestamp"] == "2026-05-31T23:00:01Z"


def test_oracle_value_equality_treats_null_only_as_null():
    from ops.experiments.serving_oracle import same_value

    assert same_value(None, None) and same_value(3, 3.0) and same_value(0.1 + 0.2, 0.3)
    assert not same_value(None, 0) and not same_value(0, None) and not same_value(1.0, 1.001)


def test_concurrent_traffic_keeps_order_users_and_stickiness():
    entities = [{"user_id": f"u{i}", "transaction_id": f"t{i}"} for i in range(12)]

    def send(payload):
        arm = "b" if payload["user_id"] in ("u1", "u7") else "a"
        return 200, {"experiment": {"assigned_arm": arm, "served_arm": arm, "fallback": False},
                     "model_version": "1" if arm == "a" else "2", "fraud_probability": 0.1}

    serial = run_traffic(send, entities, 3)
    parallel = run_traffic(send, entities, 3, workers=4)
    assert [(r["user_id"], r["served_arm"]) for r in parallel] == [(r["user_id"], r["served_arm"]) for r in serial]
    summary = summarise(parallel, {"a": 90, "b": 10})
    assert summary["total_requests"] == 36 and summary["unique_users"] == 12
    assert summary["arms"]["b"]["requests"] == 6 and summary["arms"]["b"]["users"] == 2
    assert summary["non_sticky_users"] == 0
