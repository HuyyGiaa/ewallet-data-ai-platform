"""P4 RF control / HGB candidate stages on the existing Fraud API router.

Configurations come from ``publish-ab-pair`` evidence; routing goes through the
real ``ABRouter`` and ``KServeV2Client`` against real HTTP V2 backends
(``tests/inference/test_ab_router.py``). Quality decisions use the offline
labelled evaluation, never routed traffic.
"""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from pathlib import Path

import pytest

from ai_platform.inference.ab_router import ABExperimentConfig, ABRouter
from ops.experiments.ml_ab_stage import STAGE_WEIGHTS, decide, observe, render
from tests.inference.test_ab_router import Backend, Recorder, vector

POLICY = Path(__file__).resolve().parents[2] / "configs/mlops/ml-ab-rf-hgb-stage-policy.json"
PAIR = {
    "status": "PASS", "registered_model_name": "fraud-detector", "dataset_version": "rehearsal-5gb-v1",
    "arms": {"control": {"model_family": "random_forest", "registered_model_version": "7"},
             "candidate": {"model_family": "hist_gradient_boosting", "registered_model_version": "8"}},
}
OFFLINE = {"control": {"pr_auc": 0.83, "recall_at_fpr_1pct": 0.70},
           "candidate": {"pr_auc": 0.826, "recall_at_fpr_1pct": 0.69}}


def config(stage, control="http://control.invalid", candidate="http://candidate.invalid"):
    return ABExperimentConfig.from_mapping(render(stage, PAIR, control_url=control, candidate_url=candidate))


def approved(**changes):
    policy = json.loads(POLICY.read_text())
    return {**policy, "status": "APPROVED", "approved_by": "owner-test", **changes}


def observed(candidate_requests=6000, **candidate):
    return {"offline": OFFLINE, "traffic": {
        "control": {"requests": 6000, "errors": 0},
        "candidate": {"requests": candidate_requests, "errors": 0, "fallbacks": 0, "version_mismatches": 0,
                      **candidate}}}


@pytest.mark.parametrize("stage", sorted(STAGE_WEIGHTS))
def test_each_stage_pins_both_versions_with_rf_as_control(stage):
    rendered = config(stage)
    assert [(arm.name, arm.model_version, arm.weight) for arm in rendered.arms] == [
        ("rf-control", "7", STAGE_WEIGHTS[stage][0]), ("hgb-candidate", "8", STAGE_WEIGHTS[stage][1])]


@pytest.mark.parametrize(("stage", "share"), [("BASELINE", 0.0), ("CANARY", 0.10), ("AB", 0.50),
                                               ("VERIFY100", 1.0), ("ROLLBACK", 0.0)])
def test_stage_shares_and_sticky_users(stage, share):
    split = config(stage).split()
    users = [f"user-{i}" for i in range(20_000)]
    counts = Counter(split.assign(user).name for user in users)
    assert abs(counts["hgb-candidate"] / len(users) - share) < 0.012
    assert all(split.assign(user).name == split.assign(user).name for user in users[:500])


def test_candidate_users_stay_on_the_candidate_as_its_share_grows():
    canary, ab = config("CANARY").split(), config("AB").split()
    on_candidate = [f"u{i}" for i in range(5_000) if canary.assign(f"u{i}").name == "hgb-candidate"]
    assert on_candidate and all(ab.assign(user).name == "hgb-candidate" for user in on_candidate)


def test_legacy_or_mislabelled_pairs_are_refused():
    with pytest.raises(ValueError):
        render("AB", {**PAIR, "dataset_version": "canonical-100gb-v1"}, control_url="http://a", candidate_url="http://b")
    swapped = {**PAIR, "arms": {"control": PAIR["arms"]["candidate"], "candidate": PAIR["arms"]["control"]}}
    with pytest.raises(ValueError):
        render("AB", swapped, control_url="http://a", candidate_url="http://b")


def routed(stage, control: Backend, candidate: Backend, users=40):
    rendered = config(stage, control.url, candidate.url)
    telemetry = Recorder()
    clients = {"rf-control": control.client("7"), "hgb-candidate": candidate.client("8")}
    router = ABRouter(rendered.split(), clients, telemetry=telemetry)
    results = [asyncio.run(router.predict(vector(), correlation_id="corr-1", routing_key=f"u{i}"))
               for i in range(users)]
    return results, telemetry


def test_real_routing_attributes_the_arm_and_version_that_answered():
    results, _ = routed("AB", Backend("7"), Backend("8"))
    served = {(r.attribution.served_arm, r.prediction.model_version) for r in results}
    assert served == {("rf-control", "7"), ("hgb-candidate", "8")}
    assert not any(r.attribution.fallback for r in results)


def test_failing_or_wrong_version_candidate_falls_back_to_rf_and_is_counted():
    for candidate in (Backend("8", status=500), Backend("8", reported_version="9")):
        results, telemetry = routed("VERIFY100", Backend("7"), candidate, users=10)
        assert all((r.attribution.assigned_arm, r.attribution.served_arm, r.attribution.fallback)
                   == ("hgb-candidate", "rf-control", True) for r in results)
        assert all(r.prediction.model_version == "7" for r in results)
        assert len(telemetry.failures) == 10


def test_rollback_sends_no_traffic_to_the_candidate():
    candidate = Backend("8")
    routed("ROLLBACK", Backend("7"), candidate)
    assert candidate.infer_calls == 0


def test_shipped_policy_is_a_proposal_and_never_advances():
    result = decide("CANARY", json.loads(POLICY.read_text()), observed())
    assert (result["decision"], result["reasons"]) == ("HOLD", ["POLICY_NOT_APPROVED"])


@pytest.mark.parametrize(("stage", "verify100", "expected"), [
    ("BASELINE", False, "CANARY"), ("CANARY", False, "AB"), ("AB", False, "PROMOTION_PENDING_OWNER"),
    ("AB", True, "VERIFY100"), ("VERIFY100", True, "PROMOTION_PENDING_OWNER")])
def test_healthy_non_inferior_candidate_advances_but_is_never_promoted(stage, verify100, expected):
    result = decide(stage, approved(verify100_enabled=verify100), observed())
    assert (result["decision"], result["next_stage"], result["promotion"]) == ("ADVANCE", expected, "NOT_PERFORMED")


@pytest.mark.parametrize(("traffic", "offline", "reason"), [
    ({"version_mismatches": 1}, None, "MODEL_VERSION_MISMATCH"),
    ({"errors": 100}, None, "CANDIDATE_FAILURE_RATE"),
    ({"fallbacks": 100}, None, "CANDIDATE_FAILURE_RATE"),
    ({}, {"pr_auc": 0.80, "recall_at_fpr_1pct": 0.69}, "OFFLINE_PR_AUC_INFERIOR"),
    ({}, {"pr_auc": 0.83, "recall_at_fpr_1pct": 0.60}, "OFFLINE_RECALL_AT_FPR_1PCT_INFERIOR"),
])
def test_failures_roll_back_directly_to_rf(traffic, offline, reason):
    state = observed(**traffic)
    if offline:
        state["offline"] = {**OFFLINE, "candidate": offline}
    result = decide("AB", approved(), state)
    assert (result["decision"], result["next_stage"]) == ("FAIL", "ROLLBACK")
    assert reason in result["reasons"]


def test_holds_below_the_sample_floor_or_when_the_control_is_unhealthy():
    assert decide("AB", approved(), observed(candidate_requests=100))["reasons"] == ["CANDIDATE_SAMPLE_BELOW_FLOOR"]
    unhealthy = observed()
    unhealthy["traffic"]["control"]["errors"] = 600
    result = decide("AB", approved(), unhealthy)
    assert (result["decision"], result["reasons"]) == ("HOLD", ["CONTROL_UNHEALTHY"])


PAIR_WITH_METRICS = {**PAIR, "arms": {role: {**arm, "test_metrics": OFFLINE[role]} for role, arm in PAIR["arms"].items()}}


def records(results, status=200):
    """The per-request log ``ml_ab_traffic`` writes, from real router results."""
    return [{"user_id": f"u{i}", "status": status, "latency_seconds": 0.01,
             "assigned_arm": r.attribution.assigned_arm, "served_arm": r.attribution.served_arm,
             "model_version": r.prediction.model_version, "fallback": r.attribution.fallback,
             "fraud_probability": r.prediction.fraud_probability} for i, r in enumerate(results)]


def test_observed_served_attribution_drives_the_decision():
    results, _ = routed("AB", Backend("7"), Backend("8"), users=60)
    state = observe(records(results), render("AB", PAIR, control_url="http://a", candidate_url="http://b"),
                    PAIR_WITH_METRICS)
    traffic = state["traffic"]
    assert traffic["control"]["requests"] + traffic["candidate"]["requests"] == 60
    assert (traffic["candidate"]["fallbacks"], traffic["candidate"]["version_mismatches"]) == (0, 0)
    result = decide("AB", approved(sample_floors={"AB": 10}), state)
    assert (result["decision"], result["next_stage"]) == ("ADVANCE", "PROMOTION_PENDING_OWNER")


def test_observed_fallbacks_and_misattributed_versions_fail_the_candidate():
    config = render("VERIFY100", PAIR, control_url="http://a", candidate_url="http://b")
    results, _ = routed("VERIFY100", Backend("7"), Backend("8", status=500), users=20)
    state = observe(records(results), config, PAIR_WITH_METRICS)
    assert state["traffic"]["candidate"]["fallbacks"] == 20
    assert "CANDIDATE_FAILURE_RATE" in decide("VERIFY100", approved(sample_floors={}), state)["reasons"]
    results, _ = routed("VERIFY100", Backend("7"), Backend("8"), users=20)
    rows = records(results)
    rows[0]["model_version"] = "7"  # answered by the candidate arm but carries the control version
    assert observe(rows, config, PAIR_WITH_METRICS)["traffic"]["candidate"]["version_mismatches"] == 1
    failed = observe(records(results, status=503), config, PAIR_WITH_METRICS)
    assert failed["traffic"]["control"]["errors"] == 20  # nothing to fall back to: the control failed


def test_a_slower_candidate_fails_the_latency_gate():
    state = observed()
    state["traffic"]["control"]["p95_seconds"] = 0.05
    state["traffic"]["candidate"]["p95_seconds"] = 0.30
    result = decide("AB", approved(), state)
    assert (result["decision"], result["reasons"]) == ("FAIL", ["CANDIDATE_LATENCY"])
