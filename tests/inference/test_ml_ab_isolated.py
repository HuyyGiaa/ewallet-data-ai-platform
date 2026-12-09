"""Isolated RF/HGB experiment: rendered beside production, never over it."""

from __future__ import annotations

import copy
import json

import pytest
import yaml

from ai_platform.inference.ab_assignment import TrafficSplit, WeightedArm
from ops.experiments import ml_ab_isolated as iso
from ops.experiments.ml_ab_stage import render as render_stage
from tests.inference.test_ml_ab_stages import PAIR

RF = "http://fraud-detector-rf-predictor.fraud-serving.svc.cluster.local"
HGB = "http://fraud-detector-hgb-predictor.fraud-serving.svc.cluster.local"
IMAGE = "registry.invalid/fraud-api@sha256:" + "a" * 64
LIVE = {
    "spec": {
        "selector": {"matchLabels": {"app.kubernetes.io/name": "fraud-api"}},
        "template": {"metadata": {"labels": {"app.kubernetes.io/name": "fraud-api"},
                                  "annotations": {"kubectl.kubernetes.io/restartedAt": "x"}},
                     "spec": {"serviceAccountName": "fraud-api",
                              "containers": [{"name": "fraud-api", "image": IMAGE,
                                              "env": [{"name": "EWALLET_AB_CONFIG_PATH", "value": "/etc/ewallet/ab/experiment.json"},
                                                      {"name": "EWALLET_FEAST_REGISTRY", "value": "gs://bucket/registry.db"}],
                                              "volumeMounts": [{"name": "ab-config", "mountPath": "/etc/ewallet/ab"}]}],
                              "volumes": [{"name": "ab-config", "configMap": {"name": "fraud-api-ab"}}]}},
    }
}
PRODUCTION = {"experiment_id": "fraud-production", "salt": "p5-production-1"}


def stage_config(stage):
    return render_stage(stage, PAIR, control_url=RF, candidate_url=HGB,
                        experiment_id="ml-ab-rf-hgb-iso-test", salt="iso-test-1")


def by_name(manifests):
    return {(m["kind"], m["metadata"]["name"]): m for m in manifests}


def test_rendered_experiment_is_isolated_from_production():
    manifests = iso.render(LIVE, stage_config("CANARY"))
    assert iso.isolation_errors(LIVE, PRODUCTION, manifests) == []
    objects = by_name(manifests)
    deployment = objects[("Deployment", "fraud-api-exp")]
    pod = deployment["spec"]["template"]
    assert pod["metadata"]["labels"]["app.kubernetes.io/name"] == "fraud-api-exp"
    assert pod["spec"]["volumes"] == [{"name": "ab-config", "configMap": {"name": "fraud-api-exp-ab"}}]
    assert pod["spec"]["containers"][0]["image"] == IMAGE
    assert deployment["spec"]["replicas"] == 1
    assert {m["metadata"]["labels"]["ewallet.io/temporary"] for m in manifests} == {"ml-ab-isolated"}
    arms = objects[("NetworkPolicy", "allow-fraud-api-exp-to-arms")]["spec"]["podSelector"]["matchExpressions"][0]
    assert arms["values"] == ["fraud-detector-hgb", "fraud-detector-rf"]


def test_production_inputs_are_not_mutated():
    before = copy.deepcopy(LIVE)
    iso.render(LIVE, stage_config("AB"))
    assert LIVE == before


@pytest.mark.parametrize("break_it, reason", [
    (lambda m, c: m[("Deployment", "fraud-api-exp")]["spec"]["template"]["metadata"]["labels"].update(
        {"app.kubernetes.io/name": "fraud-api"}), "production Service/ScaledObject selector"),
    (lambda m, c: m[("Deployment", "fraud-api-exp")]["spec"]["template"]["spec"]["volumes"][0]["configMap"].update(
        {"name": "fraud-api-ab"}), "production router ConfigMap"),
    (lambda m, c: m[("ConfigMap", "fraud-api-exp-ab")]["data"].update(
        {"experiment.json": json.dumps({**c, "experiment_id": "fraud-production"})}), "production experiment_id"),
    (lambda m, c: m[("Deployment", "fraud-api-exp")]["metadata"].update({"name": "fraud-api"}), "overwrite"),
    (lambda m, c: m[("Service", "fraud-api-exp-metrics")]["metadata"]["labels"].pop("ewallet.io/temporary"),
     "cleanup label"),
])
def test_isolation_check_refuses_anything_that_touches_production(break_it, reason):
    config = stage_config("CANARY")
    manifests = iso.render(LIVE, config)
    objects = by_name(manifests)
    break_it(objects, config)
    errors = iso.isolation_errors(LIVE, PRODUCTION, list(objects.values()))
    assert any(reason in error for error in errors), errors


@pytest.mark.parametrize("stage, weights", [("CANARY", (90, 10)), ("AB", (50, 50))])
def test_stage_weights_and_pinned_versions(stage, weights):
    config = stage_config(stage)
    assert [(a["name"], a["weight"], a["model_version"]) for a in config["arms"]] == [
        ("rf-control", weights[0], "7"), ("hgb-candidate", weights[1], "8")]
    assert (config["experiment_id"], config["salt"]) == ("ml-ab-rf-hgb-iso-test", "iso-test-1")


def test_ramp_keeps_candidate_users_on_the_candidate():
    """Same experiment and salt: every CANARY candidate user stays a candidate at 50/50."""
    def split(weights):
        return TrafficSplit("ml-ab-rf-hgb-iso-test", "iso-test-1",
                            (WeightedArm("rf-control", weights[0]), WeightedArm("hgb-candidate", weights[1])))
    canary, ab = split((90, 10)), split((50, 50))
    users = [f"user-{n}" for n in range(5000)]
    candidates = [u for u in users if canary.assign(u).name == "hgb-candidate"]
    assert candidates and all(ab.assign(u).name == "hgb-candidate" for u in candidates)


def test_cli_render_and_check(tmp_path):
    (tmp_path / "live.json").write_text(json.dumps(LIVE))
    (tmp_path / "router.json").write_text(json.dumps(PRODUCTION))
    (tmp_path / "exp.json").write_text(json.dumps(stage_config("CANARY")))
    assert iso.main(["render", "--live", str(tmp_path / "live.json"), "--config", str(tmp_path / "exp.json"),
                     "--out", str(tmp_path / "m.yaml")]) == 0
    assert len([m for m in yaml.safe_load_all((tmp_path / "m.yaml").read_text()) if m]) == 7
    assert iso.main(["check", "--live", str(tmp_path / "live.json"), "--production-router",
                     str(tmp_path / "router.json"), "--manifests", str(tmp_path / "m.yaml")]) == 0
