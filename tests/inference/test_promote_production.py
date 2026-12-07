"""Production promotion / rollback of HGB v5 behind the Fraud API router (fakes, no cluster)."""

import copy

import pytest

from ops.mlops import promote_production as pp

HGB_IMAGE = "registry/fraud-detector-predictor@sha256:" + "b" * 64
RF_IMAGE = "registry/fraud-detector-predictor@sha256:" + "a" * 64
TAGS = {"training_set_sha256": "9736", "ab_pair_run_id": "a124", "dataset_version": "rehearsal-5gb-v1"}


def bake(version, run_id, image):
    return {"status": "BUILT", "image": image, "identity": {
        "registered_model_name": "fraud-detector", "registered_model_version": version, "run_id": run_id,
        "tags": dict(TAGS)}}


BAKES = {"hgb": bake("5", "run5", HGB_IMAGE), "rf": bake("4", "run4", RF_IMAGE)}
TARGET = pp.production_config(BAKES["hgb"], BAKES["rf"], "hgb", "rf")
BASELINE = {"experiment_id": "ml-ab-rf-hgb", "salt": "p4-rf-hgb-1", "unit": "user_id", "model_name": "fraud-detector",
            "arms": [{"name": "rf-control", "weight": 100, "base_url": pp.URL.format(arm="rf"), "model_version": "4",
                      "timeout_seconds": 2.0},
                     {"name": "hgb-candidate", "weight": 0, "base_url": pp.URL.format(arm="hgb"), "model_version": "5",
                      "timeout_seconds": 2.0}]}
ALIASES = {"candidate": "1", "challenger": "3"}
SNAPSHOT = {"router": BASELINE, "aliases": ALIASES}


class FakeKube:
    def __init__(self, router=BASELINE, images=None, fail_apply=False):
        self.config, self.applied, self.fail_apply = copy.deepcopy(router), [], fail_apply
        self.images = images or {"hgb": HGB_IMAGE, "rf": RF_IMAGE}

    def router(self):
        return copy.deepcopy(self.config)

    def apply_router(self, config):
        self.applied.append(config)
        if self.fail_apply and config == TARGET:
            self.config = {**config, "salt": "half-written"}
            raise pp.PromotionError("rollout timed out")
        self.config = copy.deepcopy(config)

    def deployment(self):
        return {"revision": str(11 + len(self.applied)), "ready": 1, "replicas": 1}

    def arm(self, arm):
        image = self.images[arm]
        return {"name": f"fraud-detector-{arm}", "spec_image": image, "ready": "True",
                "image_ids": [image], "restarts": [0]}


class FakeRegistry:
    def __init__(self, aliases=ALIASES, runs=None, fail_set=False):
        self.current, self.fail_set, self.calls = dict(aliases), fail_set, []
        self.runs = runs or {"5": "run5", "4": "run4"}

    def aliases(self):
        return dict(self.current)

    def version(self, version):
        return {"version": version, "run_id": self.runs[version], "tags": dict(TAGS)}

    def set_alias(self, version):
        self.calls.append(("set", version))
        if self.fail_set:
            raise pp.PromotionError("MLflow 503")
        self.current[pp.ALIAS] = version

    def delete_alias(self):
        self.calls.append(("delete",))
        self.current.pop(pp.ALIAS, None)


def served(n=6, **override):
    row = {"status": 200, "assigned_arm": "hgb-champion", "served_arm": "hgb-champion", "model_version": "5",
           "fallback": False}
    return [{**row, **override} for _ in range(n)]


def promote(kube, registry, records=None):
    pp.route(kube, registry, SNAPSHOT, TARGET, BAKES, print)
    return pp.alias(kube, registry, SNAPSHOT, TARGET, served() if records is None else records, print)


def test_target_puts_the_champion_first_and_keeps_rf_as_standby():
    assert [(a["name"], a["weight"], a["model_version"]) for a in TARGET["arms"]] == [
        ("hgb-champion", 100, "5"), ("rf-standby", 0, "4")]
    assert TARGET["experiment_id"] == "fraud-production"


def test_floating_tag_is_refused():
    with pytest.raises(pp.PromotionError):
        pp.production_config(bake("5", "run5", "registry/fraud-detector-predictor:latest"), BAKES["rf"], "hgb", "rf")


def test_promotion_with_correct_identity_routes_then_sets_alias():
    kube, registry = FakeKube(), FakeRegistry()
    result = promote(kube, registry)
    assert result["state"] == "PROMOTED"
    assert kube.router() == TARGET
    assert registry.aliases() == {**ALIASES, "production": "5"}


@pytest.mark.parametrize("kube,registry", [
    (FakeKube(images={"hgb": RF_IMAGE, "rf": RF_IMAGE}), FakeRegistry()),  # wrong image digest
    (FakeKube(), FakeRegistry(runs={"5": "other-run", "4": "run4"})),  # wrong MLflow run
])
def test_wrong_identity_changes_nothing(kube, registry):
    with pytest.raises(pp.PromotionError, match="identity"):
        pp.route(kube, registry, SNAPSHOT, TARGET, BAKES, print)
    assert kube.applied == [] and registry.calls == []


def test_unexpected_production_config_is_refused():
    kube, registry = FakeKube(router={**BASELINE, "salt": "someone-else"}), FakeRegistry()
    with pytest.raises(pp.PromotionError, match="neither"):
        pp.route(kube, registry, SNAPSHOT, TARGET, BAKES, print)
    assert kube.applied == []


def test_alias_mismatch_is_unexpected():
    kube, registry = FakeKube(), FakeRegistry(aliases={**ALIASES, "production": "4"})
    with pytest.raises(pp.PromotionError, match="neither"):
        pp.route(kube, registry, SNAPSHOT, TARGET, BAKES, print)


def test_alias_is_never_set_before_the_router_is_on_target():
    kube, registry = FakeKube(), FakeRegistry()
    with pytest.raises(pp.PromotionError, match="router on target first"):
        pp.alias(kube, registry, SNAPSHOT, TARGET, served(), print)
    assert registry.calls == []


@pytest.mark.parametrize("records", [served(fallback=True), served(served_arm="rf-standby", model_version="4"),
                                     served(status=503), []])
def test_unproven_traffic_rolls_back_to_snapshot(records):
    kube, registry = FakeKube(), FakeRegistry()
    pp.route(kube, registry, SNAPSHOT, TARGET, BAKES, print)
    with pytest.raises(pp.PromotionError, match="champion|no traffic"):
        pp.alias(kube, registry, SNAPSHOT, TARGET, records, print)
    assert kube.router() == BASELINE and registry.aliases() == ALIASES


def test_partial_failure_during_route_restores_baseline():
    kube, registry = FakeKube(fail_apply=True), FakeRegistry()
    with pytest.raises(pp.PromotionError, match="timed out"):
        pp.route(kube, registry, SNAPSHOT, TARGET, BAKES, print)
    assert kube.router() == BASELINE and registry.aliases() == ALIASES


def test_partial_failure_setting_alias_restores_baseline():
    kube, registry = FakeKube(), FakeRegistry(fail_set=True)
    with pytest.raises(pp.PromotionError, match="503"):
        promote(kube, registry)
    assert kube.router() == BASELINE and registry.aliases() == ALIASES


def test_repeated_promotion_is_idempotent():
    kube, registry = FakeKube(), FakeRegistry()
    promote(kube, registry)
    applied = len(kube.applied)
    again = promote(kube, registry)
    assert again["state"] == "ALREADY_PROMOTED" and len(kube.applied) == applied
    assert registry.calls == [("set", "5")]


def test_rollback_restores_router_and_removes_production_without_creating_production_4():
    kube, registry = FakeKube(), FakeRegistry()
    promote(kube, registry)
    result = pp.rollback(kube, registry, SNAPSHOT, print)
    assert result["router"] == BASELINE
    assert result["aliases"] == ALIASES and "production" not in registry.aliases()
    assert ("set", "4") not in registry.calls


def test_rollback_restores_a_previous_production_alias():
    before = {**ALIASES, "production": "2"}
    snapshot = {"router": BASELINE, "aliases": before}
    kube, registry = FakeKube(), FakeRegistry(aliases=before)
    pp.route(kube, registry, snapshot, TARGET, BAKES, print)
    pp.alias(kube, registry, snapshot, TARGET, served(), print)
    assert registry.aliases()["production"] == "5"
    assert pp.rollback(kube, registry, snapshot, print)["aliases"] == before


def test_rollback_then_promote_again():
    kube, registry = FakeKube(), FakeRegistry()
    promote(kube, registry)
    pp.rollback(kube, registry, SNAPSHOT, print)
    assert promote(kube, registry)["state"] == "PROMOTED"
    assert registry.aliases() == {**ALIASES, "production": "5"}


def test_mutations_need_approval(tmp_path, monkeypatch):
    for name, record in BAKES.items():
        (tmp_path / f"{name}.json").write_text(__import__("json").dumps(record))
    monkeypatch.setenv("KUBE_CONTEXT", pp.EXPECTED_CONTEXT)
    monkeypatch.delenv("PROMOTION_APPROVED", raising=False)
    monkeypatch.setattr(pp, "Kube", lambda context: FakeKube())
    monkeypatch.setattr(pp, "Registry", lambda context, model: FakeRegistry())
    argv = ["route", "--state-dir", str(tmp_path / "s"), "--champion-bake", str(tmp_path / "hgb.json"),
            "--standby-bake", str(tmp_path / "rf.json")]
    with pytest.raises(pp.PromotionError, match="PROMOTION_APPROVED"):
        pp.main(argv)
    monkeypatch.setenv("PROMOTION_APPROVED", "yes")
    with pytest.raises(pp.PromotionError, match="approval-ref"):
        pp.main(argv)
