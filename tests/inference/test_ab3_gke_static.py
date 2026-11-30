"""AB-3 GKE static check: renders every stage ConfigMap and the candidate manifests, no cluster contacted."""

from __future__ import annotations

import json

from scripts.ab import gke_static_check

POLICY = {"experiment_id": "ab3-ml-fraud", "revision": 1, "cohort_salt": "salt",
          "arms": {"control": {"mlflow_version": "1"}, "candidate": {"mlflow_version": "2"}}}
# a well-formed but fictitious digest: test data only, not an image that exists
PINNED = "example.invalid/test-only/fraud-detector-predictor@sha256:" + "ab" * 32
PLACEHOLDER = "example.invalid/fraud-detector-predictor@sha256:" + "0" * 64


def run(tmp_path, digests):
    (tmp_path / "policy.json").write_text(json.dumps(POLICY))
    (tmp_path / "digests.json").write_text(json.dumps(digests))
    code = gke_static_check.main(["--policy", str(tmp_path / "policy.json"), "--digests",
                                  str(tmp_path / "digests.json"), "--out", str(tmp_path / "out")])
    return code, json.loads((tmp_path / "out/static-check.json").read_text())


def test_pinned_digests_pass_and_every_stage_config_is_rendered(tmp_path):
    code, report = run(tmp_path, {"candidate_predictor_image": PINNED, "fraud_api_image": PINNED})
    assert code == 0 and report["passed"] and report["deployable"] and report["notes"] == []
    prepared = json.loads((tmp_path / "out/configmap-PREPARED.json").read_text())
    verify = json.loads((tmp_path / "out/configmap-VERIFY_100.json").read_text())
    assert prepared["initialize_exposure"] is True and verify["initialize_exposure"] is False
    assert [a["weight"] for a in verify["arms"]] == [0, 100]


def test_a_tag_instead_of_a_digest_fails(tmp_path):
    code, report = run(tmp_path, {"candidate_predictor_image": "fraud-detector-predictor:latest",
                                  "fraud_api_image": PINNED})
    assert code == 1 and report["checks"]["candidate_predictor_image_pinned_by_digest"] is False


def test_placeholder_digests_are_never_deployable(tmp_path):
    code, report = run(tmp_path, {"candidate_predictor_image": PLACEHOLDER, "fraud_api_image": PINNED})
    assert report["passed"] and not report["deployable"]
    assert report["status"].startswith("STATIC_VALIDATED_NOT_DEPLOYABLE")
    assert any("NOT_DEPLOYABLE" in note for note in report["notes"])
