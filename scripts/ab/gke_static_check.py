"""AB-3 GKE readiness: render and statically check what an AB-3 rehearsal would apply (inference interpreter).

No cluster is contacted: nothing is applied, no server-side dry-run. Inputs are the approved AB-2 policy and a
digest file ``{"candidate_predictor_image": "...@sha256:...", "fraud_api_image": "...@sha256:..."}``. A digest
of all zeros is a PLACEHOLDER: the report is then ``deployable: false`` / ``NOT_DEPLOYABLE`` and must never be
used for a release, even when every static check passes.

Checks:
* each stage's Fraud API ConfigMap (PREPARED, CANARY_10, AB_50, VERIFY_100) parses with the real
  ``ABExperimentConfig`` (sticky, revision, initialize_exposure only at 0 %, in-cluster KServe URLs);
* the candidate InferenceService: image pinned by digest, Standard mode, requests/limits, non-root,
  no privilege escalation, capabilities dropped, readiness probe; its NetworkPolicy selects it;
* the Fraud API patches: the experiment config mount, ``feast-online`` store mode, the release-stamp variable,
  no literal credential; the Fraud API Deployment keeps a secretKeyRef for Redis and no token automount.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sys

import yaml

from ai_platform.inference.ab_router import ABExperimentConfig
from ops.abtest.ml_config import GKE_URLS, experiment_config

ROOT = Path(__file__).resolve().parents[2]
SERVING = ROOT / "infra/kubernetes/fraud-serving"
DIGEST = re.compile(r"^[^\s@]+@sha256:[0-9a-f]{64}$")
STAGES = {"PREPARED": [100, 0], "CANARY_10": [90, 10], "AB_50": [50, 50], "VERIFY_100": [0, 100]}


def substitute(text: str, values: dict) -> str:
    for name, value in values.items():
        text = text.replace("${" + name + "}", str(value))
    return text


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--digests", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    policy, digests = json.loads(args.policy.read_text()), json.loads(args.digests.read_text())
    key = f"{policy['experiment_id']}.r{policy['revision']}"
    checks: dict[str, bool] = {}
    notes: list[str] = []
    args.out.mkdir(parents=True, exist_ok=True)

    for stage, weights in STAGES.items():
        target = {"experiment": key, "revision": stage, "salt": policy["cohort_salt"], "weights": weights,
                  "versions": {arm: policy["arms"][arm]["mlflow_version"] for arm in ("control", "candidate")}}
        doc = experiment_config(target, GKE_URLS)
        parsed = ABExperimentConfig.from_mapping(doc)
        (args.out / f"configmap-{stage}.json").write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
        checks[f"configmap_{stage}_parses"] = parsed.sticky and parsed.revision == stage and \
            parsed.initialize_exposure == (stage == "PREPARED") and [a.base_url for a in parsed.arms] == \
            [GKE_URLS["control"], GKE_URLS["candidate"]]

    for name, value in digests.items():
        pinned = bool(DIGEST.fullmatch(value))
        placeholder = value.endswith("@sha256:" + "0" * 64)
        checks[f"{name}_pinned_by_digest"] = pinned
        if placeholder:
            notes.append(f"{name} is a PLACEHOLDER digest (NOT_DEPLOYABLE): build the image before any GKE run")
    candidate_version = policy["arms"]["candidate"]["mlflow_version"]
    rendered = substitute((SERVING / "inferenceservice-candidate.yaml.tmpl").read_text(),
                          {"CANDIDATE_IMAGE": digests["candidate_predictor_image"],
                           "CANDIDATE_MODEL_VERSION": candidate_version})
    (args.out / "inferenceservice-candidate.yaml").write_text(rendered)
    isvc = yaml.safe_load(rendered)
    container = isvc["spec"]["predictor"]["containers"][0]
    resources = container.get("resources", {})
    security = container.get("securityContext", {})
    checks.update({
        "isvc_standard_mode": isvc["metadata"]["annotations"].get("serving.kserve.io/deploymentMode") == "Standard",
        "isvc_namespace": isvc["metadata"]["namespace"] == "fraud-serving",
        "isvc_image_is_the_candidate_digest": container["image"] == digests["candidate_predictor_image"],
        "isvc_requests_and_limits": {"cpu", "memory"} <= set(resources.get("requests", {})) and
        {"cpu", "memory"} <= set(resources.get("limits", {})),
        "isvc_non_root": isvc["spec"]["predictor"].get("securityContext", {}).get("runAsNonRoot") is True,
        "isvc_no_privilege_escalation": security.get("allowPrivilegeEscalation") is False,
        "isvc_capabilities_dropped": security.get("capabilities", {}).get("drop") == ["ALL"],
        "isvc_readiness_probe": "readinessProbe" in container,
        "isvc_single_replica_bounded": isvc["spec"]["predictor"].get("maxReplicas") == 1,
    })
    policy_np = yaml.safe_load((SERVING / "network-policy-candidate.yaml").read_text())
    checks["candidate_networkpolicy_selects_the_isvc"] = policy_np["spec"]["podSelector"]["matchLabels"] == \
        {"serving.kserve.io/inferenceservice": isvc["metadata"]["name"]}
    ab_patch = yaml.safe_load((SERVING / "fraud-api-ab.patch.yaml").read_text())
    ab3_patch = yaml.safe_load((SERVING / "fraud-api-ab3.patch.yaml").read_text())
    env = {e["name"]: e for e in ab3_patch["spec"]["template"]["spec"]["containers"][0]["env"]}
    checks.update({
        "patch_mounts_the_experiment_config": any(e["name"] == "EWALLET_AB_CONFIG_PATH" for e in
                                                  ab_patch["spec"]["template"]["spec"]["containers"][0]["env"]),
        "patch_store_reuses_feast_online": env.get("EWALLET_AB_ASSIGNMENT_REDIS_URL", {}).get("value") ==
        "feast-online",
        "patch_has_release_stamp": "EWALLET_RUNTIME_EXECUTION_ID" in env,
        "patch_has_no_literal_credential": not any(re.search(r"(?i)password|redis://[^ ]*@", json.dumps(e))
                                                   for e in env.values()),
    })
    deployment = [d for d in yaml.safe_load_all((SERVING / "fraud-api.yaml.tmpl").read_text().replace("${", "$("))
                  if d and d.get("kind") == "Deployment"][0]
    fraud_env = {e["name"]: e for e in deployment["spec"]["template"]["spec"]["containers"][0]["env"]}
    checks.update({
        "fraud_api_redis_from_secret": "secretKeyRef" in fraud_env["EWALLET_REDIS_CONNECTION_STRING"]["valueFrom"],
        "fraud_api_no_token_automount": deployment["spec"]["template"]["spec"].get(
            "automountServiceAccountToken") is False,
        "fraud_api_prometheus_annotations": deployment["spec"]["template"]["metadata"]["annotations"].get(
            "prometheus.io/scrape") == "true",
    })
    deployable = all(checks.values()) and not notes
    report = {"experiment": key, "passed": all(checks.values()), "deployable": deployable, "checks": checks,
              "notes": notes, "status": ("STATIC_VALIDATED" if deployable else
                                         "STATIC_VALIDATED_NOT_DEPLOYABLE" if all(checks.values()) else "FAILED")
              + " (no cluster contacted)"}
    (args.out / "static-check.json").write_text(json.dumps(report, indent=1, sort_keys=True) + "\n")
    print(json.dumps(report, indent=1, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
