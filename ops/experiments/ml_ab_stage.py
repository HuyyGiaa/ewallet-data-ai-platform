"""Stage contract for the RF control / HGB candidate ML A/B on the existing router.

Three offline functions, no controller and no cluster access:

* ``render`` writes the Fraud API router configuration (``fraud-api-ab``
  ConfigMap, read by ``ABExperimentConfig``) for one stage, pinning both
  model versions from the ``publish-ab-pair`` evidence;
* ``observe`` turns the per-request log of ``ml_ab_traffic`` (what actually
  answered: assigned arm, served arm, model version, fallback) and the pair's
  offline test metrics into the input of ``decide``;
* ``decide`` turns per-arm counts and the offline labelled evaluation into
  ADVANCE / HOLD / FAIL for the current stage.

Stages: BASELINE 100/0 -> CANARY 90/10 -> AB 50/50 -> VERIFY100 0/100 (only if
the policy enables it) -> PROMOTION_PENDING_OWNER. FAIL from any stage goes
straight to ROLLBACK (100/0 RF). Promotion is never performed here.

Quality comes only from the offline labelled evaluation of both arms on the
same held-out set; routed traffic gives health and attribution counts, not
quality. Numbers in the policy file are proposals until the owner approves the
file; an unapproved policy never advances a stage.

    python -m ops.experiments.ml_ab_stage render --stage CANARY --pair ab_pair.json \\
      --control-url http://... --candidate-url http://... --output experiment.json
    python -m ops.experiments.ml_ab_stage observe --pair ab_pair.json --config experiment.json \
      --requests <traffic dir>/requests.jsonl --output observed.json
    python -m ops.experiments.ml_ab_stage decide --stage CANARY --policy configs/mlops/ml-ab-rf-hgb-stage-policy.json \\
      --observed observed.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from ai_platform.inference.ab_router import ABExperimentConfig
from ops.experiments.ab_stats import percentile

STAGE_WEIGHTS = {"BASELINE": (100, 0), "CANARY": (90, 10), "AB": (50, 50), "VERIFY100": (0, 100),
                 "ROLLBACK": (100, 0)}
NEXT = {"BASELINE": "CANARY", "CANARY": "AB", "AB": "VERIFY100", "VERIFY100": "PROMOTION_PENDING_OWNER"}
ARMS = (("control", "rf-control", "random_forest"), ("candidate", "hgb-candidate", "hist_gradient_boosting"))
LEGACY_DATASET_VERSION = "canonical-100gb-v1"


def render(stage: str, pair: dict, *, control_url: str, candidate_url: str,
           experiment_id: str = "ml-ab-rf-hgb", salt: str = "p4-rf-hgb-1", timeout_seconds: float = 2.0) -> dict:
    """Router configuration for one stage; the control (RF) is always the first arm."""
    if stage not in STAGE_WEIGHTS:
        raise ValueError(f"unknown stage {stage!r}")
    if pair.get("status") != "PASS" or pair.get("dataset_version") == LEGACY_DATASET_VERSION:
        raise ValueError("pair evidence must be a PASS from the canonical 5 GB data")
    urls = {"control": control_url, "candidate": candidate_url}
    arms = []
    for (role, arm_name, family), weight in zip(ARMS, STAGE_WEIGHTS[stage]):
        arm = pair["arms"][role]
        if arm["model_family"] != family:
            raise ValueError(f"{role} must be {family}, got {arm['model_family']}")
        arms.append({"name": arm_name, "weight": weight, "base_url": urls[role],
                     "model_version": str(arm["registered_model_version"]), "timeout_seconds": timeout_seconds})
    config = {"experiment_id": experiment_id, "salt": salt, "unit": "user_id",
              "model_name": pair["registered_model_name"], "arms": arms}
    ABExperimentConfig.from_mapping(config)  # the router's own validation
    return config


def observe(records: list[dict], config: dict, pair: dict) -> dict:
    """``decide`` input from served-model attribution, never from desired weights.

    The router falls back to the control when the candidate errors, times out
    or answers with another model version, so candidate failures are fallbacks.
    A non-200 answer means the control itself failed (the router has nothing to
    fall back to) and counts against the control. A 200 answer whose model
    version is not the one pinned for the arm that served it is a version
    mismatch.
    """
    control, candidate = config["arms"]
    pinned = {arm["name"]: str(arm["model_version"]) for arm in config["arms"]}
    ok = [row for row in records if row["status"] == 200]

    def latency(rows):
        values = [row["latency_seconds"] for row in rows]
        return percentile(values, 0.95) if values else None

    served = {name: [row for row in ok if row["served_arm"] == name] for name in pinned}
    on_candidate = [row for row in ok if row["assigned_arm"] == candidate["name"]]
    return {
        "offline": {role: {metric: pair["arms"][role]["test_metrics"][metric]
                           for metric in ("pr_auc", "recall_at_fpr_1pct")} for role in ("control", "candidate")},
        "traffic": {
            "control": {"requests": len([row for row in ok if row["assigned_arm"] == control["name"]]),
                        "errors": len(records) - len(ok), "p95_seconds": latency(served[control["name"]])},
            "candidate": {"requests": len(on_candidate), "errors": 0,
                          "fallbacks": sum(1 for row in on_candidate if row["fallback"]),
                          "version_mismatches": sum(1 for row in ok if str(row["model_version"]) != pinned.get(
                              row["served_arm"])),
                          "p95_seconds": latency(served[candidate["name"]])},
        },
    }


def _rate(count: int, total: int) -> float:
    return count / total if total else 0.0


def decide(stage: str, policy: dict, observed: dict) -> dict:
    """ADVANCE, HOLD or FAIL for the current stage; FAIL means roll back to RF."""
    if stage not in NEXT:
        raise ValueError(f"no decision from stage {stage!r}")
    reasons: list[str] = []
    if policy.get("status") != "APPROVED" or not policy.get("approved_by"):
        return {"stage": stage, "decision": "HOLD", "next_stage": stage, "reasons": ["POLICY_NOT_APPROVED"],
                "promotion": "NOT_PERFORMED"}
    offline = observed["offline"]
    quality = policy["offline_non_inferiority"]
    for metric, margin in (("pr_auc", quality["max_pr_auc_drop"]),
                           ("recall_at_fpr_1pct", quality["max_recall_at_fpr_1pct_drop"])):
        if offline["candidate"][metric] < offline["control"][metric] - margin:
            reasons.append(f"OFFLINE_{metric.upper()}_INFERIOR")
    traffic = observed.get("traffic", {})
    control = traffic.get("control", {"requests": 0, "errors": 0})
    candidate = traffic.get("candidate", {"requests": 0, "errors": 0, "fallbacks": 0, "version_mismatches": 0})
    health = policy["health"]
    if candidate.get("version_mismatches", 0) > health["max_version_mismatches"]:
        reasons.append("MODEL_VERSION_MISMATCH")
    if _rate(candidate.get("errors", 0) + candidate.get("fallbacks", 0), candidate["requests"]) > health[
            "max_candidate_failure_rate"]:
        reasons.append("CANDIDATE_FAILURE_RATE")
    slower = health.get("max_candidate_p95_over_control_seconds")
    if slower is not None and candidate.get("p95_seconds") is not None and control.get("p95_seconds") is not None \
            and candidate["p95_seconds"] - control["p95_seconds"] > slower:
        reasons.append("CANDIDATE_LATENCY")
    if reasons:
        return {"stage": stage, "decision": "FAIL", "next_stage": "ROLLBACK", "reasons": reasons,
                "promotion": "NOT_PERFORMED"}
    if _rate(control.get("errors", 0), control["requests"]) > health["max_control_error_rate"]:
        reasons.append("CONTROL_UNHEALTHY")  # not the candidate's fault: hold, do not judge it
    floor = policy["sample_floors"].get(stage, 0)
    if stage != "BASELINE" and candidate["requests"] < floor:
        reasons.append("CANDIDATE_SAMPLE_BELOW_FLOOR")
    if reasons:
        return {"stage": stage, "decision": "HOLD", "next_stage": stage, "reasons": reasons,
                "promotion": "NOT_PERFORMED"}
    following = NEXT[stage]
    if following == "VERIFY100" and not policy.get("verify100_enabled", False):
        following = "PROMOTION_PENDING_OWNER"
    return {"stage": stage, "decision": "ADVANCE", "next_stage": following, "reasons": [],
            "quality_source": "offline_labelled_evaluation", "promotion": "NOT_PERFORMED"}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    render_parser = commands.add_parser("render")
    render_parser.add_argument("--stage", required=True, choices=sorted(STAGE_WEIGHTS))
    render_parser.add_argument("--pair", type=Path, required=True)
    render_parser.add_argument("--control-url", required=True)
    render_parser.add_argument("--candidate-url", required=True)
    render_parser.add_argument("--output", type=Path, required=True)
    render_parser.add_argument("--experiment-id", default="ml-ab-rf-hgb", help="a new ID gives an independent split")
    render_parser.add_argument("--salt", default="p4-rf-hgb-1")
    observe_parser = commands.add_parser("observe")
    observe_parser.add_argument("--pair", type=Path, required=True)
    observe_parser.add_argument("--config", type=Path, required=True, help="rendered experiment.json of the stage")
    observe_parser.add_argument("--requests", type=Path, required=True, help="requests.jsonl of ml_ab_traffic")
    observe_parser.add_argument("--output", type=Path, required=True)
    decide_parser = commands.add_parser("decide")
    decide_parser.add_argument("--stage", required=True, choices=sorted(NEXT))
    decide_parser.add_argument("--policy", type=Path, required=True)
    decide_parser.add_argument("--observed", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.command == "render":
        config = render(args.stage, json.loads(args.pair.read_text()), control_url=args.control_url,
                        candidate_url=args.candidate_url, experiment_id=args.experiment_id, salt=args.salt)
        args.output.write_text(json.dumps(config, indent=2) + "\n")
        print(json.dumps({"stage": args.stage, "weights": STAGE_WEIGHTS[args.stage]}))
        return 0
    if args.command == "observe":
        records = [json.loads(line) for line in args.requests.read_text().splitlines() if line.strip()]
        observed = observe(records, json.loads(args.config.read_text()), json.loads(args.pair.read_text()))
        args.output.write_text(json.dumps(observed, indent=2, sort_keys=True) + "\n")
        print(json.dumps(observed["traffic"], sort_keys=True))
        return 0
    result = decide(args.stage, json.loads(args.policy.read_text()), json.loads(args.observed.read_text()))
    print(json.dumps(result, sort_keys=True))
    return 0 if result["decision"] == "ADVANCE" else 3


if __name__ == "__main__":
    sys.exit(main())
