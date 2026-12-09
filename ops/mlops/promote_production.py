"""Owner-run production promotion and rollback of a fraud model behind the Fraud API router.

Production serving is decided by the router ConfigMap ``fraud-api-ab`` (see ``ab_router``), not by
the MLflow alias (models are baked into the image). Promotion therefore changes both, in this order:

1. ``snapshot``: record the live router config, Fraud API deployment, arm images and aliases
   (written once; an existing snapshot is kept so rollback always returns to the pre-promotion state);
2. ``route``: champion first (= router control, 100), standby second (0, Ready, rollback target);
   verify the champion's MLflow run/version/tags and running image digest against its bake record;
3. traffic from the in-cluster runner with the production config (``ml_ab_incluster.sh traffic``);
4. ``alias``: only if every request was 200, assigned to and served by the champion at its
   version, with no fallback, set ``production=<champion version>`` and read it back;
5. ``rollback``: router back to the snapshot config and ``production`` back to the snapshot
   value (deleted when it did not exist). Other aliases are never written.

Any failure inside ``route`` or ``alias`` rolls back to the snapshot before exiting. Not a stage of
``ml_ab_stage`` (VERIFY100 keeps RF as control and is disabled by policy). Every mutating command
needs ``PROMOTION_APPROVED=yes`` and ``--approval-ref``.

    python -m ops.mlops.promote_production plan --state-dir D --champion-bake bake-v5.json --standby-bake bake-v4.json
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable

from ai_platform.inference.ab_router import ABExperimentConfig

EXPECTED_CONTEXT = "gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev"
ALIAS = "production"
NS_API, NS_SERVING, NS_MLFLOW = "ml-platform", "fraud-serving", "ml-platform"
URL = "http://fraud-detector-{arm}-predictor.fraud-serving.svc.cluster.local"
LINEAGE_TAGS = ("training_set_sha256", "ab_pair_run_id", "dataset_version")


class PromotionError(RuntimeError):
    pass


# ---------------------------------------------------------------- pure checks

def production_config(champion: dict, standby: dict, champion_arm: str, standby_arm: str) -> dict:
    """Champion first (router control, all traffic), standby second at 0."""
    for bake in (champion, standby):
        if bake.get("status") != "BUILT" or "@sha256:" not in bake.get("image", ""):
            raise PromotionError("bake record must be BUILT with a digest-pinned image")
    ci, si = champion["identity"], standby["identity"]
    if ci["registered_model_name"] != si["registered_model_name"]:
        raise PromotionError("champion and standby are different registered models")
    config = {"experiment_id": "fraud-production", "salt": "p5-production-1", "unit": "user_id",
              "model_name": ci["registered_model_name"], "arms": [
                  {"name": f"{champion_arm}-champion", "weight": 100, "base_url": URL.format(arm=champion_arm),
                   "model_version": str(ci["registered_model_version"]), "timeout_seconds": 2.0},
                  {"name": f"{standby_arm}-standby", "weight": 0, "base_url": URL.format(arm=standby_arm),
                   "model_version": str(si["registered_model_version"]), "timeout_seconds": 2.0}]}
    ABExperimentConfig.from_mapping(config)  # the router's own validation
    return config


def identity_errors(bake: dict, version: dict, spec_image: str, image_ids: list[str]) -> list[str]:
    """MLflow version, running image and bake record must name the same model."""
    ident, errors = bake["identity"], []
    if str(version.get("version")) != str(ident["registered_model_version"]):
        errors.append(f"version {version.get('version')} != bake {ident['registered_model_version']}")
    if version.get("run_id") != ident["run_id"]:
        errors.append(f"run_id {version.get('run_id')} != bake {ident['run_id']}")
    for tag in LINEAGE_TAGS:
        if version.get("tags", {}).get(tag) != ident["tags"].get(tag):
            errors.append(f"tag {tag} differs from the bake record")
    digest = bake["image"].split("@", 1)[1]
    if spec_image != bake["image"]:
        errors.append(f"InferenceService image {spec_image} != bake image")
    if not image_ids or any(not i.endswith(digest) for i in image_ids):
        errors.append(f"running imageID {image_ids} != bake digest")
    return errors


def target_aliases(snapshot_aliases: dict, version: str) -> dict:
    return {**snapshot_aliases, ALIAS: str(version)}


def classify(router: dict | None, aliases: dict, snapshot: dict, target: dict) -> str:
    """BASELINE, PROMOTED, ROUTED_ALIAS_MISSING, ALIAS_ONLY or UNEXPECTED."""
    base_router, base_aliases = snapshot["router"], snapshot["aliases"]
    want_aliases = target_aliases(base_aliases, target["arms"][0]["model_version"])
    if router == base_router and aliases == base_aliases:
        return "BASELINE"
    if router == target and aliases == want_aliases:
        return "PROMOTED"
    if router == target and aliases == base_aliases:
        return "ROUTED_ALIAS_MISSING"
    if router == base_router and aliases == want_aliases:
        return "ALIAS_ONLY"
    return "UNEXPECTED"


def traffic_errors(records: list[dict], target: dict) -> list[str]:
    champion = target["arms"][0]
    errors, bad = [], {"status": 0, "assigned": 0, "served": 0, "version": 0, "fallback": 0}
    for row in records:
        bad["status"] += row.get("status") != 200
        bad["assigned"] += row.get("assigned_arm") != champion["name"]
        bad["served"] += row.get("served_arm") != champion["name"]
        bad["version"] += str(row.get("model_version")) != champion["model_version"]
        bad["fallback"] += bool(row.get("fallback"))
    if not records:
        errors.append("no traffic records")
    errors += [f"{count} requests with wrong {key}" for key, count in bad.items() if count]
    return errors


# ---------------------------------------------------------------- cluster / registry adapters

def _run(args: list[str], stdin: str | None = None, attempts: int = 5) -> str:
    """The laptop link to the API server resets; short calls are retried."""
    for attempt in range(1, attempts + 1):
        done = subprocess.run(args, input=stdin, capture_output=True, text=True)
        if done.returncode == 0:
            return done.stdout
        if attempt == attempts:
            raise PromotionError(f"{' '.join(args[:6])}...: {done.stderr.strip()[-400:]}")
        time.sleep(3 * attempt)
    raise AssertionError


class Kube:
    def __init__(self, context: str):
        self.k = ["kubectl", "--context", context]

    def json(self, *args: str) -> Any:
        return json.loads(_run([*self.k, *args, "-o", "json"]))

    def router(self) -> dict | None:
        cm = json.loads(_run([*self.k, "-n", NS_API, "get", "configmap", "fraud-api-ab", "--ignore-not-found",
                              "-o", "json"]) or "null")
        return json.loads(cm["data"]["experiment.json"]) if cm else None

    def apply_router(self, config: dict) -> None:
        manifest = _run([*self.k, "-n", NS_API, "create", "configmap", "fraud-api-ab",
                         "--from-literal=experiment.json=" + json.dumps(config, indent=2), "--dry-run=client",
                         "-o", "yaml"])
        _run([*self.k, "apply", "-f", "-"], stdin=manifest)
        _run([*self.k, "-n", NS_API, "rollout", "restart", "deployment/fraud-api"])
        _run([*self.k, "-n", NS_API, "rollout", "status", "deployment/fraud-api", "--timeout=300s"], attempts=3)

    def deployment(self) -> dict:
        d = self.json("-n", NS_API, "get", "deployment", "fraud-api")
        c = d["spec"]["template"]["spec"]["containers"][0]
        return {"revision": d["metadata"]["annotations"].get("deployment.kubernetes.io/revision"),
                "image": c["image"], "env": {e["name"]: e.get("value") for e in c.get("env", [])},
                "ready": d["status"].get("readyReplicas"), "replicas": d["status"].get("replicas"),
                "generation": d["metadata"]["generation"]}

    def arm(self, arm: str) -> dict:
        name = f"fraud-detector-{arm}"
        isvc = self.json("-n", NS_SERVING, "get", "inferenceservice", name)
        pods = self.json("-n", NS_SERVING, "get", "pod", "-l", f"serving.kserve.io/inferenceservice={name}")["items"]
        statuses = [s for p in pods for s in p["status"].get("containerStatuses", []) if s["name"] == "kserve-container"]
        ready = [c["status"] for c in isvc["status"].get("conditions", []) if c["type"] == "Ready"]
        return {"name": name, "spec_image": isvc["spec"]["predictor"]["containers"][0]["image"],
                "model_version_label": isvc["metadata"].get("labels", {}).get("ewallet.io/model-version"),
                "ready": ready[0] if ready else None, "image_ids": [s["imageID"] for s in statuses],
                "restarts": [s["restartCount"] for s in statuses]}


_REST = """
import json, sys, urllib.request, urllib.parse
method, path, body = sys.argv[1], sys.argv[2], sys.argv[3]
req = urllib.request.Request("http://127.0.0.1:5000/api/2.0/mlflow/" + path, method=method,
    data=body.encode() if body else None, headers={"Content-Type": "application/json"})
print(urllib.request.urlopen(req, timeout=20).read().decode() or "{}")
"""


class Registry:
    """MLflow REST from inside the MLflow pod (a laptop port-forward to 5000 drops)."""

    def __init__(self, context: str, model: str):
        self.k, self.model = ["kubectl", "--context", context, "-n", NS_MLFLOW], model
        pod = _run([*self.k, "get", "pod", "-l", "app.kubernetes.io/name=mlflow", "-o", "jsonpath={.items[0].metadata.name}"])
        self.pod = pod.strip()
        if not self.pod:
            raise PromotionError("no MLflow pod")

    def _call(self, method: str, path: str, body: dict | None = None) -> dict:
        return json.loads(_run([*self.k, "exec", self.pod, "--", "python", "-c", _REST, method, path,
                                json.dumps(body) if body else ""]))

    def aliases(self) -> dict:
        model = self._call("GET", "registered-models/get?name=" + self.model)["registered_model"]
        return {a["alias"]: str(a["version"]) for a in model.get("aliases", [])}

    def version(self, version: str) -> dict:
        v = self._call("GET", f"model-versions/get?name={self.model}&version={version}")["model_version"]
        return {"version": v["version"], "run_id": v.get("run_id"),
                "tags": {t["key"]: t["value"] for t in v.get("tags", [])}}

    def set_alias(self, version: str) -> None:
        self._call("POST", "registered-models/alias", {"name": self.model, "alias": ALIAS, "version": str(version)})

    def delete_alias(self) -> None:
        # the server reads DELETE arguments from the query string; a retried DELETE after a
        # dropped exec stream fails on an alias that is already gone, so the readback decides
        try:
            self._call("DELETE", f"registered-models/alias?name={self.model}&alias={ALIAS}",
                       {"name": self.model, "alias": ALIAS})
        except PromotionError:
            if ALIAS in self.aliases():
                raise


# ---------------------------------------------------------------- orchestration

def read_state(kube, registry, arms: tuple[str, str]) -> dict:
    return {"router": kube.router(), "deployment": kube.deployment(), "aliases": registry.aliases(),
            "arms": {arm: kube.arm(arm) for arm in arms}}


def verify_identities(kube, registry, bakes: dict[str, dict]) -> dict:
    report = {}
    for arm, bake in bakes.items():
        live = kube.arm(arm)
        errors = identity_errors(bake, registry.version(bake["identity"]["registered_model_version"]),
                                 live["spec_image"], live["image_ids"])
        if live["ready"] != "True":
            errors.append(f"{live['name']} not Ready")
        report[arm] = {"live": live, "errors": errors}
    if any(r["errors"] for r in report.values()):
        raise PromotionError("identity check failed: " + json.dumps({a: r["errors"] for a, r in report.items()}))
    return report


def rollback(kube, registry, snapshot: dict, log: Callable[[str], None]) -> dict:
    """Router and ``production`` back to the snapshot; other aliases only read back."""
    if kube.router() != snapshot["router"]:
        log("router -> snapshot")
        kube.apply_router(snapshot["router"])
    before = snapshot["aliases"].get(ALIAS)
    current = registry.aliases()
    if current.get(ALIAS) != before:
        if before is None:
            log(f"delete alias {ALIAS}")
            registry.delete_alias()
        else:
            log(f"alias {ALIAS} -> {before}")
            registry.set_alias(before)
    router, aliases = kube.router(), registry.aliases()
    if router != snapshot["router"] or aliases != snapshot["aliases"]:
        raise PromotionError(f"rollback readback differs: aliases {aliases}")
    return {"router": router, "aliases": aliases, "deployment": kube.deployment()}


def route(kube, registry, snapshot: dict, target: dict, bakes: dict, log: Callable[[str], None]) -> dict:
    state = classify(kube.router(), registry.aliases(), snapshot, target)
    if state == "UNEXPECTED":
        raise PromotionError("live router/aliases match neither the snapshot nor the target; nothing changed")
    identities = verify_identities(kube, registry, bakes)
    if state in ("PROMOTED", "ROUTED_ALIAS_MISSING"):
        log(f"router already on target ({state})")
        return {"state": state, "identities": identities, "changed": False}
    try:
        kube.apply_router(target)
        if kube.router() != target:
            raise PromotionError("router readback differs from target")
        deployment = kube.deployment()
        if deployment["ready"] != deployment["replicas"]:
            raise PromotionError(f"fraud-api not ready after rollout: {deployment}")
    except Exception:
        log("route failed: rolling back to snapshot")
        rollback(kube, registry, snapshot, log)
        raise
    return {"state": state, "identities": identities, "changed": True, "deployment": deployment}


def alias(kube, registry, snapshot: dict, target: dict, records: list[dict], log: Callable[[str], None]) -> dict:
    state = classify(kube.router(), registry.aliases(), snapshot, target)
    if state == "PROMOTED":
        return {"state": "ALREADY_PROMOTED", "aliases": registry.aliases()}
    if state != "ROUTED_ALIAS_MISSING":
        raise PromotionError(f"alias needs the router on target first (state {state}); nothing changed")
    try:
        errors = traffic_errors(records, target)
        if errors:
            raise PromotionError("served traffic does not prove the champion: " + "; ".join(errors))
        version = target["arms"][0]["model_version"]
        registry.set_alias(version)
        aliases = registry.aliases()
        if aliases != target_aliases(snapshot["aliases"], version):
            raise PromotionError(f"alias readback {aliases}")
    except Exception:
        log("alias step failed: rolling back to snapshot")
        rollback(kube, registry, snapshot, log)
        raise
    return {"state": "PROMOTED", "aliases": aliases, "requests_verified": len(records)}


# ---------------------------------------------------------------- CLI

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["plan", "snapshot", "status", "route", "alias", "rollback"])
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--champion-bake", type=Path, required=True)
    parser.add_argument("--standby-bake", type=Path, required=True)
    parser.add_argument("--champion-arm", default="hgb")
    parser.add_argument("--standby-arm", default="rf")
    parser.add_argument("--expect-router", type=Path, help="snapshot: the live router must equal this file")
    parser.add_argument("--requests", type=Path, help="alias: requests.jsonl of the production-config traffic")
    parser.add_argument("--approval-ref", default="")
    args = parser.parse_args(argv)

    bakes = {args.champion_arm: json.loads(args.champion_bake.read_text()),
             args.standby_arm: json.loads(args.standby_bake.read_text())}
    target = production_config(bakes[args.champion_arm], bakes[args.standby_arm], args.champion_arm, args.standby_arm)
    args.state_dir.mkdir(parents=True, exist_ok=True)
    (args.state_dir / "production-config.json").write_text(json.dumps(target, indent=2) + "\n")
    snapshot_path = args.state_dir / "snapshot.json"
    log = lambda message: print(f"promote_production: {message}", file=sys.stderr)  # noqa: E731
    if args.command == "plan":
        print(json.dumps({"target": target, "snapshot_present": snapshot_path.exists()}, indent=2))
        return 0

    context = os.environ.get("KUBE_CONTEXT", "")
    if context != EXPECTED_CONTEXT:
        raise PromotionError(f"KUBE_CONTEXT must be {EXPECTED_CONTEXT}")
    kube, registry = Kube(context), Registry(context, target["model_name"])
    arms = (args.champion_arm, args.standby_arm)
    if args.command == "status":
        live = read_state(kube, registry, arms)
        snap = json.loads(snapshot_path.read_text()) if snapshot_path.exists() else None
        live["classification"] = classify(live["router"], live["aliases"], snap, target) if snap else "NO_SNAPSHOT"
        print(json.dumps(live, indent=2, sort_keys=True))
        return 0
    if os.environ.get("PROMOTION_APPROVED") != "yes" or not args.approval_ref:
        raise PromotionError("PROMOTION_APPROVED=yes and --approval-ref are required")
    if args.command == "snapshot":
        live = read_state(kube, registry, arms)
        if snapshot_path.exists():
            raise PromotionError(f"{snapshot_path} exists; the pre-promotion snapshot is never overwritten")
        expected = json.loads(args.expect_router.read_text()) if args.expect_router else None
        if expected is None or live["router"] != expected:
            raise PromotionError("live router is not the expected baseline (--expect-router)")
        if live["aliases"].get(ALIAS) == target["arms"][0]["model_version"]:
            raise PromotionError("production alias already names the champion; not a pre-promotion state")
        live["approval_ref"] = args.approval_ref
        live["taken_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        snapshot_path.write_text(json.dumps(live, indent=2, sort_keys=True) + "\n")
        print(json.dumps(live, indent=2, sort_keys=True))
        return 0
    snapshot = json.loads(snapshot_path.read_text())
    if args.command == "route":
        result = route(kube, registry, snapshot, target, bakes, log)
    elif args.command == "alias":
        records = [json.loads(line) for line in args.requests.read_text().splitlines() if line.strip()]
        result = alias(kube, registry, snapshot, target, records, log)
    else:
        result = rollback(kube, registry, snapshot, log)
    result["approval_ref"] = args.approval_ref
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except PromotionError as error:
        print(f"promote_production: FAIL {error}", file=sys.stderr)
        sys.exit(3)
