"""Isolated RF/HGB experiment beside the production Fraud API.

The production router (Deployment ``fraud-api``, ConfigMap ``fraud-api-ab``, experiment
``fraud-production``) is never written. The experiment runs a second Deployment,
``fraud-api-exp``, rendered from the live production spec so it serves the same image,
Feast registry and Redis read path, but:

* its pods carry ``app.kubernetes.io/name=fraud-api-exp``, so neither the production
  ``fraud-api`` Service, its per-pod metrics Service nor its KEDA ScaledObject selects them;
* it reads its own router ConfigMap ``fraud-api-exp-ab``;
* it reaches Redis and the RF/HGB predictors through additive, experiment-owned
  NetworkPolicies, and Prometheus scrapes it as job ``fraud-api-exp-pods``.

Every object carries ``ewallet.io/temporary=ml-ab-isolated``; cleanup deletes by that label.

    python -m ops.experiments.ml_ab_isolated render --live fraud-api.json --config experiment.json --out manifests.yaml
    python -m ops.experiments.ml_ab_isolated check --live fraud-api.json --production-router router.json \\
      --manifests manifests.yaml
"""

from __future__ import annotations

import argparse
import copy
import json
import sys
from pathlib import Path

import yaml

from ai_platform.inference.ab_router import ABExperimentConfig

NAME = "fraud-api-exp"
CONFIGMAP = "fraud-api-exp-ab"
METRICS_SERVICE = "fraud-api-exp-metrics"
NS_API, NS_REDIS, NS_SERVING = "ml-platform", "feature-store", "fraud-serving"
PRODUCTION_NAME, PRODUCTION_CONFIGMAP = "fraud-api", "fraud-api-ab"
TEMPORARY = {"ewallet.io/temporary": "ml-ab-isolated"}
POD_LABELS = {"app.kubernetes.io/name": NAME}
CONFIG_PATH = "/etc/ewallet/ab/experiment.json"


class IsolationError(ValueError):
    pass


def _meta(name: str, namespace: str, experiment_id: str) -> dict:
    return {"name": name, "namespace": namespace,
            "labels": {**TEMPORARY, **POD_LABELS, "ewallet.io/experiment": experiment_id}}


def _arm_isvc(base_url: str) -> str:
    """``http://fraud-detector-rf-predictor.fraud-serving...`` -> ``fraud-detector-rf``."""
    host = base_url.split("//", 1)[1].split(".", 1)[0]
    if not host.endswith("-predictor"):
        raise IsolationError(f"arm URL is not a KServe predictor Service: {base_url}")
    return host[: -len("-predictor")]


def render(live: dict, config: dict) -> list[dict]:
    """Manifests of the isolated experiment, from the live production Deployment."""
    parsed = ABExperimentConfig.from_mapping(config)
    experiment = parsed.experiment_id
    spec = copy.deepcopy(live["spec"]["template"]["spec"])
    (container,) = [c for c in spec["containers"] if c["name"] == PRODUCTION_NAME]
    container["name"] = NAME
    env = [e for e in container.get("env", []) if e["name"] != "EWALLET_AB_CONFIG_PATH"]
    container["env"] = [*env, {"name": "EWALLET_AB_CONFIG_PATH", "value": CONFIG_PATH}]
    mounts = [m for m in container.get("volumeMounts", []) if m["name"] != "ab-config"]
    container["volumeMounts"] = [*mounts, {"name": "ab-config", "mountPath": "/etc/ewallet/ab", "readOnly": True}]
    volumes = [v for v in spec.get("volumes", []) if v["name"] != "ab-config"]
    spec["volumes"] = [*volumes, {"name": "ab-config", "configMap": {"name": CONFIGMAP}}]
    spec["containers"] = [container]
    deployment = {
        "apiVersion": "apps/v1", "kind": "Deployment", "metadata": _meta(NAME, NS_API, experiment),
        "spec": {"replicas": 1, "selector": {"matchLabels": dict(POD_LABELS)},
                 "template": {"metadata": {"labels": {**POD_LABELS, **TEMPORARY, "ewallet.io/experiment": experiment}},
                              "spec": spec}},
    }
    arms = sorted({_arm_isvc(arm.base_url) for arm in parsed.arms})
    peer = {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": NS_API}},
            "podSelector": {"matchLabels": dict(POD_LABELS)}}
    return [
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": _meta(CONFIGMAP, NS_API, experiment),
         "data": {"experiment.json": json.dumps(config, indent=2) + "\n"}},
        deployment,
        {"apiVersion": "v1", "kind": "Service", "metadata": _meta(NAME, NS_API, experiment),
         "spec": {"type": "ClusterIP", "selector": dict(POD_LABELS),
                  "ports": [{"name": "http", "port": 80, "targetPort": 8080}]}},
        {"apiVersion": "v1", "kind": "Service", "metadata": _meta(METRICS_SERVICE, NS_API, experiment),
         "spec": {"clusterIP": "None", "selector": dict(POD_LABELS),
                  "ports": [{"name": "metrics", "port": 8080, "targetPort": 8080}]}},
        # The chart's Prometheus ingress selects these pods, so the traffic runner needs its own allow.
        {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
         "metadata": _meta("allow-real-load-runner-to-fraud-api-exp", NS_API, experiment),
         "spec": {"podSelector": {"matchLabels": dict(POD_LABELS)}, "policyTypes": ["Ingress"],
                  "ingress": [{"from": [{"podSelector": {"matchLabels": {"app.kubernetes.io/name": "real-load-runner"}}}],
                               "ports": [{"protocol": "TCP", "port": 8080}]}]}},
        {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
         "metadata": _meta("allow-fraud-api-exp-to-redis", NS_REDIS, experiment),
         "spec": {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "redis"}}, "policyTypes": ["Ingress"],
                  "ingress": [{"from": [peer], "ports": [{"protocol": "TCP", "port": 6379}]}]}},
        {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
         "metadata": _meta("allow-fraud-api-exp-to-arms", NS_SERVING, experiment),
         "spec": {"podSelector": {"matchExpressions": [
                      {"key": "serving.kserve.io/inferenceservice", "operator": "In", "values": arms}]},
                  "policyTypes": ["Ingress"],
                  "ingress": [{"from": [peer], "ports": [{"protocol": "TCP", "port": 8080}]}]}},
    ]


def isolation_errors(live: dict, production_router: dict, manifests: list[dict]) -> list[str]:
    """Reasons the rendered experiment could touch the production release; empty = isolated."""
    errors = []
    production_labels = live["spec"]["selector"]["matchLabels"]
    (deployment,) = [m for m in manifests if m["kind"] == "Deployment"]
    (router,) = [m for m in manifests if m["kind"] == "ConfigMap"]
    config = json.loads(router["data"]["experiment.json"])
    for manifest in manifests:
        name, labels = manifest["metadata"]["name"], manifest["metadata"].get("labels", {})
        if name in (PRODUCTION_NAME, PRODUCTION_CONFIGMAP, "fraud-api-metrics"):
            errors.append(f"{manifest['kind']} {name} would overwrite a production object")
        if labels.get("ewallet.io/temporary") != TEMPORARY["ewallet.io/temporary"]:
            errors.append(f"{manifest['kind']} {name} lacks the cleanup label")
    pod_labels = deployment["spec"]["template"]["metadata"]["labels"]
    if all(pod_labels.get(k) == v for k, v in production_labels.items()):
        errors.append("experiment pods match the production Service/ScaledObject selector")
    if all(production_labels.get(k) == v for k, v in deployment["spec"]["selector"]["matchLabels"].items()):
        errors.append("experiment selector would adopt production pods")
    volumes = deployment["spec"]["template"]["spec"]["volumes"]
    if any(v.get("configMap", {}).get("name") == PRODUCTION_CONFIGMAP for v in volumes):
        errors.append("experiment mounts the production router ConfigMap")
    if config["experiment_id"] == production_router["experiment_id"]:
        errors.append("experiment reuses the production experiment_id")
    if config["salt"] == production_router["salt"]:
        errors.append("experiment reuses the production salt")
    live_image = live["spec"]["template"]["spec"]["containers"][0]["image"]
    if deployment["spec"]["template"]["spec"]["containers"][0]["image"] != live_image or "@sha256:" not in live_image:
        errors.append("experiment image is not the digest-pinned production image")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    r = sub.add_parser("render")
    r.add_argument("--live", type=Path, required=True, help="kubectl get deployment fraud-api -o json")
    r.add_argument("--config", type=Path, required=True, help="rendered experiment.json of the stage")
    r.add_argument("--out", type=Path, required=True)
    c = sub.add_parser("check")
    c.add_argument("--live", type=Path, required=True)
    c.add_argument("--production-router", type=Path, required=True, help="experiment.json of ConfigMap fraud-api-ab")
    c.add_argument("--manifests", type=Path, required=True)
    args = parser.parse_args(argv)
    live = json.loads(args.live.read_text())
    if args.command == "render":
        manifests = render(live, json.loads(args.config.read_text()))
        args.out.write_text(yaml.safe_dump_all(manifests, sort_keys=False))
        return 0
    manifests = [m for m in yaml.safe_load_all(args.manifests.read_text()) if m]
    errors = isolation_errors(live, json.loads(args.production_router.read_text()), manifests)
    print(json.dumps({"isolated": not errors, "errors": errors}, indent=2))
    return 0 if not errors else 3


if __name__ == "__main__":
    sys.exit(main())
