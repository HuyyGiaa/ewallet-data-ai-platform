"""OD-2/OD-4/OD-5: scrape targets and dashboard queries of the ML serving path.

* RF v4 and HGB v5 predictors get their own scrape jobs and NetworkPolicy pairs; the
  legacy job scrapes only the v1 predictor.
* The isolated experiment Fraud API is scraped per pod and ships the A/B dashboard.
* No dashboard query reads the Service-level `fraud-api` job (it duplicates the per-pod
  job) or mixes experiments.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "infra/helm/llm-agent-platform"
DASHBOARDS = CHART / "dashboards"
ARMS = {
    "fraud-detector-rf": "fraud-detector-rf-predictor.fraud-serving.svc.cluster.local:80",
    "fraud-detector-hgb": "fraud-detector-hgb-predictor.fraud-serving.svc.cluster.local:80",
}
EXPERIMENT_API = {
    "enabled": True, "job": "fraud-api-exp-pods",
    "host": "fraud-api-exp-metrics.ml-platform.svc.cluster.local",
    "podLabels": {"app.kubernetes.io/name": "fraud-api-exp"},
}


def render(ml_platform: dict) -> list[dict]:
    with tempfile.TemporaryDirectory() as folder:
        override = Path(folder) / "override.yaml"
        override.write_text(yaml.safe_dump({
            "observabilityStack": {"enabled": True, "mlPlatform": {"enabled": True, **ml_platform}},
            "dashboards": {"enabled": True},
        }))
        rendered = subprocess.run(
            [shutil.which("helm"), "template", "llm-agent", str(CHART),
             "-f", str(CHART / "values-local.yaml"), "-f", str(override)],
            check=True, capture_output=True, text=True,
        ).stdout
    return [item for item in yaml.safe_load_all(rendered) if item]


def scrape_jobs(items: list[dict]) -> dict[str, dict]:
    config = next(i for i in items if i["kind"] == "ConfigMap" and i["metadata"]["name"] == "observability-config")
    prometheus = yaml.safe_load(config["data"]["prometheus.yaml"])
    return {job["job_name"]: job for job in prometheus["scrape_configs"]}


def policies(items: list[dict]) -> set[tuple[str, str]]:
    return {(i["metadata"]["namespace"], i["metadata"]["name"]) for i in items if i["kind"] == "NetworkPolicy"}


@unittest.skipUnless(shutil.which("helm"), "helm binary unavailable")
class ScrapeTargetTests(unittest.TestCase):
    def test_opt_in_keys_absent_render_nothing_new(self):
        items = render({})
        jobs = scrape_jobs(items)
        self.assertFalse([name for name in jobs if name.startswith("kserve-fraud-detector-")])
        self.assertNotIn("fraud-api-exp-pods", jobs)
        self.assertFalse([name for _, name in policies(items) if "fraud-api-exp" in name or "-rf" in name])
        dashboards = next(i for i in items if i["metadata"]["name"] == "llm-agent-dashboards")
        self.assertNotIn("ab-experiments.json", dashboards["data"])

    def test_each_model_version_predictor_is_scraped_with_its_own_policy_pair(self):
        items = render({"kserveArms": ARMS})
        jobs = scrape_jobs(items)
        for isvc, target in ARMS.items():
            (static,) = jobs[f"kserve-{isvc}"]["static_configs"]
            self.assertEqual(([target], {"isvc": isvc}), (static["targets"], static["labels"]))
            self.assertIn(("ewallet-agents", f"allow-prometheus-to-{isvc}-egress"), policies(items))
            ingress = next(i for i in items if i["kind"] == "NetworkPolicy"
                           and i["metadata"]["name"] == f"allow-ewallet-agents-prometheus-to-{isvc}")
            self.assertEqual("fraud-serving", ingress["metadata"]["namespace"])
            self.assertEqual({"serving.kserve.io/inferenceservice": isvc}, ingress["spec"]["podSelector"]["matchLabels"])
        # the legacy v1 job is unchanged
        self.assertEqual(["fraud-detector-predictor.fraud-serving.svc.cluster.local:80"],
                         jobs["kserve-fraud-detector"]["static_configs"][0]["targets"])

    def test_experiment_api_is_scraped_per_pod_and_ships_the_dashboard(self):
        items = render({"experimentApi": EXPERIMENT_API})
        job = scrape_jobs(items)["fraud-api-exp-pods"]
        self.assertEqual([EXPERIMENT_API["host"]], job["dns_sd_configs"][0]["names"])
        self.assertIn(("ewallet-agents", "allow-prometheus-to-fraud-api-exp-egress"), policies(items))
        ingress = next(i for i in items if i["kind"] == "NetworkPolicy"
                       and i["metadata"]["name"] == "allow-ewallet-agents-prometheus-to-fraud-api-exp")
        self.assertEqual(EXPERIMENT_API["podLabels"], ingress["spec"]["podSelector"]["matchLabels"])
        dashboards = next(i for i in items if i["metadata"]["name"] == "llm-agent-dashboards")
        self.assertIn("ab-experiments.json", dashboards["data"])


def queries(name: str) -> list[tuple[str, str]]:
    dashboard = json.loads((DASHBOARDS / name).read_text())
    return [(panel["title"], target["expr"]) for panel in dashboard["panels"] for target in panel.get("targets", [])]


class DashboardQueryTests(unittest.TestCase):
    def test_no_query_reads_the_service_level_fraud_api_job(self):
        for name in ("ab-experiments.json", "ml-platform.json", "serving-keda.json"):
            for title, expr in queries(name):
                self.assertNotRegex(expr, r'job="fraud-api"', f"{name}: {title}")

    def test_every_router_query_is_scoped_to_one_experiment_and_the_per_pod_jobs(self):
        for title, expr in queries("ab-experiments.json"):
            for selector in re.findall(r"fraud_ab_[a-z_]+\{([^}]*)\}", expr):
                self.assertIn('experiment="$experiment"', selector, title)
                self.assertIn('job=~"fraud-api-pods|fraud-api-exp-pods"', selector, title)
            self.assertNotRegex(expr, r"fraud_ab_[a-z_]+\[", f"unscoped series in {title}")

    def test_range_counts_are_exact_for_new_counter_series(self):
        # increase() misses the requests made before a new pod's first scrape (GKE: 392 shown for 500 sent)
        for name in ("ml-platform.json", "ab-experiments.json"):
            for title, expr in queries(name):
                self.assertNotRegex(expr, r"increase\([^)]*\[\$__range\]", f"{name}: {title}")
                # max_over_time counts from pod start: a warm-up or earlier traffic on the pod is included
                self.assertNotRegex(expr, r"max_over_time\([^)]*\[\$__range\]", f"{name}: {title}")

    def test_fraud_and_feature_api_series_name_their_job(self):
        unscoped = re.compile(r"\b(fraud_inference_[a-z_]+|feature_api_[a-z_]+|backend_client_[a-z_]+|"
                              r"feast_feature_freshness_seconds_bucket)(\{[^}]*\})?\[")
        for name in ("ml-platform.json", "serving-keda.json"):
            for title, expr in queries(name):
                for metric, selector in unscoped.findall(expr):
                    if metric.startswith("ewallet_"):
                        continue
                    self.assertIn("job=", selector, f"{name}: {title}: {metric}")
