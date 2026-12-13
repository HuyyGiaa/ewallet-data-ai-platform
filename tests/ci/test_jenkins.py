"""The four push-to-deploy Jenkins jobs: manifest, Jenkinsfiles, release scripts and their identities agree."""

from __future__ import annotations

import os
from pathlib import Path
import re
import subprocess
import unittest

import yaml

from scripts.ci.render_jenkins_runtime import render

ROOT = Path(__file__).resolve().parents[2]
JOBS = {  # job -> (Jenkinsfile, release script, release ServiceAccount, RBAC file)
    "edai2-rag-v2": ("Jenkinsfile.rag", "rag_release.sh", "ewallet-cicd-rag-release", "rag-v2-release.yaml"),
    "edai2-streaming": ("Jenkinsfile.streaming", "streaming_release.sh", "ewallet-cicd-streaming-release",
                        "streaming-release.yaml"),
    "edai2-agents": ("Jenkinsfile.agents", "agents_release.sh", "ewallet-cicd-agents-release", "agents-release.yaml"),
    "edai2-coordinator": ("Jenkinsfile.coordinator", "coordinator_release.sh", "ewallet-cicd-coordinator-release",
                          "coordinator-release.yaml"),
}


def manifest() -> list[dict]:
    text = render((ROOT / "infra/kubernetes/jenkins/jenkins.yaml").read_text(),
                  {"__JENKINS_CONTROLLER_IMAGE__": "r/jenkins@sha256:" + "a" * 64,
                   "__JENKINS_GSA__": "ewallet-jenkins@ewallet-data-ai-platform-hg26.iam.gserviceaccount.com"})
    return [d for d in yaml.safe_load_all(text) if d]


class JenkinsTests(unittest.TestCase):
    def test_jobs_poll_main_and_run_the_four_jenkinsfiles(self):
        casc = next(d for d in manifest() if d["kind"] == "ConfigMap")["data"]["jenkins.yaml"]
        jobs = dict(re.findall(r"github\('([\w-]+)', '([\w.]+)'", casc))
        self.assertEqual(jobs, {job: spec[0] for job, spec in JOBS.items()})
        self.assertIn("branch('*/main')", casc)
        self.assertIn("triggers { scm('H/2 * * * *') }", casc)   # polling starts before the first build

    def test_no_source_snapshot_and_langfuse_keys_mounted_from_vault(self):
        pod = next(d for d in manifest() if d["kind"] == "Deployment")["spec"]["template"]["spec"]
        self.assertNotIn("initContainers", pod)
        volume = next(v for v in pod["volumes"] if v["name"] == "langfuse-api")
        self.assertEqual(volume["secret"]["secretName"], "langfuse-api-vault")
        self.assertIn({"name": "langfuse-api", "mountPath": "/var/run/ewallet-ci/langfuse", "readOnly": True},
                      pod["containers"][0]["volumeMounts"])

    def test_each_job_deploys_with_its_own_identity(self):
        for job, (jenkinsfile, script, account, rbac) in JOBS.items():
            with self.subTest(job):
                pipeline = (ROOT / jenkinsfile).read_text()
                self.assertIn("pollSCM(", pipeline)
                self.assertIn(f"scripts/ci/{script} identity", pipeline)
                self.assertIn("python3 -m scripts.ci.cloud_build", pipeline)
                self.assertNotIn("input ", pipeline)                       # no manual approval step
                path = ROOT / "scripts/ci" / script
                self.assertTrue(os.access(path, os.X_OK))
                self.assertEqual(subprocess.run(["bash", "-n", str(path)]).returncode, 0)
                self.assertIn(account, path.read_text())
                docs = [d for d in yaml.safe_load_all((ROOT / "infra/kubernetes/jenkins/rbac" / rbac).read_text()) if d]
                self.assertIn(account, {d["metadata"]["name"] for d in docs if d["kind"] == "ServiceAccount"})
                minting = [d for d in docs if d["kind"] == "Role" and d["metadata"]["namespace"] == "ewallet-ci"]
                self.assertEqual(minting[0]["rules"], [{"apiGroups": [""], "resources": ["serviceaccounts/token"],
                                                        "resourceNames": [account], "verbs": ["create"]}])
                for role in (d for d in docs if d["kind"] == "ClusterRole"):    # cluster-wide: read by name only
                    self.assertTrue(all(r["verbs"] == ["get"] and r.get("resourceNames") for r in role["rules"]))

    def test_each_job_deploys_only_for_its_own_paths(self):
        paths = {job: re.search(r"PATHS = '([^']+)'", (ROOT / spec[0]).read_text()).group(1)
                 for job, spec in JOBS.items()}
        for job, spec in JOBS.items():
            self.assertRegex(spec[0], paths[job])                                 # its own Jenkinsfile
        for unrelated in ("docs/edai2/README.md", "docs/runbooks/edai2/CICD_SIMPLE_RUNBOOK.md"):
            self.assertFalse([job for job, rx in paths.items() if re.search(rx, unrelated)], unrelated)


if __name__ == "__main__":
    unittest.main()
