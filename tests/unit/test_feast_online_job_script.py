"""scripts/mlops/feast_online_job.sh must report a failed Job as a failure.

FS-01 GKE finding: with an empty succeeded count the status line was " 1", and
``read`` moved the failed count into "succeeded", so a failed Job exited 0.
"""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/mlops/feast_online_job.sh"

# Renders the status line from the script's own jsonpath template, as kubectl does:
# an absent count is an empty string, so the old "{succeeded} {failed}" template
# printed " 1" for a failed Job.
FAKE_KUBECTL = """#!/usr/bin/env bash
case " $* " in
  *" apply "*) cat >/dev/null; echo "job.batch/x created" >&2 ;;
  *" get job/"*)
    for argument in "$@"; do
      case "$argument" in jsonpath=*) template="${argument#jsonpath=}" ;; esac
    done
    line="${template//'{.status.succeeded}'/$JOB_SUCCEEDED}"
    line="${line//'{.status.failed}'/$JOB_FAILED}"
    printf '%s\\n' "${line%'{"\\n"}'}" ;;
  *" logs "*) echo '{"status": "PASS"}' ;;
esac
"""


class JobStatusTest(unittest.TestCase):
    def run_script(self, succeeded: str, failed: str) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory() as directory:
            kubectl = Path(directory) / "kubectl"
            kubectl.write_text(FAKE_KUBECTL)
            kubectl.chmod(0o755)
            env = {
                **os.environ,
                "PATH": f"{directory}:{os.environ['PATH']}",
                "JOB_SUCCEEDED": succeeded,
                "JOB_FAILED": failed,
                "FEAST_ONLINE_IMAGE": "registry/f9-feast-prep@sha256:" + "a" * 64,
                "ONLINE_REGISTRY_URI": "redis-state://rehearsal-online/fs01-test",
                "FEAST_OFFLINE_DATA_ROOT": "gs://bucket/lakehouse-v2/features",
                "ONLINE_STORE_ID": "rehearsal-online",
                "EXECUTION_POLICY": "verification",
                "FEAST_REDIS_SECRET": "feast-online-redis-rehearsal",
                "REDIS_CAMPAIGN_ID": "fs01-test",
                "DATASET_VERSION": "rehearsal-5gb-v1",
                "FEATURE_RUN_ID": "canonical-delta",
                "SNAPSHOT_ID": "canonical-delta",
                "ESTIMATED_REDIS_BYTES": "1000",
                "FEAST_ONLINE_GIT_SHA": "a" * 40,
            }
            return subprocess.run(
                ["bash", str(SCRIPT), "fs01-test", "--execute", "--", "state"],
                env=env, capture_output=True, text=True, timeout=60, check=False,
            )

    def test_a_failed_job_exits_non_zero(self):
        result = self.run_script("", "1")
        self.assertNotEqual(0, result.returncode)
        self.assertIn("did not complete", result.stderr)
        self.assertEqual("", result.stdout)

    def test_a_succeeded_job_prints_its_evidence(self):
        result = self.run_script("1", "")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual('{"status": "PASS"}', result.stdout.strip())


if __name__ == "__main__":
    unittest.main()
