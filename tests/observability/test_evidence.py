"""Reproducibility and rubric evidence contracts."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess
import sys
import unittest


ROOT = Path(__file__).resolve().parents[2]


class EvidenceTests(unittest.TestCase):
    def test_validator_passes_and_reports_static_not_gke(self) -> None:
        proc = subprocess.run(
            [sys.executable, "scripts/observability/validate.py"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        report = json.loads(proc.stdout)
        self.assertEqual(report["status"], "STATIC_VALIDATION_PASS")
        self.assertFalse(report["gke_runtime_verified"])
        self.assertFalse(report["rubric_verified"])
        self.assertTrue(all(report["checks"].values()))

    def test_manifest_hashes_every_declared_artifact(self) -> None:
        manifest = json.loads((
            ROOT / "docs/evidence/observability/source_validation/manifest.json"
        ).read_text())
        self.assertEqual(manifest["status"], "STATIC_VALIDATION_PASS")
        self.assertFalse(manifest["gke_runtime_verified"])
        for item in manifest["artifacts"]:
            content = subprocess.run(
                ["git", "show", f'{manifest["artifact_bundle_sha"]}:{item["path"]}'],
                cwd=ROOT,
                capture_output=True,
                check=True,
            ).stdout
            self.assertEqual(hashlib.sha256(content).hexdigest(), item["sha256"])


if __name__ == "__main__":
    unittest.main()
