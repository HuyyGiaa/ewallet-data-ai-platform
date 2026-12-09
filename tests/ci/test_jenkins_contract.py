from __future__ import annotations

from pathlib import Path
import re
import unittest

from scripts.ci.catalog import load_catalog


ROOT = Path(__file__).resolve().parents[2]


class JenkinsEntrypointTests(unittest.TestCase):
    def test_both_entrypoints_are_thin_wrappers_over_one_helper(self) -> None:
        expectations = {
            "Jenkinsfile": "platform",
            "Jenkinsfile.llm-agent": "llm-agent",
            "Jenkinsfile.ml": "ml",
        }
        for relative, profile in expectations.items():
            with self.subTest(relative=relative):
                lines = [line for line in (ROOT / relative).read_text().splitlines() if line.strip()]
                text = "\n".join(lines)
                self.assertLessEqual(len(lines), 8)
                self.assertIn("checkout scm", text)
                self.assertIn("load 'jenkins/pipeline/componentPipeline.groovy'", text)
                self.assertIn(f"profile: '{profile}'", text)
                self.assertIn("componentPipeline.run", text)

    def test_catalog_owns_the_llm_compatibility_profile(self) -> None:
        catalog = load_catalog(ROOT / "jenkins/catalog/components.json")
        self.assertEqual(
            catalog.profiles["llm-agent"],
            (
                "llm-serving",
                "observability",
                "rag-pipeline",
                "mcp-agents",
                "llm-d-routing",
                "agents",
                "prompt-management",
            ),
        )


class JenkinsSharedPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.text = (ROOT / "jenkins/pipeline/componentPipeline.groovy").read_text()

    def test_deploy_is_disabled_by_default_and_exact_sha_is_required(self) -> None:
        self.assertRegex(self.text, r"booleanParam\(name: 'DEPLOY_APPROVED', defaultValue: false")
        self.assertIn('test -n "$EXPECTED_GIT_SHA"', self.text)
        self.assertIn('test "\\$(git rev-parse HEAD)" = "$EXPECTED_GIT_SHA"', self.text)

    def test_uses_merge_base_detector_and_shared_runner(self) -> None:
        self.assertIn("python3 -m scripts.ci.change_detection", self.text)
        self.assertIn("python3 -m scripts.ci.run_ci", self.text)
        self.assertNotRegex(self.text, re.compile(r"HEAD\^|HEAD~"))
        self.assertNotIn("ai_platform/", self.text)
        self.assertNotIn("data_platform/", self.text)

    def test_shells_are_strict_and_evidence_archive_cannot_be_empty(self) -> None:
        self.assertGreaterEqual(self.text.count("set -euo pipefail"), 3)
        self.assertRegex(self.text, r"archiveArtifacts[^\n]+allowEmptyArchive: false")
        # Empty JUnit results are tolerated only when CI itself decided nothing needed testing.
        self.assertIn("junit allowEmptyResults: (ciStatus == 'NOT_APPLICABLE')", self.text)
        self.assertNotIn("junit allowEmptyResults: true", self.text)

    def test_pipeline_records_build_identity_not_a_constant_runtime_flag(self) -> None:
        self.assertNotIn("jenkins_runtime_verified", self.text)
        self.assertIn("jenkins-build.txt", self.text)
        self.assertIn("ci-verdict.json", self.text)

    def test_a_release_needs_a_passing_ci_with_executed_tests(self) -> None:
        self.assertIn("if (ciStatus != 'PASS')", self.text)
        self.assertLess(self.text.index("if (ciStatus != 'PASS')"), self.text.index("stage('Controlled release gate')"))

    def test_release_stages_plan_then_build_then_scan_then_rehearse(self) -> None:
        order = [self.text.index(name) for name in (
            "stage('Plan release units')", "stage('Build or reuse images (Cloud Build)')", "stage('Scan images')",
            "stage('Rehearse release units')", "stage('Production approval')", "stage('Prepare production handoff')")]
        self.assertEqual(order, sorted(order))
        self.assertIn("python3 -m scripts.ci.image_scan", self.text)
        self.assertIn("--images-file", self.text)

    def test_jenkins_hands_agent_production_to_the_operator_and_executes_only_streaming(self) -> None:
        stage = self.text[self.text.index("stage('Prepare production handoff')"):]
        self.assertIn("python3 -m scripts.ci.release_handoff build", stage)
        self.assertIn("RELEASE_STATUS READY_FOR_OPERATOR_PROMOTION", stage)
        self.assertIn("source-metadata.txt", self.text)  # the snapshot identity reaches the handoff
        self.assertNotIn("Promote to production", self.text)
        # D1 exception: the executor comes from the release policy (release/streaming only), and the
        # only production command Jenkins runs is the dispatcher with --jenkins, from the same handoff.
        self.assertIn("release_policy --root \"$WORKSPACE\" executor --branch", stage)
        branch = stage[stage.index("if (productionExecutor == 'jenkins')"):]
        executed, operator = branch.split("} else {", 1)
        self.assertEqual(1, self.text.count("PROMOTION_APPROVED=yes"))
        self.assertIn("PROMOTION_APPROVED=yes", executed)
        self.assertIn("scripts/ci/deploy_release.sh --jenkins --execute", executed)
        self.assertIn("--handoff-sha256", executed)
        self.assertNotIn("--production-context", stage)
        self.assertNotIn("deploy_release.sh", operator.split("junit", 1)[0])
        self.assertEqual(1, self.text.count("deploy_release.sh --jenkins"))

    def test_an_attested_rollback_is_a_request_field_through_the_same_stages(self) -> None:
        # The id goes into both requests; the policy decides. Nothing is built, the scan and the handoff stay.
        # Jenkins withEnv drops a variable whose value is empty, so under `set -u` a normal release needs the
        # default (edai2-cd-streaming #4 failed with "ROLLBACK_BASELINE_ID: unbound variable").
        self.assertEqual(2, self.text.count('--rollback-baseline "\\${ROLLBACK_BASELINE_ID:-}"'))
        self.assertNotIn('"\\$ROLLBACK_BASELINE_ID"', self.text)
        attested = self.text.index("stage('Attested baseline images')")
        self.assertLess(self.text.index("stage('Plan release units')"), attested)
        self.assertLess(attested, self.text.index("stage('Scan images')"))
        self.assertIn("release_policy --root \"$WORKSPACE\" baseline-manifest", self.text)
        self.assertIn("if (rollbackBaseline && params.IMAGE_MANIFEST)", self.text)  # never supplied digests
        self.assertIn("} else if (!params.IMAGE_MANIFEST) {", self.text)
        self.assertEqual(1, self.text.count("deploy_release.sh --jenkins"))  # no second production path
        seed = (ROOT / "infra/kubernetes/jenkins/jenkins.yaml").read_text(encoding="utf-8")
        self.assertIn("stringParam('ROLLBACK_BASELINE', ''", seed)

    def test_production_needs_its_own_flag_and_a_distinct_approver(self) -> None:
        self.assertIn("if (params.PROMOTE_TO_PRODUCTION)", self.text)
        self.assertIn("(productionApprover == triggeredBy && !singleOwner)", self.text)
        # Single-owner approval (P2-C D1) is streaming only, still the manual input step, and says so in the prompt.
        self.assertIn("boolean singleOwner = params.RELEASE_BRANCH == 'release/streaming'", self.text)
        self.assertIn("SINGLE-OWNER approval (not two-person)", self.text)
        self.assertEqual(2, self.text.count("submitterParameter: 'APPROVED_BY'"))
        self.assertIn("--stage production --production-identity", self.text)
        self.assertNotIn("deploy_atomic", self.text)

    def test_controlled_release_uses_owner_input_and_shared_policy_dispatcher(self) -> None:
        self.assertIn("input(", self.text)
        self.assertIn("submitterParameter: 'APPROVED_BY'", self.text)
        self.assertIn("python3 -m scripts.ci.release_policy", self.text)
        self.assertIn("scripts/ci/deploy_release.sh", self.text)
        self.assertIn("--execute", self.text)
        self.assertNotIn("fail-closed until its release policy is installed", self.text)


if __name__ == "__main__":
    unittest.main()
