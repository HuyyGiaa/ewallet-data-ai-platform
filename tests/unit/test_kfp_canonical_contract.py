from __future__ import annotations

import importlib
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml
from kfp import compiler

TEST_IMAGE = (
    "asia-southeast1-docker.pkg.dev/test-project/ewallet-platform/"
    "f9-kfp-runtime:kfp-2.17.3-f9-v1"
)
TEST_FEAST_IMAGE = (
    "asia-southeast1-docker.pkg.dev/test-project/ewallet-platform/"
    "f9-feast-prep:feast-0.68.0-v1"
)
CANONICAL_GENERATED_IMAGE = (
    "asia-southeast1-docker.pkg.dev/ewallet-data-ai-platform-hg26/"
    "ewallet-platform/f9-kfp-runtime@sha256:"
    "45467ae0266e2bd2be74977e1f2826ec5b87552609976d310ce214170038defc"
)
CANONICAL_FEAST_IMAGE = (
    "asia-southeast1-docker.pkg.dev/ewallet-data-ai-platform-hg26/"
    "ewallet-platform/f9-feast-prep@sha256:"
    "03513a3b891723e01ab9099076b3c339bf05f489408449ae7acedc898b3b0c7a"
)


class KfpCanonicalCompileTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        with patch.dict(os.environ, {"F9_RUNTIME_IMAGE": TEST_IMAGE,
                                     "F9_FEAST_IMAGE": TEST_FEAST_IMAGE,
                                     "F9_MOUNT_CANONICAL_DATA": "true"}):
            cls.pipeline_module = importlib.import_module(
                "ai_platform.ml.pipelines.pipeline"
            )

    def test_pipeline_compiles_with_frozen_inputs_and_dag(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            output = Path(temporary_directory) / "pipeline.yaml"
            compiler.Compiler().compile(
                pipeline_func=self.pipeline_module.f9_canonical_pipeline,
                package_path=str(output),
            )
            document = next(yaml.safe_load_all(output.read_text(encoding="utf-8")))

        parameters = document["root"]["inputDefinitions"]["parameters"]
        for name in (
            "dataset_version",
            "features_root",
            "transactions_root",
            "labels_root",
            "label_as_of",
            "maturity_days",
            "sample_modulus",
            "validation_start",
            "test_start",
            "mlflow_tracking_uri",
            "runtime_image",
            "experiment_name",
            "registered_model_name",
            "git_commit_sha",
        ):
            self.assertIn(name, parameters)
        self.assertEqual(100, parameters["sample_modulus"]["defaultValue"])
        self.assertEqual("2026-05-31T23:59:59Z", parameters["label_as_of"]["defaultValue"])
        self.assertEqual("", parameters["validation_start"]["defaultValue"])

        task_names = set(document["root"]["dag"]["tasks"])
        self.assertEqual(
            {
                "build-training-set",
                "verify-chronological-splits",
                "train-dummy-baseline",
                "train-logistic-regression",
                "train-random-forest",
                "train-hist-gradient-boosting",
                "select-validation-winner",
                "evaluate-test-winner",
                "condition-branches-1",
            },
            task_names,
        )
        branches = document["components"]["comp-condition-branches-1"]["dag"]["tasks"]
        self.assertEqual({"publish-winner-to-mlflow"},
                         set(document["components"]["comp-condition-3"]["dag"]["tasks"]))
        self.assertEqual("!(inputs.parameter_values['pipelinechannel--ab_pair'] == true)",
                         branches["condition-3"]["triggerPolicy"]["condition"])
        self.assertEqual(False, parameters["ab_pair"]["defaultValue"])
        self.assertEqual(
            (
                "dummy_baseline",
                "logistic_regression",
                "random_forest",
                "hist_gradient_boosting",
            ),
            self.pipeline_module.CANDIDATE_NAMES,
        )
        self.assertNotIn(":latest", TEST_IMAGE)
        self.assertEqual("2.17.3", self.pipeline_module.KFP_VERSION)

    def test_ab_pair_mode_registers_rf_and_hgb_from_the_same_training_set(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            output = Path(temporary_directory) / "pipeline.yaml"
            compiler.Compiler().compile(
                pipeline_func=self.pipeline_module.f9_canonical_pipeline,
                package_path=str(output),
            )
            document = next(yaml.safe_load_all(output.read_text(encoding="utf-8")))
        branch = document["components"]["comp-condition-branches-1"]["dag"]["tasks"]["condition-2"]
        self.assertEqual("inputs.parameter_values['pipelinechannel--ab_pair'] == true",
                         branch["triggerPolicy"]["condition"])
        task = document["components"]["comp-condition-2"]["dag"]["tasks"]["publish-ab-pair-to-mlflow"]
        self.assertIn("evaluate-test-winner",  # KFP lifts the dependency onto the branch group
                      document["root"]["dag"]["tasks"]["condition-branches-1"]["dependentTasks"])
        sources = {name: value["componentInputArtifact"] for name, value in task["inputs"]["artifacts"].items()}
        self.assertEqual({"training_set": "pipelinechannel--build-training-set-training_set",
                          "random_forest": "pipelinechannel--train-random-forest-model",
                          "hist_gradient_boosting": "pipelinechannel--train-hist-gradient-boosting-model"},
                         sources)
        container = document["deploymentSpec"]["executors"]["exec-publish-ab-pair-to-mlflow"]["container"]
        self.assertEqual(["python", "-m", "ai_platform.ml.pipelines.runtime", "publish-ab-pair"],
                         container["command"])
        self.assertEqual(TEST_IMAGE, container["image"])
        self.assertEqual("3Gi", container["resources"]["resourceMemoryLimit"])

    def test_compiled_components_have_bounded_resources_and_pinned_image(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            output = Path(temporary_directory) / "pipeline.yaml"
            compiler.Compiler().compile(
                pipeline_func=self.pipeline_module.f9_canonical_pipeline,
                package_path=str(output),
            )
            rendered = output.read_text(encoding="utf-8")

        self.assertIn(TEST_IMAGE, rendered)
        self.assertIn(TEST_FEAST_IMAGE, rendered)
        self.assertIn("cpuLimit", rendered)
        self.assertIn("memoryLimit", rendered)
        self.assertNotIn("nvidia.com/gpu", rendered)
        self.assertNotIn("minio", rendered.lower())

    def test_only_the_preparation_step_mounts_canonical_data(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            output = Path(temporary_directory) / "pipeline.yaml"
            compiler.Compiler().compile(
                pipeline_func=self.pipeline_module.f9_canonical_pipeline,
                package_path=str(output),
            )
            documents = list(yaml.safe_load_all(output.read_text(encoding="utf-8")))
        executors = documents[0]["deploymentSpec"]["executors"]
        platform = documents[1]["platforms"]["kubernetes"]["deploymentSpec"]["executors"]
        self.assertEqual({"exec-build-training-set"}, set(platform))
        claims = {item["constant"] for item in (
            pvc["pvcNameParameter"]["runtimeValue"] for pvc in platform["exec-build-training-set"]["pvcMount"])}
        self.assertEqual(
            {"ml-canonical-features", "ml-canonical-transactions", "ml-canonical-fraud-labels"}, claims
        )
        self.assertEqual(TEST_FEAST_IMAGE, executors["exec-build-training-set"]["container"]["image"])
        for name, executor in executors.items():
            if name != "exec-build-training-set":
                self.assertEqual(TEST_IMAGE, executor["container"]["image"])

    def test_checked_in_versions_and_image_are_reproducibly_pinned(self) -> None:
        root = Path(__file__).resolve().parents[2]
        versions = (root / "infra/kubernetes/kfp/versions.env").read_text()
        package = (root / "ai_platform/ml/pipelines/pyproject.toml").read_text()
        dockerfile = (
            root / "infra/kubernetes/kfp/image/Dockerfile"
        ).read_text()

        self.assertIn("KFP_VERSION=2.17.3", versions)
        self.assertIn("KFP_SDK_VERSION=2.17.3", versions)
        self.assertIn('kfp==2.17.3', package)
        feast_dockerfile = (root / "infra/kubernetes/kfp/image/Dockerfile.feast").read_text()
        self.assertIn('kfp-kubernetes==2.17.3', package)
        self.assertIn("FROM python:3.10.19-slim-bookworm", dockerfile)
        self.assertIn("FROM python:3.11.14-slim-bookworm", feast_dockerfile)
        self.assertIn("uv sync --locked", feast_dockerfile)
        self.assertNotIn(":latest", versions + dockerfile + feast_dockerfile)

    def test_user_generated_pipeline_preserves_canonical_contract(self) -> None:
        root = Path("ai_platform/ml/pipelines/compiled")
        artifact = root / "f9_canonical_pipeline.yaml"
        self.assertTrue(artifact.is_file())
        document = next(yaml.safe_load_all(artifact.read_text(encoding="utf-8")))
        executors = document["deploymentSpec"]["executors"]
        expected_trainers = {
            "exec-train-dummy-baseline",
            "exec-train-logistic-regression",
            "exec-train-random-forest",
            "exec-train-hist-gradient-boosting",
        }
        self.assertTrue(expected_trainers <= set(executors))
        for name, executor in executors.items():
            container = executor["container"]
            expected_image = (
                CANONICAL_FEAST_IMAGE if name == "exec-build-training-set"
                else CANONICAL_GENERATED_IMAGE
            )
            self.assertEqual(expected_image, container["image"])
            self.assertNotIn(":latest", container["image"])
            resources = container["resources"]
            for field in (
                "resourceCpuRequest",
                "resourceCpuLimit",
                "resourceMemoryRequest",
                "resourceMemoryLimit",
            ):
                self.assertIn(field, resources)
        for name in expected_trainers:
            container = executors[name]["container"]
            self.assertEqual("2", container["resources"]["resourceCpuLimit"])
            self.assertEqual("3Gi", container["resources"]["resourceMemoryLimit"])
            self.assertIn("--runtime-image", container["args"])
            self.assertIn("--compiled-runtime-image", container["args"])
            compiled_index = container["args"].index("--compiled-runtime-image")
            self.assertEqual(
                CANONICAL_GENERATED_IMAGE,
                container["args"][compiled_index + 1],
            )

        status = (root / "README.md").read_text(encoding="utf-8")
        self.assertIn("USER_GENERATED", status)
        self.assertIn(
            "740381213240b22636f6d83071d6307d18ce2ba5a34d93d10110eaa464172eae",
            status,
        )


class RetrainingTriggerIdempotencyTest(unittest.TestCase):
    """The monitoring DAG names the retraining run after its window; a repeat
    trigger for the same window follows the existing run."""

    def test_same_run_name_never_submits_twice(self) -> None:
        from types import SimpleNamespace

        from ops.mlops.submit_f9_run import submit_once

        class FakeKfp:
            def __init__(self) -> None:
                self.runs = []

            def create_experiment(self, name):
                return SimpleNamespace(experiment_id="e1")

            def list_runs(self, experiment_id, page_size, filter):
                return SimpleNamespace(runs=list(self.runs))

            def get_run(self, run_id):
                return next(run for run in self.runs if run.run_id == run_id)

            def create_run_from_pipeline_package(self, package, arguments, run_name, **kwargs):
                run = SimpleNamespace(run_id=f"r{len(self.runs) + 1}", display_name=run_name,
                                      runtime_config=SimpleNamespace(parameters=dict(arguments)))
                self.runs.append(run)
                return run

        client = FakeKfp()
        first = submit_once(client, "p.yaml", "f9", "f9-retrain-w1", {})
        repeat = submit_once(client, "p.yaml", "f9", "f9-retrain-w1", {})
        other = submit_once(client, "p.yaml", "f9", "f9-retrain-w2", {})
        self.assertEqual(("r1", "e1", False), first)
        self.assertEqual(("r1", "e1", True), repeat)
        self.assertEqual(("r2", "e1", False), other)
        self.assertEqual(2, len(client.runs))


if __name__ == "__main__":
    unittest.main()
