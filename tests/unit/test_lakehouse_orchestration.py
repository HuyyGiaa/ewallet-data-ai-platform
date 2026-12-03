"""DATA-R1 M1: lakehouse DAG shape and the Dataproc task boundary (no GCP, no Spark)."""

from __future__ import annotations

import importlib
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from ops.gcp import lakehouse_task
from tests.unit.campaign_fakes import terraform_outputs

ROOT = Path(__file__).resolve().parents[2]
DAG_FOLDER = ROOT / "data_platform/orchestration/airflow/dags"


class RecordingRunner:
    def __init__(self, state: str = "SUCCEEDED"):
        self.calls: list[list[str]] = []
        self.state = state

    def __call__(self, command, **kwargs):
        self.calls.append(list(command))
        stdout = json.dumps({"state": self.state}) if "describe" in command else ""
        return mock.Mock(returncode=0, stdout=stdout, stderr="")


class LakehouseDagTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from airflow.models import DagBag

        cls.bag = DagBag(dag_folder=str(DAG_FOLDER))
        cls.dag = cls.bag.dags["lakehouse_incremental"]

    def test_dag_imports_and_runs_dp1_dp2_dp3_in_order(self):
        self.assertEqual({}, self.bag.import_errors)
        self.assertEqual(["dp1", "dp2", "dp3"], [t.task_id for t in self.dag.topological_sort()]
                         if hasattr(self.dag, "topological_sort") else sorted(self.dag.task_ids))
        self.assertEqual({"dp2"}, self.dag.get_task("dp1").downstream_task_ids)
        self.assertEqual({"dp3"}, self.dag.get_task("dp2").downstream_task_ids)
        self.assertEqual(set(), self.dag.get_task("dp3").downstream_task_ids)
        for task in self.dag.tasks:
            self.assertEqual("all_success", str(task.trigger_rule).split(".")[-1].lower(), task.task_id)

    def test_manual_by_default_dry_run_by_default_and_one_active_run(self):
        self.assertIsNone(self.dag.schedule if hasattr(self.dag, "schedule") else self.dag.timetable)
        self.assertFalse(self.dag.params["execute"])
        self.assertEqual("incremental", self.dag.params["mode"])
        self.assertFalse(self.dag.params["overwrite_existing"])
        self.assertEqual(1, self.dag.max_active_runs)
        self.assertNotIn("/lakehouse/runs/", self.dag.params["lakehouse_root"])

    def test_daily_schedule_is_opt_in(self):
        daily = self.bag.dags["lakehouse_incremental_daily"]
        module = importlib.import_module("data_platform.orchestration.airflow.dags.lakehouse_incremental")
        self.assertEqual("@daily", str(getattr(module.daily_dag, "schedule", "@daily")))
        self.assertTrue(module.daily_dag.is_paused_upon_creation)
        self.assertEqual("incremental", daily.params["mode"])
        self.assertTrue(daily.params["execute"])
        self.assertEqual(["dp1", "dp2", "dp3"], sorted(daily.task_ids))
        self.assertEqual({"dp2"}, daily.get_task("dp1").downstream_task_ids)

    def test_tasks_pass_parameters_through_environment_and_publish_features_asset(self):
        for task in self.dag.tasks:
            self.assertIn("-m ops.gcp.lakehouse_task ", task.bash_command)
            self.assertNotIn("{{", task.bash_command, "parameters must not be templated into the shell text")
            self.assertEqual(task.task_id, task.env["LH_STAGE"])
        outlets = self.dag.get_task("dp3").outlets
        self.assertEqual(["ewallet://lakehouse/features"], [a.uri for a in outlets])


class LakehouseTaskTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.outputs = Path(directory.name) / "terraform.json"
        self.outputs.write_text(json.dumps(terraform_outputs()), encoding="utf-8")
        self.bucket = terraform_outputs()["data_bucket_name"]["value"]
        locks = tempfile.TemporaryDirectory()  # never write lock files to the real home directory
        self.addCleanup(locks.cleanup)
        patcher = mock.patch.dict(os.environ, {"EWALLET_LAKEHOUSE_LOCK_DIR": locks.name})
        patcher.start()
        self.addCleanup(patcher.stop)

    def args(self, *extra):
        return ["--stage", "dp2", "--mode", "incremental", "--lakehouse-root", f"gs://{self.bucket}/lakehouse-v2",
                "--run-id", "lh-dp2-20261203t080000", "--dataset-version", "canonical-test-v1",
                "--terraform-output-json", str(self.outputs), *extra]

    def test_dry_run_renders_but_never_submits(self):
        runner = RecordingRunner()
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(0, lakehouse_task.main(self.args(), runner=runner))
        self.assertEqual([], runner.calls)
        text = out.getvalue()
        self.assertIn("DRY RUN", text)
        self.assertIn("lakehouse/run_stage.py", text)
        self.assertIn("--batch=lh-dp2-20261203t080000", text)
        self.assertIn(f"--lakehouse-root=gs://{self.bucket}/lakehouse-v2", text)

    def test_execute_submits_once_and_reads_back_state(self):
        runner = RecordingRunner(state="FAILED")
        with mock.patch("ops.gcp.submit_dataproc_delta_smoke.ensure_delta_dependencies", return_value=()), \
                mock.patch("ops.gcp.package_python_job.build_python_archive", return_value=Path("/tmp/x.zip")):
            with self.assertRaises(lakehouse_task.LakehouseTaskError):
                lakehouse_task.main(self.args("--execute"), runner=runner)
        submits = [c for c in runner.calls if c[:4] == ["gcloud", "dataproc", "batches", "submit"]]
        self.assertEqual(1, len(submits))
        self.assertTrue(any(c[:4] == ["gcloud", "dataproc", "batches", "describe"] for c in runner.calls))

    def test_refuses_unsafe_roots_and_foreign_buckets(self):
        for root in ("gs://b/lakehouse/runs/ab-1", "gs://b/lakehouse"):
            with self.assertRaises(ValueError):
                lakehouse_task.parse_args(self.args()[:5] + [root] + self.args()[6:])
        with redirect_stdout(io.StringIO()), self.assertRaises(lakehouse_task.LakehouseTaskError):
            lakehouse_task.main(self.args()[:5] + ["gs://another-bucket/lakehouse-v2"] + self.args()[6:],
                                runner=RecordingRunner())

    def test_second_stage_on_the_same_root_fails_fast_and_the_lock_is_released(self):
        locks = tempfile.TemporaryDirectory()
        self.addCleanup(locks.cleanup)
        argv = ["--stage", "dp1", "--mode", "incremental", "--target", "local", "--lakehouse-root",
                "file:///tmp/lh-lock-test", "--run-id", "lh-dp1-lock01", "--dataset-version", "v1", "--execute"]
        runner = RecordingRunner()
        with mock.patch.dict(os.environ, {"EWALLET_LAKEHOUSE_LOCK_DIR": locks.name}):
            with lakehouse_task.root_lock("file:///tmp/lh-lock-test"):
                with self.assertRaises(lakehouse_task.LakehouseTaskError):
                    lakehouse_task.main(argv, runner=runner)
            self.assertEqual([], runner.calls, "a blocked stage must not run")
            self.assertEqual(0, lakehouse_task.main(argv, runner=runner))
            self.assertEqual(1, len(runner.calls))
            with lakehouse_task.root_lock("file:///tmp/other-root"):  # other roots are independent
                self.assertEqual(0, lakehouse_task.main(argv, runner=runner))

    def test_landing_stage_dry_run_renders_the_landing_script_and_refuses_unsafe_roots(self):
        runner = RecordingRunner()
        out = io.StringIO()
        argv = self.args()
        argv[1] = "landing"
        argv += ["--batch-id", "accept-batch-01", "--new", "50"]
        with redirect_stdout(out):
            self.assertEqual(0, lakehouse_task.main(argv, runner=runner))
        self.assertEqual([], runner.calls)
        self.assertIn("lakehouse/landing.py", out.getvalue())
        self.assertIn("--batch-id=accept-batch-01", out.getvalue())
        for bad in (argv + ["--allow-legacy-root"], argv[:-4]):
            with self.assertRaises(SystemExit), redirect_stdout(io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
                lakehouse_task.parse_args(bad)
        legacy = list(argv)
        legacy[5] = f"gs://{self.bucket}/lakehouse/runs/x"
        with self.assertRaises(ValueError):
            lakehouse_task.parse_args(legacy)

    def test_smoke_stage_needs_a_dedicated_smoke_root_and_dry_run_submits_nothing(self):
        argv = self.args()
        argv[1] = "smoke"
        argv[5] = f"gs://{self.bucket}/lakehouse-smoke-20261203"
        runner, out = RecordingRunner(), io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(0, lakehouse_task.main(argv, runner=runner))
        self.assertEqual([], runner.calls)
        self.assertIn("lakehouse/smoke.py", out.getvalue())
        argv[5] = f"gs://{self.bucket}/lakehouse-v2"
        with self.assertRaises(SystemExit), redirect_stdout(io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
            lakehouse_task.parse_args(argv)

    def test_local_target_requires_file_root_and_dp1_full_requires_a_source(self):
        with self.assertRaises(lakehouse_task.LakehouseTaskError):
            lakehouse_task.local_command(lakehouse_task.parse_args(self.args("--target", "local")))
        with self.assertRaises(SystemExit), redirect_stdout(io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
            lakehouse_task.parse_args(["--stage", "dp1", "--mode", "full", "--lakehouse-root", "file:///tmp/lh",
                                       "--run-id", "lh-dp1-x01", "--dataset-version", "v1"])


if __name__ == "__main__":
    unittest.main()
