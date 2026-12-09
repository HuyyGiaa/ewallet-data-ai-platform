"""DATA-R1 M1: lakehouse DAG shape and the Dataproc task boundary (no GCP, no Spark)."""

from __future__ import annotations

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

    def test_one_lakehouse_dag_and_paid_stages_never_retry(self):
        self.assertEqual({"lakehouse_incremental"}, {d for d in self.bag.dags if d.startswith("lakehouse")})
        for task in self.dag.tasks:
            self.assertEqual(0, task.retries, task.task_id)

    def test_tasks_pass_parameters_through_environment_and_publish_features_asset(self):
        for task in self.dag.tasks:
            self.assertIn("-m ops.gcp.lakehouse_task ", task.bash_command)
            self.assertNotIn("{{", task.bash_command, "parameters must not be templated into the shell text")
            self.assertEqual(task.task_id, task.env["LH_STAGE"])
        outlets = self.dag.get_task("dp3").outlets
        self.assertEqual(["ewallet://lakehouse/features"], [a.uri for a in outlets])

    def test_manual_run_without_logical_date_renders_and_dry_runs_every_stage(self):
        # Regression: an Airflow 3 manual DagRun has logical_date=None, so ts_nodash is undefined.
        import copy
        import subprocess
        import uuid
        from datetime import datetime, timezone

        from airflow.sdk.api.datamodels._generated import DagRun, TIRunContext
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        outputs = Path(directory.name) / "terraform.json"  # fake outputs: no terraform, no GCP
        outputs.write_text(json.dumps(terraform_outputs()), encoding="utf-8")
        root = "gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/lakehouse-v2"
        conf = {"mode": "incremental", "target": "dataproc", "execute": False, "git_sha": "e05b4a7e",
                "dataset_version": "rehearsal-5gb-v1", "lakehouse_root": root, "overwrite_existing": False,
                "allow_backfill": False, "terraform_output_json": str(outputs)}
        after = datetime(2026, 12, 8, 7, 24, 23, 15122, tzinfo=timezone.utc)
        run = DagRun(dag_id=self.dag.dag_id, run_id="manual__2026-12-08T07:24:23.015122+00:00", logical_date=None,
                     data_interval_start=None, data_interval_end=None, run_after=after, start_date=after,
                     end_date=None, run_type="manual", state="running", conf=conf, consumed_asset_events=[],
                     partition_key=None)
        for stage in ("dp1", "dp2", "dp3"):
            with self.subTest(stage=stage):
                task = copy.deepcopy(self.dag.get_task(stage))
                ti = RuntimeTaskInstance.model_construct(
                    id=uuid.uuid4(), task_id=stage, dag_id=self.dag.dag_id, run_id=run.run_id, try_number=1,
                    map_index=-1, task=task, start_date=after, max_tries=0)
                ti._ti_context_from_server = TIRunContext(dag_run=run, max_tries=0)
                context = ti.get_template_context()
                self.assertIsNone(context["dag_run"].logical_date)
                self.assertNotIn("ts_nodash", context)
                task.render_template_fields(context)
                batch = f"lh-{stage}-20261208t072423"
                self.assertEqual(batch, task.env["LH_RUN_ID"])
                self.assertEqual(run.run_id, task.env["LH_AIRFLOW_RUN"])
                self.assertEqual("", task.env["LH_EXECUTE"].strip())
                completed = subprocess.run(["bash", "-c", task.bash_command], cwd=ROOT, env={**os.environ, **task.env},
                                           capture_output=True, text=True, timeout=120)
                self.assertEqual(0, completed.returncode, completed.stderr[-2000:])
                self.assertIn("DRY RUN — no Dataproc batch was submitted and nothing was written", completed.stdout)
                for expected in (f"--batch={batch}", f"--stage={stage}", "--mode=incremental",
                                 f"--lakehouse-root={root}", "--dataset-version=rehearsal-5gb-v1"):
                    self.assertIn(expected, completed.stdout)
                self.assertNotIn("--overwrite-existing", completed.stdout)
                self.assertNotIn("--allow-backfill", completed.stdout)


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
                "--terraform-output-json", str(self.outputs), "--datahub-gms-url", "http://datahub.test:8080", *extra]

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

    def test_rendered_entrypoints_load_the_gcp_profile_without_driver_environment(self):
        # A Dataproc driver has no GCP_PROJECT_ID / EWALLET_DATA_BUCKET / DATAHUB_GMS_URL:
        # each entry point must get them from the rendered arguments.
        import importlib as _importlib

        landing = ["--batch-id", "accept-batch-01"]
        for stage, root, extra in (("smoke", "lakehouse-smoke-20261203", []), ("landing", "lakehouse-v2", landing),
                                   ("dp2", "lakehouse-v2", [])):
            with self.subTest(stage=stage):
                argv = self.args()
                argv[1] = stage
                argv[5] = f"gs://{self.bucket}/{root}"
                args = lakehouse_task.parse_args(argv + extra)
                runtime = mock.Mock(project_id="p-1", region="asia-southeast1", data_bucket=self.bucket,
                                    temporary_bucket="tmp", service_account_email="sa@x", subnet="s",
                                    performance_tier="standard")
                command = lakehouse_task.dataproc_command(args, runtime, archive_path=Path("a.zip"), jar_paths=())
                stage_args = list(command[command.index("--") + 1:])
                stage_args = [a if not a.startswith("--runtime-config-file=") else
                              f"--runtime-config-file={lakehouse_task.GCP_RUNTIME_PROFILE}" for a in stage_args]
                module = _importlib.import_module("data_platform.processing.spark.lakehouse."
                                                  + {"dp2": "run_stage"}.get(stage, stage))
                captured = {}

                def stop(**kwargs):
                    captured.update(kwargs)
                    raise RuntimeError("spark session not created in unit tests")

                bare = {k: v for k, v in os.environ.items()
                        if k not in ("GCP_PROJECT_ID", "EWALLET_DATA_BUCKET", "DATAHUB_GMS_URL")}
                with mock.patch.dict(os.environ, bare, clear=True), \
                        mock.patch("data_platform.processing.spark.common.spark_session.create_spark_session",
                                   side_effect=stop), self.assertRaisesRegex(RuntimeError, "spark session"):
                    module.main(stage_args)
                config = captured["runtime_config"]
                self.assertEqual("p-1", config.project_id)
                self.assertEqual("http://datahub.test:8080", config.services.datahub_gms_url)
                self.assertTrue(config.storage.bronze_root.startswith(f"gs://{self.bucket}/{root}/"))

    def test_dataproc_render_records_a_real_datahub_url_only_when_configured(self):
        argv = self.args()
        argv = argv[:argv.index("--datahub-gms-url")] + argv[argv.index("--datahub-gms-url") + 2:]
        out = io.StringIO()
        with mock.patch.dict(os.environ, {"DATAHUB_GMS_URL": ""}), redirect_stdout(out):
            self.assertEqual(0, lakehouse_task.main(argv, runner=RecordingRunner()))  # no placeholder needed
        self.assertNotIn("--datahub-gms-url", out.getvalue())
        out = io.StringIO()
        with mock.patch.dict(os.environ, {"DATAHUB_GMS_URL": "http://from-env:8080"}), redirect_stdout(out):
            self.assertEqual(0, lakehouse_task.main(argv, runner=RecordingRunner()))
        self.assertIn("--datahub-gms-url=http://from-env:8080", out.getvalue())

    def test_runtime_environ_invents_nothing_and_keeps_the_local_profile_default(self):
        from types import SimpleNamespace

        from data_platform.config import load_runtime_config
        from data_platform.processing.spark.lakehouse.layout import runtime_environ

        none = SimpleNamespace(project_id=None, region=None, data_bucket=None, datahub_gms_url=None)
        bare = {k: v for k, v in os.environ.items() if k != "DATAHUB_GMS_URL"}
        with mock.patch.dict(os.environ, {**bare, "MINIO_ACCESS_KEY": "k", "MINIO_SECRET_KEY": "s"}, clear=True):
            environ = runtime_environ(none)
            self.assertNotIn("DATAHUB_GMS_URL", environ)
            self.assertEqual("http://localhost:8080",
                             load_runtime_config("local", environ=environ).services.datahub_gms_url)
            given = runtime_environ(SimpleNamespace(project_id="p", region="r", data_bucket="b",
                                                    datahub_gms_url="http://dh:8080"))
        self.assertEqual(("p", "r", "b", "http://dh:8080"), tuple(given[k] for k in (
            "GCP_PROJECT_ID", "GCP_REGION", "EWALLET_DATA_BUCKET", "DATAHUB_GMS_URL")))

    def test_cohort_job_reads_the_accepted_root_and_writes_only_a_fresh_acceptance_root(self):
        argv = self.args()
        argv[1] = "cohort"
        argv[5] = f"gs://{self.bucket}/m2-acceptance-test01"
        extra = ["--source-root", f"gs://{self.bucket}/lakehouse-v2", "--silver-version-transactions", "0",
                 "--silver-version-devices", "0", "--source-manifest-uri",
                 f"gs://{self.bucket}/source/canonical-test-v1/_control/dataset_manifest.json"]
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(0, lakehouse_task.main(argv + extra, runner=RecordingRunner()))
        text = out.getvalue()
        self.assertIn("lakehouse/cohort.py", text)
        self.assertIn(f"--output-root=gs://{self.bucket}/m2-acceptance-test01", text)
        self.assertIn(f"--source-root=gs://{self.bucket}/lakehouse-v2", text)
        for bad in (argv + extra[:2], [*argv[:5], f"gs://{self.bucket}/lakehouse-v2", *argv[6:]] + extra):
            with self.assertRaises(SystemExit), redirect_stdout(io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
                lakehouse_task.parse_args(bad)

    def test_clone_job_needs_a_source_root_and_a_fresh_acceptance_root(self):
        argv = self.args()
        argv[1] = "clone"
        argv[5] = f"gs://{self.bucket}/lakehouse-v2-a3-acceptance"
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(0, lakehouse_task.main(argv + ["--source-root", f"gs://{self.bucket}/lakehouse-v2"],
                                                    runner=RecordingRunner()))
        self.assertIn("lakehouse/clone.py", out.getvalue())
        self.assertIn(f"--source-root=gs://{self.bucket}/lakehouse-v2", out.getvalue())
        for bad in (argv, [*argv[:5], f"gs://{self.bucket}/lakehouse-v3", *argv[6:],
                           "--source-root", f"gs://{self.bucket}/lakehouse-v2"]):
            with self.assertRaises(SystemExit), redirect_stdout(io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
                lakehouse_task.parse_args(bad)

    def test_local_target_requires_file_root_and_dp1_full_requires_a_source(self):
        with self.assertRaises(lakehouse_task.LakehouseTaskError):
            lakehouse_task.local_command(lakehouse_task.parse_args(self.args("--target", "local")))
        with self.assertRaises(SystemExit), redirect_stdout(io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
            lakehouse_task.parse_args(["--stage", "dp1", "--mode", "full", "--lakehouse-root", "file:///tmp/lh",
                                       "--run-id", "lh-dp1-x01", "--dataset-version", "v1"])


if __name__ == "__main__":
    unittest.main()
