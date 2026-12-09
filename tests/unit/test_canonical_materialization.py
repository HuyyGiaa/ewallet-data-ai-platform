"""FS-01 canonical Delta -> Feast Online materialization, end to end on local stores.

Run in the Feast 0.68 environment with Docker available (a throwaway Redis 7
container on a random loopback port):

    PYTHONPATH=. ai_platform/ml/feast_prep/.venv/bin/python -m unittest tests.unit.test_canonical_materialization

Local Delta tables and a local Redis prove the operator's contract (claim,
initial load, incremental load, no-op replay, crash recovery, Delta drift and
historical corrections). They are not GKE evidence.
"""

from __future__ import annotations

import base64
import json
import shutil
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from unittest import mock

import pandas as pd

from ai_platform.features.feast import materialization_plan as plan
from ai_platform.features.feast.schema import FEATURE_SPECS

UTC = timezone.utc
T18, T20, T21 = (datetime(2026, 5, 31, h, tzinfo=UTC) for h in (18, 20, 21))  # rows end at 21:00
CUTOVER = datetime(2026, 6, 1, tzinfo=UTC)
BUCKET = "ewallet-data-ai-platform-hg26-rehearsal-5gb-data"


def _docker(*args: str) -> str:
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout.strip()


def frame(view: str, rows: list[tuple[str, datetime, int]]) -> pd.DataFrame:
    """Rows (entity, event time, value seed) for one view with every feature filled."""

    spec = FEATURE_SPECS[view]
    data = {spec["entity_key"]: [r[0] for r in rows],
            "event_timestamp": pd.to_datetime([r[1] for r in rows], utc=True),
            "created": pd.to_datetime([r[1] + timedelta(seconds=1) for r in rows], utc=True)}
    for position, feature in enumerate(spec["features"]):
        if feature in spec["integer_features"]:
            data[feature] = pd.array([r[2] + position for r in rows], dtype="int64")
        else:
            data[feature] = [float(r[2]) + position / 10 for r in rows]
    return pd.DataFrame(data)


class CanonicalMaterializationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            import deltalake  # noqa: F401
            from feast.data_format import DeltaFormat  # noqa: F401
            import duckdb  # noqa: F401
        except ImportError:
            raise unittest.SkipTest("needs the Feast 0.68 environment (ai_platform/ml/feast_prep)")
        if shutil.which("docker") is None:
            raise unittest.SkipTest("docker is required for the local Redis")
        cls.container = _docker("run", "-d", "--rm", "-p", "127.0.0.1::6379", "redis:7",
                                "--maxmemory", "64mb", "--maxmemory-policy", "noeviction")
        cls.port = int(_docker("port", cls.container, "6379/tcp").rsplit(":", 1)[1])
        import redis
        import time

        client = redis.Redis(port=cls.port)
        for _ in range(50):
            try:
                client.ping()
                break
            except redis.ConnectionError:
                time.sleep(0.1)

    @classmethod
    def tearDownClass(cls):
        subprocess.run(["docker", "rm", "-f", cls.container], capture_output=True)

    def setUp(self):
        import redis
        from deltalake import write_deltalake

        self.root = Path(tempfile.mkdtemp(prefix="fs01-delta-"))
        self.addCleanup(shutil.rmtree, self.root, True)
        self.redis = redis.Redis(port=self.port, db=1)
        self.redis.flushall()  # throwaway container owned by this test class
        for view in FEATURE_SPECS:
            rows = [(f"{view}-e{i}", T18 + timedelta(minutes=30 * i), 10 * i) for i in range(1, 7)]
            write_deltalake(str(self.root / FEATURE_SPECS[view]["table"]), frame(view, rows))
        binding = {**plan.ONLINE_STORE_BINDINGS["canonical-verify"], "redis_host": "127.0.0.1",
                   "redis_port": self.port}
        patcher = mock.patch.dict(plan.ONLINE_STORE_BINDINGS, {"canonical-verify": binding})
        patcher.start()
        self.addCleanup(patcher.stop)

    # helpers ---------------------------------------------------------------------------

    def request(self, end: datetime, initial: datetime | None = None) -> plan.MaterializationRequest:
        return plan.MaterializationRequest(
            bucket=BUCKET, dataset_version="rehearsal-5gb-v1", feature_run_id="canonical-delta",
            feast_snapshot_id="canonical-delta", online_registry_id="fs01-local",
            online_store_id="canonical-verify", execution_policy="verification",
            redis_secret="feast-online-redis-verify", estimated_redis_bytes=1_000_000,
            target_end=end, streaming_cutover=CUTOVER, source_kind="canonical", initial_start=initial)

    def run_command(self, request, *args: str, attested: dict | None = None) -> dict:
        from ops.mlops import canonical_materialization as operator

        env = {
            "EWALLET_MATERIALIZATION_REQUEST_B64": base64.b64encode(
                json.dumps(request.as_dict()).encode()).decode(),
            "EWALLET_CANONICAL_FEATURES_ROOT": str(self.root),
            "EWALLET_REDIS_CONNECTION_STRING": f"127.0.0.1:{self.port},db=1",
            "EWALLET_REDIS_SECRET_NAME": "feast-online-redis-verify",
            "EWALLET_RUN_ID": "local-run",
        }
        if attested is not None:
            env["EWALLET_ATTESTED_VERSIONS_B64"] = base64.b64encode(json.dumps(attested).encode()).decode()
        out = StringIO()
        with mock.patch.dict("os.environ", env, clear=False), redirect_stdout(out):
            code = operator.main(list(args))
        evidence = json.loads(out.getvalue().strip().splitlines()[-1])
        evidence["exit_code"] = code
        return evidence

    def attest(self, request) -> dict:
        return self.run_command(request, "inspect")["delta_versions"]

    def append(self, view: str, rows, mode: str = "append"):
        from deltalake import write_deltalake

        write_deltalake(str(self.root / FEATURE_SPECS[view]["table"]), frame(view, rows), mode=mode)

    # tests -----------------------------------------------------------------------------

    def test_inspect_validates_four_views_and_31_features(self):
        evidence = self.run_command(self.request(T20, T18), "inspect")
        self.assertEqual("PASS", evidence["status"])
        self.assertEqual(31, evidence["historical_features"])
        self.assertEqual({0}, set(evidence["delta_versions"].values()))
        self.assertTrue(all(not v["schema_problems"] and v["rows"] == 6 for v in evidence["views"]))

    def test_lifecycle_initial_incremental_replay_and_parity(self):
        initial = self.request(T20, T18)
        self.assertEqual("CLAIMED", self.run_command(initial, "claim")["claim_status"])
        attested = self.attest(initial)
        state = self.run_command(initial, "state")
        decision = plan.decide_canonical_window(initial, [plan.ViewState.from_evidence(v) for v in state["views"]])
        self.assertEqual((plan.WindowState.NEW_WINDOW, T18), (decision.state, decision.start))

        loaded = self.run_command(initial, "materialize", "--end", T20.isoformat(), attested=attested)
        self.assertEqual("initial", loaded["mode"])
        self.assertEqual({T20.isoformat()}, {v["materialized_end"] for v in loaded["state_after"]["views"].values()})
        check = self.run_command(initial, "parity", "--cutover", T20.isoformat(), "--sample-window-start",
                                 T18.isoformat(), "--sample-size", "5", attested=attested)
        self.assertEqual("PASS", check["status"], check)
        summary = plan.verify_readback(check, start=T18, end=T20)
        # 4 in-window entities per view; the one exactly at the window end is reported as
        # superseded (same conservative rule as the snapshot operator), 3 are compared.
        self.assertEqual(31 * 3, summary["comparisons"])
        self.assertEqual(4, summary["entities_superseded_by_streaming"])

        # Replaying the initial request is a no-op that keeps progress.
        keys = self.redis.dbsize()
        replay = self.run_command(initial, "materialize", "--end", T20.isoformat(), attested=attested)
        self.assertTrue(all("skipped" in v for v in replay["views"]))
        self.assertEqual(keys, self.redis.dbsize())

        # Incremental continues from the recorded end; streaming-time rows past the window are ignored.
        for view in FEATURE_SPECS:
            self.append(view, [(f"{view}-late", CUTOVER + timedelta(hours=1), 999)])
        later = self.request(T21)
        decision = plan.decide_canonical_window(
            later, [plan.ViewState.from_evidence(v) for v in self.run_command(later, "state")["views"]])
        self.assertEqual((plan.WindowState.NEW_WINDOW, T20), (decision.state, decision.start))
        attested = self.attest(later)
        loaded = self.run_command(later, "materialize", "--end", T21.isoformat(), attested=attested)
        self.assertEqual("incremental", loaded["mode"])
        check = self.run_command(later, "parity", "--cutover", T21.isoformat(), "--sample-window-start",
                                 T20.isoformat(), "--sample-size", "5", attested=attested)
        self.assertEqual("PASS", check["status"], check)
        plan.verify_readback(check, start=T20, end=T21)
        user_key = [k for k in self.redis.keys() if b"user_behavior-late" in k]
        self.assertEqual([], user_key, "a streaming-time row was loaded by the batch window")

    def test_crash_before_progress_is_retried_idempotently(self):
        from ops.mlops import canonical_materialization as operator

        request = self.request(T20, T18)
        self.run_command(request, "claim")
        attested = self.attest(request)
        original = operator.state_record

        def crash(*args, **kwargs):
            raise RuntimeError("pod killed before progress was recorded")

        with mock.patch.object(operator, "state_record", crash), self.assertRaises(RuntimeError):
            self.run_command(request, "materialize", "--end", T20.isoformat(), attested=attested)
        self.assertIsNone(self.redis.get(plan.STATE_KEY))
        self.assertGreater(self.redis.dbsize(), 1)  # keys were written, progress was not
        self.assertIs(operator.state_record, original)
        loaded = self.run_command(request, "materialize", "--end", T20.isoformat(), attested=attested)
        self.assertEqual("initial", loaded["mode"])
        check = self.run_command(request, "parity", "--cutover", T20.isoformat(), "--sample-window-start",
                                 T18.isoformat(), attested=attested)
        self.assertEqual("PASS", check["status"])

    def test_drift_inside_the_window_stops_before_progress(self):
        from ops.mlops.canonical_materialization import OperatorError

        request = self.request(T20, T18)
        self.run_command(request, "claim")
        attested = self.attest(request)
        self.append("user_behavior", [("user_behavior-e1", T18 + timedelta(minutes=5), 777)])
        with self.assertRaisesRegex(OperatorError, "changed inside the window"):
            self.run_command(request, "materialize", "--end", T20.isoformat(), attested=attested)
        self.assertIsNone(self.redis.get(plan.STATE_KEY))
        self.assertEqual(1, self.redis.dbsize())  # only the owner marker

    def test_historical_correction_behind_progress_blocks_incremental(self):
        request = self.request(T20, T18)
        self.run_command(request, "claim")
        attested = self.attest(request)
        self.run_command(request, "materialize", "--end", T20.isoformat(), attested=attested)
        # DP3-style rewrite: the table is overwritten with a corrected value at the same event time.
        rows = [(f"device_behavior-e{i}", T18 + timedelta(minutes=30 * i), 10 * i + (5 if i == 2 else 0))
                for i in range(1, 7)]
        self.append("device_behavior", rows, mode="overwrite")
        later = self.request(T21)
        views = [plan.ViewState.from_evidence(v) for v in self.run_command(later, "state")["views"]]
        self.assertTrue(next(v for v in views if v.view == "device_behavior").corrections)
        with self.assertRaisesRegex(plan.WindowError, "HISTORICAL_CORRECTIONS_PENDING"):
            plan.decide_canonical_window(later, views)

    def test_unclaimed_foreign_and_db0_targets_are_refused(self):
        from ops.mlops.canonical_materialization import OperatorError

        request = self.request(T20, T18)
        attested = self.attest(request)
        with self.assertRaisesRegex(OperatorError, "isolation is not established"):
            self.run_command(request, "materialize", "--end", T20.isoformat(), attested=attested)
        self.redis.set("foreign", "1")
        with self.assertRaisesRegex(OperatorError, "AMBIGUOUS_NONEMPTY"):
            self.run_command(request, "claim")
        self.redis.delete("foreign")
        with mock.patch.dict("os.environ", {}), self.assertRaisesRegex(OperatorError, "production DB 0"):
            from ops.mlops import canonical_materialization as operator

            run = operator.Run({
                "EWALLET_MATERIALIZATION_REQUEST_B64": base64.b64encode(
                    json.dumps(request.as_dict()).encode()).decode(),
                "EWALLET_REDIS_CONNECTION_STRING": f"127.0.0.1:{self.port},db=0",
                "EWALLET_REDIS_SECRET_NAME": "feast-online-redis-verify"})
            operator.claim(run)


if __name__ == "__main__":
    unittest.main()
