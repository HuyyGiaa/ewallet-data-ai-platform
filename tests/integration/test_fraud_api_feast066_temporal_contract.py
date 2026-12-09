"""Fraud API online-feature contract on the pinned Feast 0.66 and a real Redis (P3 M2).

Rows are written exactly as the Feature Writer writes them (``FeastPushWriter`` ->
Feast ``PushSource``) and read by the Fraud API's ``FeastOnlineAdapter``. Every
snapshot stamped ``S`` stands for the DP3/Flink row of a transaction at ``S``:
aggregates over ``[S - window, S)``. Each test uses its own entities.

Requires EWALLET_TEST_REDIS_URL (a disposable Redis; database 6 is used and flushed).
Optional EWALLET_TEST_WRITER_PYTHON: an interpreter with the Feature Writer's Feast
(0.67) for the cross-version case. Run with the ai_platform/inference interpreter.

Some tests characterise current limits rather than desired behaviour; their names
say ``documents``. They pin today's contract so a change to it is deliberate.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

REDIS_URL = os.environ.get("EWALLET_TEST_REDIS_URL")
WRITER_PYTHON = os.environ.get("EWALLET_TEST_WRITER_PYTHON")
REDIS_DB = 6
UTC = timezone.utc
# P2 C4 case X (event time only; no production data is read).
T = datetime(2026, 12, 6, 19, 34, 0, 637570, tzinfo=UTC)

_WRITE_SNIPPET = """
import json, sys
from datetime import datetime
from feast import FeatureStore
from data_platform.streaming.feast.online import FeastPushWriter
from data_platform.streaming.sinks.online import OnlineFeatureUpdate
import feast
writer = FeastPushWriter(FeatureStore(repo_path="ai_platform/features/feast/online_repo"))
for item in json.loads(sys.argv[1]):
    item["feature_timestamp"] = datetime.fromisoformat(item["feature_timestamp"])
    writer.write(OnlineFeatureUpdate(**item))
print(feast.__version__)
"""


def _values(view_name: str, base: int) -> dict[str, float | int]:
    from ai_platform.features.feast.schema import FEATURE_SPECS

    spec = FEATURE_SPECS[view_name]
    return {
        feature: base + index if feature in spec["integer_features"] else float(base + index) + 0.5
        for index, feature in enumerate(spec["features"])
    }


@unittest.skipUnless(REDIS_URL, "requires a disposable Redis (EWALLET_TEST_REDIS_URL)")
class FeastOnlineTemporalContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        import feast
        import redis

        if feast.__version__ != "0.66.0":
            raise unittest.SkipTest(f"pinned Feast 0.66.0 required, found {feast.__version__}")
        redis.Redis.from_url(f"{REDIS_URL}/{REDIS_DB}").flushdb()
        cls.temporary = tempfile.TemporaryDirectory()
        root = Path(cls.temporary.name)
        cls.env = {
            "EWALLET_FEAST_REGISTRY": str(root / "registry.db"),
            "EWALLET_FEAST_OFFLINE_DATA_ROOT": str(root / "offline"),
            "EWALLET_REDIS_CONNECTION_STRING": f"{REDIS_URL.removeprefix('redis://')},db={REDIS_DB}",
        }
        cls.previous = {key: os.environ.get(key) for key in cls.env}
        os.environ.update(cls.env)

        from feast import FeatureStore

        from ai_platform.features.feast.online_operator import ONLINE_REPO
        from ai_platform.features.feast.online_repo.feature_definitions import (
            build_online_feature_objects,
        )
        from ai_platform.inference.config import configure_feast_redis_timeouts
        from data_platform.streaming.feast.online import FeastPushWriter

        cls.repo = str(ONLINE_REPO)
        writer_store = FeatureStore(repo_path=cls.repo)
        entities, _batch, pushes, views = build_online_feature_objects(str(root / "offline"))
        writer_store.apply([*entities.values(), *pushes.values(), *views.values()])
        cls.writer = FeastPushWriter(writer_store)
        # Built like app._build_service: a fresh store with the Redis socket deadlines.
        cls.reader_store = FeatureStore(repo_path=cls.repo)
        configure_feast_redis_timeouts(cls.reader_store, timeout_seconds=2.0)

    @classmethod
    def tearDownClass(cls) -> None:
        for key, value in cls.previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        cls.temporary.cleanup()

    # -- helpers -----------------------------------------------------------------

    def adapter(self):
        from ai_platform.inference.feast_online import FeastOnlineAdapter

        return FeastOnlineAdapter(self.reader_store, timeout_seconds=2.0)

    @staticmethod
    def entities(tag: str, *, merchant: bool = True) -> dict[str, str | None]:
        return {
            "user_behavior": f"m2-{tag}-u",
            "account_behavior": f"m2-{tag}-a",
            "device_behavior": f"m2-{tag}-d",
            "merchant_behavior": f"m2-{tag}-m" if merchant else None,
        }

    def write(self, view_name: str, entity: str, at: datetime, base: int) -> None:
        from ai_platform.features.feast.schema import FEATURE_SPECS
        from data_platform.streaming.sinks.online import OnlineFeatureUpdate

        spec = FEATURE_SPECS[view_name]
        self.writer.write(
            OnlineFeatureUpdate(
                view_name=view_name,
                entity_name=spec["entity_name"],
                entity_key=spec["entity_key"],
                entity_value=entity,
                feature_timestamp=at,
                values=_values(view_name, base),
                source_event_id=f"{view_name}:{entity}:{at.isoformat()}",
            )
        )

    def write_all(self, ids: dict[str, str | None], at: dict[str, datetime] | datetime, base: int) -> None:
        for view_name, entity in ids.items():
            if entity is not None:
                stamp = at[view_name] if isinstance(at, dict) else at
                self.write(view_name, entity, stamp, base)

    @staticmethod
    def request(ids: dict[str, str | None], event_time: datetime):
        from ai_platform.inference.schemas import FraudPredictionRequest

        merchant = ids["merchant_behavior"]
        return FraudPredictionRequest.model_validate(
            {
                "transaction_id": "m2-tx",
                "event_timestamp": event_time,
                "user_id": ids["user_behavior"],
                "account_id": ids["account_behavior"],
                "device_id": ids["device_behavior"],
                "merchant_id": merchant,
                "type": "payment" if merchant else "withdraw",
                "amount": 125000.0,
                "currency": "VND",
                "channel": "app",
            }
        )

    def read(self, ids, event_time):
        return asyncio.run(self.adapter().get_features(self.request(ids, event_time)))

    # -- Feast 0.66 storage facts the adapter depends on ---------------------------

    def test_online_timestamps_are_whole_seconds(self) -> None:
        ids = self.entities("precision")
        self.write_all(ids, T, base=10)
        result = self.read(ids, T)
        stamps = set(result.timestamps.values())
        self.assertEqual({T.replace(microsecond=0)}, stamps)

    def test_older_replay_cannot_move_a_feature_backwards(self) -> None:
        ids = self.entities("replay")
        self.write_all(ids, T, base=20)
        self.write_all(ids, T - timedelta(minutes=1), base=99)
        result = self.read(ids, T)
        self.assertEqual(20, result.values["user_behavior__user_tx_count_5m"])

    # -- F08 scenarios -------------------------------------------------------------

    def test_s1_valid_snapshot_before_request_is_allowed(self) -> None:
        ids = self.entities("s1")
        self.write_all(ids, T - timedelta(minutes=3), base=30)
        result = self.read(ids, T)
        self.assertEqual(31, len(result.values))
        self.assertEqual(30, result.values["user_behavior__user_tx_count_5m"])

    def test_s2_documents_pending_snapshot_serves_the_previous_snapshot(self) -> None:
        # The transaction at T has no published snapshot yet (Flink emits it only after
        # the watermark passes T + 600 s). The previous snapshot S < T is within 10 min.
        ids = self.entities("s2")
        previous = T - timedelta(minutes=4)
        self.write_all(ids, previous, base=40)
        result = self.read(ids, T)
        self.assertEqual(40, result.values["user_behavior__user_tx_count_5m"])
        self.assertEqual(
            {previous.replace(microsecond=0)}, set(result.timestamps.values())
        )

    def test_s2_pending_snapshot_older_than_policy_is_stale(self) -> None:
        from ai_platform.inference.errors import StaleFeatureError

        ids = self.entities("s2-stale")
        self.write_all(ids, T - timedelta(hours=3), base=41)
        with self.assertRaises(StaleFeatureError):
            self.read(ids, T)

    def test_s3_finalized_snapshot_at_the_transaction_time_is_served(self) -> None:
        ids = self.entities("s3")
        self.write_all(ids, T - timedelta(minutes=4), base=50)
        self.write_all(ids, T, base=51)
        result = self.read(ids, T)
        self.assertEqual(51, result.values["user_behavior__user_tx_count_5m"])
        self.assertEqual({T.replace(microsecond=0)}, set(result.timestamps.values()))

    def test_s4_exactly_ten_minutes_is_fresh(self) -> None:
        ids = self.entities("s4")
        stored = T.replace(microsecond=0)
        self.write_all(ids, stored, base=60)
        result = self.read(ids, stored + timedelta(minutes=10))
        self.assertEqual(60, result.values["user_behavior__user_tx_count_5m"])

    def test_s5_beyond_ten_minutes_is_stale(self) -> None:
        from ai_platform.inference.errors import StaleFeatureError

        ids = self.entities("s5")
        stored = T.replace(microsecond=0)
        self.write_all(ids, stored, base=70)
        with self.assertRaises(StaleFeatureError) as raised:
            self.read(ids, stored + timedelta(minutes=10, microseconds=1))
        self.assertEqual(31, len(raised.exception.feature_names))

    def test_s6_newer_snapshot_than_the_request_is_rejected(self) -> None:
        from ai_platform.inference.errors import FeatureTimestampError

        ids = self.entities("s6")
        self.write_all(ids, T + timedelta(seconds=1), base=80)
        with self.assertRaises(FeatureTimestampError):
            self.read(ids, T)

    def test_s7_each_view_is_checked_independently(self) -> None:
        from ai_platform.inference.errors import StaleFeatureError

        ids = self.entities("s7")
        self.write_all(
            ids,
            {
                "user_behavior": T - timedelta(minutes=1),
                "account_behavior": T - timedelta(minutes=2),
                "device_behavior": T - timedelta(minutes=11),
                "merchant_behavior": T - timedelta(minutes=3),
            },
            base=90,
        )
        with self.assertRaises(StaleFeatureError) as raised:
            self.read(ids, T)
        self.assertEqual(
            {name for name in raised.exception.feature_names},
            {f"device_behavior__{name}" for name in _values("device_behavior", 0)},
        )

    def test_s7_mixed_fresh_views_report_the_oldest_timestamp(self) -> None:
        ids = self.entities("s7-ok")
        stamps = {
            "user_behavior": T - timedelta(minutes=1),
            "account_behavior": T - timedelta(minutes=2),
            "device_behavior": T - timedelta(minutes=9),
            "merchant_behavior": T - timedelta(minutes=3),
        }
        self.write_all(ids, stamps, base=91)
        result = self.read(ids, T)
        self.assertEqual(
            stamps["device_behavior"].replace(microsecond=0), min(result.timestamps.values())
        )

    def test_s8_older_request_after_a_newer_online_update_fails_closed(self) -> None:
        from ai_platform.inference.errors import FeatureTimestampError

        ids = self.entities("s8")
        self.write_all(ids, T, base=100)
        self.write_all({**ids, "merchant_behavior": None}, T + timedelta(minutes=2), base=101)
        with self.assertRaises(FeatureTimestampError):
            self.read(ids, T)

    def test_s8_documents_same_second_newer_snapshot_is_not_detected(self) -> None:
        # Feast 0.66 keeps whole seconds: a later snapshot of the same second replaces
        # the one at T and cannot be told apart from it. Its [S2 - w, S2) window
        # includes the transaction at T itself.
        ids = self.entities("s8-same-second")
        self.write_all(ids, T, base=110)
        self.write_all(ids, T + timedelta(milliseconds=250), base=111)
        result = self.read(ids, T)
        self.assertEqual(111, result.values["user_behavior__user_tx_count_5m"])

    def test_s9_missing_entity_is_missing_not_fresh(self) -> None:
        from ai_platform.inference.errors import MissingFeatureError

        ids = self.entities("s9")
        with self.assertRaises(MissingFeatureError) as raised:
            self.read(ids, T)
        # Feast 0.66 returns value None with timestamp 0 for an absent row. The 22
        # non-nullable features are reported missing (every view has at least one),
        # so an absent row can never pass as a fresh feature set.
        from ai_platform.ml.training.contract import (
            HISTORICAL_FEATURE_COLUMNS,
            NULLABLE_HISTORICAL_FEATURE_COLUMNS,
        )

        self.assertEqual(
            set(HISTORICAL_FEATURE_COLUMNS) - NULLABLE_HISTORICAL_FEATURE_COLUMNS,
            set(raised.exception.feature_names),
        )

    def test_s9_one_missing_view_fails_the_request(self) -> None:
        from ai_platform.inference.errors import MissingFeatureError

        ids = self.entities("s9-partial")
        self.write_all({**ids, "merchant_behavior": None}, T, base=120)
        with self.assertRaises(MissingFeatureError) as raised:
            self.read(ids, T)
        self.assertTrue(all(name.startswith("merchant_behavior__") for name in raised.exception.feature_names))

    def test_s9_non_payment_without_merchant_gets_explicit_nulls(self) -> None:
        ids = self.entities("s9-nomerchant", merchant=False)
        self.write_all(ids, T, base=121)
        result = self.read(ids, T)
        merchant = [name for name in result.values if name.startswith("merchant_behavior__")]
        self.assertEqual(7, len(merchant))
        self.assertTrue(all(result.values[name] is None for name in merchant))

    def test_s10_freshness_uses_the_request_event_time_not_the_wall_clock(self) -> None:
        # Inference 12 minutes (wall clock) after the transaction: the stored snapshot
        # at T is still accepted, because age = request.event_timestamp - feature time.
        ids = self.entities("s10")
        self.write_all(ids, T, base=130)
        result = self.read(ids, T)
        self.assertEqual(130, result.values["user_behavior__user_tx_count_5m"])
        self.assertLess(T, datetime.now(UTC) - timedelta(minutes=12))

    def test_nullable_feature_with_row_is_present(self) -> None:
        from ai_platform.features.feast.schema import FEATURE_SPECS
        from data_platform.streaming.sinks.online import OnlineFeatureUpdate

        ids = self.entities("nullable")
        self.write_all(ids, T, base=140)
        values = {**_values("user_behavior", 141), "user_std_amount_30d": None}
        spec = FEATURE_SPECS["user_behavior"]
        self.writer.write(
            OnlineFeatureUpdate("user_behavior", spec["entity_name"], spec["entity_key"],
                                ids["user_behavior"], T + timedelta(seconds=1), values, "nullable")
        )
        result = self.read(ids, T + timedelta(seconds=1))
        self.assertIsNone(result.values["user_behavior__user_std_amount_30d"])
        self.assertIsNotNone(result.timestamps["user_behavior__user_std_amount_30d"])

    def test_assembled_vector_from_real_redis_has_41_ordered_inputs(self) -> None:
        from ai_platform.inference.assembler import CanonicalFeatureAssembler
        from ai_platform.ml.training.contract import MODEL_FEATURE_COLUMNS

        ids = self.entities("assemble")
        self.write_all(ids, T, base=150)
        request = self.request(ids, T)
        historical = asyncio.run(self.adapter().get_features(request))
        vector = CanonicalFeatureAssembler().assemble(request, historical)
        self.assertEqual(MODEL_FEATURE_COLUMNS, vector.columns)
        self.assertEqual(41, len(vector.values))
        self.assertEqual(T.replace(microsecond=0), vector.feature_timestamp)

    def test_readiness_on_real_registry_and_redis(self) -> None:
        self.assertTrue(asyncio.run(self.adapter().ready()))

    @unittest.skipUnless(WRITER_PYTHON, "set EWALLET_TEST_WRITER_PYTHON (Feature Writer Feast)")
    def test_rows_written_by_the_writer_feast_are_read_by_feast_066(self) -> None:
        from ai_platform.features.feast.schema import FEATURE_SPECS

        ids = self.entities("cross-version")
        payload = [
            {
                "view_name": view_name,
                "entity_name": FEATURE_SPECS[view_name]["entity_name"],
                "entity_key": FEATURE_SPECS[view_name]["entity_key"],
                "entity_value": entity,
                "feature_timestamp": T.isoformat(),
                "values": _values(view_name, 160),
                "source_event_id": f"cross:{view_name}",
            }
            for view_name, entity in ids.items()
        ]
        completed = subprocess.run(
            [WRITER_PYTHON, "-W", "ignore", "-c", _WRITE_SNIPPET, json.dumps(payload)],
            env={**os.environ, **self.env, "PYTHONPATH": os.getcwd(), "PYTHONDONTWRITEBYTECODE": "1"},
            check=True, capture_output=True, text=True,
        )
        writer_version = completed.stdout.strip().splitlines()[-1]
        self.assertNotEqual("0.66.0", writer_version)
        result = self.read(ids, T)
        for view_name in FEATURE_SPECS:
            for feature, expected in _values(view_name, 160).items():
                with self.subTest(writer=writer_version, feature=feature):
                    self.assertEqual(expected, result.values[f"{view_name}__{feature}"])
