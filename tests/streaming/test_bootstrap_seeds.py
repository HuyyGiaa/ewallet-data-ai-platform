"""Bootstrap seeds: entities with history but no replay-window event get their state.

Found on the canonical 5 GB cohort (M2.0): a device or account whose last activity
was before the 30-day replay window had no device first-seen / account anchor in
Flink state, so its first live event got ``device_age_seconds = 0`` and
``account_seconds_since_last_tx = None`` while DP3 used the full history.
"""

from __future__ import annotations

import json
import unittest
from datetime import timedelta

from tests.streaming.test_cdc_changes import T0, FakeKeyedContext, change

try:
    import pyflink  # noqa: F401
except ImportError:  # pragma: no cover - environment dependent
    pyflink = None

IDENTITY = {"dataset_version": "rehearsal-5gb-v1", "source_run_id": "cohort-1", "cutover": T0.isoformat()}


def seed(entity, entity_id, **values):
    return json.dumps({"kind": "BOOTSTRAP_SEED", **IDENTITY, "entity": entity, "entity_id": entity_id, **values})


@unittest.skipIf(pyflink is None, "NOT_EXECUTED: pyflink not installed (uv extra 'flink')")
class BootstrapSeedTest(unittest.TestCase):
    def setUp(self):
        from data_platform.streaming.flink.operators import ParseAndValidate

        self.parse = ParseAndValidate(IDENTITY["dataset_version"], IDENTITY["source_run_id"], IDENTITY["cutover"],
                                      bootstrap_only=True)
        self.parse.open(FakeKeyedContext())

    def features(self, view, seeds):
        """Seed the keyed state, then one live event; return the emitted feature values."""
        from data_platform.streaming.flink.operators import ManagedHistoricalFeatures, SeedEntity
        from data_platform.streaming.flink.records import EntityEvent, OutboundRecord, RuntimeEvent

        event = change("c", "tx-live", T0 + timedelta(hours=1), 900).to_event()
        context = FakeKeyedContext()
        operator = ManagedHistoricalFeatures(0, 30 * 86_400_000)
        operator.open(context)
        for payload in seeds:
            parsed = self.parse.map(payload)
            self.assertEqual(RuntimeEvent.from_json(parsed).route, "SEED")
            operator.process_element(SeedEntity().map(parsed), context)
        self.assertEqual(context.timers, [])  # seeds schedule nothing
        key = {"device_behavior": ("device_id", event.device_id), "account_behavior": ("account_id", event.account_id)}
        entity_key, entity_value = key[view]
        live = EntityEvent(view, entity_key, entity_value, event, "ON_TIME", False, True)
        operator.process_element(live.to_json(), context)
        outputs = [OutboundRecord.from_json(raw) for timer in context.timers for raw in operator.on_timer(timer, context)]
        online = [json.loads(o.payload) for o in outputs if o.destination == "online"]
        self.assertEqual(len(online), 1)
        return online[0]["values"], event

    def test_device_seed_sets_first_seen(self):
        first_seen = T0 - timedelta(days=90)
        event = change("c", "tx-live", T0, 1).to_event()
        values, live = self.features("device_behavior",
                                     [seed("device", event.device_id, device_first_seen_iso=first_seen.isoformat())])
        self.assertAlmostEqual(values["device_age_seconds"], (live.event_time - first_seen).total_seconds())

    def test_account_seed_sets_the_pre_window_anchor(self):
        anchor = T0 - timedelta(days=45)
        event = change("c", "tx-live", T0, 1).to_event()
        values, live = self.features("account_behavior",
                                     [seed("account", event.account_id, account_anchor_iso=anchor.isoformat())])
        self.assertAlmostEqual(values["account_seconds_since_last_tx"], (live.event_time - anchor).total_seconds())

    def test_without_a_seed_the_old_defect_is_reproduced(self):
        values, _ = self.features("device_behavior", [])
        self.assertEqual(values["device_age_seconds"], 0.0)
        values, _ = self.features("account_behavior", [])
        self.assertIsNone(values["account_seconds_since_last_tx"])

    def test_seed_identity_and_shape_are_validated(self):
        from data_platform.streaming.flink.operators import BootstrapContractError

        with self.assertRaises(BootstrapContractError):
            self.parse.map(seed("device", "d-1").replace("cohort-1", "other-run"))
        with self.assertRaises(BootstrapContractError):
            self.parse.map(seed("merchant", "m-1"))


if __name__ == "__main__":
    unittest.main()
