"""Canonical Online bootstrap: production DB 0 needs both explicit approvals.

Run in the Feast 0.68 environment (ai_platform/ml/feast_prep). The full
bootstrap -> compare path against a loopback Redis is the P1 local scenario
in the Feature Store runbook §7.
"""

from __future__ import annotations

import os
import unittest
from datetime import datetime, timezone
from unittest import mock

from ops.mlops import online_parity

START, END = datetime(2026, 5, 1, tzinfo=timezone.utc), datetime(2026, 6, 1, tzinfo=timezone.utc)


class BootstrapGuardTest(unittest.TestCase):
    def test_db0_is_refused_without_both_approvals(self):
        for flag, env in ((False, {}), (True, {}), (False, {"EWALLET_DB0_BOOTSTRAP_APPROVED": "yes"})):
            with self.subTest(flag=flag, env=env), mock.patch.dict(os.environ, env, clear=True):
                with self.assertRaises(SystemExit) as raised:
                    online_parity.bootstrap("/unused", "/tmp/r.db", "127.0.0.1:1,db=0", START, END,
                                            production_db0=flag)
                self.assertIn("refusing Redis DB 0", str(raised.exception))

    def test_db0_needs_a_rollback_manifest_even_when_approved(self):
        with mock.patch.dict(os.environ, {"EWALLET_DB0_BOOTSTRAP_APPROVED": "yes"}, clear=True):
            with self.assertRaises(SystemExit) as raised:
                online_parity.bootstrap("/unused", "/tmp/r.db", "127.0.0.1:1,db=0", START, END, production_db0=True)
        self.assertIn("--rollback-manifest", str(raised.exception))

    def test_materialize_and_drop_still_refuse_db0(self):
        for call in (lambda: online_parity.materialize("/unused", "/tmp/r.db", "127.0.0.1:1,db=0", START, END),
                     lambda: online_parity.drop("127.0.0.1:1,db=0")):
            with self.assertRaises(SystemExit):
                call()


if __name__ == "__main__":
    unittest.main()


class LegacyCheckTest(unittest.TestCase):
    """Production cutover: canonical keys the bootstrap did not add are collisions."""

    @staticmethod
    def key(join_key, value):
        from feast.infra.online_stores.helpers import _redis_key
        from feast.protos.feast.types.EntityKey_pb2 import EntityKey
        from feast.protos.feast.types.Value_pb2 import Value

        return _redis_key(online_parity.ONLINE_PROJECT, EntityKey(join_keys=[join_key],
                          entity_values=[Value(string_val=value)]), entity_key_serialization_version=3)

    def test_keys_are_split_into_bootstrap_collisions_and_other_entities(self):
        booted, legacy_same, other = self.key("user_id", "u1"), self.key("user_id", "u2"), self.key("user_id", "old")
        result = online_parity.classify_keys(
            [booted, legacy_same, other, b"unrelated-key"], {"user_id": {"u1", "u2"}}, {booted.hex()})
        self.assertEqual(3, result["project_keys"])
        self.assertEqual(1, result["canonical_added_by_bootstrap"])
        self.assertEqual(1, result["canonical_collisions"])
        self.assertEqual(["user_id=u2"], result["collision_sample"])
        self.assertEqual(1, result["other_entities"])
