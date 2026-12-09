"""CI/CD V2-P3B-0: staging data seeding and staging credentials (offline; fake Redis, no cluster)."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import importlib.util
import io
import json
import os
from contextlib import redirect_stdout
from pathlib import Path
import unittest
from unittest import mock

from ai_platform.llm_agent.tools.security import SERVICE_TOKEN_ENV, SERVICE_TOKEN_HEADER, ServiceTokenAuthenticator
from ops.llm_agent import staging_credentials as cred
from ops.llm_agent import staging_feature_seed as seed

ROOT = Path(__file__).resolve().parents[2]
SRC = seed.SOURCE_HOST + ":6379,password=p,db={db}"
TGT = seed.TARGET_HOST + ":6379,password=p,db={db}"


class FakeRedis:
    """DUMP/RESTORE over a dict of strings (bytes) and hashes (dict); the payload is opaque bytes, as in Redis.

    Like a real server, a hash restored here is iterated in another order than on the server that DUMPed it
    (hashtable encoding follows the per-server hash seed), so its DUMP payload differs while its content does not.
    """

    def __init__(self, data=None, ttl=None):
        self.data = dict(data or {})
        self.ttl = dict(ttl or {})
        self.restored = []
        self.run_id = str(id(self))

    def info(self, section):
        return {"run_id": self.run_id}

    def dump(self, key):
        if key not in self.data:
            return None
        value = self.data[key]
        return repr(("hash", list(value.items())) if isinstance(value, dict) else ("string", value)).encode()

    def restore(self, key, ttl, payload, replace=False):
        if key in self.data and not replace:
            raise RuntimeError("BUSYKEY")
        kind, value = ast.literal_eval(payload.decode())
        self.data[key] = dict(reversed(value)) if kind == "hash" else value
        self.restored.append(key)

    def type(self, key):
        value = self.data.get(key)
        return b"none" if value is None else b"hash" if isinstance(value, dict) else b"string"

    def pttl(self, key):
        return -2 if key not in self.data else self.ttl.get(key, -1)

    def hgetall(self, key):
        return dict(self.data.get(key) or {})

    def scan_iter(self, count=100):
        return iter(list(self.data))

    def get(self, key):
        value = self.data.get(key)
        return value if isinstance(value, bytes) else None

    def dbsize(self):
        return len(self.data)


class CanonicalDigestTests(unittest.TestCase):
    """G.5.6: compare logical content, never the server-dependent DUMP payload."""

    def test_same_hash_in_another_iteration_order_has_the_same_digest(self):
        forward = FakeRedis({b"k": {b"a": b"1", b"b": b"\x00\xff", b"c": b"3"}})
        backward = FakeRedis({b"k": {b"c": b"3", b"b": b"\x00\xff", b"a": b"1"}})
        self.assertNotEqual(forward.dump(b"k"), backward.dump(b"k"))   # what the old DUMP digest compared
        self.assertEqual(seed.digest(forward, [b"k"]), seed.digest(backward, [b"k"]))

    def test_the_encoding_separates_key_type_count_field_and_value(self):
        def d(data, keys=(b"k",)):
            return seed.digest(FakeRedis(data), list(keys))

        self.assertNotEqual(d({b"k": {b"a": b"bc"}}), d({b"k": {b"ab": b"c"}}))     # field/value boundary
        self.assertNotEqual(d({b"k": b"ab"}), d({b"k": {b"a": b"b"}}))             # type
        self.assertNotEqual(d({b"k": {b"a": b"1"}}), d({b"k": {b"a": b"1", b"b": b""}}))   # field count
        self.assertNotEqual(d({b"k": b"v"}), d({b"j": b"v"}, keys=(b"j",)))        # key
        self.assertNotEqual(d({b"k": b"\x00"}), d({b"k": b"\x00\x00"}))            # binary length

class FeatureSeedTests(unittest.TestCase):
    def test_a_hostname_flag_cannot_assert_the_identity(self):
        with self.assertRaises(SystemExit):   # the old --target-host/--source-host flags no longer exist
            seed.main(["copy", "fraud", "--target-host", seed.TARGET_HOST])

    def test_no_connection_and_no_write_after_a_failed_check(self):
        factory = mock.Mock()
        env = {"EWALLET_SEED_SOURCE": SRC.format(db=0), "EWALLET_SEED_TARGET": "127.0.0.1:6379,password=p,db=1"}
        with mock.patch.dict(os.environ, env), mock.patch.object(seed, "_redis", factory), \
                mock.patch.object(seed, "_forward") as forward:
            self.assertEqual(seed.main(["copy", "fraud", "--context", "ctx", "--approve"]), 2)
        factory.assert_not_called()
        forward.assert_not_called()

    def test_forward_reuses_the_owned_kubectl_port_forward(self):
        @contextlib.contextmanager
        def fake_forward(context, contract):
            self.assertEqual((context, contract), ("ctx", {"kagent": {"namespace": "feature-store", "service": "redis",
                                                                      "port": 6379}}))
            yield "http://127.0.0.1:41234/"

        with mock.patch("scripts.ci.sandbox_candidate.kubectl_forward", fake_forward):
            with seed._forward("ctx", "feature-store", "redis") as port:
                self.assertEqual(port, 41234)

    def test_fixture_entities_are_the_four_join_keys(self):
        self.assertEqual(set(seed.fixture_entities()), set(seed.JOIN_KEYS))

    @unittest.skipUnless(importlib.util.find_spec("feast"), "feast is not installed in this environment")
    def test_fraud_keys_are_one_per_entity(self):
        keys = seed.fraud_keys(seed.fixture_entities())
        self.assertEqual(len(set(keys)), len(seed.JOIN_KEYS))


class CredentialTests(unittest.TestCase):
    def setUp(self):
        counter = iter(range(1000))
        self.documents = cred.manifests(token=lambda: f"test-token-{next(counter):04d}-" + "x" * 32)

    def test_inventory_is_nine_level_a_secrets_in_the_staging_namespaces(self):
        self.assertEqual(len(cred.SECRETS), 9)
        self.assertEqual({d["metadata"]["namespace"] for d in self.documents}, {cred.AGENTS, cred.SANDBOX})
        self.assertTrue(all(d["immutable"] and d["kind"] == "Secret" for d in self.documents))

    def test_auth_tables_parse_and_each_client_token_maps_to_its_subject(self):
        by_name = {d["metadata"]["name"]: d["stringData"] for d in self.documents}
        for server, subjects in cred.GRANTS.items():
            table = by_name[cred.auth_secret_name(server, cred.RELEASE)]["auth-config.json"]
            known = frozenset((*subjects, cred.DISCOVERY_SUBJECT))
            authenticator = ServiceTokenAuthenticator.from_env({SERVICE_TOKEN_ENV: table}, known_subjects=known)
            for subject in known:
                token = by_name[cred.token_secret_name(subject, server, cred.RELEASE)]["token"]
                principal = asyncio.run(authenticator.authenticate({SERVICE_TOKEN_HEADER: token}))
                self.assertEqual(principal.subject, subject)

    def test_redis_secrets_share_one_password_and_pin_the_databases(self):
        by_name = {d["metadata"]["name"]: d["stringData"] for d in self.documents}
        password = by_name["feast-staging-redis-auth"]["password"]
        self.assertTrue(by_name["feast-online-redis-staging-fraud"]["connection_string"].endswith(f"password={password},db=1"))
        idempotency = by_name["coordinator-idempotency-redis-auth-staging"]
        self.assertIn(f">{idempotency['password']} ", idempotency["users.acl"])

    def test_names_are_the_ones_the_deployment_references(self):
        render_refs = (ROOT / "infra/helm/llm-agent-platform/values-staging.yaml").read_text() + \
            (ROOT / "infra/kubernetes/agent-staging/feast-redis.yaml").read_text() + \
            (ROOT / "jenkins/cd/agent-staging.contract.json").read_text()
        self.assertEqual([s.name for s in cred.SECRETS if s.name not in render_refs], [])

    def test_create_refuses_existing_secrets_and_never_prints_values(self):
        with mock.patch.object(cred, "existing", return_value=["ewallet-agents-staging/feast-staging-redis-auth"]):
            self.assertEqual(cred.main(["create", "--context", "ctx", "--approve"]), 2)
        out = io.StringIO()
        with mock.patch.object(cred, "existing", return_value=[]), mock.patch.object(cred, "_kubectl") as kubectl, \
                mock.patch.object(cred, "_token", return_value="secret-value-" + "y" * 40), redirect_stdout(out):
            self.assertEqual(cred.main(["create", "--context", "ctx"]), 0)   # plan only
        kubectl.assert_not_called()
        self.assertNotIn("secret-value-", out.getvalue())
        self.assertEqual(len(json.loads(out.getvalue().splitlines()[0])), len(cred.SECRETS))



class RunbookOrderTests(unittest.TestCase):
    """The V2-P3B runbook follows what sandbox_watch.sh actually requires (namespaces before PKG-KS preflight)."""

    def test_pkg_ks_steps_follow_the_script_prerequisites(self):
        script = (ROOT / "scripts/llm_agent/sandbox_watch.sh").read_text()
        self.assertIn('die "namespace $ns does not exist (create it first)"', script)   # preflight needs them
        runbook = (ROOT / "docs/workplans/edai2/CICD_V2_P3B0_PREREQUISITES.md").read_text()
        section = runbook[runbook.index("## G. Runbook V2-P3B"):runbook.index("## H.")]

        def first(marker):
            self.assertIn(marker, section)
            return section.index(marker)

        order = [first("cloud_lab.py verify --expect awake"),             # read-only inspection
                 first("apply -f infra/kubernetes/agent-staging/namespaces.yaml"),
                 first("kagent-staging preflight $W"), first("kagent-staging diff $W"), first("kagent-staging dry-run $W"),
                 first("WATCH_APPROVAL=PKG-KS:"), first("kagent-staging verify"),
                 first("staging_credentials create"), first("staging_feature_seed copy fraud --context")]
        self.assertEqual(order, sorted(order))
        self.assertIn("WATCH_APPROVAL=PKG-KS-ROLLBACK:", section)
        self.assertLess(first("kagent-staging rollback"), first("### G.5"))

if __name__ == "__main__":
    unittest.main()
