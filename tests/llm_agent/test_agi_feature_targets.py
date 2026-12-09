"""feature-rag-mcp configuration: the Fraud Feast Redis target and the RAG-V2 pgvector DSN.

Pure configuration tests; no Redis, PostgreSQL or registry is contacted.
"""

from __future__ import annotations

import json
import unittest
from unittest import mock

from ai_platform.inference.errors import ConfigurationError
from ai_platform.llm_agent.tools.service import (
    ACCESS_GUARANTEE,
    _rag_retriever,
    feature_targets,
)

FRAUD = "redis.feature-store.svc:6379,password=fraud-secret,db=2"
ISOLATED = {
    "EWALLET_FEATURE_TARGET_PROFILE": "isolated",
    "EWALLET_REDIS_CONNECTION_STRING": FRAUD,
    "EWALLET_FEAST_REGISTRY": "/feast/fraud/registry.db",
    "EWALLET_FRAUD_ONLINE_DB": "2",
}


class FeatureTargetTests(unittest.TestCase):
    def test_legacy_profile_is_the_default(self):
        self.assertEqual(feature_targets({}), {"profile": "legacy", "access": ACCESS_GUARANTEE})

    def test_isolated_profile_reports_the_fraud_target_without_secrets(self):
        description = feature_targets(ISOLATED)
        self.assertEqual(description["fraud"], {"redis_database": 2, "store": "verification",
                                                "registry": "/feast/fraud/registry.db"})
        self.assertNotIn("secret", repr(description))
        self.assertNotIn("feature-store.svc", repr(description))

    def test_production_fraud_store_needs_an_explicit_opt_in(self):
        production = {**ISOLATED, "EWALLET_REDIS_CONNECTION_STRING": FRAUD.replace("db=2", "db=0"),
                      "EWALLET_FRAUD_ONLINE_DB": "0"}
        for flag in (None, "false", "yes"):
            with self.subTest(flag=flag), self.assertRaises(ConfigurationError):
                feature_targets({**production, **({"EWALLET_FRAUD_ALLOW_PRODUCTION_DB": flag} if flag else {})})
        description = feature_targets({**production, "EWALLET_FRAUD_ALLOW_PRODUCTION_DB": "true"})
        self.assertEqual((description["fraud"]["redis_database"], description["fraud"]["store"]), (0, "production"))

    def test_access_claim_is_application_level_only(self):
        for values in ({}, ISOLATED):
            description = feature_targets(values)
            self.assertEqual(description["access"]["enforced_by"], "application")
            self.assertNotIn('"read-only"', json.dumps(description).lower())

    def test_isolated_profile_never_falls_back(self):
        cases = {
            "fraud without db (Redis default DB 0)": {"EWALLET_REDIS_CONNECTION_STRING": "redis.feature-store.svc:6379"},
            "fraud db differs from pin": {"EWALLET_FRAUD_ONLINE_DB": "4"},
            "fraud pin missing": {"EWALLET_FRAUD_ONLINE_DB": ""},
            "pin not a number": {"EWALLET_FRAUD_ONLINE_DB": "two"},
            "unknown profile": {"EWALLET_FEATURE_TARGET_PROFILE": "shared"},
        }
        for label, change in cases.items():
            with self.subTest(label), self.assertRaises(ConfigurationError):
                feature_targets({**ISOLATED, **change})


class RagConfigurationTests(unittest.TestCase):
    def test_missing_or_malformed_dsn_is_refused(self):
        for values in ({}, {"EWALLET_RAG_PG_DSN": "redis://host:6379/3"}, {"EWALLET_RAG_PG_DSN": "postgresql://host"}):
            with self.subTest(values), self.assertRaises(ConfigurationError):
                _rag_retriever(values)

    def test_description_has_no_password(self):
        with mock.patch("ai_platform.llm_agent.rag.feast_store.feature_store"), \
                mock.patch("ai_platform.llm_agent.rag.retriever.query_embedder"):
            _, description = _rag_retriever({"EWALLET_RAG_PG_DSN": "postgresql://mcp:s3cret@rag-pgvector:5432/rag"})
        self.assertEqual(description["store"]["host"], "rag-pgvector")
        self.assertNotIn("s3cret", json.dumps(description))


if __name__ == "__main__":
    unittest.main()
