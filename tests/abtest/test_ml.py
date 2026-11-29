"""AB-3: ML adapters of the AB-2 controller (queries contract, planner, offline artifact, hashed artifact reader)."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from ops.abtest import store
from ops.abtest.controller import EvidenceUnavailable
from ops.abtest.evaluate import evaluate_offline
from ops.abtest.ml import (HashedArtifactReader, ML_QUERIES, MlPlanner, expected_calibration_error, offline_artifact,
                           runtime_document)
from ops.abtest.state import ActionKind, State
from tests.abtest.test_state_policy import ARMS, definition
from tests.abtest.test_store_pg import PgCase


class Exp:
    """The part of store.Experiment the ML adapters read."""

    def __init__(self) -> None:
        self.definition = definition("ml")
        self.key = self.definition.key


def rows(labels, scores, version):
    return [{"id": i, "label": l, "score": s, "prediction": int(s >= 0.5), "model_version": version}
            for i, (l, s) in enumerate(zip(labels, scores))]


LABELS = [1, 0, 1, 0, 0, 1, 0, 0] * 150
SCORES = {"control": [0.7, 0.2, 0.4, 0.1, 0.6, 0.9, 0.3, 0.2] * 150,
          "candidate": [0.8, 0.1, 0.6, 0.1, 0.4, 0.9, 0.2, 0.1] * 150}


def artifact(exp, identities=None):
    scored = {arm: rows(LABELS, SCORES[arm], ARMS["ml"][arm]["mlflow_version"]) for arm in SCORES}
    return offline_artifact(exp, scored=scored, identities=identities or ARMS["ml"], test_rows_sha256="d" * 64,
                            provenance={"test": True})


class QueriesTest(unittest.TestCase):
    def test_counts_are_window_bounded_and_every_query_has_a_timestamp_companion(self):
        for spec in (ML_QUERIES.new_units, ML_QUERIES.served, ML_QUERIES.version_mismatches):
            self.assertIn("[$range]", spec.value)
            self.assertIn("timestamp(", spec.observed)
        for name, spec in ML_QUERIES.metrics.items():
            self.assertIn("$range", spec.value, name)
            self.assertIn("timestamp(", spec.observed, name)
        self.assertIn("cohort, assigned_arm, served_arm, fallback", ML_QUERIES.served.value)


class PlannerTest(unittest.TestCase):
    def test_targets_follow_stage_weights_and_the_current_revision_is_the_live_readback(self):
        exp = Exp()
        view = {"experiment": None, "revision": None, "salt": None, "weights": None, "versions": {"control": "1"},
                "execution_id": "baseline", "candidate_requests": 0}
        planner = MlPlanner(lambda key: view)
        self.assertEqual(planner.current_revision(exp), {"experiment": None, "revision": None, "salt": None,
                                                         "weights": [100, 0], "versions": {"control": "1"}})
        target = planner.target_runtime(exp, State.AB_50)
        self.assertEqual((target["weights"], target["revision"], target["versions"]),
                         ([50, 50], "AB_50", {"control": "1", "candidate": "2"}))
        with self.assertRaises(EvidenceUnavailable):
            planner.target_runtime(exp, State.PROMOTED_AND_VERIFIED)   # promotion is owner-only, not automated

    def test_runtime_document_ignores_stamp_counters_and_hash(self):
        a = {"experiment": "e.r1", "revision": "AB_50", "salt": "s", "weights": {"control": 50, "candidate": 50},
             "versions": {"control": "1", "candidate": "2"}, "execution_id": "x", "candidate_requests": 5,
             "config_sha256": "f" * 64}
        self.assertEqual(runtime_document(a), runtime_document({**a, "execution_id": "y", "candidate_requests": 9}))


class OfflineArtifactTest(unittest.TestCase):
    def test_artifact_carries_quality_calibration_errors_and_binds_the_approved_identities(self):
        exp = Exp()
        doc = artifact(exp)
        self.assertEqual(doc["arm_identity_sha256"], {"control": exp.definition.control.sha256,
                                                      "candidate": exp.definition.candidate.sha256})
        self.assertEqual(doc["rows"], len(LABELS))
        for metric in ("pr_auc", "precision", "recall", "brier", "calibration_ece", "false_positives",
                       "false_negatives"):
            self.assertEqual(set(doc["metrics"][metric]), {"control", "candidate"})
        self.assertLess(doc["metrics"]["false_negatives"]["candidate"], doc["metrics"]["false_negatives"]["control"])

    def test_scoring_another_model_than_approved_is_an_identity_mismatch_fail(self):
        exp = Exp()
        other = {**ARMS["ml"], "candidate": {**ARMS["ml"]["candidate"], "image_digest": "local-model@sha256:" + "9" * 64}}
        doc = artifact(exp, other)
        from ops.abtest.evaluate import OfflineArtifact
        art = OfflineArtifact("labelled_eval", "file:///x", "e" * 64, "e" * 64, True, doc["rows"],
                              doc["arm_identity_sha256"], doc["dataset_ref"], doc["metrics"])
        result = evaluate_offline(exp.definition, {"labelled_eval": art}, verified_at=0, now=120)
        self.assertEqual(result.decision.value, "FAIL")
        self.assertIn("ARM_IDENTITY_MISMATCH", {r.code for r in result.reasons})

    def test_a_failed_row_blocks_the_comparison(self):
        exp = Exp()
        scored = {arm: rows(LABELS, SCORES[arm], "1") for arm in SCORES}
        scored["candidate"][3] = {"id": 3, "label": 0, "error": "model_timeout"}
        with self.assertRaises(ValueError):
            offline_artifact(exp, scored=scored, identities=ARMS["ml"], test_rows_sha256="d" * 64, provenance={})

    def test_expected_calibration_error(self):
        self.assertEqual(expected_calibration_error([0, 1], [0.0, 1.0]), 0.0)
        self.assertAlmostEqual(expected_calibration_error([0, 0], [0.9, 0.9]), 0.9)


class HashedArtifactReaderPgTest(PgCase):
    def test_bytes_are_rehashed_on_every_read_and_tampering_is_a_fail(self):
        key = self.offline()
        exp = store.load(self.controller, key)
        with tempfile.TemporaryDirectory() as raw:
            path = Path(raw) / "labelled_eval.json"
            path.write_text(json.dumps(artifact(exp)), encoding="utf-8")
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            store.record_artifact(self.controller, key, kind="offline_eval", uri=path.as_uri(), sha256=digest,
                                  produced_by="test", detail={"name": "labelled_eval"})
            reader = HashedArtifactReader(self.controller)
            intact = reader.offline_artifacts(exp)["labelled_eval"]
            self.assertEqual((intact.verified_sha256, intact.labelled), (digest, True))
            self.assertEqual(evaluate_offline(exp.definition, {"labelled_eval": intact}, verified_at=0,
                                              now=120).decision.value, "PASS")
            path.write_text(path.read_text().replace('"labelled": true', '"labelled": true '), encoding="utf-8")
            tampered = reader.offline_artifacts(exp)["labelled_eval"]
            result = evaluate_offline(exp.definition, {"labelled_eval": tampered}, verified_at=0, now=120)
            self.assertEqual(result.decision.value, "FAIL")
            self.assertIn("ARTIFACT_INTEGRITY_MISMATCH", {r.code for r in result.reasons})
            path.unlink()
            missing = reader.offline_artifacts(exp)["labelled_eval"]
            self.assertIsNone(missing.verified_sha256)

    def test_a_readback_without_intact_exposure_history_requires_reconciliation_and_blocks_cleanup(self):
        """The readback LocalFraudRuntime builds after a history loss: candidate_requests is null."""
        from tests.abtest.test_store_pg import REVISION
        key = self.offline()
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed", "weights": [100, 0]})
        self.approve_and_claim(prepare)
        lost = {"conclusive": False, "execution_id": str(self.action(prepare)["execution_id"]),
                "runtime": self.action(prepare)["target_runtime"],
                "exposure": {"candidate_deployed": True, "candidate_weight": 0, "candidate_requests": None}}
        store.report(self.executor, prepare, executor_id="executor-1", readback=lost)
        effect = store.finalize(self.controller, prepare)
        self.assertIs(effect.state, State.RECONCILE_REQUIRED)
        self.assertEqual(self.action(prepare)["status"], "UNKNOWN")
        self.assertIs(store.exposure(self.controller, key), store.Exposure.UNKNOWN)
        with self.assertRaises(store.ExposureBlocked) as blocked:
            store.propose(self.controller, key, ActionKind.CLEANUP, target_runtime={},
                          expected_runtime_revision=REVISION, proposed_by="c1")
        self.assertEqual(blocked.exception.exposure, "UNKNOWN")
        still = store.reconcile(self.controller, prepare, readback=lost)    # a lost history stays unknown
        self.assertIs(still.state, State.RECONCILE_REQUIRED)


if __name__ == "__main__":
    unittest.main()


class FakeStack:
    """Records what LocalFraudRuntime would do to processes; the view is the live runtime."""

    def __init__(self, view, run_dir):
        self._view, self.dir, self.calls = dict(view), Path(run_dir), []

    def view(self, experiment):
        return self._view

    def pid(self, name):
        return None

    def stop(self, name):
        self.calls.append(("stop", name))
        return False

    def start_predictor(self, name, version, **_):
        self.calls.append(("start", name, version))

    def restart_fraud(self, execution_id):
        self.calls.append(("restart", execution_id))

    def url(self, name):
        return "http://127.0.0.1:1"

    def candidate_probe(self):
        return False


class LocalRuntimePreconditionTest(unittest.TestCase):
    BASE_VIEW = {"experiment": None, "revision": None, "salt": None, "weights": None, "versions": {"control": "1"},
                 "execution_id": "baseline", "candidate_requests": None, "config_sha256": None}

    def action(self, expected):
        from ops.abtest.executor import ClaimedAction
        from ops.abtest.state import ActionKind, ApprovalMode
        exp = Exp()
        target = MlPlanner(lambda _: {}).target_runtime(exp, State.PREPARED)
        return ClaimedAction("a1", "exec-1", exp.key, ActionKind.PREPARE, State.OFFLINE_EVAL, State.PREPARED, target,
                             expected, "owner", ApprovalMode.LOCAL_SIMULATION, "ref", "ab3-local-executor", 9e9)

    def test_a_runtime_that_drifted_from_the_expected_revision_is_not_mutated_and_reads_back_not_applied(self):
        from ops.abtest.ml_local import LocalFraudRuntime
        with tempfile.TemporaryDirectory() as raw:
            stack = FakeStack({**self.BASE_VIEW, "versions": {"control": "7"}}, raw)   # someone changed it
            runtime = LocalFraudRuntime(stack, experiment="e.r1")
            action = self.action(runtime_document(self.BASE_VIEW))
            runtime.apply(action)
            self.assertEqual(stack.calls, [])                                    # nothing started or restarted
            readback = runtime.readback(action)
            self.assertFalse(readback["conclusive"])     # no exposure counter: unknown, never 0
            readback = {**readback, "conclusive": True, "exposure": {**readback["exposure"], "candidate_requests": 0}}
            # FINALIZE compares the unchanged runtime with the action's immutable expected revision: it differs
            # (drift happened before the claim), so the outcome is FAILED_APPLIED → conservative rollback, never
            # VERIFIED. Had the runtime still equalled the expected revision, it would be NOT_APPLIED.
            row = {"target_runtime": action.target_runtime, "expected_runtime_revision":
                   action.expected_runtime_revision, "execution_id": "exec-1"}
            self.assertEqual(store.classify_readback(row, readback).value, "FAILED_APPLIED")
            row["expected_runtime_revision"] = readback["runtime"]
            self.assertEqual(store.classify_readback(row, readback).value, "NOT_APPLIED")

    def test_a_matching_runtime_is_mutated_once_and_stamped(self):
        from ops.abtest.ml_local import LocalFraudRuntime
        with tempfile.TemporaryDirectory() as raw:
            stack = FakeStack(self.BASE_VIEW, raw)
            LocalFraudRuntime(stack, experiment="e.r1").apply(self.action(runtime_document(self.BASE_VIEW)))
            self.assertEqual(stack.calls, [("stop", "candidate"), ("start", "candidate", "2"), ("restart", "exec-1")])
            config = json.loads((Path(raw) / "runtime/experiment.json").read_text())
            self.assertEqual(([a["weight"] for a in config["arms"]], config["sticky"], config["revision"]),
                             ([100, 0], True, "PREPARED"))
