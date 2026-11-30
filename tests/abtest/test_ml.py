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
        self.baseline_snapshot = None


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
        live = {**runtime_document(view), "champion": dict(ARMS["ml"]["control"])}
        planner = MlPlanner(lambda key: live)
        self.assertEqual(planner.current_revision(exp), live)
        self.assertIsNone(MlPlanner(lambda key: None).current_revision(exp))   # unreadable: no precondition
        exp.baseline_snapshot = live
        target = planner.target_runtime(exp, State.AB_50)
        self.assertEqual(target["champion"], ARMS["ml"]["control"])       # every stage keeps the baseline champion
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




class FakeStack:
    """Records what LocalFraudRuntime would do to processes and to the registry; the view is the live runtime."""

    def __init__(self, view, run_dir, *, served=None, alias="1", alias_fails=False):
        self._view, self.dir, self.calls = dict(view), Path(run_dir), []
        models = self.dir / "models"
        for version in ("1", "2"):
            (models / f"v{version}").mkdir(parents=True, exist_ok=True)
            (models / f"v{version}" / "model.bin").write_text(f"model {version}")
        self.conf = {"models": str(models)}
        self.served = {"control": models / "v1", "candidate": models / "v2"} if served is None else served
        self.alias, self.alias_fails = alias, alias_fails
        self._champion = {"slot": "control", "version": "1"}

    def view(self, experiment):
        return self._view

    def pid(self, name):
        return 1 if name in self.served else None

    def served_dir(self, name):
        return self.served.get(name)

    def champion(self):
        path = self.dir / "runtime/champion.json"
        return json.loads(path.read_text()) if path.exists() else self._champion

    def registry(self, command, *args):
        if command == "get":
            return {"alias": "champion", "version": self.alias}
        if command == "set":
            self.calls.append(("alias", args[-1]))
            if self.alias_fails:
                from ops.abtest.ml_local import LocalError
                raise LocalError("local MLflow set failed: attempt to write a readonly database")
            self.alias = args[-1]
            return {"alias": "champion", "version": self.alias}
        version = args[-1]
        return {"version": version, "run_id": ARMS["ml"]["control" if version == "1" else "candidate"]["run_id"],
                "dataset_ref": "training-20261031-151638-ml2"}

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


def fields_of(stack, version):
    from ops.abtest.ml import tree_sha256
    arm = "control" if version == "1" else "candidate"
    approved = Path(stack.conf["models"]) / f"v{version}"     # the approved artifact, wherever it is served
    return {**ARMS["ml"][arm], "image_digest": f"local-model@sha256:{tree_sha256(approved)}"}


BASE_VIEW = {"experiment": None, "revision": None, "salt": None, "weights": None, "versions": {"control": "1"},
             "execution_id": "baseline", "candidate_requests": None, "config_sha256": None}


def claimed(kind, target, expected, frm=State.OFFLINE_EVAL, to=State.PREPARED):
    from ops.abtest.executor import ClaimedAction
    from ops.abtest.state import ApprovalMode
    return ClaimedAction("a1", "exec-1", "ab-ml-fraud.r1", kind, frm, to, target, expected, "owner",
                         ApprovalMode.LOCAL_SIMULATION, "ref", "ab3-local-executor", 9e9)


def runtime(raw, **stack_options):
    from ops.abtest.ml_local import LocalFraudRuntime
    stack = FakeStack(BASE_VIEW, raw, **stack_options)
    rt = LocalFraudRuntime(stack, experiment="ab-ml-fraud.r1")
    rt._served_probe = lambda: None
    return stack, rt


class LocalRuntimePreconditionTest(unittest.TestCase):
    def test_a_runtime_that_drifted_from_the_expected_revision_is_not_mutated(self):
        with tempfile.TemporaryDirectory() as raw:
            stack, rt = runtime(raw)
            expected = rt.readback()["runtime"]
            stack._view = {**BASE_VIEW, "versions": {"control": "7"}}            # someone changed it
            target = MlPlanner(lambda _: expected).target_runtime(Exp(), State.PREPARED)
            action = claimed(ActionKind.PREPARE, target, expected)
            rt.apply(action)
            self.assertEqual(stack.calls, [])                                      # nothing started or restarted
            readback = rt.readback(action)
            self.assertFalse(readback["conclusive"])     # no exposure counter: unknown, never 0
            readback = {**readback, "conclusive": True, "exposure": {**readback["exposure"], "candidate_requests": 0}}
            # FINALIZE compares the unchanged runtime with the immutable expected revision: drift before the claim
            # is FAILED_APPLIED (conservative rollback), never VERIFIED
            row = {"target_runtime": target, "expected_runtime_revision": expected, "execution_id": "exec-1"}
            self.assertEqual(store.classify_readback(row, readback).value, "FAILED_APPLIED")
            row["expected_runtime_revision"] = readback["runtime"]
            self.assertEqual(store.classify_readback(row, readback).value, "NOT_APPLIED")

    def test_the_runtime_document_carries_the_observed_champion_identity(self):
        with tempfile.TemporaryDirectory() as raw:
            stack, rt = runtime(raw)
            self.assertEqual(rt.readback()["runtime"]["champion"], fields_of(stack, "1"))
            stack.alias = "2"                       # alias moved but v1 still served: matches neither arm
            moved = rt.readback()["runtime"]["champion"]
            self.assertNotIn(moved, (fields_of(stack, "1"), fields_of(stack, "2")))

    def test_a_matching_runtime_is_mutated_once_and_stamped(self):
        with tempfile.TemporaryDirectory() as raw:
            stack, rt = runtime(raw)
            expected = rt.readback()["runtime"]
            target = MlPlanner(lambda _: expected).target_runtime(Exp(), State.PREPARED)
            rt.apply(claimed(ActionKind.PREPARE, target, expected))
            self.assertEqual(stack.calls, [("stop", "candidate"), ("start", "candidate", "2"), ("restart", "exec-1")])
            config = json.loads((Path(raw) / "runtime/experiment.json").read_text())
            self.assertEqual(([a["weight"] for a in config["arms"]], config["sticky"], config["revision"],
                              config["initialize_exposure"]), ([100, 0], True, "PREPARED", True))


class LocalReleaseLockTest(unittest.TestCase):
    def test_a_second_executor_is_interrupted_while_the_local_release_lock_is_held(self):
        from ops.abtest.executor import ExecutionInterrupted
        with tempfile.TemporaryDirectory() as raw:
            stack, first = runtime(raw)
            _, second = runtime(raw)
            second.stack = stack
            expected = first.readback()["runtime"]
            target = MlPlanner(lambda _: expected).target_runtime(Exp(), State.PREPARED)
            with first._lease():
                with self.assertRaises(ExecutionInterrupted):
                    second.apply(claimed(ActionKind.PREPARE, target, expected))
            self.assertEqual(stack.calls, [])


class LocalPromoteTest(unittest.TestCase):
    """The PROMOTE transaction of the local executor (registry and processes faked here; real runs in the runbook)."""

    def promote(self, raw, **stack_options):
        stack, rt = runtime(raw, **stack_options)
        exp = Exp()
        exp.definition = definition("ml", arms={"control": ARMS["ml"]["control"],
                                                "candidate": fields_of(stack, "2")})
        expected = rt.readback()["runtime"]
        from ops.abtest.ml import promotion_target
        action = claimed(ActionKind.PROMOTE, promotion_target(exp), expected, State.PROMOTION_PENDING_APPROVAL,
                         State.PROMOTED_AND_VERIFIED)
        rt.apply(action)
        journal = [json.loads(l)["step"] for l in (Path(raw) / "runtime/journal/exec-1.jsonl").read_text().splitlines()]
        return stack, rt, action, journal, exp

    def test_promote_switches_the_runtime_first_and_moves_the_alias_last(self):
        with tempfile.TemporaryDirectory() as raw:
            stack, rt, action, journal, exp = self.promote(raw)
            self.assertEqual(stack.calls, [("restart", "exec-1"), ("alias", "2")])
            self.assertEqual(journal, ["snapshot", "fraud_api_restarted", "alias_moved"])
            self.assertEqual(json.loads((Path(raw) / "runtime/champion.json").read_text()),
                             {"slot": "candidate", "version": "2"})
            stack._view = {**BASE_VIEW, "versions": {"control": "2"}, "execution_id": "exec-1"}
            observed = rt.readback(action)["runtime"]
            self.assertEqual(observed["candidate_identity_sha256"], exp.definition.candidate.sha256)  # observed
            self.assertEqual(observed, dict(action.target_runtime))

    def test_a_candidate_that_is_not_the_approved_artifact_is_never_promoted(self):
        with tempfile.TemporaryDirectory() as raw:
            wrong = Path(raw) / "tampered"
            wrong.mkdir()
            (wrong / "model.bin").write_text("something else")
            _, rt = runtime(raw)
            served = {"control": Path(raw) / "models/v1", "candidate": wrong}
            stack, rt, action, journal, _ = self.promote(raw, served=served)
            self.assertEqual(stack.calls, [])
            self.assertEqual(journal, ["refused_candidate_identity"])

    def test_a_refused_promotion_reads_back_unchanged_so_finalize_records_not_applied(self):
        # regression (found by the clean-start rehearsal): the readback of a refused PROMOTE must equal the
        # expected revision, or FINALIZE turns "nothing changed" into FAILED_APPLIED and a needless rollback
        with tempfile.TemporaryDirectory() as raw:
            served = {"control": Path(raw) / "models/v1"}                   # candidate down → refused
            stack, rt, action, journal, _ = self.promote(raw, served=served)
            readback = {**rt.readback(action), "conclusive": True, "execution_id": "exec-1"}
            readback["exposure"] = {**readback["exposure"], "candidate_requests": 3}
            row = {"target_runtime": action.target_runtime, "expected_runtime_revision":
                   action.expected_runtime_revision, "execution_id": "exec-1"}
            self.assertEqual((journal, store.classify_readback(row, readback).value),
                             (["refused_candidate_identity"], "NOT_APPLIED"))

    def test_a_down_candidate_is_never_promoted(self):
        with tempfile.TemporaryDirectory() as raw:
            stack, _, _, journal, _ = self.promote(raw, served={"control": Path(raw) / "models/v1"})
            self.assertEqual((stack.calls, journal), ([], ["refused_candidate_identity"]))

    def test_an_alias_failure_leaves_a_journalled_partial_promotion_for_finalize_to_judge(self):
        with tempfile.TemporaryDirectory() as raw:
            stack, rt, action, journal, exp = self.promote(raw, alias_fails=True)
            self.assertEqual(journal, ["snapshot", "fraud_api_restarted", "alias_failed"])
            stack._view = {**BASE_VIEW, "versions": {"control": "2"}, "execution_id": "exec-1"}
            observed = rt.readback(action)["runtime"]
            self.assertNotEqual(observed, dict(action.target_runtime))       # FAILED_APPLIED → ROLLBACK_PENDING
            self.assertNotEqual(observed["candidate_identity_sha256"], exp.definition.candidate.sha256)


if __name__ == "__main__":
    unittest.main()
