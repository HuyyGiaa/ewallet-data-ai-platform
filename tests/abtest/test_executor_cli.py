"""AB-2.4: executor contract, fake executor and the local CLI, end to end on a disposable PostgreSQL 17.

Pure-Python tests check the fake executor's readbacks and the CLI's input and connection guards. The
PostgreSQL scenarios (A-H) drive store + controller + executor through the real ab_* roles. Every evidence
fixture, planner, fake runtime and readback is TEST-ONLY; nothing reaches a cluster, Jenkins or GKE.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
import io
import json
import os
from pathlib import Path
import shutil
import tempfile
import threading
import time
from typing import Any, Callable, Mapping
import unittest
from urllib.parse import urlsplit, urlunsplit
import uuid

from ops.abtest import cli, local_runtime
from ops.abtest import controller as ctl
from ops.abtest import executor as ex
from ops.abtest import store
from ops.abtest.state import ActionKind, ApprovalMode, Outcome, State, TerminalReason, TransitionError
from tests.abtest.test_controller_scenarios import FakeReader
from tests.abtest.test_state_policy import policy_doc
from tests.abtest.test_store_pg import BASELINE, DSN, PgCase

CANDIDATE_RT = {"candidate": "deployed", "weights": [100, 0]}


def _row(target, expected, execution_id="e-1") -> dict:
    return {"target_runtime": target, "expected_runtime_revision": expected, "execution_id": execution_id}


def _action(target=None, expected=None, lease=60.0) -> ex.ClaimedAction:
    return ex.ClaimedAction("a-1", "e-1", "ab-ml-fraud.r1", ActionKind.SET_WEIGHTS, State.CANARY_10, State.AB_50,
                            target or {"weights": [50, 50]}, expected or {"weights": [90, 10]}, "owner@test",
                            ApprovalMode.LOCAL_SIMULATION, "t", "fake-executor", time.time() + lease)


class FakeExecutorTests(unittest.TestCase):
    """The fake's readbacks map to the outcomes the store's contract defines (exit status means nothing)."""

    def outcome(self, behavior: ex.Behavior, *, current=None) -> Outcome:
        runtime = ex.FakeRuntime(dict(current or {"weights": [90, 10]}))
        fake = ex.FakeExecutor(runtime, behavior, sleep=lambda s: None)
        action = _action()
        try:
            fake.apply(action)
        except ex.ExecutionInterrupted:
            pass
        return store.classify_readback(_row(action.target_runtime, action.expected_runtime_revision), fake.readback(action))

    def test_configured_outcomes(self):
        expected = {ex.Behavior.APPLY: Outcome.VERIFIED, ex.Behavior.NOT_APPLIED: Outcome.NOT_APPLIED,
                    ex.Behavior.PARTIAL: Outcome.FAILED_APPLIED, ex.Behavior.INCONCLUSIVE: Outcome.UNKNOWN,
                    ex.Behavior.WRONG_EXECUTION_ID: Outcome.UNKNOWN,
                    ex.Behavior.LOST_AFTER_MUTATION: Outcome.VERIFIED}   # mutated: a later read-only readback proves it
        for behavior, outcome in expected.items():
            with self.subTest(behavior.value):
                self.assertIs(self.outcome(behavior), outcome)
        # Precondition: a runtime that moved since the plan is never mutated.
        self.assertIs(self.outcome(ex.Behavior.APPLY, current={"weights": [0, 100]}), Outcome.FAILED_APPLIED)

    def test_a_fake_never_executes_twice_and_exposure_is_cumulative(self):
        runtime = ex.FakeRuntime({"weights": [90, 10]})
        fake = ex.FakeExecutor(runtime)
        action = _action()
        fake.apply(action)
        with self.assertRaises(AssertionError):
            fake.apply(action)
        fake.runtime.mutate(BASELINE, "rollback")
        self.assertEqual(runtime.exposure(), {"candidate_deployed": False, "candidate_weight": 0, "candidate_requests": 10})


class FakeConn:
    def __init__(self, user: str, superuser: bool = False) -> None:
        self.user, self.superuser, self.closed = user, superuser, False

    def __enter__(self):  # type: ignore[no-untyped-def]
        return self

    def __exit__(self, *args):  # type: ignore[no-untyped-def]
        return False

    def cursor(self):  # type: ignore[no-untyped-def]
        conn = self

        class Cursor:
            def __enter__(self):  # type: ignore[no-untyped-def]
                return self

            def __exit__(self, *args):  # type: ignore[no-untyped-def]
                return False

            def execute(self, *args):  # type: ignore[no-untyped-def]
                pass

            def fetchone(self):  # type: ignore[no-untyped-def]
                return conn.user, conn.superuser
        return Cursor()

    def close(self) -> None:
        self.closed = True


class CliGuardTests(unittest.TestCase):
    def run_cli(self, argv, environ, connector=None):  # type: ignore[no-untyped-def]
        err, out = io.StringIO(), io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(out):
            try:
                code = cli.main(argv, environ=environ, connector=connector or (lambda dsn: FakeConn("ab_controller")))
            except SystemExit as exit_:
                code = exit_.code
        return code, out.getvalue(), err.getvalue()

    def test_input_validation(self):
        env = {"AB_DSN_CONTROLLER": "postgresql://ab_controller:x@127.0.0.1:5432/db"}
        for argv in (["show", "NOT A KEY"], ["finalize", "not-a-uuid"], ["execute", str(uuid.uuid4()), "--fake", "apply"],
                     ["execute", str(uuid.uuid4()), "--simulate", "--runtime-state", "r.json", "--fake", "rm -rf /"]):
            with self.subTest(argv):
                self.assertEqual(self.run_cli(argv, env)[0], 2)   # argparse refusal, before any connection

    def test_connection_guards(self):
        cases = {
            "missing": ({}, None, "AB_DSN_CONTROLLER is not set"),
            "remote host": ({"AB_DSN_CONTROLLER": "postgresql://ab_controller:x@db.example.com/db"}, None, "loopback"),
            "superuser": ({"AB_DSN_CONTROLLER": "postgresql://postgres:x@127.0.0.1/db"},
                          lambda dsn: FakeConn("postgres", superuser=True), "must log in as ab_controller"),
            "another role": ({"AB_DSN_CONTROLLER": "postgresql://ab_executor:x@127.0.0.1/db"},
                             lambda dsn: FakeConn("ab_executor"), "must log in as ab_controller"),
        }
        for label, (env, connector, message) in cases.items():
            with self.subTest(label):
                code, _, err = self.run_cli(["finalize", str(uuid.uuid4())], env, connector)
                self.assertEqual(code, 1)
                self.assertIn(message, err)
                self.assertNotIn(":x@", err)   # the DSN password is never printed


@unittest.skipUnless(DSN, "needs AB_PG_TEST_DSN (scripts/ab/pg_local.sh test)")
@dataclass
class ServingExecutor(ex.FakeExecutor):
    """The fake executor with the shared D2 serving verification on its readback (as ml_local/llm_local do)."""

    probe: Callable[[], local_runtime.ServingHealth] = lambda: local_runtime.ServingHealth(True)

    def readback(self, action: ex.ClaimedAction) -> Mapping[str, Any]:
        return local_runtime.verify_serving(super().readback(action), action, self.probe)


class WorkflowTests(PgCase):
    def setUp(self) -> None:
        super().setUp()
        self.runtime = ex.FakeRuntime(dict(BASELINE))
        self.planner = cli.SimulationPlanner(self.runtime)
        self.reader = FakeReader()

    # ------------------------------------------------------------------ helpers
    def tick(self, key: str, *, after: float = 300, conn=None) -> ctl.TickResult:  # type: ignore[no-untyped-def]
        window = store.open_window(self.owner, key)
        anchor = window["verified_at"].timestamp() if window else store.load(self.owner, key).policy_approved_at
        return ctl.tick(conn or self.controller, key, reader=self.reader, controller_id="ab-controller",
                        planner=self.planner, clock=lambda: anchor + after)

    def run_fake(self, action_id: str, behavior=ex.Behavior.APPLY, *, lease=60.0, conn=None, **fake):  # type: ignore[no-untyped-def]
        fake_executor = ex.FakeExecutor(self.runtime, behavior, **fake)
        return ex.execute(conn or self.executor, action_id, fake_executor, lease_seconds=lease)

    def approve(self, action_id: str, mode=ApprovalMode.LOCAL_SIMULATION) -> None:
        store.approve_action(self.approver, action_id, approved_by="owner@test", reference="ticket-1", mode=mode)

    def step(self, key: str, behavior=ex.Behavior.APPLY, **fake) -> ctl.TickResult:  # type: ignore[no-untyped-def]
        """Approve the open action, execute it with the fake, and let the next tick finalize it."""

        action = str(store.open_action(self.owner, key)["id"])
        self.approve(action)
        self.assertIs(self.run_fake(action, behavior, **fake).status, ex.ExecutionStatus.REPORTED)
        self.assertNotEqual(store.load(self.owner, key).verified_stage, self.action(action)["target_state"],
                            "reported but not finalized: the verified stage has not moved yet")
        return self.tick(key)

    def advance(self, key: str, target: State) -> None:
        while (state := store.load(self.owner, key).state) is not target:
            result = self.tick(key)
            if state is State.VERIFY_100:
                self.assertIs(result.status, ctl.TickStatus.AWAITING_APPROVAL)
                continue
            self.assertIs(result.status, ctl.TickStatus.PROPOSED, result)
            self.assertIs(self.step(key).status, ctl.TickStatus.FINALIZED)

    def promote(self, key: str) -> None:
        exp = store.load(self.owner, key)
        action = store.propose(self.controller, key, ActionKind.PROMOTE,
                               target_runtime=self.planner.target_runtime(exp, State.PROMOTED_AND_VERIFIED),
                               expected_runtime_revision=self.planner.current_revision(exp), proposed_by="owner-request")
        self.approve(action, ApprovalMode.OWNER)
        self.run_fake(action)
        self.assertIs(self.tick(key).status, ctl.TickStatus.FINALIZED)

    def open_kinds(self, key: str) -> list[tuple[str, str]]:
        return [(a["kind"], a["status"]) for a in store.actions(self.owner, key) if a["status"] in store.OPEN]

    # ------------------------------------------------------------------ scenarios
    def test_a_normal_progression_to_promoted(self):
        key = self.offline()
        verified = []
        for target in (State.PREPARED, State.CANARY_10, State.AB_50, State.VERIFY_100):
            self.advance(key, target)
            verified.append(store.load(self.owner, key).verified_stage)
        self.assertEqual(verified, ["PREPARED", "CANARY_10", "AB_50", "VERIFY_100"])   # no stage skipped
        self.advance(key, State.PROMOTION_PENDING_APPROVAL)
        self.assertNotIn("PROMOTE", [a["kind"] for a in store.actions(self.owner, key)])
        self.promote(key)
        exp = store.load(self.owner, key)
        self.assertEqual((exp.state, exp.verified_stage), (State.PROMOTED_AND_VERIFIED, "PROMOTED_AND_VERIFIED"))
        promote = [a for a in store.actions(self.owner, key) if a["kind"] == "PROMOTE"][0]
        self.assertEqual((promote["approval_mode"], promote["status"]), ("owner", "VERIFIED"))
        self.assertEqual(self.runtime.current["candidate_identity_sha256"], exp.definition.candidate.sha256)

    def test_b_hold_and_deadline(self):
        key = self.offline()
        self.advance(key, State.CANARY_10)
        for error in ("TELEMETRY_NOT_INSTRUMENTED", "EMPTY"):
            self.reader.traffic_error = ctl.EvidenceUnavailable(error, "fixture")
            self.assertIs(self.tick(key).status, ctl.TickStatus.HOLD)
        self.reader.traffic_error, self.reader.metric_age = None, 500
        self.assertIs(self.tick(key).status, ctl.TickStatus.HOLD)                # stale
        self.reader.metric_age, self.reader.overrides = 10, {"new_units": {"control": 900, "candidate": 2}}
        self.assertIs(self.tick(key).status, ctl.TickStatus.HOLD)                # insufficient units
        self.assertEqual(self.open_kinds(key), [])
        result = self.tick(key, after=601)
        self.assertEqual((result.status, store.load(self.owner, key).terminal_reason),
                         (ctl.TickStatus.ROLLBACK_PROPOSED, TerminalReason.EVIDENCE_TIMEOUT))

    def test_c_hard_fail_rolls_back_through_the_fake_executor(self):
        key = self.offline()
        self.advance(key, State.CANARY_10)
        forward = self.tick(key).action_id
        self.reader.overrides = {"metrics": {"error_rate": (0.01, 0.09)}}
        result = self.tick(key)
        self.assertEqual((result.status, self.action(forward)["status"]), (ctl.TickStatus.ROLLBACK_PROPOSED, "WITHDRAWN"))
        self.assertEqual(self.action(result.action_id)["target_runtime"], BASELINE)
        self.assertIs(self.step(key).state_after, State.ROLLED_BACK)
        self.assertEqual(self.runtime.current, BASELINE)

    def test_c2_rollback_routing_without_a_healthy_control_is_no_recovery(self):
        """D2: the route back to the control is verified, the control's serving is not → UNKNOWN →
        RECONCILE_REQUIRED; the rollback is never run twice; a reconcile resolves it only once the control serves."""
        key = self.offline()
        self.advance(key, State.CANARY_10)
        self.tick(key)
        self.reader.overrides = {"metrics": {"error_rate": (0.01, 0.09)}}
        rollback = self.tick(key).action_id
        self.approve(rollback)
        health = [local_runtime.ServingHealth(False, "rate_limited", {"status": 429})]
        executor = ServingExecutor(self.runtime, probe=lambda: health[0])
        report = ex.execute(self.executor, rollback, executor, lease_seconds=60)
        self.assertEqual(self.runtime.current, BASELINE)                                # routing really restored
        self.assertEqual((report.readback["conclusive"], report.readback["routing_verified"],
                          report.readback["control_serving"]["problem"]), (False, True, "rate_limited"))
        result = self.tick(key)
        self.assertEqual((result.state_after, self.action(rollback)["status"]), (State.RECONCILE_REQUIRED, "UNKNOWN"))
        with self.assertRaises(ex.ExecutorRefused):                                     # never the same mutation again
            ex.execute(self.executor, rollback, executor, lease_seconds=60)
        for problem in ("timeout", "identity_mismatch", "unavailable"):                 # still not a recovery
            health[0] = local_runtime.ServingHealth(False, problem)
            readback = ex.reconcile_readback(self.controller, rollback, executor)
            self.assertIs(store.reconcile(self.controller, rollback, readback=readback).state, State.RECONCILE_REQUIRED)
        health[0] = local_runtime.ServingHealth(True, "", {"status": 200})
        readback = ex.reconcile_readback(self.controller, rollback, executor)
        self.assertIs(store.reconcile(self.controller, rollback, readback=readback).state, State.ROLLED_BACK)
        self.assertEqual(executor.applied, [self.action(rollback)["execution_id"]])     # applied exactly once

    def test_d_lost_connection_is_reconciled_never_retried(self):
        key = self.offline()
        self.advance(key, State.CANARY_10)
        action = self.tick(key).action_id
        self.approve(action)
        fake = ex.FakeExecutor(self.runtime, ex.Behavior.LOST_AFTER_MUTATION)
        report = ex.execute(self.executor, action, fake, lease_seconds=1)
        self.assertIs(report.status, ex.ExecutionStatus.INTERRUPTED)
        self.assertEqual(self.runtime.current, {"candidate": "deployed", "weights": [50, 50]})   # it did mutate
        self.assertIs(self.tick(key).status, ctl.TickStatus.WAITING_ACTION)                 # still CLAIMED
        time.sleep(1.2)
        self.assertIs(self.tick(key).status, ctl.TickStatus.RECONCILE_REQUIRED)
        self.assertIs(self.tick(key).status, ctl.TickStatus.RECONCILE_REQUIRED)             # no retry
        with self.assertRaises(ex.ExecutorRefused):
            ex.execute(self.executor, action, fake, lease_seconds=60)
        self.assertEqual(fake.applied, [self.action(action)["execution_id"].__str__()])      # applied exactly once
        readback = ex.reconcile_readback(self.controller, action, fake)
        effect = store.reconcile(self.controller, action, readback=readback)
        exp = store.load(self.owner, key)
        self.assertEqual((effect.state, exp.verified_stage), (State.AB_50, "AB_50"))

    def test_d2_crash_before_the_mutation_is_reconciled_as_not_applied(self):
        key = self.offline()
        self.advance(key, State.CANARY_10)
        action = self.tick(key).action_id
        self.approve(action)
        store.claim(self.executor, action, executor_id="executor-crashed", lease_seconds=1)   # then the process dies
        before = dict(self.runtime.current)
        time.sleep(1.2)
        self.assertIs(self.tick(key).status, ctl.TickStatus.RECONCILE_REQUIRED)
        fake = ex.FakeExecutor(self.runtime)
        readback = ex.reconcile_readback(self.controller, action, fake)        # read-only: nothing re-applied
        self.assertEqual((self.runtime.current, fake.applied), (before, []))
        effect = store.reconcile(self.controller, action, readback=readback)
        self.assertEqual((effect.state, self.action(action)["status"]), (State.CANARY_10, "NOT_APPLIED"))

    def test_e_failed_rollback_is_not_rolled_back(self):
        key = self.offline()
        self.advance(key, State.CANARY_10)
        self.reader.overrides = {"metrics": {"error_rate": (0.01, 0.09)}}
        self.tick(key)
        self.assertIs(self.step(key, ex.Behavior.PARTIAL).state_after, State.ROLLBACK_FAILED)
        other = self.offline(experiment_id="ab-ml-second")
        self.runtime = ex.FakeRuntime(dict(BASELINE))
        self.planner = cli.SimulationPlanner(self.runtime)
        self.reader = FakeReader()
        self.advance(other, State.CANARY_10)
        self.reader.overrides = {"metrics": {"error_rate": (0.01, 0.09)}}
        self.tick(other)
        self.assertIs(self.step(other, ex.Behavior.INCONCLUSIVE).state_after, State.RECONCILE_REQUIRED)

    def test_f_restore_and_restore_failure(self):
        for behavior, expected in ((ex.Behavior.APPLY, State.RESTORED_AFTER_ACCEPTANCE),
                                   (ex.Behavior.PARTIAL, State.RESTORE_FAILED)):
            with self.subTest(behavior.value):
                self.runtime = ex.FakeRuntime(dict(BASELINE))
                self.planner, self.reader = cli.SimulationPlanner(self.runtime), FakeReader()
                key = self.offline(experiment_id=f"ab-ml-restore-{behavior.value}".replace("_", "-"))
                self.advance(key, State.PROMOTION_PENDING_APPROVAL)
                self.promote(key)
                restore = store.propose(self.controller, key, ActionKind.RESTORE, target_runtime={},
                                        expected_runtime_revision=dict(self.runtime.current), proposed_by="owner-request")
                with self.assertRaises((store.Conflict, TransitionError)):   # an envelope never approves a restore
                    store.approve_action(self.approver, restore, approved_by="owner@test", reference="t",
                                         mode=ApprovalMode.ENVELOPE)
                self.approve(restore, ApprovalMode.OWNER)
                self.run_fake(restore, behavior)
                self.tick(key)
                exp = store.load(self.owner, key)
                self.assertEqual((exp.state, exp.terminal_reason), (expected, None))

    def test_g_cleanup_by_exposure(self):
        cases = {"NOT_DEPLOYED": ({"weights": [100, 0], "note": "half"}, State.REJECTED, []),
                 "NOT_EXPOSED": ({"candidate": "half", "weights": [100, 0]}, State.REJECTED, [("CLEANUP", "PROPOSED")]),
                 "EXPOSED": ({"candidate": "half", "weights": [90, 10]}, State.ROLLBACK_PENDING, [("ROLLBACK", "PROPOSED")]),
                 "UNKNOWN": (None, State.RECONCILE_REQUIRED, [("PREPARE", "UNKNOWN")])}
        for label, (partial, expected, open_after) in cases.items():
            with self.subTest(label):
                self.runtime = ex.FakeRuntime(dict(BASELINE))
                self.planner, self.reader = cli.SimulationPlanner(self.runtime), FakeReader()
                key = self.offline(experiment_id=f"ab-ml-cleanup-{label.lower().replace('_', '-')}")
                self.assertIs(self.tick(key).status, ctl.TickStatus.PROPOSED)
                behavior = ex.Behavior.INCONCLUSIVE if partial is None else ex.Behavior.PARTIAL
                result = self.step(key, behavior, **({} if partial is None else {"partial_runtime": partial}))
                self.assertEqual((result.state_after, self.open_kinds(key)), (expected, open_after))
                self.assertEqual(store.exposure(self.controller, key).value, label)
                if label == "NOT_EXPOSED":
                    self.assertIs(self.step(key).state_after, State.REJECTED)   # cleanup executed back to baseline
                    self.assertEqual(store.exposure(self.controller, key), store.Exposure.NOT_DEPLOYED)
                elif label != "NOT_DEPLOYED":
                    with self.assertRaises(store.ExposureBlocked):
                        store.propose(self.controller, key, ActionKind.CLEANUP, target_runtime={},
                                      expected_runtime_revision=dict(self.runtime.current), proposed_by="c1")

    def test_h_security_and_concurrency(self):
        key = self.offline()
        self.tick(key)
        action = str(store.open_action(self.owner, key)["id"])
        with self.assertRaises(ex.ExecutorRefused):                         # missing approval
            self.run_fake(action)
        self.approve(action)
        with self.assertRaises(store.Conflict):                             # wrong role: the controller cannot claim
            self.run_fake(action, conn=self.controller)
        results, errors = [], []

        def run(conn) -> None:  # type: ignore[no-untyped-def]
            try:
                results.append(ex.execute(conn, action, ex.FakeExecutor(self.runtime), lease_seconds=60).status)
            except (store.StoreError, ex.ExecutorRefused) as error:
                errors.append(type(error).__name__)

        threads = [threading.Thread(target=run, args=(self.another("ab_executor"),)) for _ in range(3)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual((results, len(errors)), ([ex.ExecutionStatus.REPORTED], 2))   # one owner only
        with self.assertRaises(store.Conflict):                             # duplicate report
            store.report(self.executor, action, executor_id="fake-executor", readback={"conclusive": True})
        self.assertIs(self.tick(key).status, ctl.TickStatus.FINALIZED)
        with self.assertRaises(ex.ExecutorRefused):                         # already VERIFIED: never twice
            self.run_fake(action)
        # Mismatched execution id and invalid readback: UNKNOWN, never VERIFIED.
        canary = self.tick(key).action_id
        self.approve(canary)
        self.run_fake(canary, ex.Behavior.WRONG_EXECUTION_ID)
        self.assertIs(self.tick(key).state_after, State.RECONCILE_REQUIRED)
        self.assertEqual(self.action(canary)["status"], "UNKNOWN")

    def test_h_timeout_is_interrupted_and_reconciled(self):
        key = self.offline()
        action = self.tick(key).action_id
        self.approve(action)
        self.assertIs(self.run_fake(action, ex.Behavior.TIMEOUT, lease=1).status, ex.ExecutionStatus.INTERRUPTED)
        self.assertIs(self.tick(key).status, ctl.TickStatus.RECONCILE_REQUIRED)


@unittest.skipUnless(DSN, "needs AB_PG_TEST_DSN (scripts/ab/pg_local.sh test)")
class CliWorkflowTests(PgCase):
    """The CLI end to end with one DSN per role (credentials only in this process's environment)."""

    def setUp(self) -> None:
        super().setUp()
        parts = urlsplit(DSN)
        host = parts.netloc.rsplit("@", 1)[-1]
        self.env = {cli.ROLES[r]: urlunsplit((parts.scheme, f"ab_{r}:{PgCase.passwords[f'ab_{r}']}@{host}",
                                              f"/{self.database}", "", "")) for r in cli.ROLES}
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.runtime_file = self.tmp / "runtime.json"
        self.runtime_file.write_text(json.dumps({"current": BASELINE}))

    def cli(self, *argv: str, env=None, clock=None) -> dict:  # type: ignore[no-untyped-def]
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = cli.main(list(argv), environ=env or self.env, clock=clock or time.time)
        body = json.loads(out.getvalue() or err.getvalue())
        self.assertEqual(body["simulation"], cli.SIMULATION)
        if code:
            raise AssertionError(body["error"])
        return body

    def file(self, name: str, data) -> str:  # type: ignore[no-untyped-def]
        (self.tmp / name).write_text(json.dumps(data))
        return str(self.tmp / name)

    def test_cli_register_to_prepared_with_role_separation(self):
        key = self.cli("register", self.file("policy.json", policy_doc("ml")))["registered"]
        self.assertEqual(self.cli("tick", key)["tick"], "BLOCKED")                       # policy not approved
        self.assertEqual(self.cli("approve-policy", key, "--by", "owner@test", "--ref", "r1")["approval_mode"],
                         "local_simulation")
        self.cli("baseline", key, self.file("baseline.json", BASELINE))
        exp = store.load(self.owner, key)
        evidence = {"offline_artifacts": {"labelled_eval": {
            "uri": "gs://fixture/eval.json", "sha256": "9" * 64, "verified_sha256": "9" * 64, "labelled": True,
            "rows": 5565, "arm_identity_sha256": {"control": exp.definition.control.sha256,
                                                  "candidate": exp.definition.candidate.sha256},
            "dataset_ref": exp.definition.control.fields["dataset_ref"],
            "metrics": {"pr_auc": {"control": 0.864, "candidate": 0.87}}}}}
        at = exp.policy_approved_at + 300
        no_planner = self.cli("tick", key, "--evidence", self.file("e.json", evidence), clock=lambda: at)
        self.assertEqual((no_planner["tick"], no_planner["decision"]), ("BLOCKED", "PASS"))
        self.assertIn("no runtime planner: proposals are BLOCKED", no_planner["warnings"])
        tick = self.cli("tick", key, "--evidence", str(self.tmp / "e.json"), "--simulate", "--runtime-state",
                        str(self.runtime_file), clock=lambda: at)
        self.assertEqual(tick["tick"], "PROPOSED")
        action = tick["action"]
        wrong = {**self.env, "AB_DSN_EXECUTOR": self.env["AB_DSN_CONTROLLER"]}          # wrong role for execute
        with self.assertRaisesRegex(AssertionError, "must log in as ab_executor"):
            self.cli("execute", action, "--simulate", "--runtime-state", str(self.runtime_file), "--fake", "apply", env=wrong)
        with self.assertRaisesRegex(AssertionError, "ExecutorRefused"):                   # not approved yet
            self.cli("execute", action, "--simulate", "--runtime-state", str(self.runtime_file), "--fake", "apply")
        self.cli("approve-action", action, "--by", "owner@test", "--ref", "t1")
        run = self.cli("execute", action, "--simulate", "--runtime-state", str(self.runtime_file), "--fake", "apply")
        self.assertEqual(run["execution"], "REPORTED")
        shown = self.cli("show", key)
        self.assertEqual((shown["state"], shown["verified_stage"], shown["open_action"]["status"], shown["pending_target"]),
                         ("OFFLINE_EVAL", None, "REPORTED", "PREPARED"))   # reported is not verified
        final = self.cli("finalize", action)
        self.assertEqual((final["state"], final["outcome"]), ("PREPARED", "VERIFIED"))
        shown = self.cli("show", key)
        self.assertEqual((shown["state"], shown["verified_stage"], shown["exposure"], shown["reconciliation_required"]),
                         ("PREPARED", "PREPARED", "NOT_EXPOSED", False))
        self.assertNotIn(PgCase.passwords["ab_controller"], json.dumps(shown))


if __name__ == "__main__":
    unittest.main()
