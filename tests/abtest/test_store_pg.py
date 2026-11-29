"""AB-2.2: durable experiment state on a disposable local PostgreSQL 17 (scripts/ab/pg_local.sh test).

Every test gets a fresh database, applies ops/abtest/migrations/001_init.sql and logs in as the real
ab_registrar / ab_approver / ab_controller / ab_executor roles, so privileges and triggers are exercised in
PostgreSQL itself, not only the Python guards. Readbacks are fakes: nothing here touches a runtime, GKE or a
production database, and approvals are ``local_simulation``.
"""

from __future__ import annotations

import os
import secrets
import threading
import time
import unittest
from unittest import mock
from urllib.parse import urlsplit, urlunsplit
import uuid

try:
    import psycopg2
    from psycopg2.extras import Json
except ImportError:   # pragma: no cover - the tooling environment pins psycopg2-binary
    psycopg2 = None

from ops.abtest import state as st
from ops.abtest import store
from ops.abtest.evaluate import GateResult
from ops.abtest.policy import PolicyError
from ops.abtest.state import ActionKind, ApprovalMode, Decision, State, TerminalReason, TransitionError
from tests.abtest.test_state_policy import policy_doc

DSN = os.environ.get("AB_PG_TEST_DSN", "")
ROLES = ("ab_registrar", "ab_approver", "ab_controller", "ab_executor")
BASELINE = {"fraud_api": {"configmap": "fraud-api-ab", "resource_version": "41"}, "weights": [100, 0]}
REVISION = {"resource_version": "41"}
PATH = {"rollback_path_kind": "operator_handoff", "verified": True}
DENIED, CHECK, CAS = "42501", "23514", "40001"


def _loopback(dsn: str) -> bool:
    return urlsplit(dsn).hostname in {"127.0.0.1", "localhost", "::1"}


def _with_db(dsn: str, database: str, user: str | None = None, password: str | None = None) -> str:
    parts = urlsplit(dsn)
    netloc = parts.netloc.rsplit("@", 1)[-1]
    if user:
        netloc = f"{user}:{password}@{netloc}"
    else:
        netloc = parts.netloc
    return urlunsplit((parts.scheme, netloc, f"/{database}", "", ""))


@unittest.skipUnless(psycopg2 is not None and DSN and _loopback(DSN),
                     "needs AB_PG_TEST_DSN on a loopback address (scripts/ab/pg_local.sh test)")
class PgCase(unittest.TestCase):
    passwords: dict[str, str] = {}

    def setUp(self) -> None:
        self.admin = psycopg2.connect(DSN)
        self.admin.autocommit = True
        self.database = f"ab2_{uuid.uuid4().hex[:12]}"
        with self.admin.cursor() as cur:
            cur.execute(f'CREATE DATABASE "{self.database}"')
        self.owner = psycopg2.connect(_with_db(DSN, self.database))
        store.migrate(self.owner)
        with self.admin.cursor() as cur:
            for role in ROLES:   # credentials are generated per run and never written anywhere
                PgCase.passwords.setdefault(role, secrets.token_hex(16))
                cur.execute(f"ALTER ROLE {role} LOGIN PASSWORD %s", (PgCase.passwords[role],))
        self.conns = {role: self._login(role) for role in ROLES}
        self.registrar, self.approver = self.conns["ab_registrar"], self.conns["ab_approver"]
        self.controller, self.executor = self.conns["ab_controller"], self.conns["ab_executor"]

    def tearDown(self) -> None:
        for conn in self.conns.values():
            conn.close()
        for conn in getattr(self, "extra", []):
            conn.close()
        self.owner.close()
        with self.admin.cursor() as cur:
            cur.execute(f'DROP DATABASE "{self.database}" WITH (FORCE)')
        self.admin.close()

    def _login(self, role: str):  # type: ignore[no-untyped-def]
        return psycopg2.connect(_with_db(DSN, self.database, role, PgCase.passwords[role]))

    def another(self, role: str):  # type: ignore[no-untyped-def]
        conn = self._login(role)
        self.extra = [*getattr(self, "extra", []), conn]
        return conn

    # ------------------------------------------------------------------ helpers

    def sql_refused(self, conn, sql: str, params=(), code: str | None = None) -> str:  # type: ignore[no-untyped-def]
        try:
            with conn, conn.cursor() as cur:
                cur.execute(sql, params)
        except psycopg2.Error as error:
            if code:
                self.assertEqual(error.pgcode, code, error.pgerror)
            return error.pgerror or ""
        self.fail(f"PostgreSQL accepted: {sql}")

    def one(self, sql: str, params=()):  # type: ignore[no-untyped-def]
        with self.owner, self.owner.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()

    def registered(self, kind: str = "ml", experiment_id: str | None = None) -> str:
        doc = policy_doc(kind)
        if experiment_id:
            doc["experiment_id"] = experiment_id
        return store.register(self.registrar, doc)

    def offline(self, kind: str = "ml", experiment_id: str | None = None) -> str:
        key = self.registered(kind, experiment_id)
        store.approve_policy(self.approver, key, approved_by="owner@test", reference="review-local-1")
        store.record_baseline(self.controller, key, BASELINE)
        store.record_artifact(self.controller, key, kind="executor_acceptance", uri="gs://evidence/rollback-accept.json",
                              sha256="a" * 64, produced_by="owner@test", detail=PATH)
        return key

    def gate(self, key: str, stage: State, decision: Decision, *, expired: bool = False,
             reason: TerminalReason | None = None) -> GateResult:
        sha = store.load(self.controller, key).definition.policy_sha256
        if decision is Decision.FAIL and reason is None:
            reason = TerminalReason.HARD_FAIL
        if decision is Decision.HOLD and expired:
            reason = TerminalReason.EVIDENCE_TIMEOUT
        return GateResult(stage, decision, (), expired, reason, sha)

    def readback(self, action_id: str, *, runtime=None, exposure=(0, 0), deployed=True, conclusive=True,
                 stamped=True) -> dict:
        row = self.action(action_id)
        body = {"conclusive": conclusive, "runtime": row["target_runtime"] if runtime is None else runtime}
        if stamped:
            body["execution_id"] = str(row["execution_id"])
        if exposure is not None:
            body["exposure"] = {"candidate_deployed": deployed, "candidate_weight": exposure[0],
                                "candidate_requests": exposure[1]}
        return body

    def promotion_target(self, key: str) -> dict:
        return {"champion": "candidate", "candidate_identity_sha256": store.load(self.owner, key).definition.candidate.sha256}

    def action(self, action_id: str) -> dict:
        return next(a for a in store.actions(self.owner, self.action_key(action_id)) if str(a["id"]) == action_id)

    def action_key(self, action_id: str) -> str:
        return self.one("SELECT experiment_id FROM ab.release_actions WHERE id = %s", (action_id,))[0]

    def approve_and_claim(self, action_id: str, lease: float = 60, mode=ApprovalMode.LOCAL_SIMULATION) -> None:
        store.approve_action(self.approver, action_id, approved_by="owner@test", reference="ticket-1", mode=mode)
        store.claim(self.executor, action_id, executor_id="executor-1", lease_seconds=lease)

    def execute(self, action_id: str, **readback) -> st.Effect:
        self.approve_and_claim(action_id)
        store.report(self.executor, action_id, executor_id="executor-1", readback=self.readback(action_id, **readback))
        return store.finalize(self.controller, action_id)

    def forward(self, key: str, kind: ActionKind, target: dict) -> str:
        return store.propose(self.controller, key, kind, target_runtime=target, expected_runtime_revision=REVISION,
                             proposed_by="controller-1")

    def to_prepared(self, key: str) -> None:
        self.execute(self.forward(key, ActionKind.PREPARE, {"candidate": "deployed", "weights": [100, 0]}))

    def to_state(self, key: str, target: State) -> None:
        self.to_prepared(key)
        for stage, weights, exposure in ((State.CANARY_10, [90, 10], (10, 25)), (State.AB_50, [50, 50], (50, 400)),
                                         (State.VERIFY_100, [0, 100], (100, 900))):
            if store.load(self.owner, key).state is target:
                return
            self.execute(self.forward(key, ActionKind.SET_WEIGHTS, {"weights": weights}), exposure=exposure)
        if target in (State.PROMOTION_PENDING_APPROVAL, State.PROMOTED_AND_VERIFIED):
            store.decide(self.controller, key, self.gate(key, State.VERIFY_100, Decision.PASS), controller_id="c1")
        if target is State.PROMOTED_AND_VERIFIED:
            self.execute(self.forward(key, ActionKind.PROMOTE, self.promotion_target(key)), exposure=(100, 1000))
        self.assertIs(store.load(self.owner, key).state, target)


class SchemaTests(PgCase):
    def test_migration_creates_six_tables_and_matches_the_python_contract(self):
        with self.owner, self.owner.cursor() as cur:
            cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'ab' ORDER BY 1")
            self.assertEqual([r[0] for r in cur.fetchall()], ["arm_versions", "artifact_refs", "experiments",
                                                               "gate_decisions", "release_actions", "stage_windows"])
            for a in State:
                for b in State:
                    cur.execute("SELECT ab.transition_allowed(%s, %s)", (a.value, b.value))
                    self.assertEqual(cur.fetchone()[0], a == b or (a, b) in st.ALLOWED, (a.value, b.value))
            for state in State:
                for kind in ActionKind:
                    target = st.expected_target(state, kind) if kind in st.allowed_action(state) else None
                    for to in State:
                        cur.execute("SELECT ab.action_shape_ok(%s, %s, %s)", (kind.value, state.value, to.value))
                        self.assertEqual(cur.fetchone()[0], to is target, (kind.value, state.value, to.value))


class RegisterTests(PgCase):
    def test_register_valid_and_invalid(self):
        key = self.registered()
        exp = store.load(self.controller, key)
        self.assertEqual((exp.state, exp.version, exp.baseline_snapshot_sha256), (State.REGISTERED, 0, None))
        bad = policy_doc("ml")
        del bad["stages"]["AB_50"]["min_independent_samples"]
        with self.assertRaises(PolicyError):
            store.register(self.registrar, bad)
        values = ("x-ml.r1", "ml", "user_id", 1, None, "s", "0" * 40, "r@test", Json({}), "b" * 64)
        insert = ("INSERT INTO ab.experiments (id, kind, unit, revision, parent_sha256, cohort_salt, source_git_sha, "
                  "created_by, policy_source, policy_sha256, state) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)")
        self.sql_refused(self.registrar, insert, (*values, "CANARY_10"), CHECK)       # not the initial state
        self.sql_refused(self.controller, insert, (*values, "REGISTERED"), DENIED)    # not the registrar
        self.sql_refused(self.registrar, "UPDATE ab.experiments SET state = 'OFFLINE_EVAL', version = 1 WHERE id = %s",
                         (key,), DENIED)

    def test_policy_and_arm_identities_are_immutable(self):
        key = self.offline()
        for conn in (self.registrar, self.controller, self.approver, self.executor):
            self.sql_refused(conn, "UPDATE ab.arm_versions SET identity = '{}'::jsonb WHERE experiment_id = %s", (key,),
                             DENIED)
        self.sql_refused(self.owner, "UPDATE ab.arm_versions SET identity_sha256 = %s WHERE experiment_id = %s",
                         ("c" * 64, key), DENIED)   # even the owner: trigger
        self.sql_refused(self.controller, "UPDATE ab.experiments SET policy_sha256 = %s WHERE id = %s", ("c" * 64, key),
                         DENIED)
        self.sql_refused(self.owner, "UPDATE ab.experiments SET policy_source = '{}'::jsonb, version = version + 1 "
                                     "WHERE id = %s", (key,), CHECK)
        self.sql_refused(self.approver, "UPDATE ab.experiments SET policy_approved_by = 'other@test', version = version + 1 "
                                        "WHERE id = %s", (key,), CHECK)   # an approval is recorded once
        with self.assertRaises(store.StoreError):
            store.record_baseline(self.controller, key, {"other": True})   # the baseline is recorded once


class ApprovalAndDutyTests(PgCase):
    def test_missing_or_self_approval_is_refused(self):
        key = self.registered()
        with self.assertRaises(PolicyError):
            store.approve_policy(self.approver, key, approved_by="registrar@test", reference="r")   # its own author
        self.sql_refused(self.controller, "UPDATE ab.experiments SET state = 'OFFLINE_EVAL', version = version + 1 "
                                          "WHERE id = %s", (key,), CHECK)   # no approval, no OFFLINE_EVAL
        key = self.offline(experiment_id="ab-ml-second")
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed"})
        with self.assertRaises(store.Conflict):
            store.claim(self.executor, prepare, executor_id="e1", lease_seconds=60)   # not approved
        self.sql_refused(self.executor, "UPDATE ab.release_actions SET status = 'CLAIMED', claimed_by = 'e1', "
                         "claim_expires_at = now() + interval '1 minute' WHERE id = %s", (prepare,), CHECK)
        self.sql_refused(self.approver, "UPDATE ab.release_actions SET status = 'APPROVED', approved_by = 'controller-1', "
                         "approved_at = now(), approval_ref = 'x', approval_mode = 'owner' WHERE id = %s", (prepare,), CHECK)

    def test_separation_of_duties_is_enforced_by_postgresql(self):
        key = self.offline()
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed"})
        self.sql_refused(self.controller, "UPDATE ab.release_actions SET approved_by = 'controller-2' WHERE id = %s",
                         (prepare,), DENIED)                            # the controller cannot approve
        store.approve_action(self.approver, prepare, approved_by="owner@test", reference="t")
        self.sql_refused(self.approver, "UPDATE ab.release_actions SET status = 'CLAIMED' WHERE id = %s", (prepare,),
                         DENIED)                                        # the approver cannot execute
        self.sql_refused(self.executor, "UPDATE ab.experiments SET state = 'PREPARED' WHERE id = %s", (key,), DENIED)
        self.sql_refused(self.registrar, "INSERT INTO ab.gate_decisions (experiment_id, stage, decision, deadline_expired, "
                         "reasons, policy_sha256, experiment_version_seen, resulting_state, controller_id) VALUES "
                         "(%s, 'OFFLINE_EVAL', 'PASS', false, '[]', %s, 0, 'OFFLINE_EVAL', 'r')", (key, "a" * 64), DENIED)

    def test_append_only_audit(self):
        key = self.offline()
        store.decide(self.controller, key, self.gate(key, State.OFFLINE_EVAL, Decision.HOLD), controller_id="c1")
        for conn in (self.controller, self.owner):
            for table in ("gate_decisions", "artifact_refs"):
                self.sql_refused(conn, f"UPDATE ab.{table} SET experiment_id = experiment_id", (), DENIED)
                self.sql_refused(conn, f"DELETE FROM ab.{table}", (), DENIED)
        for table in ("gate_decisions", "artifact_refs", "release_actions", "experiments"):
            self.sql_refused(self.owner, f"TRUNCATE ab.{table} CASCADE", (), DENIED)


class TransitionTests(PgCase):
    def test_cas_and_transition_bypass_are_rejected(self):
        key = self.offline()
        self.sql_refused(self.controller, "UPDATE ab.experiments SET state = 'PREPARED' WHERE id = %s", (key,), CAS)
        self.sql_refused(self.controller, "UPDATE ab.experiments SET state = 'AB_50', version = version + 1 WHERE id = %s",
                         (key,), CHECK)                                  # not an allowed transition
        self.sql_refused(self.controller, "UPDATE ab.experiments SET state = 'PREPARED', version = version + 1 "
                         "WHERE id = %s", (key,), CHECK)                 # allowed pair, but no action proof
        decision = store.decide(self.controller, key, self.gate(key, State.OFFLINE_EVAL, Decision.HOLD),
                                controller_id="c1").decision_id
        self.sql_refused(self.controller, "UPDATE ab.experiments SET state = 'REJECTED', terminal_reason = 'HARD_FAIL', "
                         "last_decision_id = %s, version = version + 1 WHERE id = %s", (decision, key), CHECK)   # stale proof
        exp = store.load(self.controller, key)
        self.sql_refused(self.controller, "INSERT INTO ab.release_actions (experiment_id, idempotency_key, kind, from_state, "
                         "target_state, expected_experiment_version, expected_runtime_revision, target_runtime, proposed_by) "
                         "VALUES (%s, 'k', 'PREPARE', 'OFFLINE_EVAL', 'PREPARED', %s, '{}', '{}', 'c1')",
                         (key, exp.version - 1), CAS)                     # stale action
        with self.assertRaises(TransitionError):
            self.forward(key, ActionKind.SET_WEIGHTS, {"weights": [90, 10]})   # no SET_WEIGHTS from OFFLINE_EVAL

    def test_atomic_finalize_updates_action_state_stage_version_and_window_together(self):
        key = self.offline()
        self.to_prepared(key)
        before = store.load(self.owner, key)
        canary = self.forward(key, ActionKind.SET_WEIGHTS, {"weights": [90, 10]})
        effect = self.execute(canary, exposure=(10, 30))
        exp = store.load(self.owner, key)
        self.assertEqual((effect.state, exp.state, exp.verified_stage, exp.version),
                         (State.CANARY_10, State.CANARY_10, "CANARY_10", before.version + 1))
        row = self.action(canary)
        self.assertEqual((row["status"], row["resulting_state"]), ("VERIFIED", "CANARY_10"))
        windows = self.one("SELECT array_agg(stage ORDER BY id), array_agg(closed_at IS NULL ORDER BY id), "
                           "max(opened_by_action::text) FILTER (WHERE closed_at IS NULL) FROM ab.stage_windows "
                           "WHERE experiment_id = %s", (key,))
        self.assertEqual((windows[0], windows[1], windows[2]), (["PREPARED", "CANARY_10"], [False, True], canary))

    def test_failed_finalize_rolls_back_the_whole_transaction(self):
        key = self.offline()
        self.to_prepared(key)
        canary = self.forward(key, ActionKind.SET_WEIGHTS, {"weights": [90, 10]})
        self.approve_and_claim(canary)
        store.report(self.executor, canary, executor_id="executor-1", readback=self.readback(canary, exposure=(10, 1)))
        before = store.load(self.owner, key)
        with mock.patch.object(store, "_open_window", side_effect=RuntimeError("crash after the experiment update")):
            with self.assertRaises(RuntimeError):
                store.finalize(self.controller, canary)
        exp = store.load(self.owner, key)
        self.assertEqual((exp.state, exp.version, exp.verified_stage), (before.state, before.version, before.verified_stage))
        self.assertEqual(self.action(canary)["status"], "REPORTED")
        self.assertEqual(self.one("SELECT count(*) FROM ab.stage_windows WHERE experiment_id = %s AND stage = 'CANARY_10'",
                                  (key,))[0], 0)
        self.assertIs(store.finalize(self.controller, canary).state, State.CANARY_10)   # a retry of FINALIZE works

    def test_promotion_cannot_be_self_granted_through_sql(self):
        key = self.offline()
        self.to_state(key, State.PROMOTION_PENDING_APPROVAL)
        promote = self.forward(key, ActionKind.PROMOTE, self.promotion_target(key))
        self.sql_refused(self.controller, "UPDATE ab.release_actions SET approved_by = 'controller-2', approval_mode = "
                         "'owner', approval_ref = 'x', approved_at = now(), status = 'APPROVED' WHERE id = %s",
                         (promote,), DENIED)
        self.sql_refused(self.controller, "UPDATE ab.release_actions SET status = 'VERIFIED', resulting_state = "
                         "'PROMOTED_AND_VERIFIED', finalized_at = now() WHERE id = %s", (promote,), CHECK)
        self.sql_refused(self.controller, "UPDATE ab.experiments SET state = 'PROMOTED_AND_VERIFIED', "
                         "verified_stage = 'PROMOTED_AND_VERIFIED', last_action_id = %s, version = version + 1 WHERE id = %s",
                         (promote, key), CHECK)
        self.sql_refused(self.approver, "UPDATE ab.release_actions SET status = 'APPROVED', approved_by = 'owner@test', "
                         "approved_at = now(), approval_ref = 'x', approval_mode = 'envelope' WHERE id = %s",
                         (promote,), CHECK)                              # never inside the envelope
        self.sql_refused(self.approver, "UPDATE ab.experiments SET state = 'PROMOTED_AND_VERIFIED', version = version + 1 "
                         "WHERE id = %s", (key,), DENIED)
        self.sql_refused(self.executor, "UPDATE ab.experiments SET state = 'PROMOTED_AND_VERIFIED' WHERE id = %s", (key,),
                         DENIED)
        self.assertIs(store.load(self.owner, key).state, State.PROMOTION_PENDING_APPROVAL)
        self.assertIs(self.execute(promote, exposure=(100, 1000)).state, State.PROMOTED_AND_VERIFIED)   # the approved path


class ConcurrencyTests(PgCase):
    def test_duplicate_proposals_are_one_intent(self):
        key = self.offline()
        first = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed"})
        self.assertEqual(self.forward(key, ActionKind.PREPARE, {"candidate": "deployed"}), first)
        with self.assertRaises(TransitionError):   # another intent while one is open
            self.forward(key, ActionKind.PREPARE, {"candidate": "other"})
        self.assertEqual(len(store.actions(self.owner, key)), 1)

    def test_concurrent_controllers_and_concurrent_finalize(self):
        key = self.offline()
        results, errors = [], []

        def propose(conn) -> None:  # type: ignore[no-untyped-def]
            try:
                results.append(store.propose(conn, key, ActionKind.PREPARE, target_runtime={"candidate": "deployed"},
                                             expected_runtime_revision=REVISION, proposed_by="controller-x"))
            except Exception as error:  # noqa: BLE001
                errors.append(error)

        threads = [threading.Thread(target=propose, args=(self.another("ab_controller"),)) for _ in range(4)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual((len(set(results)), errors), (1, []))
        action = results[0]
        self.approve_and_claim(action)
        store.report(self.executor, action, executor_id="executor-1", readback=self.readback(action))
        outcomes = []

        def finalize(conn) -> None:  # type: ignore[no-untyped-def]
            try:
                outcomes.append(store.finalize(conn, action).state)
            except store.Conflict:
                outcomes.append("conflict")

        threads = [threading.Thread(target=finalize, args=(self.another("ab_controller"),)) for _ in range(3)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(sorted(map(str, outcomes)), sorted([str(State.PREPARED), "conflict", "conflict"]))
        self.assertEqual(store.load(self.owner, key).version, 3)   # approve, baseline, exactly one finalize

    def test_duplicate_report_and_stale_approval(self):
        key = self.offline()
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed"})
        self.approve_and_claim(prepare)
        store.report(self.executor, prepare, executor_id="executor-1", readback=self.readback(prepare))
        with self.assertRaises(store.Conflict):
            store.report(self.executor, prepare, executor_id="executor-1", readback=self.readback(prepare))
        withdrawn = self.offline(experiment_id="ab-ml-second")
        other = self.forward(withdrawn, ActionKind.PREPARE, {"candidate": "deployed"})
        store.withdraw(self.controller, other)
        with self.assertRaises(store.Conflict):
            store.approve_action(self.approver, other, approved_by="owner@test", reference="t")

    def test_hold_with_an_open_action_invalidates_nothing(self):
        key = self.offline()
        self.to_prepared(key)
        canary = self.forward(key, ActionKind.SET_WEIGHTS, {"weights": [90, 10]})
        store.approve_action(self.approver, canary, approved_by="owner@test", reference="t")
        version = store.load(self.owner, key).version
        store.decide(self.controller, key, self.gate(key, State.PREPARED, Decision.HOLD), controller_id="c1")
        self.assertEqual((store.load(self.owner, key).version, self.action(canary)["status"]), (version, "APPROVED"))
        store.claim(self.executor, canary, executor_id="executor-1", lease_seconds=60)   # still claimable


class UnknownOutcomeTests(PgCase):
    def test_lost_executor_makes_the_action_unknown_and_blocks_retry(self):
        key = self.offline()
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed"})
        self.approve_and_claim(prepare, lease=1)
        # The executor mutated part of the runtime, then lost its connection: no report.
        time.sleep(1.2)
        with self.assertRaises(store.Conflict):
            store.report(self.executor, prepare, executor_id="executor-1", readback=self.readback(prepare))   # too late
        self.assertEqual(store.expire_claims(self.controller, key), [prepare])
        exp = store.load(self.owner, key)
        self.assertEqual((exp.state, self.action(prepare)["status"]), (State.RECONCILE_REQUIRED, "UNKNOWN"))
        self.assertIs(store.exposure(self.controller, key), store.Exposure.UNKNOWN)
        with self.assertRaises(store.ExposureBlocked) as blocked:
            store.propose(self.controller, key, ActionKind.CLEANUP, target_runtime={}, expected_runtime_revision=REVISION,
                          proposed_by="c1")
        self.assertEqual(blocked.exception.exposure, "UNKNOWN")
        with self.assertRaises(TransitionError):   # no blind retry of the PREPARE
            self.forward(key, ActionKind.PREPARE, {"candidate": "deployed"})
        with self.assertRaises(store.Conflict):
            store.claim(self.executor, prepare, executor_id="executor-2", lease_seconds=60)
        still = store.reconcile(self.controller, prepare, readback=self.readback(prepare, exposure=None))
        self.assertIs(still.state, State.RECONCILE_REQUIRED)   # no exposure evidence: still unknown, nothing written
        self.assertEqual(len(store.actions(self.owner, key)), 1)
        # A read-only readback proves the partial PREPARE never exposed the candidate: reject, then clean up.
        half = {"candidate": "half-deployed", "weights": [100, 0]}
        effect = store.reconcile(self.controller, prepare, readback=self.readback(prepare, runtime=half))
        self.assertEqual((effect.state, effect.propose), (State.REJECTED, ActionKind.CLEANUP))
        self.assertIs(store.exposure(self.controller, key), store.Exposure.NOT_EXPOSED)
        cleanup = store.propose(self.controller, key, ActionKind.CLEANUP, target_runtime={},
                                expected_runtime_revision=half, proposed_by="c1")
        self.assertIs(self.execute(cleanup).state, State.REJECTED)

    def test_inconclusive_readback_is_unknown_not_a_retry(self):
        key = self.offline()
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed"})
        self.approve_and_claim(prepare)
        store.report(self.executor, prepare, executor_id="executor-1",
                     readback=self.readback(prepare, conclusive=False))
        self.assertIs(store.finalize(self.controller, prepare).state, State.RECONCILE_REQUIRED)
        self.assertEqual(self.action(prepare)["status"], "UNKNOWN")
        with self.assertRaises(TransitionError):
            self.forward(key, ActionKind.PREPARE, {"candidate": "deployed"})


class CleanupTests(PgCase):
    def test_cleanup_when_not_exposed(self):
        key = self.offline()
        self.to_prepared(key)
        self.assertIs(store.exposure(self.controller, key), store.Exposure.NOT_EXPOSED)
        decided = store.decide(self.controller, key, self.gate(key, State.PREPARED, Decision.FAIL), controller_id="c1",
                               current_runtime_revision={"candidate": "deployed", "weights": [100, 0]})
        self.assertEqual((decided.effect.state, decided.cleanup_blocked), (State.REJECTED, None))
        cleanup = self.action(decided.action_id)
        self.assertEqual((cleanup["kind"], cleanup["target_runtime"]), ("CLEANUP", BASELINE))   # back to the baseline
        self.assertIs(self.execute(decided.action_id).state, State.REJECTED)
        self.assertEqual(self.action(decided.action_id)["status"], "VERIFIED")

    def test_cleanup_blocked_when_exposed(self):
        key = self.offline()
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed", "weights": [100, 0]})
        # The PREPARE changed the runtime to something else, and the readback shows candidate traffic.
        effect = self.execute(prepare, runtime={"candidate": "deployed", "weights": [90, 10]}, exposure=(10, 7))
        self.assertIs(effect.state, State.ROLLBACK_PENDING)   # D1: never REJECTED-with-cleanup for an exposed candidate
        self.assertEqual(self.action(prepare)["status"], "FAILED_APPLIED")
        self.assertIs(store.exposure(self.controller, key), store.Exposure.EXPOSED)
        with self.assertRaises(store.ExposureBlocked) as blocked:
            store.propose(self.controller, key, ActionKind.CLEANUP, target_runtime={}, expected_runtime_revision=REVISION,
                          proposed_by="c1")
        self.assertEqual(blocked.exception.exposure, "EXPOSED")

    def test_postgresql_refuses_cleanup_unless_not_exposed(self):
        """Defense in depth: the database guard holds even if the Python store were bypassed."""

        key = self.offline()
        self.to_prepared(key)
        store.decide(self.controller, key, self.gate(key, State.PREPARED, Decision.FAIL), controller_id="c1")
        exp = store.load(self.owner, key)
        self.assertIs(exp.state, State.REJECTED)
        insert = ("INSERT INTO ab.release_actions (experiment_id, idempotency_key, kind, from_state, target_state, "
                  "expected_experiment_version, expected_runtime_revision, target_runtime, proposed_by) "
                  "VALUES (%s, %s, 'CLEANUP', 'REJECTED', 'REJECTED', %s, '{}', '{}', 'c1')")
        # TEST-ONLY: plant exposure evidence that a consistent database cannot reach (triggers disabled for the
        # superuser session only), then check the controller's raw INSERT is still refused.
        for label, exposure in (("exposed", {"candidate_weight": 5, "candidate_requests": 2}), ("unknown", {})):
            with self.subTest(label):
                with self.owner, self.owner.cursor() as cur:
                    cur.execute("SET LOCAL session_replication_role = replica")
                    cur.execute("UPDATE ab.release_actions SET readback = jsonb_set(readback, '{exposure}', %s) "
                                "WHERE experiment_id = %s AND kind = 'PREPARE'", (Json(exposure), key))
                self.assertIs(store.exposure(self.controller, key), store.Exposure(label.upper()))
                message = self.sql_refused(self.controller, insert, (key, f"k-{label}", exp.version), CHECK)
                self.assertIn(f"exposure is {label.upper()}", message)


class RollbackTests(PgCase):
    def test_hard_fail_withdraws_an_unclaimed_forward_action_and_rolls_back_directly(self):
        key = self.offline()
        self.to_state(key, State.AB_50)
        forward = self.forward(key, ActionKind.SET_WEIGHTS, {"weights": [0, 100]})
        store.approve_action(self.approver, forward, approved_by="owner@test", reference="t")
        decided = store.decide(self.controller, key, self.gate(key, State.AB_50, Decision.FAIL), controller_id="c1",
                               current_runtime_revision={"weights": [50, 50]})
        self.assertEqual((decided.withdrawn, self.action(forward)["status"]), (forward, "WITHDRAWN"))
        rollback = self.action(decided.action_id)
        self.assertEqual((rollback["kind"], rollback["target_runtime"], rollback["reason"]),
                         ("ROLLBACK", BASELINE, "HARD_FAIL"))   # straight to the baseline, not to CANARY_10
        effect = self.execute(decided.action_id, exposure=(0, 400))
        exp = store.load(self.owner, key)
        self.assertEqual((effect.state, exp.state, exp.verified_stage, exp.terminal_reason),
                         (State.ROLLED_BACK, State.ROLLED_BACK, "ROLLED_BACK", TerminalReason.HARD_FAIL))

    def test_a_claimed_forward_action_is_never_overridden(self):
        key = self.offline()
        self.to_state(key, State.CANARY_10)
        forward = self.forward(key, ActionKind.SET_WEIGHTS, {"weights": [50, 50]})
        self.approve_and_claim(forward)
        version = store.load(self.owner, key).version
        decided = store.decide(self.controller, key, self.gate(key, State.CANARY_10, Decision.FAIL), controller_id="c1",
                               current_runtime_revision={"weights": [90, 10]})
        self.assertTrue(decided.deferred)
        self.assertEqual((store.load(self.owner, key).state, store.load(self.owner, key).version,
                          self.action(forward)["status"]), (State.CANARY_10, version, "CLAIMED"))

    def test_rollback_failure_unknown_and_return_codes(self):
        key = self.offline()
        self.to_state(key, State.CANARY_10)
        decided = store.decide(self.controller, key, self.gate(key, State.CANARY_10, Decision.FAIL), controller_id="c1",
                               current_runtime_revision={"weights": [90, 10]})
        rollback = decided.action_id
        self.approve_and_claim(rollback)
        # The executor "succeeded" but the readback is not stamped with this action: not ROLLED_BACK.
        store.report(self.executor, rollback, executor_id="executor-1",
                     readback=self.readback(rollback, stamped=False, exposure=(0, 25)))
        self.sql_refused(self.controller, "UPDATE ab.release_actions SET status = 'VERIFIED', resulting_state = "
                         "'ROLLED_BACK', finalized_at = now() WHERE id = %s", (rollback,), CHECK)
        self.assertIs(store.finalize(self.controller, rollback).state, State.RECONCILE_REQUIRED)
        failed = store.reconcile(self.controller, rollback,
                                 readback=self.readback(rollback, runtime={"weights": [70, 30]}, exposure=(30, 40)))
        self.assertIs(failed.state, State.ROLLBACK_FAILED)
        self.assertEqual(store.load(self.owner, key).terminal_reason, TerminalReason.HARD_FAIL)

    def test_restore_failure_is_not_a_rollback_failure(self):
        key = self.offline()
        self.to_state(key, State.PROMOTED_AND_VERIFIED)
        restore = self.forward(key, ActionKind.RESTORE, {})
        self.assertEqual(self.action(restore)["target_runtime"], BASELINE)
        effect = self.execute(restore, runtime={"weights": [30, 70]}, exposure=(70, 50))
        exp = store.load(self.owner, key)
        self.assertEqual((effect.state, exp.state, exp.terminal_reason), (State.RESTORE_FAILED, State.RESTORE_FAILED, None))



class PrepareFailureTests(PgCase):
    """Group A (D1): a PREPARE that changed the runtime unexpectedly goes where its measured exposure says."""

    def failed_prepare(self, *, exposure=(0, 0), deployed=True, conclusive=True):  # type: ignore[no-untyped-def]
        key = self.offline()
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed", "weights": [100, 0]})
        half = {"candidate": "half-deployed", "weights": [100, 0] if exposure == (0, 0) else [90, 10]}
        effect = self.execute(prepare, runtime=half, exposure=exposure, deployed=deployed, conclusive=conclusive)
        return key, prepare, effect

    def open_actions(self, key: str) -> list[dict]:
        return [a for a in store.actions(self.owner, key) if a["status"] in store.OPEN]

    def test_a1_not_deployed_rejects_without_cleanup_or_rollback(self):
        key, prepare, effect = self.failed_prepare(deployed=False)
        self.assertEqual((effect.state, effect.propose), (State.REJECTED, None))
        self.assertEqual((self.action(prepare)["status"], self.open_actions(key)), ("FAILED_APPLIED", []))
        self.assertIs(store.exposure(self.controller, key), store.Exposure.NOT_DEPLOYED)
        with self.assertRaises(store.ExposureBlocked) as blocked:   # no needless cleanup
            store.propose(self.controller, key, ActionKind.CLEANUP, target_runtime={}, expected_runtime_revision=REVISION,
                          proposed_by="c1")
        self.assertEqual(blocked.exception.exposure, "NOT_DEPLOYED")

    def test_a2_not_exposed_rejects_and_proposes_an_approval_gated_cleanup(self):
        key, _, effect = self.failed_prepare()
        self.assertEqual((effect.state, effect.propose), (State.REJECTED, ActionKind.CLEANUP))
        [cleanup] = self.open_actions(key)
        self.assertEqual((cleanup["kind"], cleanup["status"], cleanup["target_runtime"]), ("CLEANUP", "PROPOSED", BASELINE))
        with self.assertRaises(store.Conflict):   # still needs approval
            store.claim(self.executor, str(cleanup["id"]), executor_id="e1", lease_seconds=60)
        self.assertIs(self.execute(str(cleanup["id"]), deployed=False).state, State.REJECTED)
        self.assertIs(store.exposure(self.controller, key), store.Exposure.NOT_DEPLOYED)   # removed

    def test_a3_exposed_rolls_back_directly_to_the_baseline(self):
        key, prepare, effect = self.failed_prepare(exposure=(10, 7))
        exp = store.load(self.owner, key)
        self.assertEqual((effect.state, exp.state, exp.terminal_reason, exp.verified_stage),
                         (State.ROLLBACK_PENDING, State.ROLLBACK_PENDING, TerminalReason.HARD_FAIL, None))
        [rollback] = self.open_actions(key)
        self.assertEqual((rollback["kind"], rollback["target_runtime"], rollback["target_state"]),
                         ("ROLLBACK", BASELINE, "ROLLED_BACK"))
        self.assertEqual(self.one("SELECT count(*) FROM ab.stage_windows WHERE experiment_id = %s AND stage <> 'PREPARED'",
                                  (key,))[0], 0)   # no intermediate traffic stage was ever opened
        with self.assertRaises(store.ExposureBlocked):
            store.propose(self.controller, key, ActionKind.CLEANUP, target_runtime={}, expected_runtime_revision=REVISION,
                          proposed_by="c1")

    def test_a4_unknown_reconciles_and_never_guesses(self):
        key = self.offline()
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed", "weights": [100, 0]})
        effect = self.execute(prepare, conclusive=False)
        self.assertEqual((effect.state, effect.propose), (State.RECONCILE_REQUIRED, None))
        self.assertEqual([a["status"] for a in store.actions(self.owner, key)], ["UNKNOWN"])   # no rollback, no cleanup
        self.assertIs(store.exposure(self.controller, key), store.Exposure.UNKNOWN)   # not assumed EXPOSED
        for kind, target in ((ActionKind.ROLLBACK, {}), (ActionKind.PREPARE, {"candidate": "deployed"})):
            with self.subTest(kind.value), self.assertRaises(TransitionError):
                self.forward(key, kind, target)
        with self.assertRaises(store.ExposureBlocked):
            store.propose(self.controller, key, ActionKind.CLEANUP, target_runtime={}, expected_runtime_revision=REVISION,
                          proposed_by="c1")

    def test_a5_unknown_reconciled_as_exposed_rolls_back(self):
        key = self.offline()
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed", "weights": [100, 0]})
        self.execute(prepare, conclusive=False)
        effect = store.reconcile(self.controller, prepare,
                                 readback=self.readback(prepare, runtime={"weights": [90, 10]}, exposure=(10, 3)))
        self.assertEqual((effect.state, effect.propose), (State.ROLLBACK_PENDING, ActionKind.ROLLBACK))
        [rollback] = [a for a in store.actions(self.owner, key) if a["kind"] == "ROLLBACK"]
        self.assertEqual((rollback["status"], rollback["target_runtime"]), ("PROPOSED", BASELINE))
        with self.assertRaises(store.ExposureBlocked):
            store.propose(self.controller, key, ActionKind.CLEANUP, target_runtime={}, expected_runtime_revision=REVISION,
                          proposed_by="c1")

    def test_a6_rollback_success_needs_a_stamped_baseline_readback(self):
        key, _, _ = self.failed_prepare(exposure=(10, 7))
        [rollback] = self.open_actions(key)
        effect = self.execute(str(rollback["id"]), exposure=(0, 7))   # runtime = baseline, this execution id
        exp = store.load(self.owner, key)
        self.assertEqual((effect.state, exp.state, exp.verified_stage), (State.ROLLED_BACK, State.ROLLED_BACK, "ROLLED_BACK"))
        self.assertEqual(self.action(str(rollback["id"]))["readback"]["runtime"], BASELINE)

    def test_a7_rollback_failure_versus_missing_evidence(self):
        key, _, _ = self.failed_prepare(exposure=(10, 7))
        [rollback] = self.open_actions(key)
        unknown = self.execute(str(rollback["id"]), exposure=None)   # no exposure evidence: not a success, not a failure
        self.assertIs(unknown.state, State.RECONCILE_REQUIRED)
        self.assertEqual(self.action(str(rollback["id"]))["status"], "UNKNOWN")
        failed = store.reconcile(self.controller, str(rollback["id"]),
                                 readback=self.readback(str(rollback["id"]), runtime={"weights": [80, 20]}, exposure=(20, 9)))
        exp = store.load(self.owner, key)
        self.assertEqual((failed.state, exp.state, exp.terminal_reason),
                         (State.ROLLBACK_FAILED, State.ROLLBACK_FAILED, TerminalReason.HARD_FAIL))


class DesiredVersusVerifiedTests(PgCase):
    """Group B (D2): no desired_stage column; action intents and verified state are enough."""

    def test_b1_b2_open_target_and_complete_action_history(self):
        key = self.offline()
        self.to_state(key, State.CANARY_10)
        forward = self.forward(key, ActionKind.SET_WEIGHTS, {"weights": [50, 50]})
        open_row = self.one("SELECT target_state, from_verified_stage FROM ab.release_actions WHERE experiment_id = %s "
                            "AND status = ANY(%s)", (key, list(store.OPEN)))
        self.assertEqual(open_row, ("AB_50", "CANARY_10"))   # the desired stage is the open action's target
        self.assertEqual(store.load(self.owner, key).verified_stage, "CANARY_10")
        self.execute(forward, exposure=(50, 400))
        row = self.action(forward)
        self.assertEqual((row["from_verified_stage"], row["target_state"], row["kind"], row["approved_by"],
                          row["expected_runtime_revision"], row["observed_runtime_revision"], row["status"],
                          row["resulting_verified_stage"]),
                         ("CANARY_10", "AB_50", "SET_WEIGHTS", "owner@test", REVISION, {"weights": [50, 50]}, "VERIFIED",
                          "AB_50"))
        self.assertEqual(row["readback"]["execution_id"], str(row["execution_id"]))
        self.assertEqual(store.load(self.owner, key).verified_stage, row["resulting_verified_stage"])

    def test_b3_unknown_target_is_never_taken_as_verified(self):
        key = self.offline()
        self.to_state(key, State.CANARY_10)
        forward = self.forward(key, ActionKind.SET_WEIGHTS, {"weights": [50, 50]})
        self.execute(forward, conclusive=False)
        row, exp = self.action(forward), store.load(self.owner, key)
        self.assertEqual((row["status"], row["target_state"], row["resulting_verified_stage"]), ("UNKNOWN", "AB_50", "CANARY_10"))
        self.assertEqual((exp.state, exp.verified_stage), (State.RECONCILE_REQUIRED, "CANARY_10"))
        with self.assertRaises(TransitionError):
            self.forward(key, ActionKind.SET_WEIGHTS, {"weights": [0, 100]})

    def test_b4_promotion_provenance(self):
        key = self.offline()
        self.to_state(key, State.PROMOTED_AND_VERIFIED)
        exp = store.load(self.owner, key)
        [promote] = [a for a in store.actions(self.owner, key) if a["kind"] == "PROMOTE"]
        self.assertEqual((promote["status"], promote["approved_by"], promote["approval_mode"]),
                         ("VERIFIED", "owner@test", "local_simulation"))
        self.assertEqual(promote["target_runtime"]["candidate_identity_sha256"], exp.definition.candidate.sha256)
        self.assertEqual(promote["readback"]["runtime"], promote["target_runtime"])   # observed = approved target
        self.assertEqual((exp.state, exp.verified_stage), (State.PROMOTED_AND_VERIFIED, "PROMOTED_AND_VERIFIED"))
        other = self.offline(experiment_id="ab-ml-second")
        self.to_state(other, State.PROMOTION_PENDING_APPROVAL)
        with self.assertRaises(store.StoreError):   # not the registered candidate
            self.forward(other, ActionKind.PROMOTE, {"champion": "candidate", "candidate_identity_sha256": "0" * 64})
        version = store.load(self.owner, other).version
        self.sql_refused(self.controller, "INSERT INTO ab.release_actions (experiment_id, idempotency_key, kind, from_state, "
                         "target_state, expected_experiment_version, expected_runtime_revision, target_runtime, proposed_by) "
                         "VALUES (%s, 'k', 'PROMOTE', 'PROMOTION_PENDING_APPROVAL', 'PROMOTED_AND_VERIFIED', %s, '{}', "
                         "'{\"champion\": \"candidate\"}', 'c1')", (other, version), CHECK)

    def test_b5_a_finalized_action_cannot_be_finalized_again(self):
        key = self.offline()
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed", "weights": [100, 0]})
        self.execute(prepare)
        before = store.load(self.owner, key)
        with self.assertRaises(store.Conflict):
            store.finalize(self.controller, prepare)
        self.sql_refused(self.controller, "UPDATE ab.release_actions SET status = 'FAILED_APPLIED' WHERE id = %s",
                         (prepare,), CHECK)
        after = store.load(self.owner, key)
        self.assertEqual((after.version, after.verified_stage), (before.version, before.verified_stage))


class TransitionProofTests(PgCase):
    """Group C: a state change is proven by an action of the same experiment resolved by the same transaction."""

    def reported(self, key: str) -> str:
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed", "weights": [100, 0]})
        self.approve_and_claim(prepare)
        store.report(self.executor, prepare, executor_id="executor-1", readback=self.readback(prepare))
        return prepare

    def test_c1_proof_from_another_experiment_is_refused(self):
        mine, other = self.offline(), self.offline(experiment_id="ab-ml-second")
        foreign = self.reported(other)
        version = store.load(self.owner, mine).version
        message = self.sql_refused(self.controller,
                                   "UPDATE ab.release_actions SET status = 'VERIFIED', resulting_state = 'PREPARED', "
                                   "resulting_verified_stage = 'PREPARED', finalized_at = now() WHERE id = %s; "
                                   "UPDATE ab.experiments SET state = 'PREPARED', verified_stage = 'PREPARED', "
                                   "last_action_id = %s, version = %s WHERE id = %s",
                                   (foreign, foreign, version + 1, mine), CHECK)
        self.assertIn("of this experiment", message)
        self.assertIs(store.load(self.owner, mine).state, State.OFFLINE_EVAL)

    def test_c2_c5_a_proof_from_an_earlier_transaction_is_refused(self):
        key = self.offline()
        prepare = self.reported(key)
        store.finalize(self.controller, prepare)   # resolved by its own, earlier transaction
        version = store.load(self.owner, key).version
        self.sql_refused(self.controller, "UPDATE ab.experiments SET state = 'ROLLBACK_PENDING', terminal_reason = "
                         "'HARD_FAIL', last_action_id = %s, version = %s WHERE id = %s", (prepare, version + 1, key), CHECK)
        xacts = self.one("SELECT resolved_xact IS NOT NULL, resolved_xact::text <> txid_current()::text "
                         "FROM ab.release_actions WHERE id = %s", (prepare,))
        self.assertEqual(xacts, (True, True))   # bound to the transaction id that resolved it, not a timestamp

    def test_c3_an_unsuitable_outcome_cannot_certify_a_transition(self):
        key = self.offline()
        prepare = self.reported(key)
        version = store.load(self.owner, key).version
        cases = {
            "NOT_APPLIED into PREPARED": ("NOT_APPLIED", "OFFLINE_EVAL", None, "PREPARED", "PREPARED"),
            "FAILED_APPLIED into PREPARED": ("FAILED_APPLIED", "PREPARED", None, "PREPARED", "PREPARED"),
            "VERIFIED but a wrong verified stage": ("VERIFIED", "PREPARED", "PREPARED", "PREPARED", "CANARY_10"),
        }
        for label, (status, resulting, verified, state, exp_verified) in cases.items():
            with self.subTest(label):
                self.sql_refused(self.controller,
                                 "UPDATE ab.release_actions SET status = %s, resulting_state = %s, "
                                 "resulting_verified_stage = %s, finalized_at = now() WHERE id = %s; "
                                 "UPDATE ab.experiments SET state = %s, verified_stage = %s, last_action_id = %s, "
                                 "version = %s WHERE id = %s",
                                 (status, resulting, verified, prepare, state, exp_verified, prepare, version + 1, key))
        self.assertEqual(self.action(prepare)["status"], "REPORTED")

    def test_c3_a_failed_exposed_prepare_cannot_be_rejected_by_hand(self):
        key = self.offline()
        prepare = self.forward(key, ActionKind.PREPARE, {"candidate": "deployed", "weights": [100, 0]})
        self.approve_and_claim(prepare)
        store.report(self.executor, prepare, executor_id="executor-1",
                     readback=self.readback(prepare, runtime={"weights": [90, 10]}, exposure=(10, 4)))
        version = store.load(self.owner, key).version
        message = self.sql_refused(self.controller,
                                   "UPDATE ab.release_actions SET status = 'FAILED_APPLIED', resulting_state = 'REJECTED', "
                                   "finalized_at = now() WHERE id = %s; "
                                   "UPDATE ab.experiments SET state = 'REJECTED', terminal_reason = 'HARD_FAIL', "
                                   "last_action_id = %s, version = %s WHERE id = %s",
                                   (prepare, prepare, version + 1, key), CHECK)
        self.assertIn("exposure EXPOSED", message)
        self.assertIs(store.finalize(self.controller, prepare).state, State.ROLLBACK_PENDING)   # the store's path

    def test_c4_no_role_moves_an_experiment_by_hand(self):
        key = self.offline()
        for conn, code in ((self.registrar, DENIED), (self.approver, DENIED), (self.executor, DENIED),
                           (self.controller, CHECK)):
            with self.subTest(conn.info.user):
                self.sql_refused(conn, "UPDATE ab.experiments SET state = 'PREPARED', verified_stage = 'PREPARED', "
                                       "version = version + 1 WHERE id = %s", (key,), code)
        self.assertIs(store.load(self.owner, key).state, State.OFFLINE_EVAL)

if __name__ == "__main__":
    unittest.main()
