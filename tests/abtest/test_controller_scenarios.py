"""AB-2.3: controller tick scenarios and the Prometheus evidence adapter.

``PrometheusAdapterTests`` are pure Python (a fake HTTP fetch). ``ControllerScenarioTests`` run each tick
against the disposable local PostgreSQL 17 of AB-2.2 (``scripts/ab/pg_local.sh test`` or AB_PG_TEST_DSN), with
a fake evidence reader, a fake runtime planner and fake executor readbacks. None of the fakes is used outside
tests; nothing here reads a real runtime or Prometheus, and GKE is not involved.
"""

from __future__ import annotations

from datetime import datetime, timezone
import threading
import unittest
from urllib.parse import parse_qs, urlsplit

from ops.abtest import controller as ctl
from ops.abtest import store
from ops.abtest.controller import (EvidenceUnavailable, PrometheusEvidenceReader, SeriesQuery, TickStatus,
                                   TrafficQueries)
from ops.abtest.evaluate import OfflineArtifact, Sample, ServedCount, TrafficEvidence, evaluate_traffic
from ops.abtest.state import STAGE_WEIGHTS, Decision, State, TerminalReason
from tests.abtest.test_state_policy import definition
from tests.abtest.test_store_pg import BASELINE, REVISION, PgCase

NOW = 2_000_000_000.0
SHA = "9" * 64


# ------------------------------------------------------------------------------------- fake Prometheus

def vector(*series: tuple[dict, float]) -> dict:
    return {"status": "success", "data": {"resultType": "vector",
                                          "result": [{"metric": m, "value": [NOW, str(v)]} for m, v in series]}}


UNITS, SERVED = "units[300s]", "served[300s]"   # the window ($range) is 300 s in these fixtures
QUERIES = TrafficQueries(
    new_units=SeriesQuery("units[$range]", "units_ts"),
    served=SeriesQuery("served[$range]", "served_ts"),
    version_mismatches=SeriesQuery("mismatch", "mismatch_ts"),
    metrics={"error_rate": SeriesQuery("errors", "errors_ts")},
    usage={"cpu_hours": SeriesQuery("cpu", "cpu_ts")},
)


def prometheus(observed: float = NOW - 10, **overrides) -> dict:
    """A healthy AB_50 window; the instant-query evaluation time is NOW, observations are ``observed``."""

    arms = [({"arm": "control"}, 500), ({"arm": "candidate"}, 500)]
    served = [({"cohort": "new", "assigned_arm": a, "served_arm": a, "fallback": "false"}, 1500) for a in ("control", "candidate")]
    responses = {
        UNITS: vector(*arms), "units_ts": vector(*[(m, observed) for m, _ in arms]),
        SERVED: vector(*served), "served_ts": vector(*[(m, observed) for m, _ in served]),
        "mismatch": vector(({}, 0)), "mismatch_ts": vector(({}, observed)),
        "errors": vector(({"arm": "control"}, 0.01), ({"arm": "candidate"}, 0.012)),
        "errors_ts": vector(({"arm": "control"}, observed), ({"arm": "candidate"}, observed)),
        "cpu": vector(({}, 1.5)), "cpu_ts": vector(({}, observed)),
    }
    responses.update({{"units": UNITS, "served": SERVED}.get(k, k): v for k, v in overrides.items()})
    return responses


def fetcher(responses: dict):  # type: ignore[no-untyped-def]
    def fetch(url: str) -> dict:
        query = parse_qs(urlsplit(url).query)["query"][0]
        return responses[query]
    return fetch


class _Exp:
    """The two fields the Prometheus reader needs from store.Experiment."""

    key = "ab-ml-fraud.r1"
    policy_approved_at = NOW - 3600
    definition = definition("ml")


WINDOW = {"verified_at": datetime.fromtimestamp(NOW - 300, timezone.utc)}


class PrometheusAdapterTests(unittest.TestCase):
    def read(self, responses: dict, queries=QUERIES) -> TrafficEvidence:
        return PrometheusEvidenceReader("http://127.0.0.1:13090", queries, fetcher(responses)).traffic(
            _Exp(), WINDOW, now=NOW)

    def test_contract_is_read_with_observation_times_not_evaluation_times(self):
        ev = self.read(prometheus(observed=NOW - 42))
        self.assertEqual((ev.new_units, ev.version_mismatches, ev.counts_observed_at), ({"control": 500, "candidate": 500},
                                                                                      0, NOW - 42))
        self.assertEqual({s.observed_at for s in ev.metrics["error_rate"].values()} | {ev.usage["cpu_hours"].observed_at},
                         {NOW - 42})   # never the instant-query evaluation time NOW
        self.assertIn(ServedCount("new", "candidate", "candidate", False, 1500), ev.served)

    def test_stale_observations_hold_even_though_the_query_succeeded(self):
        ev = self.read(prometheus(observed=NOW - 500))
        result = evaluate_traffic(definition("ml"), State.AB_50, ev, verified_at=NOW - 300, now=NOW)
        self.assertIs(result.decision, Decision.HOLD)
        self.assertIn("STALE_COUNTS", {r.code for r in result.reasons})

    def test_unusable_telemetry_is_refused_with_a_reason(self):
        cases = {
            "missing labels": ({"units": vector(({"arm": "control"}, 5), ({}, 5))}, "MISSING_LABELS"),
            "ambiguous series": ({"errors": vector(({"arm": "control"}, 0.01), ({"arm": "control"}, 0.2),
                                                   ({"arm": "candidate"}, 0.01))}, "AMBIGUOUS_SERIES"),
            "missing observation time": ({"errors_ts": vector(({"arm": "control"}, NOW - 10))},
                                         "MISSING_OBSERVATION_TIME"),
            "future observation": ({"cpu_ts": vector(({}, NOW + 60))}, "FUTURE_OBSERVATION"),
            "empty": ({"units": vector(), "units_ts": vector()}, "EMPTY"),
            "error response": ({"served": {"status": "error", "error": "bad query"}}, "MALFORMED_RESPONSE"),
            "matrix instead of vector": ({"cpu": {"status": "success", "data": {"resultType": "matrix", "result": []}}},
                                         "MALFORMED_RESPONSE"),
            "non-finite value": ({"cpu": vector(({}, float("nan")))}, "MALFORMED_VALUE"),
            "labels outside the contract": ({"served": vector(({"cohort": "old", "assigned_arm": "control",
                                                                "served_arm": "control", "fallback": "false"}, 9)),
                                             "served_ts": vector(({"cohort": "old", "assigned_arm": "control",
                                                                   "served_arm": "control", "fallback": "false"}, NOW))},
                                            "MALFORMED_LABELS"),
        }
        for label, (overrides, code) in cases.items():
            with self.subTest(label), self.assertRaises(EvidenceUnavailable) as caught:
                self.read(prometheus(**overrides))
            self.assertEqual(caught.exception.code, code, label)
        with self.assertRaises(EvidenceUnavailable) as caught:
            self.read(prometheus(), queries=None)
        self.assertEqual(caught.exception.code, "TELEMETRY_NOT_INSTRUMENTED")

    def test_counts_must_be_bounded_by_the_window(self):
        raw = TrafficQueries(new_units=SeriesQuery("units_total", "units_ts"), served=QUERIES.served,
                             version_mismatches=QUERIES.version_mismatches)
        with self.assertRaises(EvidenceUnavailable) as caught:   # a cumulative counter is not the window's units
            self.read(prometheus(units_total=vector(({"arm": "control"}, 9e6), ({"arm": "candidate"}, 9e6))), queries=raw)
        self.assertEqual(caught.exception.code, "UNBOUNDED_WINDOW")
        seen: list[str] = []
        fetch = fetcher(prometheus())
        PrometheusEvidenceReader("http://p", QUERIES, lambda url: seen.append(url) or fetch(url)).traffic(_Exp(), WINDOW, now=NOW)
        self.assertTrue(any("units%5B300s%5D" in url for url in seen))   # exactly now - verified_at

    def test_a_freshly_scraped_flat_counter_does_not_pass_the_sample_floor(self):
        # The series was scraped 5 s ago (fresh sample), but nothing was assigned in the window.
        flat = prometheus(observed=NOW - 5, units=vector(({"arm": "control"}, 0), ({"arm": "candidate"}, 0)))
        ev = self.read(flat)
        self.assertEqual((ev.new_units, ev.counts_observed_at), ({"control": 0, "candidate": 0}, NOW - 5))
        result = evaluate_traffic(definition("ml"), State.AB_50, ev, verified_at=NOW - 300, now=NOW)
        self.assertIs(result.decision, Decision.HOLD)
        self.assertIn("INSUFFICIENT_SAMPLES", {r.code for r in result.reasons})
        # Many requests do not stand in for units either.
        busy = prometheus(units=vector(({"arm": "control"}, 3), ({"arm": "candidate"}, 3)))
        result = evaluate_traffic(definition("ml"), State.AB_50, self.read(busy), verified_at=NOW - 300, now=NOW)
        self.assertIn("INSUFFICIENT_SAMPLES", {r.code for r in result.reasons})


# ------------------------------------------------------------------------------------- PostgreSQL scenarios

class Planner:
    """Fake runtime planner (tests only)."""

    def target_runtime(self, exp, target):  # type: ignore[no-untyped-def]
        if target is State.PREPARED:
            return {"candidate": "deployed", "weights": [100, 0]}
        return {"weights": list(STAGE_WEIGHTS[target])}

    def current_revision(self, exp):  # type: ignore[no-untyped-def]
        return REVISION


class FakeReader:
    """Fake evidence reader (tests only): healthy by default, every part overridable."""

    def __init__(self) -> None:
        self.offline_error: EvidenceUnavailable | None = None
        self.traffic_error: EvidenceUnavailable | None = None
        self.artifact_arms: dict | None = None
        self.overrides: dict = {}
        self.metric_age = 10.0
        self.started_ago = 3600.0

    def offline_artifacts(self, exp):  # type: ignore[no-untyped-def]
        if self.offline_error:
            raise self.offline_error
        arms = self.artifact_arms or {"control": exp.definition.control.sha256, "candidate": exp.definition.candidate.sha256}
        return {"labelled_eval": OfflineArtifact("labelled_eval", "gs://evidence/ab/eval.json", SHA, SHA, True, 5565, arms,
                                                 exp.definition.control.fields["dataset_ref"],
                                                 {"pr_auc": {"control": 0.864, "candidate": 0.870}})}

    def traffic(self, exp, window, *, now):  # type: ignore[no-untyped-def]
        if self.traffic_error:
            raise self.traffic_error
        stage = State(window["stage"])
        weights = dict(zip(("control", "candidate"), STAGE_WEIGHTS[stage]))
        units = self.overrides.get("new_units", {arm: 10 * w for arm, w in weights.items()})
        default = tuple(ServedCount("new", a, a, False, n * 3) for a, n in units.items() if n)
        if weights["control"] == 0:   # VERIFY_100: the control still serves its sticky conversations (a reference)
            default += (ServedCount("sticky", "control", "control", False, 300),)
        served = self.overrides.get("served", default)
        seen = now - self.metric_age
        values = {"served_version_match": (1, 1), "error_rate": (0.01, 0.012), "latency_p95_s": (0.2, 0.22),
                  "cpu_cores": (1.0, 1.1), **self.overrides.get("metrics", {})}
        metrics = {n: {"control": Sample(c, seen, f"fake://{n}"), "candidate": Sample(v, seen, f"fake://{n}")}
                   for n, (c, v) in values.items()}
        return TrafficEvidence(now - self.started_ago, seen, "fake://assignments", units, served,
                               self.overrides.get("mismatches", 0), metrics, self.overrides.get("usage", {}))


class ControllerScenarioTests(PgCase):
    def setUp(self) -> None:
        super().setUp()
        self.reader, self.planner = FakeReader(), Planner()

    def anchor(self, key: str) -> float:
        window = store.open_window(self.owner, key)
        if window is not None:
            return window["verified_at"].timestamp()
        return store.load(self.owner, key).policy_approved_at

    def tick(self, key: str, *, after: float = 300, conn=None, planner="default", at=None):  # type: ignore[no-untyped-def]
        at = self.anchor(key) + after if at is None else at
        return ctl.tick(conn or self.controller, key, reader=self.reader, controller_id="ab-controller",
                        planner=self.planner if planner == "default" else planner, clock=lambda: at)

    def run_open(self, key: str, *, exposure=(0, 0)) -> ctl.TickResult:
        """Fake executor: approve, claim and report the open action; the next tick finalizes it."""

        action = str(store.open_action(self.owner, key)["id"])
        self.approve_and_claim(action)
        store.report(self.executor, action, executor_id="executor-1", readback=self.readback(action, exposure=exposure))
        result = self.tick(key)
        self.assertIs(result.status, TickStatus.FINALIZED)
        return result

    def drive(self, key: str, target: State) -> None:
        exposures = {State.PREPARED: (0, 0), State.CANARY_10: (10, 25), State.AB_50: (50, 400), State.VERIFY_100: (100, 900)}
        while store.load(self.owner, key).state is not target:
            state = store.load(self.owner, key).state
            result = self.tick(key)
            if state is State.VERIFY_100:
                self.assertIs(result.status, TickStatus.AWAITING_APPROVAL)
                continue
            self.assertIs(result.status, TickStatus.PROPOSED, result)
            self.run_open(key, exposure=exposures[ctl.FORWARD[state][1]])

    def decisions(self, key: str) -> int:
        return self.one("SELECT count(*) FROM ab.gate_decisions WHERE experiment_id = %s", (key,))[0]

    def open_kinds(self, key: str) -> list[tuple[str, str]]:
        return [(a["kind"], a["status"]) for a in store.actions(self.owner, key) if a["status"] in store.OPEN]

    # 1-4 -------------------------------------------------------------------------------- preflight, offline
    def test_01_preflight_blocks(self):
        key = self.registered()
        self.assertEqual(ctl.tick(self.controller, key, reader=self.reader, controller_id="c").status, TickStatus.BLOCKED)
        key2 = self.registered(experiment_id="ab-ml-no-baseline")
        store.approve_policy(self.approver, key2, approved_by="owner@test", reference="r")
        result = self.tick(key2)   # PASS, but PREPARE needs a recorded baseline snapshot
        self.assertEqual((result.status, result.decision), (TickStatus.BLOCKED, Decision.PASS))
        self.assertIn("baseline", result.reasons[0])
        self.assertIs(self.tick(self.offline(experiment_id="ab-ml-no-planner"), planner=None).status, TickStatus.BLOCKED)

    def test_02_offline_pass_proposes_prepare(self):
        key = self.offline()
        result = self.tick(key)
        self.assertEqual((result.status, self.open_kinds(key)), (TickStatus.PROPOSED, [("PREPARE", "PROPOSED")]))

    def test_03_missing_offline_artifact_holds(self):
        key = self.offline()
        self.reader.offline_error = EvidenceUnavailable("NO_ARTIFACT", "the labelled evaluation is not published")
        result = self.tick(key)
        self.assertEqual((result.status, result.decision, self.open_kinds(key)), (TickStatus.HOLD, Decision.HOLD, []))

    def test_04_identity_mismatch_fails_and_rejects_before_traffic(self):
        key = self.offline()
        self.reader.artifact_arms = {"control": "x" * 64, "candidate": "y" * 64}
        result = self.tick(key)
        self.assertEqual((result.status, result.state_after, self.open_kinds(key)), (TickStatus.REJECTED, State.REJECTED, []))

    # 5-8, 28 --------------------------------------------------------------------------------- forward path
    def test_05_08_28_forward_proposals_never_move_the_verified_stage_or_promote(self):
        key = self.offline()
        self.drive(key, State.CANARY_10)
        result = self.tick(key)
        exp = store.load(self.owner, key)
        self.assertEqual((result.status, self.open_kinds(key), exp.state, exp.verified_stage),
                         (TickStatus.PROPOSED, [("SET_WEIGHTS", "PROPOSED")], State.CANARY_10, "CANARY_10"))   # 28
        self.assertEqual(store.open_action(self.owner, key)["target_state"], "AB_50")   # 5
        self.run_open(key, exposure=(50, 300))
        self.assertEqual(store.open_action(self.owner, key), None)
        self.assertEqual(self.tick(key).status, TickStatus.PROPOSED)
        self.assertEqual(store.open_action(self.owner, key)["target_state"], "VERIFY_100")   # 6
        self.run_open(key, exposure=(100, 800))
        result = self.tick(key)
        self.assertEqual((result.status, result.state_after), (TickStatus.AWAITING_APPROVAL, State.PROMOTION_PENDING_APPROVAL))  # 7
        for _ in range(2):
            self.assertIs(self.tick(key, after=60).status, TickStatus.AWAITING_APPROVAL)
        self.assertNotIn("PROMOTE", [a["kind"] for a in store.actions(self.owner, key)])   # 8
        self.assertIs(store.load(self.owner, key).state, State.PROMOTION_PENDING_APPROVAL)

    # 9-14 ------------------------------------------------------------------------------------ evidence
    def hold_codes(self, key: str) -> ctl.TickResult:
        result = self.tick(key)
        self.assertEqual((result.status, result.decision, self.open_kinds(key)), (TickStatus.HOLD, Decision.HOLD, []))
        return result

    def test_09_11_missing_stale_or_insufficient_evidence_holds(self):
        key = self.offline()
        self.drive(key, State.CANARY_10)
        self.reader.traffic_error = EvidenceUnavailable("TELEMETRY_NOT_INSTRUMENTED", "no agent telemetry yet")
        self.assertIn("HOLD:evidence:TELEMETRY_NOT_INSTRUMENTED", self.hold_codes(key).reasons)
        self.reader.traffic_error = None
        self.reader.metric_age = 500
        self.assertTrue(any("STALE" in r for r in self.hold_codes(key).reasons))
        self.reader.metric_age = 10
        self.reader.overrides = {"new_units": {"control": 900, "candidate": 3}}   # many requests, too few units
        self.assertIn("HOLD:evidence:INSUFFICIENT_SAMPLES", self.hold_codes(key).reasons)

    def test_12_sticky_conversations_do_not_fail_verify_100(self):
        key = self.offline()
        self.drive(key, State.VERIFY_100)
        self.reader.overrides = {"new_units": {"control": 0, "candidate": 300},
                                 "served": (ServedCount("new", "candidate", "candidate", False, 900),
                                            ServedCount("sticky", "control", "control", False, 500))}
        self.assertIs(self.tick(key).status, TickStatus.AWAITING_APPROVAL)

    def test_13_new_assignments_leaking_to_a_zero_weight_arm_fail(self):
        key = self.offline()
        self.drive(key, State.VERIFY_100)
        self.reader.overrides = {"new_units": {"control": 4, "candidate": 300}}
        result = self.tick(key)
        self.assertEqual((result.status, result.state_after), (TickStatus.ROLLBACK_PROPOSED, State.ROLLBACK_PENDING))
        self.assertIn("FAIL:attribution:ZERO_WEIGHT_LEAK", result.reasons)

    def test_14_fallback_is_never_a_candidate_success(self):
        key = self.offline()
        self.drive(key, State.AB_50)
        self.reader.overrides = {"served": (ServedCount("new", "control", "control", False, 1500),
                                            ServedCount("new", "candidate", "candidate", False, 1300),
                                            ServedCount("new", "candidate", "control", True, 200))}
        result = self.tick(key)
        self.assertIs(result.status, TickStatus.ROLLBACK_PROPOSED)   # 200 / 1500 fallback > the fixture's 5 %
        self.assertIn("FAIL:fallback:RULE_VIOLATED", result.reasons)

    # 15-18, 22 --------------------------------------------------------------------------------- failure paths
    def test_15_22_hard_fail_preempts_an_unclaimed_forward_action_and_rolls_back_directly(self):
        key = self.offline()
        self.drive(key, State.AB_50)
        self.tick(key)
        forward = store.open_action(self.owner, key)
        store.approve_action(self.approver, str(forward["id"]), approved_by="owner@test", reference="t")
        self.reader.overrides = {"metrics": {"error_rate": (0.01, 0.09)}}
        result = self.tick(key)
        self.assertEqual((result.status, self.action(str(forward["id"]))["status"]), (TickStatus.ROLLBACK_PROPOSED, "WITHDRAWN"))
        rollback = self.action(result.action_id)
        self.assertEqual((rollback["kind"], rollback["target_runtime"], rollback["reason"]), ("ROLLBACK", BASELINE, "HARD_FAIL"))
        self.assertEqual(self.tick(key).status, TickStatus.WAITING_ACTION)   # not executed by the controller
        self.assertIs(store.load(self.owner, key).state, State.ROLLBACK_PENDING)   # never ROLLED_BACK without readback

    def test_pending_forward_action_never_hides_a_hard_fail_or_a_deadline(self):
        """CANARY_10 with SET_WEIGHTS -> AB_50 PROPOSED or APPROVED (unclaimed), then FAIL or deadline, via tick()."""

        cases = {"FAIL, proposed": ("FAIL", False), "FAIL, approved": ("FAIL", True),
                 "deadline, proposed": ("DEADLINE", False), "deadline, approved": ("DEADLINE", True)}
        for index, (label, (trigger, approved)) in enumerate(cases.items()):
            with self.subTest(label):
                self.reader = FakeReader()
                key = self.offline(experiment_id=f"ab-ml-preempt-{index}")
                self.drive(key, State.CANARY_10)
                proposed = self.tick(key)
                self.assertEqual((proposed.status, self.action(proposed.action_id)["target_state"]),
                                 (TickStatus.PROPOSED, "AB_50"))
                if approved:
                    store.approve_action(self.approver, proposed.action_id, approved_by="owner@test", reference="t")
                self.assertIs(self.tick(key).status, TickStatus.WAITING_ACTION)   # PASS again: waits, nothing new
                if trigger == "FAIL":
                    self.reader.overrides = {"metrics": {"error_rate": (0.01, 0.09)}}
                    result, reason = self.tick(key), TerminalReason.HARD_FAIL
                else:
                    self.reader.traffic_error = EvidenceUnavailable("EMPTY", "no samples")
                    result, reason = self.tick(key, after=601), TerminalReason.EVIDENCE_TIMEOUT
                self.assertEqual((result.status, self.action(proposed.action_id)["status"]),
                                 (TickStatus.ROLLBACK_PROPOSED, "WITHDRAWN"))
                rollback = self.action(result.action_id)
                self.assertEqual((rollback["kind"], rollback["status"], rollback["target_runtime"], rollback["reason"]),
                                 ("ROLLBACK", "PROPOSED", BASELINE, reason.value))
                for _ in range(3):   # repeated ticks: no duplicate rollback, no execution, no ROLLED_BACK
                    again = self.tick(key, after=700)
                    self.assertEqual((again.status, again.action_id), (TickStatus.WAITING_ACTION, result.action_id))
                exp = store.load(self.owner, key)
                self.assertEqual((exp.state, exp.verified_stage, exp.terminal_reason),
                                 (State.ROLLBACK_PENDING, "CANARY_10", reason))
                self.assertEqual(self.open_kinds(key), [("ROLLBACK", "PROPOSED")])

    def test_16_hold_past_the_deadline_is_an_evidence_timeout_rollback(self):
        key = self.offline()
        self.drive(key, State.CANARY_10)
        self.reader.traffic_error = EvidenceUnavailable("EMPTY", "no samples")
        result = self.tick(key, after=601)
        self.assertEqual((result.status, store.load(self.owner, key).terminal_reason),
                         (TickStatus.ROLLBACK_PROPOSED, TerminalReason.EVIDENCE_TIMEOUT))

    def test_17_approval_timeout_rolls_back(self):
        key = self.offline()
        self.drive(key, State.PROMOTION_PENDING_APPROVAL)
        result = self.tick(key, after=3601)
        self.assertEqual((result.status, store.load(self.owner, key).terminal_reason),
                         (TickStatus.ROLLBACK_PROPOSED, TerminalReason.APPROVAL_TIMEOUT))
        self.assertEqual(self.open_kinds(key), [("ROLLBACK", "PROPOSED")])

    def test_18_hard_budget_exceedance_fails(self):
        key = self.offline()
        self.drive(key, State.CANARY_10)
        self.reader.started_ago = 90_000   # beyond the fixture's 86 400 s
        result = self.tick(key)
        self.assertEqual((result.status, store.load(self.owner, key).terminal_reason),
                         (TickStatus.ROLLBACK_PROPOSED, TerminalReason.BUDGET_EXHAUSTED))

    # 19-21, 23-24 ----------------------------------------------------------------------------- idempotency
    def test_19_21_repeated_ticks_create_no_duplicate_decisions_or_intents(self):
        key = self.offline()
        self.drive(key, State.CANARY_10)
        first = self.tick(key)
        decisions = self.decisions(key)
        for _ in range(3):
            again = self.tick(key)
            self.assertEqual((again.status, again.action_id), (TickStatus.WAITING_ACTION, first.action_id))
        self.assertEqual(self.open_kinds(key), [("SET_WEIGHTS", "PROPOSED")])   # 21: not overwritten
        self.assertEqual(self.decisions(key), decisions)                         # 19: no decision spam
        self.reader.traffic_error = EvidenceUnavailable("EMPTY", "no samples")
        self.tick(key)
        self.tick(key)
        self.assertEqual(self.decisions(key), decisions + 1)                     # a changed outcome is recorded once
        self.assertEqual(self.open_kinds(key), [("SET_WEIGHTS", "PROPOSED")])   # HOLD invalidates nothing

    def test_20_concurrent_ticks(self):
        key = self.offline()
        self.drive(key, State.CANARY_10)
        conns = [self.another("ab_controller") for _ in range(4)]
        results, errors = [], []
        at = self.anchor(key) + 300   # read once: the threads share no connection

        def run(conn) -> None:  # type: ignore[no-untyped-def]
            try:
                results.append(self.tick(key, conn=conn, at=at))
            except Exception as error:  # noqa: BLE001
                errors.append(error)

        threads = [threading.Thread(target=run, args=(c,)) for c in conns]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(errors, [])
        self.assertEqual(self.open_kinds(key), [("SET_WEIGHTS", "PROPOSED")])
        self.assertEqual(len({r.action_id for r in results}), 1)
        self.reader.overrides = {"metrics": {"error_rate": (0.01, 0.09)}}   # now concurrent FAILs
        results.clear()
        threads = [threading.Thread(target=run, args=(c,)) for c in conns]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(errors, [])
        self.assertEqual(self.open_kinds(key), [("ROLLBACK", "PROPOSED")])
        self.assertTrue({r.status for r in results} <= {TickStatus.ROLLBACK_PROPOSED, TickStatus.STALE,
                                                        TickStatus.WAITING_ACTION})

    def test_23_24_claimed_and_unknown_actions_are_never_retried(self):
        key = self.offline()
        self.drive(key, State.CANARY_10)
        self.tick(key)
        action = str(store.open_action(self.owner, key)["id"])
        self.approve_and_claim(action, lease=1)
        self.reader.overrides = {"metrics": {"error_rate": (0.01, 0.09)}}
        waiting = self.tick(key)   # an in-flight claim is neither evaluated around nor overridden
        self.assertEqual((waiting.status, self.action(action)["status"]), (TickStatus.WAITING_ACTION, "CLAIMED"))
        import time as _time
        _time.sleep(1.2)
        self.assertIs(self.tick(key).status, TickStatus.RECONCILE_REQUIRED)   # lease expired: UNKNOWN
        for _ in range(2):
            self.assertIs(self.tick(key).status, TickStatus.RECONCILE_REQUIRED)
        self.assertEqual([(a["kind"], a["status"]) for a in store.actions(self.owner, key) if a["kind"] == "SET_WEIGHTS"],
                         [("SET_WEIGHTS", "VERIFIED"), ("SET_WEIGHTS", "UNKNOWN")])   # the PREPARED->CANARY one, then this
        self.assertEqual(self.open_kinds(key), [("SET_WEIGHTS", "UNKNOWN")])   # no retry, no rollback guessed

    def test_reported_actions_are_finalized_only_from_their_readback(self):
        key = self.offline()
        self.tick(key)
        action = str(store.open_action(self.owner, key)["id"])
        self.approve_and_claim(action)
        store.report(self.executor, action, executor_id="executor-1", readback=self.readback(action, conclusive=False))
        result = self.tick(key)
        self.assertEqual((result.status, result.state_after), (TickStatus.FINALIZED, State.RECONCILE_REQUIRED))


if __name__ == "__main__":
    unittest.main()
