# AB-4 control-health safety gap — decision and implementation

Status: **D1, D1b, D2 and D3 approved by the owner (2026-11-30), implemented locally (uncommitted) and rehearsed
live from a clean start (AB-4 runbook section 10; AB-3 rerun with the scoped policy).** No
PostgreSQL schema change, no new lifecycle state, no production change. The evidence of the original false PASS
is kept unchanged in `~/ewallet-evidence/ab4/dev-20261130/`.

## 1. The invariant

A stage cannot PASS when a required control or candidate arm has missing, stale, unreliable or unacceptable
operational health evidence.

## 2. The confirmed defect (before the fix)

`ops/abtest/evaluate.py`: `max`/`min` rules read the **candidate only**; a missing control value HOLDed only for
relative comparators; a failing control made `delta_to_control_max`/`ratio_to_control_max` *easier* to pass
(control error 1.0 → negative delta → PASS). The executors verified ROLLBACK by configuration readback only.
Observed for real (AB-4 r1): the control alias was rate-limited on 30/34 CANARY_10 requests and the gate said
PASS; the later ROLLBACK finalized ROLLED_BACK while the control still answered 429. The shared evaluator is used
by AB-3 (ML) too, whose rehearsal policy relied on `error_rate delta_to_control_max`.

## 3. Approved directions

| | Direction |
|---|---|
| D1 | Both control and candidate must satisfy the required operational safety gates before a stage can PASS; extend the existing typed policy/evaluator, no AB-4 evaluator |
| D1b | A control violation with a healthy candidate → HOLD (no forward, no rollback onto the broken arm); a candidate hard FAIL is never suppressed |
| D2 | A verified route back to the control is not, by itself, proof that the service has recovered |
| D3 | Gateway rate limiting is separated from serving errors and HOLDs; it is never read as model quality |

## 4. Implementation (shared contracts)

### D1/D1b — rule scope (`ops/abtest/policy.py`, `ops/abtest/evaluate.py`)

* `Rule.scope` (optional): `candidate` (default — the old meaning), `active_arms` (every arm **serving traffic** in
  the window: weight > 0, or requests served — sticky control conversations at VERIFY_100 count), `all_arms`
  (both arms always: rollback readiness, e.g. `backend_up`).
* Evaluation order: per-arm rules first; a missing or stale value of a required arm → HOLD; a candidate
  violation → the rule's `on_violation`; a **control** violation → HOLD `CONTROL_UNHEALTHY`.
* Relative rules (`delta_to_control_*`, `ratio_to_control_max`) are evaluated only with a valid control
  reference — the control served requests in the window, passed every per-arm rule, and has a finite (for a
  ratio, positive) value; otherwise HOLD `CONTROL_REFERENCE_INVALID` (a zero denominator used to FAIL; it now
  HOLDs as evidence about the reference, not the candidate).
* Policy validation: a relative rule in a traffic stage needs an `active_arms`/`all_arms` rule on the same metric
  (the control's validity bound and the candidate's own absolute gate); relative and derived rules stay
  `candidate`; OFFLINE_EVAL rules stay `candidate` (they compare labelled artifacts).
* Precedence is the existing FAIL > HOLD > PASS. A candidate hard FAIL with an unhealthy control is FAIL → the
  existing ROLLBACK proposal, and the result also carries `CONTROL_UNHEALTHY` (degraded baseline reported).
  A control HOLD past the stage deadline ends in the existing `EVIDENCE_TIMEOUT` → ROLLBACK.
* Hash compatibility: an omitted (or `candidate`) scope is left out of `policy_sha256`, so a policy written
  before scopes keeps its hash and its meaning.

### D2 — rollback verification (`ops/abtest/local_runtime.py`, `ml_local.py`, `llm_local.py`)

`verify_serving(readback, action, probe)`: for a baseline-restoring action (ROLLBACK, RESTORE, CLEANUP) whose
routing readback reached the target with this action's stamp, a serving probe of the control runs; unhealthy →
the readback is reported `conclusive: false` with `routing_verified: true` and `control_serving.problem`. The
existing store semantics then apply: UNKNOWN → RECONCILE_REQUIRED, the action is never executed twice, and a
reconcile re-reads and re-probes; ROLLED_BACK only when routing **and** serving are verified.

* AB-4 probe: one bounded completion (`max_tokens` 1) on the ModelConfig alias through the real authenticated
  gateway (the Coordinator's own path): 200, the control's served model and route `primary`; 429 →
  `rate_limited`, 503 → `unavailable`, 504/timeout → `timeout`, another identity → `identity_mismatch`; plus the
  control backend's scrape fresh and up (`telemetry_unavailable`). A bare `/health` 200 is never enough.
* AB-3 probe: one real prediction through the Fraud API must come from the target's champion version.

### D3 — rate limiting (`nl_intake.py`, `agent_metrics.py`, `llm.py`)

* `rate_limited` = the gateway's **own** 429 (no backend route label on the response: its token/request budget);
  a 429 that a backend route returned is a serving error (`unavailable`).
* `error_rate` counts serving errors only (timeout, unavailable, invalid response, store/other errors);
  `rate_limited_rate` is its own metric (the 429s stay visible); the AB-4 policy holds on it
  (`rate_limited_rate max 0, on_violation HOLD, active_arms`).
* An offline evaluation with any LLM call failure is refused (`OFFLINE_INFRA_ERRORS`, nothing recorded → HOLD).
* `budget-wait --need N` (runbook `budget_wait`): real probes of the aliases, then the tokens left in the current
  refill period (limit read from the running gateway config, usage from the gateway's own token metrics) must
  cover the phase; otherwise wait for the next refill; past `--max-wait` → BLOCKED and nothing is sent.

## 5. Compatibility for AB-3

* AB-3's rehearsal policy (`AB3_ML_AB_RUNBOOK.md` section 3) now scopes `error_rate`/`latency_p95_s` to
  `active_arms` with the **same bounds VERIFY_100 already used** (0.02, 1.0 s — no new numbers), `arm_ready` to
  `all_arms`; `cpu_cores` stays candidate-only. Without the per-arm rules the policy no longer validates.
* Changed outcomes: a degraded control now HOLDs where it used to PASS; a relative rule with no control traffic
  HOLDs (it already did on real telemetry — only fixtures with invented control figures changed); a zero ratio
  denominator HOLDs instead of FAIL; a rollback with a control that cannot serve becomes RECONCILE_REQUIRED.
* Unchanged: offline quality comparisons, candidate-only rules, missing latency → HOLD, the Redis exposure
  UNKNOWN block on cleanup, sticky assignment, PROMOTE/RESTORE (RESTORE additionally needs a serving control).
* The AB-3 evidence of 2026-11-29 was produced before scopes (candidate-only semantics) and is not rewritten.

## 6. Tests

| Matrix item | Test |
|---|---|
| 1 control 100 % 429 | `test_control_health` `test_01`, `test_llm_promql` `test_5` (real Prometheus) |
| 2–3 control missing / stale | `test_02`, `test_03`, `test_llm_promql` `test_4` |
| 4 control above hard bound | `test_04` (HOLD, candidate not blamed) |
| 5 candidate FAIL, control healthy | `test_05` |
| 6 candidate FAIL, control unhealthy | `test_06` (FAIL + `CONTROL_UNHEALTHY`) |
| 7 both healthy | `test_07`, `test_llm_promql` `test_1` |
| 8 relative over degraded control / bad denominator | `test_08`, `test_evaluate` `test_a_degraded_control_never_lets_a_relative_rule_pass` (ml/llm/agent) |
| 9 candidate-scoped quality rule | `test_09` |
| 10–11 VERIFY_100 with / without sticky control | `test_10`, `test_11` |
| 12–13 route restored, control 429 / healthy | `test_llm` `ServingVerificationTests`, `test_executor_cli` `test_c2_…` (PostgreSQL) |
| 14 missing / stale metrics | `test_14`, `test_llm_promql` `test_7`, `test_8` |
| 15 hard candidate regression → rollback | `test_15`, `test_executor_cli` `test_c_…` |
| 16 bounded HOLD deadline | `test_16` |
| D2 interrupted / duplicate / reconcile | `test_c2_…`, `test_h_timeout_is_interrupted_and_reconciled`, `test_h_security_and_concurrency` |
| D3 429 source | `test_ab4_llm_ab` `test_only_the_gateways_own_429_is_rate_limiting`, intake subtests |
| scope contract / hash | `ScopeContractTests` |

The former `expectedFailure` cases are ordinary passing tests; the tests that pinned the unsafe PASS are gone.

Live on real processes (AB-4 clean-start run `runbook-20261130T104407Z`, runbook section 10):

| Direction | Observed |
|---|---|
| D1 | control vLLM stopped while the candidate is healthy → control `error_rate` 1.0, `backend_up` 0 → HOLD `CONTROL_UNHEALTHY`, never PASS |
| D1b | candidate hard FAILs (version mismatch, OOM, backend down) with the control still unhealthy in the window → FAIL → ROLLBACK, `CONTROL_UNHEALTHY` reported alongside |
| D2 | ROLLBACK with the control stopped → `routing_verified` true, `control_serving` 503 → RECONCILE_REQUIRED; re-execute refused; reconcile while down stays UNKNOWN; control back → ROLLED_BACK VERIFIED |
| D3 | 30-request burst → 18 gateway-origin 429s → `rate_limited_rate` 0.51, `error_rate` 0.0 → HOLD; a backend's 429 counted as an error |

An earlier attempt also showed D2 catching a real non-recovery: after the control restarted, its `/health` was 200
but the gateway still could not reach it (a reused Docker address, a local-harness defect since fixed); the probe
kept the rollback RECONCILE_REQUIRED instead of claiming ROLLED_BACK.

## 7. Remaining limitations

* GKE: the chart's Prometheus `vllm` job has no `arm` label, there is no real OOM or GPU-hours source, and the
  AB-6 executor does not exist (runbook section 13).
* The budget period anchor assumes agentgateway refills a bucket every interval from its first use (one
  measurement agreed); a wrong anchor shows up as a real 429, which HOLDs.
* `reconcile` reports state and outcome only; the serving checks of a reconcile are kept in PostgreSQL (a
  follow-up could print them).
* `D1` judges the control by the policy's per-arm rules only; a metric without such a rule is not a control
  health signal (the validation forces one for every relative metric).
