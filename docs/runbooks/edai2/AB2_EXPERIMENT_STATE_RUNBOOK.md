# AB-2 — Durable experiment state, controller and executor contract

Status: **implemented and verified locally (PostgreSQL 17 in a disposable container); not deployed.** No
PostgreSQL instance, controller CronJob, executor or Jenkins identity exists on GKE. Evidence below is local:
PG integration on a laptop, fake telemetry, fake planner, fake executor, fake readback.

## 1. Who does what

| Part | Source | Does | Never does |
|---|---|---|---|
| State machine, policy, evaluator | [state.py](../../../ops/abtest/state.py), [policy.py](../../../ops/abtest/policy.py), [evaluate.py](../../../ops/abtest/evaluate.py) | Legal transitions; owner-approved typed policy; PASS/HOLD/FAIL with reasons | I/O |
| Store | [store.py](../../../ops/abtest/store.py), [001_init.sql](../../../ops/abtest/migrations/001_init.sql) | One transaction per operation; CAS; idempotent proposals; FINALIZE judges readback | Mutate a runtime |
| Controller | [controller.py](../../../ops/abtest/controller.py) | One idempotent tick: evidence → decision → proposal; finalizes **reported** actions | Approve, claim, execute, promote, fabricate readback |
| Approver | role `ab_approver` | Approves a policy or an action (`local_simulation` locally) | Claim or execute |
| Executor | [executor.py](../../../ops/abtest/executor.py) | Claim an **approved** action, mutate once, read back, report | Finalize, move the experiment, retry |
| CLI | [cli.py](../../../ops/abtest/cli.py) | Local simulation of all of the above, one DB role per command | Reach GKE or a non-loopback database |

## 2. Data (six tables, schema `ab`)

`experiments` (state, `verified_stage`, version for CAS, approved policy and its sha256, baseline snapshot) ·
`arm_versions` (immutable arm identities) · `stage_windows` (runtime-verified observation windows) ·
`gate_decisions` (append-only) · `release_actions` (intent, approval, claim, readback, outcome) ·
`artifact_refs` (append-only evidence references). Roles: `ab_owner` (migration), `ab_registrar`,
`ab_approver`, `ab_controller`, `ab_executor`; each writes only its own columns and status moves. State changes
are proven by an action or decision resolved in the same transaction (`pg_current_xact_id()`).

## 3. Lifecycle

```text
REGISTERED → OFFLINE_EVAL → PREPARED → CANARY_10 → AB_50 → VERIFY_100 → PROMOTION_PENDING_APPROVAL → PROMOTED_AND_VERIFIED
FAIL / HOLD past deadline / approval timeout (traffic exposed) → ROLLBACK_PENDING → ROLLED_BACK | ROLLBACK_FAILED
FAIL before traffic → REJECTED (+ CLEANUP only when exposure is NOT_EXPOSED); failed PREPARE → by measured exposure
UNKNOWN outcome or expired claim → RECONCILE_REQUIRED (never retried) → reconcile from a read-only readback
PROMOTED_AND_VERIFIED → owner-approved RESTORE → RESTORED_AFTER_ACCEPTANCE | RESTORE_FAILED
```

Action: `PROPOSED → APPROVED → CLAIMED → REPORTED → VERIFIED | NOT_APPLIED | FAILED_APPLIED | UNKNOWN`;
`PROPOSED/APPROVED → WITHDRAWN` (a FAIL preempts an unclaimed action); `CLAIMED → UNKNOWN` when the fixed lease
expires (no heartbeat). A stage changes only when FINALIZE sees a readback equal to the target **and** stamped
with the action's `execution_id`.

## 4. Gates

- **PASS** proposes the next forward action (never PROMOTE). VERIFY_100 PASS → PROMOTION_PENDING_APPROVAL.
- **HOLD** (missing, stale, malformed or ambiguous evidence; too few *new independent units*; telemetry not
  instrumented) moves nothing; past the window deadline it becomes an EVIDENCE_TIMEOUT rollback.
- **FAIL** (hard rule, attribution leak, budget) rolls back straight to the baseline, or rejects before traffic.
- Prometheus counts must be window-bounded (`$range`) and every value query needs a `timestamp()` companion;
  `$range` in a query is a syntactic check only, not proof the PromQL is right.

## 5. Run it locally

```bash
scripts/ab/pg_local.sh test            # disposable postgres:17 (tmpfs, loopback), all tests/abtest, then removed
uv run --locked --project infra/docker/llm-agent-tooling --group test python -m pytest -q -rs tests/abtest
#   without AB_PG_TEST_DSN: pure-Python tests run, PostgreSQL tests are skipped (as in Jenkins today)
```

CLI (each command needs the DSN of its role; values never printed). Start a database with `pg_local.sh up`,
create one database, apply the migration as the superuser (`store.migrate`), give the `ab_*` roles a login and a
password, and export `AB_DSN_REGISTRAR`, `AB_DSN_APPROVER`, `AB_DSN_CONTROLLER`, `AB_DSN_EXECUTOR`
(`postgresql://ab_<role>:<password>@127.0.0.1:<port>/<db>`). Then:

```bash
python -m ops.abtest.cli register policy.json
python -m ops.abtest.cli approve-policy <key> --by owner@example --ref review-1
python -m ops.abtest.cli baseline <key> baseline.json
python -m ops.abtest.cli accept-rollback-path <key> --uri <evidence> --sha256 <hex> --path-kind operator_handoff
python -m ops.abtest.cli tick <key> --evidence evidence.json --simulate --runtime-state runtime.json
python -m ops.abtest.cli approve-action <action> --by owner@example --ref ticket-1
python -m ops.abtest.cli execute <action> --simulate --runtime-state runtime.json --fake apply   # reports only
python -m ops.abtest.cli tick <key> ...                         # or: finalize <action>
python -m ops.abtest.cli propose <key> --kind PROMOTE --simulate --runtime-state runtime.json    # owner request
python -m ops.abtest.cli reconcile <action> --simulate --runtime-state runtime.json             # UNKNOWN only
python -m ops.abtest.cli show <key>
```

`--fake` is one of `apply, not_applied, partial, inconclusive, wrong_execution_id, lost_after_mutation, timeout`.
Without `--evidence` a tick HOLDs (`TELEMETRY_NOT_INSTRUMENTED`); without `--simulate` proposals are BLOCKED.
Every CLI output carries `"simulation": "LOCAL_SIMULATION"`.

The `--runtime-state` JSON file **is** the simulated runtime: each command loads it, only `execute` writes it
back, and it is never derived from PostgreSQL. Use the same file for every command of one experiment (start it
with `{"current": <baseline snapshot>}`). Another or re-initialised file is another runtime: the fake then sees
a failed precondition, reports that runtime unchanged, and FINALIZE records FAILED_APPLIED (a conservative
rollback), never a false VERIFIED.

## 6. Tests and CI

| Suite | Where | Runs in Jenkins today |
|---|---|---|
| [test_state_policy.py](../../../tests/abtest/test_state_policy.py), [test_evaluate.py](../../../tests/abtest/test_evaluate.py), adapter/guard tests in [test_controller_scenarios.py](../../../tests/abtest/test_controller_scenarios.py) and [test_executor_cli.py](../../../tests/abtest/test_executor_cli.py) | pure Python | Yes, once a build includes component `ab-testing` ([components.json](../../../jenkins/catalog/components.json)) |
| [test_store_pg.py](../../../tests/abtest/test_store_pg.py), controller and executor/CLI scenarios | PostgreSQL 17 | **No**: skipped without `AB_PG_TEST_DSN`; verified only through `pg_local.sh test` |

No Jenkins build has run component `ab-testing` yet.

## 7. Not proven

Real runtime execution, real readback and exposure provenance (counter resets), real telemetry (ML partly
instrumented; LLM and Agent not), real `RuntimePlanner` and offline-artifact reader, production approval
identity (local approvals are `local_simulation`), a production PostgreSQL instance, the controller CronJob,
Jenkins with PostgreSQL integration, anything on GKE. Fake executor results are not release evidence.
