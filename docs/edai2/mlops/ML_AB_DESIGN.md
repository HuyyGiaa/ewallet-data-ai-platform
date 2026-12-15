# ML Model A/B Testing and Promotion

**Scope.** This report covers the online experiment between two fraud models
trained in the same pipeline run: **RF v4** (random forest, control) and
**HGB v5** (histogram gradient boosting, candidate). It describes:

- how traffic is assigned and routed;
- how stages advance or stop;
- what the experiment showed;
- how HGB v5 was promoted to production.

The training run and the models are described in
[ML_PIPELINE_SERVING.md](ML_PIPELINE_SERVING.md).

Six episodes are reported separately and must not be merged:

| # | Episode | Date (UTC) | Outcome | Section |
|---|---|---|---|---|
| 1 | **P4 first attempt** (integrated campaign) | 2026-12-07, before the cluster slept at 09:46:55Z | CANARY 90/10 **HOLD** (`CANDIDATE_SAMPLE_BELOW_FLOOR`); router returned to 100/0; AB not run | §6.2 |
| 2 | **P4 closure: CANARY and AB** | 2026-12-07 10:56–11:41 | CANARY 90/10 **ADVANCE**, AB 50/50 **ADVANCE**, then `PROMOTION_PENDING_OWNER`; serving returned to RF 100/0 | §6.3 |
| 3 | **P5 rollback drill and failed attempt** | 2026-12-07 12:56–12:57 | Deliberate rollback drill (C5), then attempt 1 (C6) failed its gate (596/600) and was **rolled back automatically** to the snapshot | §6.4 |
| 4 | **P5 successful promotion** | 2026-12-07 13:05–13:12 | Owner-approved retry: gate 600/600 HGB v5, alias `production=5`, status `PROMOTED` | §6.4 |
| 5 | **2026-12-08 production scoring acceptance** | 2026-12-08 09:29–09:36 | 600 requests through the unchanged production route (HGB 100 %). **Not an A/B rerun** | §6.5 |
| 6 | **Isolated RF/HGB A/B on GKE** (`ml-ab-rf-hgb-iso-20261209`) | 2026-12-08 19:07–19:38 | Separate experiment Fraud API beside production: CANARY 90/10 **ADVANCE**, AB 50/50 **ADVANCE**, then `PROMOTION_PENDING_OWNER`; no promotion; production untouched | §6.6 |

**Current production baseline** (read back 2026-12-08 at 19:4xZ, after episode 6 and before the cluster slept):

- router `fraud-production`: `hgb-champion` to HGB v5 at weight 100, and
  `rf-standby` to RF v4 at weight 0 (Ready);
- MLflow alias `production=5` (with `candidate=1`, `challenger=3`);
- Fraud API revision 17, image `fraud-api@sha256:6a69e413…` (telemetry-only change of 2026-12-08; rollback target revision 16, `dbaf8b70…`);
- `promote_production status` = `PROMOTED`.

The following are stated once and hold throughout:

- **P4 (2026-12-07) ran on the production Fraud API.** Each stage overwrote
  the production router (§2.5). Its Grafana series expired with the 24 h
  retention and no screenshot of those stages exists.
- **Episode 6 (2026-12-08) is isolated.** A second Fraud API with its own router
  served the experiment; the production router, alias and Fraud API were not
  changed (§2.5, §6.6). Its Grafana captures (Figures AB-3, AB-4) come from the
  exported Prometheus data of that run.
- **Synthetic traffic.** Both A/B campaigns used bounded synthetic requests from
  an in-cluster runner over canonical entities, not live customer traffic.

## Contents

1. [Architecture](#1-architecture)
2. [Implementation](#2-implementation)
3. [Lifecycle and orchestration](#3-lifecycle-and-orchestration)
4. [Validation methodology](#4-validation-methodology)
5. [Experimental setup](#5-experimental-setup)
6. [Results and analysis](#6-results-and-analysis)
7. [Observability and telemetry](#7-observability-and-telemetry)
8. [Known limitations](#8-known-limitations)
9. [Evidence index and references](#9-evidence-index-and-references)

---

## 1. Architecture

KServe runs in Standard mode, which has no traffic split of its own. The Fraud
API therefore routes between two InferenceServices. No service mesh or new
gateway is involved.

```mermaid
flowchart LR
    C["Client<br/>(user_id, transaction)"] --> API["Fraud API<br/>ml-platform/fraud-api (rev 17)"]
    CM[("ConfigMap fraud-api-ab (one per Fraud API)<br/>2026-12-08: fraud-production / p5-production-1")] -.->|"mounted at<br/>EWALLET_AB_CONFIG_PATH"| API
    P4[["P4 configs ml-ab-rf-hgb / p4-rf-hgb-1<br/>rf-control 90 or 50, hgb-candidate 10 or 50<br/>(applied 2026-12-07, historical)"]] -.->|"ml_ab.sh stage /<br/>promote_production:<br/>overwrite + Fraud API restart"| CM
    API -->|"Feast online read"| R[("Redis DB 0")]
    API -->|"bucket = sha256(experiment, salt, user_id)"| RT{"router"}
    RT -->|"hgb-champion, weight 100"| HGB["fraud-detector-hgb<br/>HGB v5 (bf71e124…)"]
    RT -->|"rf-standby, weight 0 (Ready)"| RF["fraud-detector-rf<br/>RF v4 (b7d1ee55…)"]
    API --> T["OTel metrics<br/>fraud_ab_* by arm, version, fallback"]
    X["Experiment client<br/>(episode 6, temporary)"] --> EXP["Fraud API experiment<br/>ml-platform/fraud-api-exp<br/>(same image, own pod label)"]
    ECM[("ConfigMap fraud-api-exp-ab<br/>ml-ab-rf-hgb-iso-20261209<br/>rf-control 90 or 50 / hgb-candidate 10 or 50")] -.-> EXP
    EXP --> R
    EXP --> HGB
    EXP --> RF
```

*Figure AB-A — Routing as deployed on 2026-12-08, drawn for this report. Solid
edges are the live request path. The two arms have existed since P3; their
names and weights come from the mounted ConfigMap. The P4 experiment configs
are shown as historical inputs: every stage overwrote this same production
ConfigMap and restarted the Fraud API (§2.5). The lower part is the isolated
experiment of episode 6: a temporary Deployment `fraud-api-exp` with its own
ConfigMap, reading the same Redis and predictors; it existed only during the
run and was deleted afterwards. The legacy design (v1 against an unregistered v2, local only) is in
§6.1.*

| Rule | Value |
|---|---|
| Assignment unit | `user_id`; a user's repeated requests stay on one arm |
| Assignment | `sha256(experiment, salt, user_id)` gives a bucket in [0, 100); arm by cumulative weight |
| Attribution | `served_arm` and `model_version` come from the backend response; a response with an unexpected version is rejected (version leak) |
| Candidate failure | Falls back to the control, sets `fallback: true`, counts `fraud_ab_candidate_failures_total` |
| Control failure | The request fails; the candidate never covers for the control |
| No config | Without `EWALLET_AB_CONFIG_PATH` the API keeps its single-model path |

## 2. Implementation

### 2.1 Router

| Module | Role |
|---|---|
| [`ab_router.py`](../../../ai_platform/inference/ab_router.py) | Loads `ABExperimentConfig`, routes, enforces version attribution and fallback |
| [`ab_assignment.py`](../../../ai_platform/inference/ab_assignment.py) | Deterministic hash assignment |
| [`ab_telemetry.py`](../../../ai_platform/inference/ab_telemetry.py) | Per-arm counters and histograms |

### 2.2 Stage tooling: apply, observe, decide

[`ml_ab_stage.py`](../../../ops/experiments/ml_ab_stage.py) provides three
offline functions. It has no cluster access:

- **`render`** writes the router configuration for one stage and pins both model
  versions from the `publish-ab-pair` evidence (`ab_pair.json`).
- **`observe`** turns the per-request log into per-arm counts and attaches the
  pair's offline labelled test metrics. The log records the assigned arm, served
  arm, model version, fallback and status.
- **`decide`** evaluates the policy gates on the observation and returns
  `ADVANCE`, `HOLD` or `FAIL` with the next stage. It never promotes.

The responsibilities are split across separate commands. None of them runs
another automatically:

| Step | Command | What it does |
|---|---|---|
| Apply a stage | [`ml_ab.sh stage <STAGE>`](../../../scripts/experiments/ml_ab.sh) | Renders the routing configuration for the requested stage (via `ml_ab_stage render`), writes it to the ConfigMap `fraud-api-ab`, restarts the Fraud API and waits for the rollout. It does not compute observations or decisions |
| Send traffic | [`ml_ab_traffic.py`](../../../ops/experiments/ml_ab_traffic.py) | Sends requests and writes the per-request records |
| Observe | `python -m ops.experiments.ml_ab_stage observe` | Computes the per-arm observation from the actual request records |
| Decide | `python -m ops.experiments.ml_ab_stage decide` | Applies the approved policy gates; `ADVANCE`, `HOLD` or `FAIL` |
| Promote | [`promote_production.py`](../../../ops/mlops/promote_production.py) | Separate owner-gated operation (§2.4); never called by `decide` |

The operator runs the next `ml_ab.sh stage` only after reading the decision.
Traffic comes from
[`ml_ab_traffic.py`](../../../ops/experiments/ml_ab_traffic.py), which runs in a
temporary in-cluster pod
([`ml_ab_incluster.sh`](../../../scripts/experiments/ml_ab_incluster.sh)) over
canonical entities ([`fraud_entities.py`](../../../ops/experiments/fraud_entities.py)).

### 2.3 Stage policy

[`ml-ab-rf-hgb-stage-policy.json`](../../../configs/mlops/ml-ab-rf-hgb-stage-policy.json)
is committed as `PROPOSED`. The P4 campaign used an approved copy with the
numbers unchanged
([`p4-closure-policy-campaign-approved.json`](../../evidence/edai2/ml_ab/p4-p5-20261207/raw/p4-closure-policy-campaign-approved.json)).
An unapproved policy never advances a stage.

| Gate | Threshold |
|---|---|
| Offline non-inferiority | HGB − RF PR-AUC ≥ −0.01; Recall@1%FPR ≥ −0.02 (same held-out test set) |
| Version mismatches | 0 |
| Candidate failure rate | ≤ 1 % |
| Control error rate | ≤ 1 % |
| Candidate p95 − control p95 | ≤ 0.1 s |
| Candidate sample floor | CANARY 1,000 requests; AB 5,000; VERIFY100 5,000 |
| VERIFY100 | Disabled |

Quality comes **only** from the offline labelled evaluation. Routed traffic has
no labels and gives health, attribution and latency only.

### 2.4 Promotion tool

[`promote_production.py`](../../../ops/mlops/promote_production.py) is the owner
tool. Production is decided by the router ConfigMap, not by the MLflow alias,
because the models are baked into the images. Every mutating command needs
`PROMOTION_APPROVED=yes` and an approval reference:

1. **`snapshot`** records the live router config, Deployment, arm images and
   aliases, once.
2. **`route`** puts the champion at 100 and the standby at 0 (Ready). It
   verifies the champion's MLflow run, version, tags and running image digest
   against its bake record.
3. **Traffic gate.** Every request must be HTTP 200, assigned to and served by
   the champion at its version, with no fallback.
4. **`alias`** sets `production=<version>` and reads it back, only after a
   passed gate.
5. **`rollback`** restores the snapshot router and alias. If `production` did
   not exist in the snapshot, the alias is deleted rather than set to the old
   version. The snapshot was taken before P5, so today `rollback` is a
   deliberate demotion to RF v4 that deletes `production`, not a recovery of
   HGB v5 (§3.2).

Any failure inside `route` or `alias` rolls back to the snapshot before exiting.

### 2.5 Isolation

**Production stages (P4, historical).** There is one router per Fraud API, and
one Fraud API serves production. Each `ml_ab.sh stage` therefore:

- **overwrites the production ConfigMap** `fraud-api-ab`;
- **restarts** `fraud-api`;
- stops the `fraud-production` configuration for the duration of the stage.

`promote_production` also classifies "CANARY config with `production=5`" as
`UNEXPECTED`, and its `rollback` would delete the production alias, so it cannot
be used to return from a rerun (§3.2). The read-only audit of 2026-12-08
therefore concluded `AB_RERUN_BLOCKED_NO_ISOLATION`, and `ml_ab.sh stage` must
not be run against production again.

**Isolated experiment (implemented 2026-12-08, commit `63775196`).**
[`ml_ab_isolated.py`](../../../ops/experiments/ml_ab_isolated.py) and
[`ml_ab_isolated.sh`](../../../scripts/experiments/ml_ab_isolated.sh) run the
experiment beside production:

| Object | Isolated experiment | Production (never written) |
|---|---|---|
| Deployment | `fraud-api-exp`, rendered from the live production spec (same image, Feast registry, Redis read path) | `fraud-api` |
| Pod label | `app.kubernetes.io/name=fraud-api-exp`: not selected by the production Service, metrics Service or KEDA ScaledObject | `app.kubernetes.io/name=fraud-api` |
| Router ConfigMap | `fraud-api-exp-ab` | `fraud-api-ab` (`fraud-production`) |
| Network access | Additive, experiment-owned NetworkPolicies to Redis and the RF/HGB predictors | Unchanged |
| Metrics | Prometheus job `fraud-api-exp-pods` | `fraud-api-pods` |
| Lifecycle | Every object labelled `ewallet.io/temporary=ml-ab-isolated`; `down` deletes by that label | — |

`ml_ab_isolated.py check` refuses to apply the manifests unless they name none
of the production objects; the shell wrapper passes it the live production
router and stops if the production Deployment generation changes during `up`,
`stage` or `down`. The full production state was read back after `down` (§6.6). A
stage change restarts only `fraud-api-exp`. The production route kept serving
`fraud-production` throughout episode 6.

## 3. Lifecycle and orchestration

### 3.1 Stage lifecycle

```text
BASELINE 100/0 ──► CANARY 90/10 ──► AB 50/50 ──► [VERIFY100 0/100: disabled] ──► PROMOTION_PENDING_OWNER
      ▲                 │ HOLD: stay      │ HOLD: stay
      └──── ROLLBACK ◄──┴── FAIL ─────────┘
PROMOTION_PENDING_OWNER ──(owner)──► promote_production: snapshot → route → gate → alias  (rollback on failure)

Each stage arrow is one operator cycle:
  ml_ab.sh stage <next>  →  traffic  →  ml_ab_stage observe  →  ml_ab_stage decide  →  operator reads the decision
```

The states and transitions are the decision vocabulary of `ml_ab_stage decide`.
The transitions are carried out by the operator, who applies the next stage
with `ml_ab.sh stage`; applying a stage never runs `observe` or `decide`.
`ml_ab_stage` never promotes. Promotion is a separate owner decision, executed
with a separate tool.

### 3.2 Executed rollbacks and recovery of the current production state

The rollbacks that were **executed** all ran on 2026-12-07, against states that
no longer exist:

| Rollback | When | From / to | Evidence |
|---|---|---|---|
| P4 first attempt, return to 100/0 | before 09:46:55Z | CANARY 90/10 to BASELINE (RF 100) | §6.2 |
| P4 closure, return to BASELINE (`ml_ab.sh stage BASELINE`) | after AB (closure ended 11:41Z), rev 11 | AB 50/50 to BASELINE; no `production` alias existed yet | §6.3 |
| P5 C5 rollback drill (deliberate) | 12:56Z, rev 13 | PROMOTED to snapshot: RF 100/0, `production` deleted; 600/600 RF v4 | §6.4, [`p5-C5-rollback-summary.json`](../../evidence/edai2/ml_ab/p4-p5-20261207/raw/p5-C5-rollback-summary.json) |
| P5 C6 attempt 1, automatic | 12:57Z, rev 15 | failed gate, back to the snapshot; alias refused | §6.4 |

None of these is a safe procedure for the **current** state (HGB v5 100 %,
`production=5`). The table below is from the code
([`promote_production.py`](../../../ops/mlops/promote_production.py) `classify`,
`route`, `rollback`) and the read-only isolation audit of 2026-12-08:

| Command today | Result |
|---|---|
| `promote_production rollback` | Restores the pre-P5 snapshot: RF v4 at 100 % and the `production` alias **deleted**. A deliberate demotion, not a recovery |
| `ml_ab.sh stage CANARY` / `AB` (P4 configs) | Router no longer matches the snapshot or the target gives `UNEXPECTED`; `route` refuses and the only tool exit is the demoting `rollback` |
| `ml_ab.sh stage BASELINE` | Router equals the pre-P5 snapshot while `production=5` gives `ALIAS_ONLY`: RF serves 100 % although the alias names v5. An inconsistent state, not a recovery |
| `ml_ab.sh split rollback-100-0` | Legacy v1/v2 configuration gives `UNEXPECTED` |

None of these commands may be used as a recovery: each leaves the routing and
the MLflow aliases inconsistent, or demotes the champion.

**What the scripts can do today.**

- `ml_ab.sh` applies only the P4 stages (`stage`) and the legacy configurations
  in `configs/experiments/ml-ab/` (`split`). It has **no supported command** to
  apply the production configuration. `apply_config` is an internal shell
  function of the script, not a subcommand.
- `promote_production route` applies the production target only from the
  states `BASELINE` or `ALIAS_ONLY`, and refuses `UNEXPECTED`. It was executed
  from `BASELINE` (C2 and the C6 retry), never from `ALIAS_ONLY`.

**Recovery of the current baseline: PENDING, not implemented or tested.** The
isolation audit of 2026-12-08 outlines the steps a recovery would need:

1. restore the byte-identical production configuration
   (`ml-promotion/20261207/C6-retry/production-config.json`);
2. send a warm-up of 20 users, not counted;
3. run a 600/600 gate (HTTP 200, `hgb-champion`, v5, no fallback);
4. confirm `promote_production status` = `PROMOTED`.

There is no supported, tested command for step 1. Until one exists, an
accidental router change is handled by stopping and asking the owner. Do not
run `promote_production rollback`, which deletes the production alias, or the
legacy commands above.

## 4. Validation methodology

Each stage is judged on its own request log:

- **Assignment.** The observed per-user arm shares against the configured
  weights, with χ² against the 0.1 % critical value 10.828 (1 d.f.).
- **Stickiness.** The number of users seen on more than one arm (non-sticky)
  must be 0.
- **Attribution.** Every response's `model_version` must match its served arm
  (version leaks 0). Fallbacks are counted separately.
- **Health.** Failure rates and p95 per arm against the policy.
- **Quality.** Offline non-inferiority on the shared held-out test set.
- **Sample floor.** Candidate requests ≥ the stage floor.
- **Served = offline (P3/P5).** A Delta oracle independently reads canonical
  Delta for the served entities, scores the rows with the baked model, and
  compares both the feature values and the scores.

Counts from the request logs are authoritative. In episode 6 the Prometheus
counts were also required to equal the request log exactly, per assigned arm,
served arm, model version, fallback and outcome
([`metrics_reconcile.py`](../../../ops/experiments/metrics_reconcile.py); the
method is in [OBSERVABILITY.md §2.4](../observability/OBSERVABILITY.md#24-count-and-latency-correctness)).
Earlier stages were judged from the logs only, because the dashboards of that
time extrapolated range counts (OD-3,
[ML_PIPELINE_SERVING.md §7.2](ML_PIPELINE_SERVING.md#72-observability-defects-recorded-2026-12-08-and-their-correction)).

## 5. Experimental setup

| Item | Value |
|---|---|
| Models | RF v4 (`fraud-detector-rf`, run `5c18ce95…`, image `b7d1ee55…`); HGB v5 (`fraud-detector-hgb`, run `af56865e…`, image `bf71e124…`); both from F9 run `90d5ecb6…` |
| Offline test metrics | PR-AUC RF 0.8179 / HGB 0.8198; Recall@1%FPR 0.8065 / 0.8141 (19,695 rows, 398 frauds) |
| Experiment (P4) | `ml-ab-rf-hgb`, salt `p4-rf-hgb-1` |
| Experiment (episode 6) | `ml-ab-rf-hgb-iso-20261209`, salt `iso-20261209-1`; arms `rf-control` (RF v4) and `hgb-candidate` (HGB v5) on `fraud-api-exp` |
| Production router (P5 onward) | `fraud-production`, salt `p5-production-1`; arms `hgb-champion`, `rf-standby` |
| Fraud API | image `dbaf8b70…` until 2026-12-08 18:54Z, then `6a69e413…` (telemetry only); registry `production-v1`, Redis DB 0 (read only) |
| Entities | 1,852 distinct canonical users with Redis rows (P4 and episode 6, same entity file); 300 users (P5 and 2026-12-08 gates) |
| Client | Temporary in-cluster runner pod (laptop traffic lost 71/200 requests to transport resets on 2026-12-07) |
| Cluster | GKE `ewallet-dev`, 5 × e2-standard-4 |

**Sample-size caveat.** The pool of usable users caps the candidate sample. To
reach the floors, the owner authorized six requests per user in the P4 closure
campaign. Repeats of one user are **not independent observations**, so no
statistical significance is claimed for any traffic metric.

## 6. Results and analysis

### 6.1 Historical: legacy v1/v2 router validation (local, 2026-11-06)

Before ML-R1, the router was validated locally between `fraud-detector` v1 and
an **unregistered** v2 (legacy 100 GB snapshot). Both were real KServe
predictors with Redis and Feast, and 300 fixture users sent 2 requests each:

| Scenario | Requests | Failed | Result |
|---|---:|---:|---|
| 90/10 split | 600 | 0 | Users 91.67 % / 8.33 %, within tolerance; no user changed arm |
| Rollback 100/0 | 600 | 0 | 0 requests to v2 |
| v2 stopped, 50/50 | 600 | 0 | 302 fallbacks, all served by v1 |

The legacy v2 is not the current MLflow version 2. The evidence is
[`local_e2e_20261106T184607Z/`](../../evidence/edai2/ml_ab/local_e2e_20261106T184607Z/e2e_summaries.json)
and [`local_candidate_20261106T184405Z.json`](../../evidence/edai2/ml_ab/local_candidate_20261106T184405Z.json).
Feature values were fixtures, so the latency in that run measures nothing about
production.

### 6.2 P4, first attempt (2026-12-07, `gke-integrated-20261207`)

| Stage | Requests | Candidate | Failed / fallback / leak / non-sticky | Split | p95 control / candidate | Decision |
|---|---:|---:|---|---|---|---|
| CANARY 90/10 | 3,704 (1,852 users × 2) | 354 | 0 / 0 / 0 / 0 | 90.44 / 9.56 (χ² 0.40) | 0.543 / 0.539 s | **HOLD `CANDIDATE_SAMPLE_BELOW_FLOOR`** (354 < 1,000) |

The router returned to 100/0. The 177 users who had been served by HGB were
re-sent: 354/354 went to `rf-control` v4. The AB stage was not run. The decision
was correct: the floor was not met, so the stage did not advance.

### 6.3 P4 closure (2026-12-07 10:56–11:41Z, `closure-20261207`)

The Fraud API was first cut over to the canonical registry `production-v1`
(revision 8). The P3 serving acceptance and its Delta oracle (300/300, 0
mismatches, max score difference 0.0) are reported in the closure report. Then,
with 1,852 users × 6 requests:

| Stage | Fraud API rev | Traffic (UTC) | Requests | Candidate requests (users) | Failed / fallback / leak / non-sticky | Split (χ²) | p95 control / candidate | Decision |
|---|---|---|---:|---:|---|---|---|---|
| BASELINE 100/0 | 8 | — | 300 | 0 | 0 / 0 / 0 / 0 | 100 / 0 | — | Verified |
| **CANARY 90/10** | 9 | 11:12:14–11:20:20 | 11,112 | 1,062 (177) | 0 / 0 / 0 / 0 | 90.44 / 9.56 (0.40) | 0.231 / 0.163 s | **ADVANCE, then AB** |
| **AB 50/50** | 10 | 11:22:03–11:28:36 | 11,112 | 5,544 (924) | 0 / 0 / 0 / 0 | 50.11 / 49.89 (0.009) | 0.192 / 0.171 s | **ADVANCE, then PROMOTION_PENDING_OWNER** |
| VERIFY100 | — | — | — | — | — | — | — | Not run (disabled) |
| Return to BASELINE | 11 | — | 1,848 (924 former HGB users × 2) | 0 | 0 / 0 | 100 / 0 | — | Rollback verified |

Both decisions passed offline non-inferiority: PR-AUC +0.0019 (limit −0.01) and
Recall@1%FPR +0.0075 (limit −0.02). Every health gate was 0.

**Analysis.** The experiment shows that:

- assignment followed the weights;
- every user stayed on one arm;
- every candidate response came from HGB v5;
- HGB served without errors or fallbacks, at a p95 not above the control's.

The champion recommendation (HGB) rests on the offline test metrics. They show
non-inferiority with a small positive difference (three more frauds detected out
of 398); this is not proof of superiority. The routed traffic only shows that
HGB can safely serve.

The p95 values come from repeated users at a low request rate, and the control
and candidate shared one Fraud API pod. They are not a latency comparison of the
models under load.

### 6.4 P5 promotion (2026-12-07 12:37–13:12Z, `ml-promotion/20261207`)

| Step | Fraud API rev | Result |
|---|---|---|
| C1 preflight | 11 | Router = closure BASELINE; aliases candidate=1, challenger=3, no `production`; snapshot taken |
| C2 route | 12 | Identity checks passed for both arms (MLflow run/version/tags, spec image, running imageID) |
| C3 gate | 12 | **600/600**: HTTP 200, `hgb-champion`, v5, no fallback, 0 RF; client p95 0.219 s |
| C2 alias | — | `production=5`, read back |
| C3 HGB Delta oracle | — | 100 entities; served v5; 0 Redis-vs-Delta value mismatches; max \|oracle − served\| = 0.0 |
| C5 rollback drill (12:56Z) | 13 | Router and aliases equal the snapshot (`production` deleted, not set to 4); **600/600 RF v4**; HGB kept Ready |
| C6 attempt 1 (12:57Z) | 14 to 15 | **FAIL**: 596/600, with 4 client timeouts (15 s) in the first batch after the rollout; alias refused; automatic rollback to the snapshot |
| C6 retry (13:05Z), owner-approved | 16 | Warm-up of 20 other users (1 switchover timeout, recorded, not counted); gate **600/600** HGB v5; `production=5`; status `PROMOTED` |

The alias history
([`aliases-before-after.json`](../../evidence/edai2/ml_ab/p4-p5-20261207/raw/aliases-before-after.json))
is:

1. snapshot (no `production`);
2. after the first promotion, `production=5`;
3. after the rollback drill, removed;
4. after the failed attempt, removed;
5. final, `production=5`.

**Analysis.** The promotion tool behaved as designed in both directions. The
failed attempt was refused and rolled back automatically, and the retry used a
separate warm-up so that rollout transients were not counted in the gate.

![Production routing](../../evidence/edai2/ml_ab/p4-p5-20261207/screenshots/CP1-03_GKE_Production_Routing.png)

*Figure AB-1 — ConfigMap `fraud-api-ab` read on 2026-12-08: experiment
`fraud-production`, `hgb-champion` weight 100 (v5) and `rf-standby` weight 0
(v4). This is the router state that P5 left in place. Owner capture, 2026-12-08
(CP1).*

### 6.5 2026-12-08 production scoring acceptance (not an A/B rerun)

On 2026-12-08 the production route was exercised without any change: 20 warm-up
requests, then **600 requests from 300 users, all HTTP 200**. All 600 were served
by `hgb-champion` v5, with 0 RF, 0 failures, 0 fallbacks and 0 version leaks, and
the status stayed `PROMOTED`. Predict p95 was 0.074 s. The detailed results,
counter accounting and latency attribution are in
[ML_PIPELINE_SERVING.md §6.2](ML_PIPELINE_SERVING.md#62-production-scoring-acceptance-2026-12-08).

This run is **not** an A/B experiment and does **not** reproduce the 90/10 or
50/50 stages:

- there was one active arm (weight 100) and no candidate;
- the router and its salt were `fraud-production` / `p5-production-1`, not
  `ml-ab-rf-hgb` / `p4-rf-hgb-1`;
- no stage decision was computed.

A rerun of the A/B stages on the production Fraud API was **not authorized**,
because those stages overwrite the production router (§2.5). The A/B stages were
instead repeated on an isolated experiment API the same evening (§6.6).

### 6.6 Isolated RF/HGB A/B on GKE (2026-12-08)

Episode 6 repeated the two stages with the same models, policy gates and
entity file as the P4 closure, on the isolated `fraud-api-exp` (§2.5). The
bounds were declared before any traffic
([`00-predeclared-bounds.json`](../../evidence/edai2/mlops/od-ml-ab-20261209/raw/00-predeclared-bounds.json)):
1,852 users × 6 requests per stage, one worker, and exact equality between
Prometheus and the request log. Each stage began with 40 warm-up requests that
are excluded from all counts, and the AB stage started on a freshly restarted
pod, so its counters do not include CANARY traffic.

| Stage | Traffic (UTC) | Requests RF v4 / HGB v5 (users) | Split, % of users (χ²) | Failed / fallback / leak / non-sticky | Client p95 RF / HGB | Prometheus = log | Decision |
|---|---|---|---|---|---|---|---|
| **CANARY 90/10** | 19:07:27–19:20:39 | 9,894 (1,649) / 1,218 (203) | 89.04 / 10.96 (1.90) | 0 / 0 / 0 / 0 | 0.085 / 0.069 s | yes | **ADVANCE, then AB** |
| **AB 50/50** | 19:26:06–19:38:29 | 5,550 (925) / 5,562 (927) | 49.95 / 50.05 (0.002) | 0 / 0 / 0 / 0 | 0.084 / 0.067 s | yes | **ADVANCE, then PROMOTION_PENDING_OWNER** |

Each stage sent 11,112 requests from 1,852 users. The χ² critical value is
10.828 (1 d.f., 0.1 %). Server-side request p95 from the histogram was 0.078 s
(CANARY) and 0.074 s (AB), against client p95 of 0.084 s and 0.079 s for all
requests. The candidate sample floors (1,000 and 5,000) were met.

![A/B dashboard, CANARY 90/10](../../evidence/edai2/mlops/od-ml-ab-20261209/screenshots/AB-UI-01-Canary-90-10-Grafana.png)

*Figure AB-3 — Grafana "E-Wallet A/B Experiments", experiment
`ml-ab-rf-hgb-iso-20261209`, CANARY window 2026-12-09 02:07:27–02:20:39
Asia/Ho_Chi_Minh (19:07:27–19:20:39Z). The range table shows 1.22 K requests
assigned to and served by `hgb-candidate` v5 and 9.89 K by `rf-control` v4,
all `success` without fallback (exactly 1,218 and 9,894 in the reconcile). The
four counters (fallbacks, failed requests, candidate failures, candidate
response errors) are 0. Owner capture from the replay of the exported GKE
Prometheus data; SHA-256 `35431b57…53a3`.*

![A/B dashboard, AB 50/50](../../evidence/edai2/mlops/od-ml-ab-20261209/screenshots/AB-UI-02-AB-50-50-Grafana.png)

*Figure AB-4 — The same dashboard for the AB window 2026-12-09 02:26:06–02:38:29
Asia/Ho_Chi_Minh (19:26:06–19:38:29Z): 5.56 K `hgb-candidate` v5 and 5.55 K
`rf-control` v4 requests (exactly 5,562 and 5,550), all four counters 0. Owner
capture as above; SHA-256 `e6090da1…2b80`.*

The latency panels in both figures show p95 values interpolated from histogram
buckets, per arm, at a low request rate on one pod. The HGB line is flat because
its samples fall in one bucket. These panels show that both arms served in tens
of milliseconds; they are not a latency comparison between the models.

**Analysis.** The isolated run reproduces the P4 closure result under
controlled conditions:

- assignment followed the weights in both stages;
- every user stayed on one arm, and every response carried its arm's version;
- neither arm failed or fell back;
- the dashboard counts equal the request log, so the Grafana figures are
  evidence of the run and not estimates.

The run says nothing new about fraud-detection quality. The traffic has no
labels, so quality still rests on the offline test (§5, AB-L3). The 11,112
requests of a stage are six repetitions for each of 1,852 users, not 11,112
independent users, so no statistical significance is claimed for the latency
or score differences (AB-L2). The decision `PROMOTION_PENDING_OWNER` was
recorded and **no promotion was performed**: HGB v5 was already the production
champion through P5.

**Production after the run** (read back before sleep): router `fraud-api-ab`
identical (`fraud-production`, `hgb-champion` 100 v5 / `rf-standby` 0 v4);
aliases candidate=1, challenger=3, production=5; status `PROMOTED`; Fraud API
generation unchanged by the experiment; Redis DB 0 with 182,071 keys and
unchanged key and value digests; Delta feature tables at log version 8; no
Flink job; 0 experiment objects left
([`07-final-*`](../../evidence/edai2/mlops/od-ml-ab-20261209/raw/07-final-promote-status.json)).

## 7. Observability and telemetry

| Signal | Series |
|---|---|
| Requests and traffic share | `fraud_ab_requests_total{experiment, served_arm, model_version, fallback, outcome}` |
| Candidate failures | `fraud_ab_candidate_failures_total` |
| Positive predictions | `fraud_ab_positive_predictions_total` |
| Score distribution | `fraud_ab_score` |
| Model latency | `fraud_ab_model_latency_seconds` (second-scale buckets since `6a69e413`; OD-1) |
| Availability | `fraud_ab_readiness_checks_total` |
| Resources | Container CPU and memory per predictor (cAdvisor) |

**Dashboard.** The A/B dashboard
([`ab-experiments.json`](../../../infra/helm/llm-agent-platform/dashboards/ab-experiments.json))
is rendered by
[`dashboards.yaml`](../../../infra/helm/llm-agent-platform/templates/dashboards.yaml)
when `modelExperiments.enabled` or
`observabilityStack.mlPlatform.experimentApi.enabled` is true. Until 2026-12-08
neither was set and the dashboard was **not deployed** (OD-5, Figure AB-2). It
was deployed with the experiment API values for episode 6. Its queries are
scoped by the `$experiment` variable and the per-pod jobs, and its range counts
use the exact end-minus-start form (OD-3). Figures AB-3 and AB-4 are its
captures.

The P4 stages of 2026-12-07 were judged from the request logs and decision
files only. Their Prometheus series expired with the 24 h retention and cannot
be recaptured. Episode 6 was exported before the cluster slept and replayed
locally ([OBSERVABILITY.md §2.5](../observability/OBSERVABILITY.md#25-retention-and-replay));
all A/B panel values of the replay equal the live values. Production serving
metrics are in [OBSERVABILITY.md §2](../observability/OBSERVABILITY.md#2-ml-serving-metrics-fraud-api-feature-api-kserve).

![Grafana dashboard list](../../evidence/edai2/ml_ab/p4-p5-20261207/screenshots/CP3-03_Grafana_Dashboard_List.png)

*Figure AB-2 — Grafana folder "E-Wallet" on 2026-12-08, before the
observability fixes: nine provisioned dashboards, with no A/B experiments
dashboard among them. Historical; owner capture, 2026-12-08 (CP3).*

## 8. Known limitations

The Type column says whether closing an item needs new code or deployment
(**implementation**), only a new run or capture (**evidence**), or both.

| # | Limitation | Type |
|---|---|---|
| AB-L1 | **`ml_ab.sh stage` is not isolated.** It overwrites the production router and restarts the Fraud API, and must not be run on production again. The isolated path (`ml_ab_isolated.sh`, §2.5) was run once on GKE (episode 6); it is the only supported way to repeat the stages | Closed for the isolated path; `ml_ab.sh stage` remains production-only |
| AB-L2 | **Repeated users.** P4 and episode 6 reached the floors with six requests per user over 1,852 users. Repeats are not independent, so no significance is claimed | Evidence |
| AB-L3 | **No online labels.** Quality evidence is offline (one test split, one seed); the HGB advantage is three detected frauds | Evidence |
| AB-L4 | **P4 stage series lost.** The 2026-12-07 series expired with the 24 h retention and cannot be recaptured. The dashboard is now deployable (OD-5) and episode 6 is captured (Figures AB-3, AB-4); Prometheus itself still keeps only 24 h, so evidence depends on export before sleep | Evidence (P4 lost); retention is handled by export/replay, not storage |
| AB-L5 | **VERIFY100 disabled by policy.** HGB at 100 % was verified by the P5 gates, not by an A/B stage | Evidence |
| AB-L6 | **Latest-snapshot entities (F08).** Traffic scored entities whose latest Redis rows are from the end of the dataset; live asynchronous scoring was not demonstrated | Implementation |
| AB-L7 | **Rollout transients.** A router change restarts the Fraud API, and the first requests can time out (P5 attempt 1: 4/600; warm-up: 1/20). Episode 6 excluded a 40-request warm-up per stage | Implementation |
| AB-L8 | **Dormant legacy route.** The Deployment environment still names the legacy v1 predictor. It is inert while the ConfigMap is mounted | Implementation |
| AB-L9 | **No implemented or tested recovery for the current state.** The only tool rollback demotes to RF v4 and deletes the alias; `ml_ab.sh` has no supported command to re-apply the production configuration; the recovery in §3.2 is PENDING | Implementation and evidence |
| AB-L10 | **Upstream limitations apply.** Observability defects OD-1 to OD-6 were corrected on 2026-12-08 ([ML_PIPELINE_SERVING.md §7.2](ML_PIPELINE_SERVING.md#72-observability-defects-recorded-2026-12-08-and-their-correction)); the agent-tool histograms still use default buckets. Feature freshness depends on a partially accepted streaming lifecycle: FS-01, Writer GKE failure coverage, and the P1 watermark fix not run on GKE ([FEATURE_STORE.md §8](FEATURE_STORE.md#8-known-limitations)) | See the linked reports |

## 9. Evidence index and references

### 9.1 Published evidence (this report)

Directory
[`ml_ab/p4-p5-20261207/`](../../evidence/edai2/ml_ab/p4-p5-20261207/SHA256SUMS)
holds 15 files, verified by `sha256sum -c SHA256SUMS`. All files are
byte-identical copies.

| File | Origin (under `~/ewallet-evidence/`) |
|---|---|
| `screenshots/CP1-03_GKE_Production_Routing.png` | Owner capture, 2026-12-08, accepted (CP1) |
| `screenshots/CP3-03_Grafana_Dashboard_List.png` | Owner capture, 2026-12-08, accepted (CP3) |
| `raw/p4-first-decision-CANARY.json`, `raw/p4-first-observed-CANARY.json` | `p3-p4/gke-integrated-20261207/09-ab/` |
| `raw/p4-closure-policy-campaign-approved.json` | `p3-p4/closure-20261207/B4-canary/` |
| `raw/p4-closure-decision-CANARY.json`, `raw/p4-closure-observed-CANARY.json` | `p3-p4/closure-20261207/B4-canary/` |
| `raw/p4-closure-decision-AB.json`, `raw/p4-closure-observed-AB.json` | `p3-p4/closure-20261207/B5-ab/` |
| `raw/p5-C3-verify-summary.json`, `raw/p5-C3-hgb-oracle-result.json` | `ml-promotion/20261207/C3-verify/` |
| `raw/p5-C5-rollback-summary.json` | `ml-promotion/20261207/C5-rollback/experiment-BASELINE/` |
| `raw/p5-C6-retry-gate-summary.json` | `ml-promotion/20261207/C6-retry/gate/production-config/` |
| `raw/aliases-before-after.json`, `raw/router-before-after.json` | `ml-promotion/20261207/` |

The 2026-12-08 scoring evidence is published once, with Report B, in
[`mlops/final-20261208/`](../../evidence/edai2/mlops/final-20261208/SHA256SUMS).

Directory
[`mlops/od-ml-ab-20261209/`](../../evidence/edai2/mlops/od-ml-ab-20261209/SHA256SUMS)
holds the episode 6 and observability evidence (27 files, verified by
`sha256sum -c SHA256SUMS`; byte-identical copies, no per-request logs). The
three screenshots are the owner's files of the same names in
`~/Pictures/Screenshots/`:

| File | Content |
|---|---|
| `screenshots/AB-UI-01-Canary-90-10-Grafana.png` | Figure AB-3; owner capture 2026-12-09 14:36 +07, SHA-256 `35431b57…53a3` |
| `screenshots/AB-UI-02-AB-50-50-Grafana.png` | Figure AB-4; owner capture 2026-12-09 14:38 +07, SHA-256 `e6090da1…2b80` |
| `screenshots/OBS-UI-01-Grafana-ML-Platform.png` | [OBSERVABILITY.md](../observability/OBSERVABILITY.md#23-verification-traffic) Figure OBS-1; owner capture 2026-12-09 14:47 +07, SHA-256 `31de1baa…6fbe` |
| `raw/00-*` | Pre-declared bounds and the approved policy |
| `raw/01-experiment-*.json`, `raw/02-isolation-*` | Experiment router configs; isolation check and live endpoints |
| `raw/05-canary-*`, `raw/06-ab50-*` | Observation, decision, reconcile and stage result per stage |
| `raw/03-*` | Production slice for Figure OBS-1, its reconcile, metric queries and the pre-fix panel values |
| `raw/07-final-*` | Production state after cleanup: promote status, Redis DB 0 fingerprint, Delta log heads, Flink jobs, experiment objects |
| `raw/08-replay-vs-live.json` | Replay panel values equal the live values |

### 9.2 Campaign evidence outside the repository

These paths are under `~/ewallet-evidence/`:

| Topic | Path |
|---|---|
| P4 first attempt | `p3-p4/gke-integrated-20261207/P3_P4_INTEGRATED_GKE_FINAL_REPORT.md` |
| P4 closure | `p3-p4/closure-20261207/ML_CLOSURE_FINAL_REPORT.md` and `LEDGER.md` |
| P5 promotion | `ml-promotion/20261207/ML_PROMOTION_FINAL_REPORT.md` and `LEDGER.md`, `SHA256SUMS` |
| Isolation audit | `final-evidence/20261208/AB_RERUN_ISOLATION_AUDIT.md` |
| Proposed fixes and isolated rerun | `final-evidence/20261208/OBSERVABILITY_FIX_AND_AB_RERUN_PLAN.md` |
| Observability fixes and episode 6 | `od-ml-ab-20261208T181507Z/FINAL_ACCEPTANCE_SUMMARY.md` (with request logs and the Prometheus export) |

### 9.3 Source and runbook

[`ab_router.py`](../../../ai_platform/inference/ab_router.py) ·
[`ab_assignment.py`](../../../ai_platform/inference/ab_assignment.py) ·
[`ab_telemetry.py`](../../../ai_platform/inference/ab_telemetry.py) ·
[`ml_ab_stage.py`](../../../ops/experiments/ml_ab_stage.py) ·
[`ml_ab_traffic.py`](../../../ops/experiments/ml_ab_traffic.py) ·
[`ml_ab_isolated.py`](../../../ops/experiments/ml_ab_isolated.py) ·
[`metrics_reconcile.py`](../../../ops/experiments/metrics_reconcile.py) ·
[`promote_production.py`](../../../ops/mlops/promote_production.py) ·
[`ml-ab-rf-hgb-stage-policy.json`](../../../configs/mlops/ml-ab-rf-hgb-stage-policy.json) ·
runbook [ML_R1_RUNBOOK.md §6.8, §6.11, §6.13, §6.14](../../runbooks/edai2/ML_R1_RUNBOOK.md#68-ab-stages)
