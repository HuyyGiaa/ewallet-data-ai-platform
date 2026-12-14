# DP2 Method 2 — One-trigger DAG and audited recovery runbook

> **Historical (retired 2026-11-11).** The DAG versions and `scripts/run_dp*.sh` launchers this runbook uses were archived in [`archive/legacy-orchestration/`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/4cf24a59/archive/legacy-orchestration/README.md) and no longer run. The current workflow is three independent DAGs driven by `scripts/edai1/*.sh`: see the [EDAI-1 DP1–DP3 pipeline runbook](edai1_campaign_runbook.md).

## What changes

`dp2_bronze_to_curated` performs **one Airflow DAG run** containing four *sequential*
original Dataproc processing batches (Silver B/O, Gold B/O), and four *sequential*
read-only validation Dataproc batches. After both profiles in a stage, it downloads
semantic summaries and the original event logs, collects benchmark evidence,
checks strict high-confidence semantic equivalence, compares original-job performance,
and writes an immutable winner artifact. Only the Silver Winner can become input to
the Gold pair. Original Silver/Gold transformations are unchanged.

Execution order: approval/identity → Silver pair → baseline submit/verify → optimized
submit/verify → two independent summary scans → two performance/evidence collections
→ formal Silver equivalence → compare/winner → Gold pair bound to selected Silver
→ baseline submit/verify → optimized submit/verify → two summary scans →
formal Gold equivalence → compare/winner → DAG SUCCESS.

**One Airflow DAG ≠ one Dataproc job.** A full successful run submits 8 paid
Dataproc batches (4 processing + 4 semantic scans), with quota gates before each.

## Source lineage and branch

1. **Do not base the patch on the earlier canonical SHA `62f17...`.** The attached
   post-run validator modules were developed in the `codex/spark-postrun-validation`
   worktree. Commit the already-tested event-log parser + test-fixture fixes in
   that branch first, then create a NEW worktree/branch from its HEAD.
2. Apply `dp2-method2-refactor.patch` in the NEW worktree; run `git diff --check`,
   Python tests and `airflow dags list-import-errors` before commit.
3. Only run with the new **committed** HEAD and a **clean** worktree. The Bronze
   Winner still points to original DP1 ingestion Git SHA; this is historical
   provenance, not the new DP2 code SHA.
4. The earlier Silver pair `dp2-silver-pair-r261030104547.json` is bound to the
   OLD Git SHA and must not be used for the refactored DAG. The DAG creates a
   new pair under an external artifact folder. Fresh IDs must not collide with
   already submitted Dataproc batches or GCS output prefixes.

## Local dry-run

From the new worktree (after commit):

```bash
BRONZE_WINNER="$HOME/ewallet-evidence/spark-method2-final/ab-20261029174838/postrun-check/dp1-bronze-winner.json"
BRONZE_SOURCE_BENCHMARK="ab-20261029174838"
BRONZE_WINNER_SHA256="cb2b2e23f409bf51aebf7062afba0357e4b39b6d68d73db076b8520ceafa17d6"
B="ab-<NEW-UTC-YYYYMMDDhhmmss>"
OUT="$HOME/ewallet-evidence/spark-method2-final/${B}/dp2-method2"
STAMP="$(date -u +%y%m%d%H%M%S)"

./scripts/run_dp2_method2.sh "$BRONZE_WINNER" \
  --benchmark-id "$B" \
  --bronze-source-benchmark-id "$BRONZE_SOURCE_BENCHMARK" \
  --bronze-winner-sha256 "$BRONZE_WINNER_SHA256" \
  --artifact-root "$OUT" \
  --baseline-silver-run-id "${B}-baseline-silver-r${STAMP}" \
  --optimized-silver-run-id "${B}-optimized-silver-r${STAMP}" \
  --baseline-gold-run-id "${B}-baseline-gold-r${STAMP}" \
  --optimized-gold-run-id "${B}-optimized-gold-r${STAMP}"
```

Save the four run IDs and repeat **exactly those IDs** with `--execute` after
reviewing the printed conf, project, quota and cost. Do not generate another
STAMP before `--execute`. **Never execute from this document's sample with
unconfirmed run IDs.** `--execute` is explicit consent to paid GCP jobs.

## Verification (before any paid trigger)

- `python3 -m pytest -q tests/unit/test_dp2_method2_orchestration.py`
- `python3 -m pytest -q tests/unit/test_spark_postrun_integration.py tests/unit/test_spark_benchmark_evidence.py tests/unit/test_spark_semantic_equivalence.py tests/unit/test_spark_method2_identity_contract.py`
- `python3 -m compileall -q ops/gcp/dp2_method2.py data_platform/orchestration/airflow/dags/dp2_bronze_to_curated.py`
- `bash -n scripts/run_dp2_method2.sh scripts/run_dp2_canonical.sh`
- `airflow dags list-import-errors` (in the actual Airflow 3 environment)
- Inspect GCS output prefix absence, Dataproc batch-ID absence, active regional
  Dataproc capacity/quota and project/bucket/IAM before approving Cloud Execution.
- Living Decision 21.250 makes billing/cost observations reporting-only. They
  are not execution gates; do not require stale budget screenshots, reserves or
  per-batch monetary approval.

## Expected external evidence artifacts

```
dp2-method2/
  dp2-silver-pair.json
  silver/baseline/{quota.json,validation-quota.json,summary.json,original-batch.json,
                   original-performance.json,validation-evidence.json,batch-evidence.json}
  silver/optimized/{...}
  dp2-silver-equivalence.json
  dp2-silver-comparison.{json,csv}
  dp2-silver-winner.json
  dp2-gold-pair.json
  gold/baseline/{...}
  gold/optimized/{...}
  dp2-gold-equivalence.json
  dp2-gold-comparison.{json,csv}
  dp2-gold-winner.json
```

Artifacts are created with exclusive write operations; if a task fails after
creating partial outputs, do **not** blindly reset/clear the DAG task or delete
immutable outputs. Investigate the exact artifact and Dataproc batch status and
reconcile the partial state before retrying. The workflow intentionally has
`retries=0` and does not invent successful validation results.

## Unresolved and required cloud preflight checks

- Source archive did NOT include complete project, full Airflow dependencies,
  Terraform or credentials. Offline tests and syntax checks are possible here;
  end-to-end Airflow import and integration tests must run in your real repo.
- Event-log discovery enumerates `gs://BUCKET/spark-events/*` only to build a
  bounded candidate set. The accepted original log must have the exact Method-2
  properties, exact Dataproc cohort, stage application name, and an application
  start/end interval wholly inside the original batch create/state interval. It
  **fails closed** unless exactly one log satisfies every binding.
- The existing aggregate `compare_spark_benchmark` enforces **the same Git SHA
  for every stage**. DP1 remains at SHA `62f17...`; refactored DP2 will have a
  newer SHA, so single-stage comparisons and winners work, but four-stage
  aggregate comparison will require a separately approved provenance-aware
  contract change. Do not rewrite DP1 SHA or misreport aggregate PASS.
- This design is a proposed implementation, **not yet production-verified**.
  Neither a full GCP run nor real Airflow import has been performed here.

## Existing-DagRun recovery (no new Spark execution)

Use `ops.gcp.recover_dp2_method2` only when an existing evidence TaskInstance
failed after the original processing and semantic-scan batches completed. The
recovery configuration is an external JSON object so run-specific identity is
not silently baked into source. Required fields are:

```json
{
  "dag_id": "dp2_bronze_to_curated",
  "dag_run_id": "dp2-method2-<benchmark-id>",
  "benchmark_id": "ab-YYYYMMDDhhmmss",
  "execution_git_sha": "<original 40-hex SHA>",
  "controller_git_sha": "<committed recovery 40-hex SHA>",
  "canonical_repo": "/absolute/canonical/repository",
  "evidence_root": "/absolute/external/dp2-method2",
  "bronze_winner": "/absolute/external/dp1-bronze-winner.json",
  "bronze_source_benchmark_id": "ab-YYYYMMDDhhmmss",
  "bronze_winner_sha256": "<trusted 64-hex SHA-256>",
  "dataset_version": "canonical-100gb-v1",
  "data_bucket": "<bucket>",
  "project": "<project>",
  "region": "<region>",
  "baseline_silver_run_id": "<existing-id>",
  "optimized_silver_run_id": "<existing-id>",
  "baseline_gold_run_id": "<reserved-id>",
  "optimized_gold_run_id": "<reserved-id>",
  "airflow_url": "http://127.0.0.1:8084"
}
```

Acquire an Airflow JWT through the configured Airflow 3 `/auth/token` endpoint
and expose it only as `AIRFLOW_API_TOKEN`; never store the token in Git or the
recovery JSON. Then run these gates in order:

```bash
python3 -m ops.gcp.recover_dp2_method2 --config "$RECOVERY_CONFIG" --mode status

python3 -m ops.gcp.recover_dp2_method2 --config "$RECOVERY_CONFIG" \
  --mode recover-silver \
  --authorization I_APPROVE_LOCAL_SILVER_EVIDENCE_RECOVERY

python3 -m ops.gcp.recover_dp2_method2 --config "$RECOVERY_CONFIG" \
  --mode reconcile-silver \
  --authorization I_APPROVE_AIRFLOW_SILVER_RECONCILIATION
```

The local recovery reuses `summary.json` and `original-batch.json` only after
strict identity validation, downloads event logs into a temporary directory,
creates only missing evidence, validates both Silver profiles, and creates the
Silver winner. It records the original execution SHA, separate committed
controller SHA, hashes of all pre-existing files and the selected application /
cohort in `recovery-audit.json`. Airflow reconciliation first pauses the DAG
(Airflow 3 can otherwise auto-queue a failed run and clear downstream states),
then marks only the two externally and verifiably completed Silver tasks through
the public API, and restores the DagRun to a failed safety hold. It never
unpauses or intentionally launches Gold before the paid gate.

### Paid Gold resume gate

If an original Gold Dataproc resource permanently occupies an output-run ID in
`CANCELLED`, do not delete it and do not regenerate the pair. Configure separate
attempt IDs while preserving the pair's output identities. For the current
recovery plan these are:

- baseline attempt: `dp2g-b-recovery-r261030192000`
- optimized attempt: `dp2g-o-recovery-r261030192000`

The Spark arguments, Method-2 property and GCS root continue to use the original
`output_run_id`. The GCP `--batch` flag and batch description use the attempt ID.
The submitter packages computation from the clean canonical repository at the
original execution SHA and records the separate recovery-controller SHA in a
label. Event-log and evidence validation require both identities, the exact
cohort, exact application name and the application interval.

Generate a read-only plan first. This verifies the cancelled record, both new
attempt IDs are absent, both immutable output roots are absent, the DAG remains
paused/failed, canonical compute source is clean at its declared SHA, and the
pair digest is unchanged:

```bash
python3 -m ops.gcp.recover_dp2_method2 --config "$RECOVERY_CONFIG" \
  --mode plan-gold
```

Per Living Decision 21.250, Gold recovery does not consume budget evidence.
Explicit operator authorization remains mandatory, together with current quota,
batch collision, output immutability, Git/data provenance and terminal-state
checks. Billing observations may be retained separately for reporting only.

The normal scheduler resume mode is deliberately disabled because the original
DAG bundle cannot render distinct attempt IDs. Keep the DAG paused and execute
the audited steps sequentially. Each completed effect is verified before its
existing TaskInstance is reconciled through the public API; active or succeeded
attempts are never resubmitted.

```bash
# PAID: every command below requires explicit operator approval and technical gates.
for STEP in \
  baseline-quota baseline-submit baseline-verify baseline-summary baseline-evidence \
  optimized-quota optimized-submit optimized-verify optimized-summary \
  optimized-evidence finalize
do
  python3 -m ops.gcp.recover_dp2_method2 --config "$RECOVERY_CONFIG" \
    --mode run-gold-step --gold-step "$STEP" \
    --authorization I_APPROVE_DP2_GOLD_RECOVERY || exit 1
done
```

The controller writes immutable per-step evidence, never resets successful
Silver tasks, never creates a new DagRun and never edits Airflow's metadata DB.
Only `finalize`, after both Gold evidence paths and deterministic equivalence
pass, marks the existing DagRun genuinely successful. The DAG stays paused for
operator review.
