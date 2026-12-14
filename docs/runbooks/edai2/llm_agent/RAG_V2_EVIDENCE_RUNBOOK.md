# RAG-V2 Owner Evidence & Acceptance Runbook (GKE)

This is the owner's step-by-step run to collect the final evidence and screenshots for RAG-V2. It covers:

* Shared Airflow and the Jenkins CI/CD
* DataHub lineage
* the index rollback guarantees
* PV safety

Every command is run from the repository root `~/Develop/ewallet-data-ai-platform` with `main` checked out (step 0). This runbook replaces the old Hybrid RAG runbook (`rag_runbook.md`, removed); §9 says where the RAG-V2 screenshots live. Operator details are in `RAG_V2_RUNBOOK.md` (sections 12, 12a, 12b, 12c, 15).

Rules:

* Only real screens and real command output count. Never edit an output.
* Save everything under one directory, `$EV` (step 0).
* A step that fails is recorded as failed. Do not retry until it passes and keep only the last attempt.
* About 1–1.5 h awake on 6 nodes.

## 0. Prepare (laptop, cluster still asleep)

```bash
cd ~/Develop/ewallet-data-ai-platform
git switch main && git pull --ff-only
git branch --show-current                                   # main
export EV=~/ewallet-evidence/rag-v2/owner-$(date -u +%Y%m%dT%H%M%SZ); mkdir -p "$EV"
git rev-parse HEAD | tee "$EV/00-git-sha.txt"
python3 ~/Develop/ewallet-data-ai-platform/ops/gcp/cloud_lab.py status > "$EV/00-status-asleep.txt"   # 0 VMs
```

## 1. Wake (6 nodes: DataHub needs the 6th)

Skip this step if the cluster is already awake with 6 nodes; record `kubectl get nodes` into `$EV/01-nodes.txt` instead.

```bash
date -u +%FT%TZ | tee "$EV/01-wake-start.txt"
gcloud container clusters resize ewallet-dev --node-pool cpu-pool --num-nodes 6 \
  --zone asia-southeast1-b --project ewallet-data-ai-platform-hg26 --quiet
kubectl get nodes                                      # wait until 6 Ready
kubectl label node $(kubectl get nodes --no-headers | awk '{print $1}' | head -3) ewallet.io/g3-llm=true --overwrite
kubectl get nodes -L ewallet.io/g3-llm | tee "$EV/01-nodes.txt"
```

Jenkins builds any pushed commit at its first poll after the wake. That is expected. A docs-only commit skips ingestion.

## 2. Preflight: everything Ready before any push

```bash
kubectl -n ewallet-rag get pods            # rag-pgvector-0 1/1
kubectl -n ewallet-airflow get pods        # airflow 3/3, airflow-postgres-0 1/1
kubectl -n ewallet-datahub get pods        # gms, frontend, actions, mysql, opensearch, broker 1/1
kubectl -n ewallet-ci get pods             # jenkins 1/1
{ kubectl -n ewallet-rag get pods; kubectl -n ewallet-airflow get pods; kubectl -n ewallet-datahub get pods; } > "$EV/02-pods.txt"
kubectl -n ewallet-mcp scale deploy/feature-rag-mcp --replicas=1
kubectl -n ewallet-mcp rollout status deploy/feature-rag-mcp
scripts/llm_agent/rag_v2_gke.sh status | tee "$EV/02-rag-status-before.txt"     # active revision before
```

DataHub GMS takes 3–5 minutes after the wake. **Do not push until `datahub-gms` is 1/1.** Otherwise the release fails at publish and rolls back. That is safe, but it costs a build.

## 3. PV safety record (read-only)

```bash
scripts/llm_agent/rag_v2_gke.sh retain-pv | tee "$EV/03-retain-pv.txt"
```

Accept when all 6 lines show `PV_RETAIN ... after=Retain pvc_phase=Bound`. The 6 PVCs are:

* `ewallet-rag/data-rag-pgvector-0`
* `ewallet-airflow/data-airflow-postgres-0`
* `ewallet-airflow/airflow-data`
* `ewallet-datahub/data-datahub-mysql-0`
* `ewallet-datahub/data-datahub-opensearch-0`
* `ewallet-datahub/data-datahub-broker-0`

The command is idempotent: on this run every line shows `before=Retain`. Retain is not a backup.

## 4. Positive release: push → Jenkins → Airflow → DataHub → MCP

Push a commit that touches the ingestion pipeline. `INGEST_PATHS` in `Jenkinsfile.rag` includes `Jenkinsfile.rag` itself. For example, change the header comment of `Jenkinsfile.rag`, or apply a real fix of your own:

```bash
git add Jenkinsfile.rag && git commit -m "<your message>" && git push origin main   # the job polls main
```

Within about 2 minutes, Jenkins job `edai2-rag-v2` starts build #N. Jenkins polls the branch of the job's last build: if that build came from another branch (for example the old `feature/edai2-rag-v2`), the push is not seen. Click **Build Now** once; that build checks out `main`, and later pushes are polled from `main`. It takes about 20–30 minutes. Then save its console:

```bash
N=<build number>
kubectl -n ewallet-ci exec deploy/jenkins -c jenkins -- cat /var/jenkins_home/jobs/edai2-rag-v2/builds/$N/log \
  | sed 's/\x1b\[[0-9;]*m//g; s/ha:\/\/\/\/[^ ]*//g' > "$EV/04-jenkins-$N-console.txt"
grep -a -E "ingestion:|RAG_RELEASE|AIRFLOW_|Finished:" "$EV/04-jenkins-$N-console.txt" | grep -v waiting
```

**Accept when the console shows, in order:**

| Line | Meaning |
|---|---|
| `ingestion: --ingest-corpus gs://.../fraud-policy-v2` | the change detection chose to ingest |
| `RAG_RELEASE previous: helm H, airflow <sha>, active index <rev>` | previous state recorded |
| `DAG_VALIDATION {... 7 tasks ... "release:<sha12>"}` | the new image parses the DAG |
| `MCP_VERIFIED image sha256:...` | MCP rollout + digest + smoke |
| `AIRFLOW_RELEASE {"expected": "release:<sha12>", ... "import_errors": 0}` | Airflow serves the pushed SHA |
| `AIRFLOW_DAG_RUN {... "state": "success", ... "datahub": "PUBLISHED_AND_READ_BACK"}` | ingestion ran, lineage read back |
| `INGESTION_VERIFIED ... (ALREADY_ACTIVE or SWITCHED)` | MCP serves the expected revision |
| `RELEASE_VERIFIED helm H+1 airflow <sha12>` and `Finished: SUCCESS` | release accepted |

With the unchanged v2 corpus, the decision is `ALREADY_ACTIVE` with `"created": false`. That is the idempotent no-op, and it is the expected result.

**Screenshots** (save into `$EV/screenshots/`):

1. **Jenkins:** build #N stage view (all stages green) and the console end (`RELEASE_VERIFIED`, `Finished: SUCCESS`).
2. **Artifact Registry** (GCP console → Artifact Registry → `ewallet-platform`): `mcp-tools`, `rag-ingestion` and `rag-airflow`, each with the digest shown in `images.json` of build #N.
3. **Airflow:** run `scripts/llm_agent/rag_v2_gke.sh airflow-ui start` and open http://127.0.0.1:18095. The login is `admin`; the command prints how to read the password. Capture:
   * the DAG `rag_fraud_policy_ingestion` with tag `release:<sha12>`;
   * the Grid of run `rag-release-<sha12>-...` with all 7 tasks green;
   * the log of `publish_datahub_lineage` showing `published with readback ... visibility="VISIBLE"`.
4. **DataHub:** run `scripts/llm_agent/rag_v2_gke.sh datahub-ui start` and open http://127.0.0.1:19002. The login is `datahub`; the command prints how to read the password. Search `ewallet_rag_v2_fraud_policy_chunks` and capture:
   * the dataset page;
   * the **Lineage** tab: GCS corpus → Airflow `build_candidate_index` → pgvector index;
   * the **Quality / Assertions** tab with its 5 assertions.

```bash
scripts/llm_agent/rag_v2_gke.sh status | tee "$EV/04-rag-status-after.txt"
REV=<revision_id from AIRFLOW_DAG_RUN>; RAG_IMAGE=<rag-ingestion digest_ref from images.json of build #N>
gcloud storage ls -l "gs://ewallet-data-ai-platform-hg26-data/rag-v2/publications/$REV/" | tee "$EV/04-gcs-publication.txt"
scripts/llm_agent/rag_v2_gke.sh smoke "$RAG_IMAGE" | tee "$EV/04-pgvector-smoke.txt"   # online readback through MCP's query path
```

## 5. Negative drill: an invalid corpus can never become active

Run it from the Jenkins pod; GKE's DNS endpoint rejects service-account tokens from the laptop. It uses the images of build #N:

```bash
SHA=$(cat "$EV/00-git-sha.txt")   # or the SHA of build #N if you pushed a new commit
kubectl -n ewallet-ci exec deploy/jenkins -c jenkins -- bash -c "cd /var/jenkins_home/workspace/edai2-rag-v2 && \
  I=\$(ls -d evidence/rag-v2/*-$N/images.json) && \
  ref(){ python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[\"images\"][sys.argv[2]][\"digest_ref\"])' \$I \$1; } && \
  K=\$(mktemp) && scripts/ci/rag_release.sh identity \$K >/dev/null && \
  KUBECONFIG=\$K scripts/ci/rag_release.sh release --mcp-image \$(ref mcp-tools) --rag-image \$(ref rag-ingestion) \
    --airflow-image \$(ref rag-airflow) --git-sha \$(git rev-parse HEAD) --evidence-dir /tmp/owner-drill \
    --ingest-corpus gs://ewallet-data-ai-platform-hg26-data/rag-v2/corpora/fraud-policy-v3-invalid; echo EXIT=\$?" \
  2>&1 | grep -v waiting | tee "$EV/05-drill-v3-invalid.txt"
```

**Accept when:**

* `AIRFLOW_DAG_RUN {"state": "failed", "revision_id": "fraud-policy-v3-...", "activation": null, "datahub": "PUBLISHED_AND_READ_BACK"}` appears.
* `active index unchanged: fraud-policy-v2-...` appears.
* `FAILED_ROLLED_BACK` appears, and `EXIT=1`.
* In the Airflow Grid, `validate_candidate_index` is red and `activate_revision` is `upstream_failed`. Screenshot it.
* In DataHub, the v3 candidate dataset shows failed assertions. Screenshot it.

`ROLLBACK_UNVERIFIED` (exit 2) means stop: compare `release.env` with the live state (RAG_V2_RUNBOOK.md, troubleshooting).

## 6. Optional: `SWITCHED` through Jenkins

Only if you want a real revision switch on GKE. It changes the approved corpus, so it is a Git change:

1. Add a new corpus version under `data/llm_agent/rag/`, for example `fraud-policy-v4`. Upload it with `scripts/llm_agent/rag_v2_gke.sh upload data/llm_agent/rag/fraud-policy-v4`.
2. Set `RAG_APPROVED_CORPUS` in `Jenkinsfile.rag` to `.../corpora/fraud-policy-v4`, then commit and push.
3. Accept when the console shows `"activation": "SWITCHED"` and `INGESTION_VERIFIED ... revision fraud-policy-v4-...`.

Rolling back to v2 is an index rollback (RAG_V2_RUNBOOK.md §10).

## 7. Sleep (back to 0 VMs)

```bash
scripts/llm_agent/rag_v2_gke.sh airflow-ui stop; scripts/llm_agent/rag_v2_gke.sh datahub-ui stop
kubectl -n ewallet-mcp scale deploy/feature-rag-mcp deploy/drift-mcp --replicas=0
kubectl -n ewallet-mcp get pods                                     # wait until both are gone
cd ~/Develop/ewallet-data-ai-platform
python3 ops/gcp/cloud_lab.py plan-sleep | tee "$EV/07-plan-sleep.txt"      # must be SAFE_TO_SLEEP
CLOUD_LAB_APPROVED=yes python3 ops/gcp/cloud_lab.py sleep --execute --confirm-cluster ewallet-dev | tee "$EV/07-sleep.txt"
python3 ops/gcp/cloud_lab.py status | tee "$EV/07-status.txt"              # "pool_vms": []
date -u +%FT%TZ | tee "$EV/07-sleep-end.txt"
```

If `plan-sleep` lists PDB blockers, a pod is still terminating. Wait and run it again. Never use guarded flags.

## 8. Acceptance checklist

| # | Criterion | Evidence |
|---|---|---|
| A1 | 6 PVs Retain, PVCs Bound, PG ready, active revision unchanged | `03-retain-pv.txt`, `02/04-rag-status-*.txt` |
| A2 | Push-triggered build, no manual step, `Finished: SUCCESS` | `04-jenkins-N-console.txt`, Jenkins screenshot |
| A3 | Images from Cloud Build, pinned by digest | console `images.json` line, Artifact Registry screenshot |
| A4 | Airflow serves the pushed SHA (`release:<sha12>`, 0 import errors) | `AIRFLOW_RELEASE` line, Airflow DAG screenshot |
| A5 | DAG run success, 7 tasks, idempotent `ALREADY_ACTIVE` (or `SWITCHED`) | `AIRFLOW_DAG_RUN` line, Grid screenshot |
| A6 | DataHub lineage published and read back, visible in the UI | `"datahub": "PUBLISHED_AND_READ_BACK"`, Lineage + Assertions screenshots |
| A7 | MCP serves the expected revision | `INGESTION_VERIFIED`, `RELEASE_VERIFIED` |
| A8 | Invalid corpus rejected, active index unchanged, release rolled back | `05-drill-v3-invalid.txt`, screenshots |
| A9 | Cluster back to 0 VMs | `07-status.txt` |

## 9. Where the screenshots go

The Hybrid RAG screenshots in `docs/evidence/edai2/rag/screenshots/` and the RAG rehearsal images of the CI/CD V2 campaign stay unchanged as history. RAG-V2 evidence goes into its own dated folder, `docs/evidence/edai2/rag/rag-v2-<yyyymmdd>/`, with the text records of `$EV`, the run artifacts (`release-run/`, `drill-v3-run/`), the screenshots in `screenshots/`, a `README.md` and a `SHA256SUMS`. The first such folder is `rag-v2-20261214/`.

| Screenshot | Step | Must show |
|---|---|---|
| `RAG-01_gke_workloads_ready_v2.png` | §2 | GKE Workloads of `ewallet-airflow`, `ewallet-datahub`, `ewallet-mcp`, `ewallet-rag`, all OK |
| `RAG-02_active_revision_before_v2.png` | §2 | `rag_v2_gke.sh status` before the release |
| `RAG-05_jenkins_stage_view_v2.png` | §4 | build #N green in every stage |
| `RAG-06_jenkins_console_verified_v2.png` | §4 | `RELEASE_VERIFIED` and `Finished: SUCCESS` |
| `RAG-07a_artifact_registry_images_v2.png`, `RAG-07b_artifact_registry_rag_ingestion_digest_v2.png` | §4 | the three images, and the `rag-ingestion` digest tagged with the SHA |
| `RAG-08_airflow_dag_success_v2.png` | §4 | run `rag-release-<sha12>-…`, 7 tasks success, triggered by `jenkins` |
| `RAG-09_airflow_datahub_task_log_v2.png` | §4 | `published with readback … visibility="VISIBLE"` (expand the log so the line is complete) |
| `RAG-10_datahub_lineage_v2.png`, `RAG-11_datahub_assertions_v2.png` | §4 | lineage of the active revision, 5 assertions passing |
| `RAG-12_gcs_publication_v2.png`, `RAG-13_pgvector_smoke_v2.png` | §4 | `gcloud storage ls -l` of the publication; smoke `verdict: PASS` |
| `RAG-14_pv_retain_v2.png` | §3 | 6 PVs Retain and Bound |
| `RAG-15_drill_v3_console_v2.png` … `RAG-18_active_revision_after_v2.png` | §5 | drill output, failed DAG run, failed DataHub assertion, status after |

The port-forwards drop when Airflow is replaced by a release. Restart them with `airflow-ui start` and `datahub-ui start` after each build.

The official text is `docs/edai2/rag/RAG_PIPELINE.md` §9 and `docs/edai2/cicd/CICD_RELEASE_EVIDENCE.md` §7.

Known limitations to state with the evidence:

* not atomic across Helm, Airflow and PG;
* single replica, so no HA;
* a sleeping cluster does not process pushes;
* direct GCS edits without a push are not detected;
* Retain is not a backup.
