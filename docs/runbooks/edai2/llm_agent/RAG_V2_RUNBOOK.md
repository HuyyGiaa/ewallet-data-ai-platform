# RAG-V2 Runbook

RAG-V2 replaces the Redis RAG path. Documents on GCS (or a repository corpus) go through a 7-task
Airflow DAG into Feast, published to PostgreSQL + pgvector as an isolated **candidate** revision.
A candidate is validated against its own rows, then activated in one transaction. The MCP tools
`knowledge_search` and `chunk_lookup` read only the **active** revision. Their public contract and
citation fields are unchanged.

Evidence goes outside the repository in `~/ewallet-evidence/rag-v2/`. Never write evidence into
`docs/edai1`, `docs/edai2` or `docs/evidence`.

## 1. Architecture

```
GCS / data/llm_agent/rag/<corpus>  (manifest.json + evaluation.json + documents)
  -> Airflow DAG rag_fraud_policy_ingestion (local Airflow 3, isolated home)
       discover_documents -> parse_and_chunk -> generate_embeddings -> build_candidate_index
       -> validate_candidate_index -> activate_revision -> publish_datahub_lineage (all_done)
  -> Feast 0.67 (SQL registry + postgres online store, one FeatureView per revision)
  -> PostgreSQL + pgvector (database rag)
       ewallet_rag_v2_fraud_policy_chunks_<id>   one online table per revision (vectors, text, provenance)
       rag_index_revision                         CANDIDATE | VALIDATED | REJECTED, manifest, chunk ids
       rag_active_revision                        one row per corpus: active + previous revision
       rag_activation_log                         ACTIVATE / ROLLBACK history
  -> feature-rag-mcp (ewallet-mcp): resolves the active revision per request, ranks with pgvector
     (cosine), fetches rows through Feast and checks every citation against the revision manifest.
```

* The revision id is `<corpus_revision>-<sha256(publication)[:12]>`. Rebuilding the same corpus
  reuses the same revision, so builds are idempotent.
* Activation and rollback lock the corpus row (`SELECT ... FOR UPDATE`). Only a VALIDATED
  revision can become active. A REJECTED candidate never touches the active row.
* Feast 0.67 `retrieve_online_documents_v2` on postgres returns misaligned keys and distances
  (`~/ewallet-evidence/rag-v2/reports/FEAST_067_PGVECTOR_ALIGNMENT_DEFECT.md`). Ranking is
  therefore a pgvector query on the Feast table, and the rows are read with Feast
  `get_online_features`.
* GKE has three roles. `postgres` is used for init only. `rag_writer` owns the data and is used
  by the Airflow tasks through a port-forward. `rag_mcp` is read-only and is used by MCP and the
  smoke Job.

## 2. Modules

| Path | Responsibility |
|---|---|
| `ai_platform/llm_agent/rag/pipeline.py` | manifest, checksums, chunking, embedding rows, `TrustedChunkIndex.from_revision` |
| `ai_platform/llm_agent/rag/feast_store.py` | Feast repo config (SQL registry + pgvector), publish/materialize, pgvector search, publication identity |
| `ai_platform/llm_agent/rag/revisions.py` | revision tables: register candidate, record validation, activate, rollback, history |
| `ai_platform/llm_agent/rag/validation.py` | candidate checks on real PG: completeness, embedding validity, retrieval quality, citation integrity |
| `ai_platform/llm_agent/rag/retriever.py` | `ActiveRevisionRetriever` used by the MCP tools; `citation_for` provenance check |
| `ai_platform/llm_agent/rag/governance.py` | DataHub lineage, assertions, visibility checks |
| `ai_platform/llm_agent/tools/{knowledge_search,chunk_lookup,service}.py` | MCP tools and the `EWALLET_RAG_PG_DSN` wiring |
| `ops/llm_agent/rag_ingest.py` | one CLI stage per DAG task, plus `status` and `rollback` |
| `ops/llm_agent/rag_smoke.py` | runtime smoke: active revision + retrieval through the MCP retriever path |
| `data_platform/orchestration/airflow/dags/rag_fraud_policy_ingestion.py`, `rag_params.py` | the DAG and its validated params |
| `infra/kubernetes/rag-v2/pgvector.yaml`, `scripts/llm_agent/rag_v2_gke.sh` | GKE pgvector, Secrets, port-forward, corpus upload, smoke Job |
| `infra/helm/llm-agent-platform/rag-v2/mcp.yaml` | overlay that switches the live `llm-agent-mcp` release to pgvector |
| `Jenkinsfile.rag`, `scripts/ci/rag_release.sh`, `infra/kubernetes/jenkins/rbac/rag-v2-release.yaml` | CI/CD with automatic rollback |
| `data/llm_agent/rag/fraud-policy-v{1,2,3-invalid}` | v1 baseline, v2 update (SIM swap rule), v3 invalid candidate |

## 3. Dependencies (uv)

```bash
export PATH=$HOME/miniconda3/envs/fintech/bin:$PATH     # uv lives there on this laptop
uv sync --locked --project infra/docker/rag-ingestion
uv sync --locked --project infra/docker/llm-agent-tooling --extra feast --extra rag-query --group test
uv lock --check --project infra/docker/rag-ingestion && uv lock --check --project infra/docker/llm-agent-tooling
```

Never edit `uv.lock` by hand. To change a dependency, edit `pyproject.toml` and run `uv lock`.

## 4. Local PostgreSQL + pgvector

```bash
docker run -d --name ewallet-rag-pgvector --memory 512m -p 127.0.0.1:15433:5432 \
  -e POSTGRES_USER=rag -e POSTGRES_PASSWORD=rag-local-only -e POSTGRES_DB=rag pgvector/pgvector:0.8.1-pg17
printf 'EWALLET_RAG_PG_DSN=postgresql://rag:rag-local-only@127.0.0.1:15433/rag\nEWALLET_RAG_PUBLICATION_BASE=%s\n' \
  "$HOME/.cache/ewallet-rag-v2/publications" > ~/.config/ewallet-rag/runtime-v2.env && chmod 600 ~/.config/ewallet-rag/runtime-v2.env
```

The schema (`CREATE EXTENSION vector` and the revision tables) is created by the first `build`.

## 5. Local tests

```bash
R=infra/docker/rag-ingestion/.venv/bin/python; T=infra/docker/llm-agent-tooling/.venv/bin/python
EWALLET_RAG_TEST_PG_DSN=postgresql://rag:rag-local-only@127.0.0.1:15433/rag \
  $R -m pytest -q tests/llm_agent/test_rag_v2_units.py tests/llm_agent/test_rag_v2_lifecycle_pg.py
$T -m pytest -q tests/llm_agent/test_phase_d_tools.py tests/llm_agent/test_agi_feature_targets.py tests/llm_agent/test_agi_chart.py
bash scripts/validation/validate_rag_dag_import.sh ~/miniconda3/envs/airflow/bin/python /tmp/dag-parse.json
```

`test_rag_v2_lifecycle_pg.py` creates and drops its own database. It covers scenarios A–D:
A builds v1, B updates to v2, C runs the invalid v3 that gets REJECTED while v2 stays active,
and D rolls back to v1. It also checks idempotency and MCP retrieval.

## 6. Airflow DAG

```bash
scripts/llm_agent/rag_isolated_airflow.sh start          # UI http://127.0.0.1:8095, only this DAG
EWALLET_RAG_ENV_FILE=~/.config/ewallet-rag/runtime-v2.env scripts/llm_agent/rag_isolated_airflow.sh airflow \
  dags trigger rag_fraud_policy_ingestion -c '{"source_location":"data/llm_agent/rag/fraud-policy-v2","datahub_mode":"plan_only"}'
scripts/llm_agent/rag_isolated_airflow.sh stop
```

The params are `source_location` (repository corpus or `gs://` prefix), `min_recall` (`1.0` or
`0.5`), `datahub_mode` (`publish` or `plan_only`) and `run_label`. The run artifacts go to
`~/ewallet-evidence/rag-v2/runs/rag_<run>/`.

## 7–10. Build, validate, activate, rollback (CLI = one DAG task each)

```bash
export EWALLET_RAG_ENV_FILE=~/.config/ewallet-rag/runtime-v2.env
I="infra/docker/rag-ingestion/.venv/bin/python -m ops.llm_agent.rag_ingest"
S="--run-label v2run --source-location data/llm_agent/rag/fraud-policy-v2"
for st in discover chunk embed build; do $I $st $S; done   # 7. candidate.json: revision id, CANDIDATE
$I validate $S                 # 8. validation.json: 4 checks; exit 1 and REJECTED if any fails
$I activate $S                 # 9. activation.json: SWITCHED or ALREADY_ACTIVE (VALIDATED only)
$I datahub $S --datahub-mode plan_only
$I status                      # active, previous, every revision and the activation log
$I rollback                    # 10. back to the previous revision (or: rollback --to <revision_id>)
```

A failed validation leaves the candidate REJECTED, and `activate` refuses it.

## 11. MCP retrieval check

```bash
EWALLET_RAG_PG_DSN=postgresql://rag:rag-local-only@127.0.0.1:15433/rag \
  infra/docker/rag-ingestion/.venv/bin/python -m ops.llm_agent.rag_smoke --expect-revision <revision_id>
```

The command prints `RAG_SMOKE_SUMMARY {...}`: the active revision is VALIDATED, it is the expected
revision, and every citation carries that `feature_index_revision`. On GKE:
`scripts/llm_agent/rag_v2_gke.sh smoke <rag-ingestion image digest> --expect-revision <id>`.

## 12. Jenkins CI/CD

Job `edai2-rag-v2` (JCasC in `infra/kubernetes/jenkins/jenkins.yaml`) polls GitHub every 2 minutes.
It watches the branch in `EDAI2_RAG_BRANCH` (default `*/main`) and runs `Jenkinsfile.rag` with no
approval step:

1. Locked tests.
2. Cloud Build of `mcp-tools` and `rag-ingestion`; the Artifact Registry digests go to `images.json`.
3. `scripts/ci/rag_release.sh release`, which records the Helm revision, runs
   `helm upgrade llm-agent-mcp --reuse-values -f rag-v2/mcp.yaml` with the new digest, then checks
   the rollout, the digest readback and the smoke Job.
4. On any failure it runs `helm rollback` to the recorded revision and repeats the smoke.

Releases use `--history-max 0`, because pruning old Helm history needs Secret `delete`, which the
release identity does not have. Run a rollback drill from the Jenkins pod (GKE's DNS endpoint
rejects service-account tokens from the laptop):
`kubectl -n ewallet-ci exec deploy/jenkins -c jenkins -- bash -c 'cd /var/jenkins_home/workspace/edai2-rag-v2 && K=$(mktemp) && scripts/ci/rag_release.sh identity $K && KUBECONFIG=$K scripts/ci/rag_release.sh release --mcp-image <bad digest> --rag-image <rag digest> --git-sha <sha> --evidence-dir /tmp/drill'`
It must end with `FAILED_ROLLED_BACK`. While the cluster sleeps, a pushed commit is built at the
next wake (the first poll finds it).

One-time setup (owner): `kubectl apply -f infra/kubernetes/jenkins/rbac/rag-v2-release.yaml`, then
re-render and restart Jenkins with the new JCasC, then restart it **once more**. A job that Job DSL
creates during startup does not start its SCM trigger, and no `scm-polling.log` appears. After the
second restart the first poll prints `no previous build to compare to` and starts build #1. To
trigger a build, push a commit to the watched branch. The evidence is the build's archived `evidence/rag-v2/<build>/`.

## 12a. Shared Airflow on GKE (RAG DAG release)

**Architecture.** Namespace `ewallet-airflow` (`infra/kubernetes/airflow/shared-airflow.yaml`):

* One Deployment `airflow` (1 replica, `Recreate`). It runs `api-server` (UI, REST and execution API), `scheduler` (LocalExecutor, so RAG tasks run in this container) and `dag-processor`. Init containers copy the auth file and run `airflow db migrate`.
* Metadata lives in its own StatefulSet `airflow-postgres` (PVC `data-airflow-postgres-0`). It is separate from the RAG database.
* Task logs and RAG run directories live on PVC `airflow-data`.
* The image is the `airflow` target of `infra/docker/rag-ingestion/Dockerfile`. The Airflow 3.3.1 base gets `/opt/venv` from the same `uv.lock` (`uv sync --locked`), the ONNX model and the RAG modules. The DAG, the modules and the venv therefore come from one Git SHA. The DAG carries the tag `release:<sha12>`.
* GCS access uses Workload Identity: KSA `ewallet-airflow/airflow` holds `roles/storage.objectUser` on the managed folder `rag-v2/` only. Tasks reach pgvector as `rag_writer` (Secret `rag-pgvector-writer`).
* The only Service is the ClusterIP `airflow-api:8080`. NetworkPolicies admit Jenkins only. There is no Ingress or LoadBalancer.
* Only the RAG DAG is onboarded. Data/ML DAGs stay on their local Airflow runtimes until a separate migration.

**First start (owner, once per cluster):**
```bash
scripts/llm_agent/rag_v2_gke.sh airflow-iam                    # managed folder + WI binding
scripts/llm_agent/rag_v2_gke.sh airflow-apply                  # Secrets, manifest, rollout, retain-pv
kubectl apply -f infra/kubernetes/rag-v2/pgvector.yaml          # pgvector ingress admits Airflow
kubectl apply -f infra/kubernetes/jenkins/rbac/rag-v2-release.yaml
```
It starts with the bare `apache/airflow` image, which has no DAG. The first Jenkins release puts in the real image.

**UI:** run `scripts/llm_agent/rag_v2_gke.sh airflow-ui start` and open http://127.0.0.1:18095 as user `admin` (the command prints how to read the password). Stop it with `airflow-ui stop`.

**Jenkins DAG release (`scripts/ci/rag_release.sh release`):**

1. Record the previous Helm revision and MCP image, the Airflow image and its `ewallet.io/release-sha`, and the active index revision (from smoke).
2. Run a DagBag validation Job with the new image: 7 tasks, tag `release:<sha12>`, no import errors. Nothing has changed yet.
3. Upgrade MCP with Helm and verify it.
4. Wait until no RAG DAG run is queued or running, so code never switches under a run. Then patch every container of `airflow` to the new image.
5. **DAG revision check:** the Airflow API (`/api/v2/dags/rag_fraud_policy_ingestion`) must report `release:<sha12>`, not paused, and `importErrors` must be 0 (`python3 -m scripts.ci.airflow_api release --sha <sha>`).
6. Ingestion runs only if the commits since the last successful build touch `INGEST_PATHS` (`Jenkinsfile.rag`). It triggers `rag-release-<sha12>-<time>` with the approved corpus `RAG_APPROVED_CORPUS`, waits for it to finish, and reads the revision and the decision (`SWITCHED` or `ALREADY_ACTIVE`) from the task logs.
7. MCP smoke runs with `--expect-revision <that revision>`. Any other change logs `INGESTION_SKIPPED`.

An unchanged corpus is an idempotent no-op: `created=false`, the parquet is `REUSED`, and the log says `ALREADY_ACTIVE`. Only a Git push triggers a release. A file changed directly in GCS is **not** detected. While the cluster sleeps, a push is built at the next wake.

**Failure handling:** the release undoes its changes in this order, verifying each one:

1. Index: a Job `rag_ingest rollback --to <previous>`, then smoke on that revision. This runs only if the active revision moved.
2. Airflow image and its release SHA.
3. `helm rollback`.

The result is `FAILED_ROLLED_BACK` (exit 1), or `ROLLBACK_UNVERIFIED` (exit 2) if a compensation could not be verified. This is not atomic. Candidates are never deleted, and Airflow history is kept because only the image changes.

**Manual DAG rollback:** pass the previous image and SHA to `airflow_deploy` from the Jenkins pod:
`kubectl -n ewallet-airflow patch deployment airflow ...`. Simpler: run the release with the previous build's digests from its `images.json`.

**Manual index rollback:** `python -m ops.llm_agent.rag_ingest rollback --to <revision>` (section 10). On GKE, run it from the rag-ingestion image as a Job with the label `ewallet.io/rag-client=true` and Secret `ewallet-rag/rag-pgvector-writer`.

## 12b. PostgreSQL PV retention

`scripts/llm_agent/rag_v2_gke.sh retain-pv` runs on every `apply` and `airflow-apply`. It patches only the bound PVs of `ewallet-rag/data-rag-pgvector-0`, `ewallet-airflow/data-airflow-postgres-0` and `ewallet-airflow/airflow-data` to `Retain`, then reads them back. It is idempotent and prints `PV_RETAIN ... before= after= pvc_phase=`. The StorageClass stays `Delete`. Jenkins has no PV permission, so the owner runs this step.

**Retain is not a backup.** It only keeps the disk when the PVC is deleted. A dropped table, bad SQL or zone loss still loses data. The rebuildable sources are the corpus in Git/GCS and the parquet publications in `rag-v2/publications/`. If a released PV must ever be re-bound, clear its `claimRef` by hand (owner).

## 12c. DataHub on GKE (RAG lineage)

**Design** is the same as the local quickstart (v1.7.0.1); see `infra/kubernetes/datahub/datahub.yaml`, namespace `ewallet-datahub`.

| Component | Role |
|---|---|
| `datahub-gms` | metadata service; also the internal schema registry and the MCE/MAE/PE consumers |
| `datahub-frontend` | UI |
| `datahub-actions` | DataHub actions |
| `datahub-mysql` | MySQL 8.2, primary metadata store |
| `datahub-opensearch` | OpenSearch 2.19.3, single node; search and the lineage graph |
| `datahub-broker` | Kafka 8.2.2, one broker in KRaft mode |
| SystemUpdate Job | runs once per apply, before GMS |

* Images are pinned by digest.
* The quickstart default secrets are **not** used. `datahub-apply` generates Secret `datahub-core`: MySQL root, system client, token signing key and salt, frontend secret, and the UI user `datahub` with a generated password.
* There is no external exposure: GMS admits only the DataHub pods and the shared Airflow.
* The 3 PVs are Retain (`retain-pv`).

**Start:**
```bash
scripts/llm_agent/rag_v2_gke.sh datahub-apply     # storage -> SystemUpdate -> GMS -> UI/actions -> retain-pv
scripts/llm_agent/rag_v2_gke.sh airflow-apply     # Airflow gets DATAHUB_GMS_URL + egress to GMS
kubectl -n ewallet-airflow rollout restart deploy/airflow
```

**UI:** run `scripts/llm_agent/rag_v2_gke.sh datahub-ui start` and open http://127.0.0.1:19002 as user `datahub`. The command prints how to read the password. Stop it with `datahub-ui stop`.

**Publishing:** Jenkins triggers the DAG with `datahub_mode=publish`. `publish_datahub_lineage` emits lineage and quality assertions, reads every aspect back, and checks search/lineage visibility. If anything is missing, the task fails. The release then also requires `dag-run.json` to show `"datahub": "PUBLISHED_AND_READ_BACK"`. If DataHub is down, the run fails before MCP is declared verified, the release rolls back, and the active index is kept: lineage is never skipped silently.

To find the lineage in the UI, search `ewallet_rag_v2_fraud_policy_chunks`. The dataset `postgres rag.public.ewallet_rag_v2_fraud_policy_chunks_<hash>` shows its upstream corpus and its assertions.

**Sleep and wake:** DataHub sleeps with the cluster and its data stays on Retain PVs. After a wake, wait until `kubectl -n ewallet-datahub get pods` shows GMS ready before pushing. Otherwise the release fails at publish and rolls back. DataHub needs the 6th node (about 1.6 vCPU and 7 GiB requested), so wake with `--num-nodes 6`.

## 13. Deploy to GKE (first time)

```bash
scripts/llm_agent/rag_v2_gke.sh apply            # namespace ewallet-rag, generated auth Secret, pgvector, wait
scripts/llm_agent/rag_v2_gke.sh secrets          # rag-pgvector-mcp (ewallet-mcp), rag-pgvector-client (ewallet-rag)
scripts/llm_agent/rag_v2_gke.sh upload data/llm_agent/rag/fraud-policy-v1   # and v2, v3-invalid
scripts/llm_agent/rag_v2_gke.sh forward start && scripts/llm_agent/rag_v2_gke.sh env
# run the DAG with EWALLET_RAG_ENV_FILE=~/.config/ewallet-rag/runtime-v2-gke.env and
# source_location=gs://ewallet-data-ai-platform-hg26-data/rag-v2/corpora/fraud-policy-v1
helm upgrade llm-agent-mcp infra/helm/llm-agent-platform -n ewallet-mcp --reuse-values \
  -f infra/helm/llm-agent-platform/rag-v2/mcp.yaml          # or let Jenkins do it with a new image
scripts/llm_agent/rag_v2_gke.sh status
```

Activate a revision before switching MCP; otherwise feature-rag-mcp readiness reports
`rag_no_active_revision`. Never delete the PVC `data-rag-pgvector-0` or the GCS prefix `rag-v2/`.

## 14. Evidence

The owner's step-by-step evidence and acceptance run (wake, release, DataHub, drill, screenshots,
sleep, checklist A1–A9) is in [`RAG_V2_EVIDENCE_RUNBOOK.md`](RAG_V2_EVIDENCE_RUNBOOK.md).

* Copy each run directory (`candidate.json`, `validation.json`, `activation.json`, `datahub.json`)
  to `~/ewallet-evidence/rag-v2/gke/rag-lifecycle/`.
* Save `rag_v2_gke.sh status` before and after each step, and the smoke summary.
* Save the Jenkins console and its archived `evidence/rag-v2/<build>/` to
  `~/ewallet-evidence/rag-v2/gke/rag-cicd/`.
* Take screenshots only of real screens (Airflow grid, Jenkins stage view, Artifact Registry
  digest, DataHub lineage) into `.../screenshots/`. Never fabricate an image or a result.

## 15. Sleep GKE safely

```bash
scripts/llm_agent/rag_v2_gke.sh forward stop
python3 ops/gcp/cloud_lab.py plan-sleep           # must say SAFE_TO_SLEEP for a plain sleep
CLOUD_LAB_APPROVED=yes python3 ops/gcp/cloud_lab.py sleep --execute --confirm-cluster ewallet-dev
python3 ops/gcp/cloud_lab.py status               # 0 nodes
```

Shared Airflow sleeps with the cluster. Its pod returns on wake, and so do its metadata and logs, which live on Retain PVs. A sleeping cluster processes no push and no DAG run. Wake with a plain resize to 5 nodes and label 3 nodes `ewallet.io/g3-llm=true`. Before `plan-sleep`, scale `airflow` to 0 if it blocks (`kubectl -n ewallet-airflow scale deploy/airflow --replicas=0`; scale it to 1 after wake).

Before `plan-sleep`, scale `feature-rag-mcp` and `drift-mcp` back to 0
(`kubectl -n ewallet-mcp scale deploy/feature-rag-mcp deploy/drift-mcp --replicas=0`). Every Helm
upgrade or rollback restores the chart's 2 replicas, and their PDBs then block a plain sleep.

If `plan-sleep` lists PDB blockers (feature-rag-mcp has a PDB), stop and ask the owner. Guarded
flags (`--scale-pdb-guarded`, `--pause-keda`, `--also-approve`) need a fresh owner approval.
The pgvector data survives the sleep on its PVC.

## 16. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| validate REJECTED, completeness `served_chunks < registered_chunks` | an `event_timestamp` is in the future, so Feast materializes nothing after it. Date documents in the past (publish refuses future timestamps). |
| `type "vector" does not exist` | the extension is missing; `build` creates it as owner, and the GKE init script creates it in `rag`. |
| MCP `rag_no_active_revision` / pods not ready | no revision is active yet: run `activate` (or `rollback --to`) first. |
| `rag_index_provenance_mismatch` | a served row differs from its revision manifest; rebuild the candidate, never edit tables. |
| `permission denied` as rag_mcp | expected for writes; the MCP role is read-only. |
| port-forward stalls | `rag_v2_gke.sh forward stop && rag_v2_gke.sh forward start`. |
| release `feature-rag-mcp has 0 replicas` | the cloud-lab sleep scaled it to 0 and Helm keeps that; `kubectl -n ewallet-mcp scale deploy/feature-rag-mcp --replicas=1`, and scale back to 0 before sleep |
| new Jenkins job never polls | restart Jenkins once after the job exists (see 12) |
| `DataHub lineage was not published and read back` | GMS not ready (after wake) or unreachable from Airflow; check `kubectl -n ewallet-datahub get pods` and the `publish_datahub_lineage` log, then push again |
| `AIRFLOW_RELEASE_MISMATCH` | the scheduler has not parsed the new DAG (wait for the 60 s refresh) or the image is from another SHA; the release restores the previous image |
| api-server `Permission denied: passwords.json` | the SimpleAuthManager opens it read-write; it must come from the `auth-file` init container (emptyDir), not the Secret mount |
| Jenkins `ROLLBACK_UNVERIFIED` | stop releases; compare `release.env` (previous state) with the live Helm revision, Airflow image and `rag_v2_gke.sh status`, and restore by hand |
| Jenkins `FAILED_ROLLED_BACK` | the new image failed verification and the previous Helm revision is serving again; see `release/` in the build artifacts. |
