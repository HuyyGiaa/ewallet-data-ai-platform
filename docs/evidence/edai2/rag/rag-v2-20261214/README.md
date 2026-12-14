# RAG-V2 evidence on GKE, 2026-12-14

Owner-run evidence for the RAG-V2 pipeline on the `ewallet-dev` GKE cluster (6 nodes), source commit
`e532dba3af01ef78e6f9d95307e47d14920247e7`. It is the evidence of
[RAG_PIPELINE.md §9](../../../../edai2/rag/RAG_PIPELINE.md#9-verification-on-gke-2026-12-14) and of
[CICD_RELEASE_EVIDENCE.md §7](../../../../edai2/cicd/CICD_RELEASE_EVIDENCE.md#7-rag-v2-release-on-gke-2026-12-14).

The run followed `docs/runbooks/edai2/llm_agent/RAG_V2_EVIDENCE_RUNBOOK.md`:

1. **Preflight.** Workloads ready, active revision and PV retention recorded.
2. **Release.** Jenkins job `edai2-rag-v2` build #12 (started by the owner with Build Now on `main`), ending `Finished: SUCCESS`.
3. **Drill.** The same release, run from the Jenkins pod with the build #12 images and the invalid corpus `fraud-policy-v3-invalid`, ending `FAILED_ROLLED_BACK`, exit 1.

Screenshots were taken by the owner and are unedited. Text files are command output, copied unchanged.
`SHA256SUMS` covers every file in this folder except itself and this README.

## Text records

| File | Content |
|---|---|
| `00-git-sha.txt` | commit the run used |
| `01-nodes.txt` | 6 nodes Ready |
| `02-pods.txt` | pods of `ewallet-rag`, `ewallet-airflow`, `ewallet-datahub` before the release |
| `02-rag-status-before.txt` | active revision, revision table and activation log before the release |
| `03-retain-pv.txt` | `retain-pv`: 6 PVs `Retain`, PVCs `Bound` |
| `04-jenkins-12-console.txt` | full console of build #12 (ANSI codes removed) |
| `05-drill-start.txt`, `05-drill-v3-invalid.txt` | start time and output of the invalid-corpus drill |
| `07-agent-start.txt`, `07-agent-mcp-log.txt` | start time of the agent request, and the `feature-rag-mcp` log lines of request `nl-7371e7e0b54b8b196a7e9fe8d19f58cd` |
| `06-rag-status-after.txt` | the same status after the drill: active revision and activation log unchanged |
| `release-run/*.json` | artifacts of DAG run `rag-release-e532dba3af01-20261214t033151`: documents, candidate, validation, activation, DataHub |
| `drill-v3-run/*.json` | artifacts of DAG run `rag-release-e532dba3af01-20261214t035053`; there is no `activation.json` because activation never ran |

## Screenshots

| File | Shows |
|---|---|
| `RAG-01_gke_workloads_ready_v2.png` | GKE Workloads for `ewallet-airflow`, `ewallet-datahub`, `ewallet-mcp`, `ewallet-rag`: 11 workloads OK |
| `RAG-02_active_revision_before_v2.png` | `rag_v2_gke.sh status` before the release: active v2, v3 REJECTED, 4 activation-log rows |
| `RAG-05_jenkins_stage_view_v2.png` | Stage View of `edai2-rag-v2`, build #12 green in every stage |
| `RAG-06_jenkins_console_verified_v2.png` | console end of build #12: `MCP_VERIFIED`, `AIRFLOW_DAG_RUN`, `INGESTION_VERIFIED`, `RELEASE_VERIFIED helm 36`, `Finished: SUCCESS` |
| `RAG-07a_artifact_registry_images_v2.png` | Artifact Registry `ewallet-platform`: `mcp-tools`, `rag-airflow`, `rag-ingestion` updated by build #12 |
| `RAG-07b_artifact_registry_rag_ingestion_digest_v2.png` | `rag-ingestion` version `8d087116aa58` tagged with the commit SHA |
| `RAG-08_airflow_dag_success_v2.png` | Airflow Graph of run `rag-release-e532dba3af01-20261214t033151`: 7 tasks success, triggered by `jenkins` |
| `RAG-09_airflow_datahub_task_log_v2.png` | log of `publish_datahub_lineage`: `published with readback aspects=29 visibility="VISIBLE"` |
| `RAG-10_datahub_lineage_v2.png` | DataHub Lineage: GCS corpus, Airflow task, pgvector dataset of revision v2 |
| `RAG-11_datahub_assertions_v2.png` | DataHub Quality, Assertions: 5 assertions passing |
| `RAG-12_gcs_publication_v2.png` | `gcloud storage ls -l` of the v2 publication: `chunks.parquet`, 27,753 bytes |
| `RAG-13_pgvector_smoke_v2.png` | `rag_v2_gke.sh smoke` with the build #12 image: `verdict: PASS` |
| `RAG-14_pv_retain_v2.png` | `rag_v2_gke.sh retain-pv`: 6 PVs Retain and Bound |
| `RAG-15_drill_v3_console_v2.png` | drill output: DAG run failed on v3, active index unchanged, `FAILED_ROLLED_BACK`, `EXIT=1` |
| `RAG-16_drill_v3_airflow_grid_v2.png` | Airflow Graph of the drill run: `validate_candidate_index` failed, `activate_revision` upstream_failed |
| `RAG-17_drill_v3_datahub_failed_v2.png` | DataHub v3 dataset: the recall@k assertion failing, the other 4 passing |
| `RAG-18_active_revision_after_v2.png` | `rag_v2_gke.sh status` after the drill: active v2, activation log still 4 rows |
| `RAG-19a_agent_answer_features_v2.png` | kagent UI, `fraud-coordinator`: the transaction request, model score and Feast features |
| `RAG-19b_agent_answer_citations_v2.png` | the same answer: 3 policy citations from `gs://…/rag-v2/corpora/fraud-policy-v2/` |
| `RAG-19c_agent_answer_citation_json_v2.png` | the structured answer: each citation with `feature_revision` `fraud-policy-v2-20261209-58a5ae93ec63` and its source checksum |

Not captured: RAG-03 (Jenkins during Cloud Build) and RAG-04 (Airflow while running) were planned as in-progress views and were not taken; the finished views RAG-05, RAG-06 and RAG-08 cover the same steps.
