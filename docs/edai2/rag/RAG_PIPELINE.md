# RAG Knowledge Pipeline and Governance

This document describes how the platform turns internal fraud-policy documents into knowledge that the
fraud-investigation agents can retrieve and cite. It covers the design of RAG-V2, which runs on GKE:
- a versioned corpus on GCS;
- a 7-task Airflow DAG on the shared Airflow;
- Feast publication into PostgreSQL with pgvector;
- validated, revisioned indexes;
- lineage and quality assertions in DataHub;
- an automatic release through Jenkins.

Section 9 gives the owner-run evidence of 2026-12-14. Operating instructions are in the
[RAG-V2 runbook](../../runbooks/edai2/llm_agent/RAG_V2_RUNBOOK.md); the evidence procedure is in the
[RAG-V2 evidence runbook](../../runbooks/edai2/llm_agent/RAG_V2_EVIDENCE_RUNBOOK.md).

**Contents**

1. [Purpose](#1-purpose)
2. [Architecture](#2-architecture)
3. [Corpus versions](#3-corpus-versions)
4. [Pipeline tasks](#4-pipeline-tasks)
5. [Revisions, validation and activation](#5-revisions-validation-and-activation)
6. [Retrieval through MCP](#6-retrieval-through-mcp)
7. [Governance in DataHub](#7-governance-in-datahub)
8. [Release through Jenkins](#8-release-through-jenkins)
9. [Verification on GKE, 2026-12-14](#9-verification-on-gke-2026-12-14)
10. [Reproducibility and provenance](#10-reproducibility-and-provenance)
11. [Limitations](#11-limitations)
12. [History](#12-history)

**Source references.** Code links point at commit
[`e532dba3`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/tree/e532dba3af01ef78e6f9d95307e47d14920247e7),
the commit the 2026-12-14 run was released from.

## 1. Purpose

When an agent explains why a payment looks suspicious, it must cite the internal policy that applies, for
example the rule that an account-takeover alert fails closed to manual review. The citation must be
reproducible: it names the document, the chunk, the corpus revision and the index revision that produced it.

The pipeline therefore treats the knowledge base as a data product:

- the corpus is versioned in Git and on GCS, and every document has a SHA-256 in its manifest;
- chunk identities and embeddings are deterministic;
- every build produces an isolated **candidate** index revision;
- a candidate becomes active only after it passes four checks on its own rows;
- the agents read only the active revision, and a rollback is one transaction;
- lineage and quality results are recorded in DataHub and read back.

This corpus is unrelated to the transaction datasets of the Feature Store. It is a small, separately
versioned set of policy texts.

## 2. Architecture

```mermaid
flowchart LR
    GIT["Git push on main"] --> J["Jenkins edai2-rag-v2"]
    J -->|"Cloud Build"| AR[("Artifact Registry<br/>mcp-tools, rag-ingestion, rag-airflow")]
    J -->|"helm upgrade"| MCP["feature-rag-mcp<br/>(ewallet-mcp)"]
    J -->|"image patch + trigger"| AF
    subgraph AF["Shared Airflow (ewallet-airflow)"]
        T1["discover_documents"] --> T2["parse_and_chunk"] --> T3["generate_embeddings"]
        T3 --> T4["build_candidate_index"] --> T5["validate_candidate_index"]
        T5 --> T6["activate_revision"] --> T7["publish_datahub_lineage"]
    end
    CORPUS[("GCS rag-v2/corpora/<br/>manifest + documents")] --> T1
    T4 -->|"Parquet"| PUB[("GCS rag-v2/publications/<br/>revision/chunks.parquet")]
    T4 -->|"Feast publish"| PG[("PostgreSQL + pgvector<br/>(ewallet-rag)")]
    T6 -->|"switch active row"| PG
    T7 -->|"lineage + assertions"| DH[("DataHub on GKE<br/>(ewallet-datahub)")]
    PG -->|"active revision only"| MCP
    MCP --> AG["Fraud agents"]
```

| Component | Where it runs | Role |
|---|---|---|
| Corpus | GCS `gs://ewallet-data-ai-platform-hg26-data/rag-v2/corpora/`, mirrored from `data/llm_agent/rag/` | approved source documents with manifest and evaluation queries |
| Airflow 3.3.1 | GKE `ewallet-airflow`: one Deployment (api-server, scheduler with LocalExecutor, dag-processor) and its own PostgreSQL | runs the DAG `rag_fraud_policy_ingestion`; only this DAG is onboarded |
| Feast 0.67 | inside the task image | SQL registry and online store in PostgreSQL, one FeatureView per revision |
| PostgreSQL + pgvector | GKE `ewallet-rag`, StatefulSet `rag-pgvector`, database `rag` | chunk tables per revision, revision table, active revision, activation log |
| `feature-rag-mcp` | GKE `ewallet-mcp`, Helm release `llm-agent-mcp` | MCP tools `knowledge_search` and `chunk_lookup` for the agents |
| DataHub v1.7 | GKE `ewallet-datahub` (GMS, frontend, actions, MySQL, OpenSearch, Kafka) | lineage and quality assertions of each revision |
| Jenkins | GKE `ewallet-ci`, job `edai2-rag-v2` | builds the images and releases MCP, the DAG and the index together |

The services have no external exposure. Airflow and DataHub are reached through `kubectl port-forward`
(`scripts/llm_agent/rag_v2_gke.sh airflow-ui start` and `datahub-ui start`). NetworkPolicies admit:
- Jenkins and the Airflow tasks to pgvector;
- Airflow to DataHub GMS;
- Jenkins to the Airflow API.

PostgreSQL uses three roles:
- `postgres`, for initialisation only;
- `rag_writer`, which owns the data and is used by the Airflow tasks;
- `rag_mcp`, read-only, used by MCP and the smoke Job.

## 3. Corpus versions

The repository holds three corpus versions under
[`data/llm_agent/rag/`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/tree/e532dba3af01ef78e6f9d95307e47d14920247e7/data/llm_agent/rag).
Each version has its own `manifest.json` and `evaluation.json`.

| Version | Corpus revision | Documents | Evaluation | Role |
|---|---|---|---|---|
| `fraud-policy-v1` | `fraud-policy-v1-20261030` | `policy-account-takeover`, `policy-payment-anomaly` | 2 queries, top-k 2 | baseline |
| `fraud-policy-v2` | `fraud-policy-v2-20261209` | v1 plus `policy-merchant-refund-abuse`; the account-takeover policy gains the SIM-swap rule | 4 queries, top-k 2 | current approved corpus |
| `fraud-policy-v3-invalid` | `fraud-policy-v3-20261209` | same two document IDs, but `policy-account-takeover` holds an unrelated office notice; checksums and format are valid | 2 queries, top-k 2 | negative test: must be rejected |

All versions share the same embedding settings:
- model `sentence-transformers/all-MiniLM-L6-v2` at revision `1110a243fdf4706b3f48f1d95db1a4f5529b4d41`;
- 384 dimensions;
- chunks of 80 words with a 16-word overlap.

The approved corpus is set in `Jenkinsfile.rag` (`RAG_APPROVED_CORPUS`). Changing it is a Git change.

## 4. Pipeline tasks

The DAG
[`rag_fraud_policy_ingestion`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/e532dba3af01ef78e6f9d95307e47d14920247e7/data_platform/orchestration/airflow/dags/rag_fraud_policy_ingestion.py)
has seven tasks. Each task runs one stage of
[`ops/llm_agent/rag_ingest.py`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/e532dba3af01ef78e6f9d95307e47d14920247e7/ops/llm_agent/rag_ingest.py)
and writes one JSON artifact to the run directory on the PVC `airflow-data`. The next task reads that artifact.

| Task | What it does | Artifact |
|---|---|---|
| `discover_documents` | copies the manifest and documents from GCS, recomputes every SHA-256 and stops on any mismatch, duplicate ID or path outside the corpus; records the runtime identity (commit, Python, package versions) | `documents.json` |
| `parse_and_chunk` | splits each document into 80-word windows that advance by 64 words; builds the chunks twice and fails if the results differ; chunk ID is `<document_id>:<ordinal>` | `chunks.json` |
| `generate_embeddings` | runs the pinned model with onnxruntime on the CPU (no PyTorch, no hosted API), mean-pooled and L2-normalised; fails on a wrong dimension, a non-finite value or a norm more than 0.001 from 1 | `embeddings.json` |
| `build_candidate_index` | computes the revision ID, writes `chunks.parquet` to `rag-v2/publications/<revision>/`, publishes it through Feast into its own pgvector table, and registers the revision as `CANDIDATE` | `candidate.json` |
| `validate_candidate_index` | runs the four checks of §5 on the candidate's own rows; marks it `VALIDATED` or `REJECTED`, and fails the task on `REJECTED` | `validation.json` |
| `activate_revision` | switches the active row to the candidate in one transaction; only a `VALIDATED` revision is accepted | `activation.json` |
| `publish_datahub_lineage` | emits lineage and assertions, reads every aspect back and checks search and lineage visibility; runs with trigger rule `all_done`, so a rejected candidate is also recorded | `datahub.json` |

Because `publish_datahub_lineage` runs even after a failure, a run with a rejected candidate shows it as
`failed` as well. The run as a whole is still `failed`, and `activate_revision` stays `upstream_failed`
(Figure 15).

The task image (`rag-airflow`) is built from the same `uv.lock` as the ingestion image. The DAG, the
modules and the virtual environment therefore come from one Git SHA, and the DAG carries the tag
`release:<sha12>`.

## 5. Revisions, validation and activation

**Revision identity.** A revision ID is `<corpus_revision>-<sha256(publication)[:12]>`, for example
`fraud-policy-v2-20261209-58a5ae93ec63`. Building the same corpus again gives the same ID, so the build is
idempotent:
- `created: false`;
- the Parquet is `REUSED`;
- the decision is `ALREADY_ACTIVE`.

**Tables** in database `rag`
([`revisions.py`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/e532dba3af01ef78e6f9d95307e47d14920247e7/ai_platform/llm_agent/rag/revisions.py)):

| Table | Content |
|---|---|
| `ewallet_rag_v2_fraud_policy_chunks_<id>` | one online table per revision: vector, text, provenance |
| `rag_index_revision` | every revision with status `CANDIDATE`, `VALIDATED` or `REJECTED`, its manifest and its chunk IDs |
| `rag_active_revision` | one row per corpus: active and previous revision |
| `rag_activation_log` | every `ACTIVATE` and `ROLLBACK` |

**Validation.** [`validation.py`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/e532dba3af01ef78e6f9d95307e47d14920247e7/ai_platform/llm_agent/rag/validation.py)
runs four checks against the candidate's rows in PostgreSQL:

| Check | Passes when |
|---|---|
| `completeness` | every registered chunk is served by the candidate and every document has chunks |
| `embedding_validity` | every vector has the manifest dimension, finite values and a non-zero norm |
| `retrieval_quality` | the evaluation queries retrieve chunks of their expected documents with recall@k at least `min_recall` (1.0) |
| `citation_integrity` | every hit is a trusted chunk of this revision, with matching checksum and revisions |

**Activation and rollback.** Both lock the corpus row (`SELECT … FOR UPDATE`). Only a `VALIDATED` revision
can become active, and a `REJECTED` candidate never touches the active row. A rollback switches back to the
previous revision, or to a named one, and is logged. Candidates are never deleted.

## 6. Retrieval through MCP

`feature-rag-mcp` serves the tools `knowledge_search` and `chunk_lookup`. Their public contract and citation
fields did not change from the earlier design. On every request,
[`ActiveRevisionRetriever`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/e532dba3af01ef78e6f9d95307e47d14920247e7/ai_platform/llm_agent/rag/retriever.py)
does the following:

1. It reads the active revision.
2. It ranks that revision's chunks with a pgvector cosine query.
3. It fetches the rows with Feast `get_online_features`.
4. It checks every citation against the revision manifest.

Each citation carries `chunk_id`, `document_id`, `feature_index_revision` and the score.

Ranking is a direct pgvector query rather than Feast's `retrieve_online_documents_v2`. On the PostgreSQL
store, Feast 0.67 returned keys and distances that did not line up.

The same retrieval path is used by the smoke check
([`ops/llm_agent/rag_smoke.py`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/e532dba3af01ef78e6f9d95307e47d14920247e7/ops/llm_agent/rag_smoke.py)),
which runs as a Job with the `rag_mcp` role and prints `RAG_SMOKE_SUMMARY` with a `verdict`.

## 7. Governance in DataHub

[`governance.py`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/e532dba3af01ef78e6f9d95307e47d14920247e7/ai_platform/llm_agent/rag/governance.py)
publishes one dataset per revision, `postgres rag.public.ewallet_rag_v2_fraud_policy_chunks_<hash>`. Its
upstream is the GCS corpus dataset, linked through the Airflow task. It carries five custom assertions in
the category *E-Wallet RAG Data Contract*:

1. every source document's SHA-256 equals the versioned manifest;
2. every registered chunk is served by the candidate, and every document has chunks;
3. every embedding has the manifest dimension, finite values and non-zero norm;
4. evaluation queries retrieve chunks of the expected policy documents (recall@k);
5. every hit cites a trusted chunk with matching checksum and revisions.

The task reads every aspect back and checks that the dataset is visible in search and lineage. If DataHub
is unreachable or an aspect is missing, the task fails. The release then rolls back (§8), so lineage is never
skipped silently.

## 8. Release through Jenkins

The job `edai2-rag-v2` runs
[`Jenkinsfile.rag`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/e532dba3af01ef78e6f9d95307e47d14920247e7/Jenkinsfile.rag).
It polls `main` every 2 minutes and has no approval step. Its release script is
[`scripts/ci/rag_release.sh`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/e532dba3af01ef78e6f9d95307e47d14920247e7/scripts/ci/rag_release.sh),
and it runs as `ewallet-cicd-rag-release`. That identity has namespaced Roles in `ewallet-mcp`, `ewallet-airflow` and `ewallet-rag`, plus NetworkPolicy rights in three peer namespaces; it has no cluster-wide role and no PV rights. In order, it does the following:

1. Runs the locked RAG tests.
2. Builds `mcp-tools`, `rag-ingestion` and `rag-airflow` with Cloud Build, and records the Artifact Registry digests in `images.json`.
3. Records the previous state: Helm revision, Airflow image and release SHA, active index revision.
4. Validates the DAG with the new image: 7 tasks, tag `release:<sha12>`, no import errors. Nothing has changed yet.
5. Upgrades `feature-rag-mcp` with Helm, then checks the rollout, the running digest and the smoke.
6. Waits until no RAG run is active, patches Airflow to the new image, and checks through the Airflow API that the DAG reports `release:<sha12>` with 0 import errors.
7. If the commits touch the ingestion paths, triggers `rag-release-<sha12>-<time>` on the approved corpus. It waits for the run and reads the revision and the decision. It then requires `"datahub": "PUBLISHED_AND_READ_BACK"` and a smoke on that revision.

On any failure the script undoes its changes in reverse order and verifies each step:
1. the index, only if the active revision moved;
2. the Airflow image;
3. `helm rollback`.

The result is `FAILED_ROLLED_BACK` (exit 1), or `ROLLBACK_UNVERIFIED` (exit 2) if a step could not be
verified. The CI/CD view of the same release is in
[CICD_RELEASE_EVIDENCE.md §7](../cicd/CICD_RELEASE_EVIDENCE.md#7-rag-v2-release-on-gke-2026-12-14).

## 9. Verification on GKE, 2026-12-14

The owner ran the evidence runbook on the `ewallet-dev` cluster with 6 nodes, from commit
`e532dba3af01ef78e6f9d95307e47d14920247e7`. All records are in
[`docs/evidence/edai2/rag/rag-v2-20261214/`](../../evidence/edai2/rag/rag-v2-20261214/README.md).

### 9.1 State before the release

![GKE workloads of the RAG namespaces](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-01_gke_workloads_ready_v2.png)

*Figure 1. The 11 workloads of `ewallet-airflow`, `ewallet-datahub`, `ewallet-mcp` and `ewallet-rag`, all OK.*

![Active revision before the release](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-02_active_revision_before_v2.png)

*Figure 2. Before the release:*
- *the active revision is `fraud-policy-v2-20261209-58a5ae93ec63`, activated on 2026-12-09;*
- *v1 and v2 are `VALIDATED` and v3 is `REJECTED`;*
- *the activation log has 4 rows: two activations, then a rollback to v1 and a rollback to v2 from an earlier drill.*

### 9.2 Release build #12

The owner started build #12 with Build Now on `main`, because the job still polled the branch of its last
build. It built `e532dba3` and finished in about 17 minutes:
- Cloud Build: 8 min 51 s;
- MCP, Airflow, ingestion and verification: 7 min 27 s.

Two test suites passed:
- 8 passed and 1 skipped;
- 57 passed, with 117 subtests.

| Image | Cloud Build | Digest |
|---|---|---|
| `mcp-tools` | `f763aa9f-613e-4e74-99d5-830d7487d6f7` | `sha256:afe290246238224c2a1d73c31ec086df4fbea816e91658b244beaf5d33fa4a3c` |
| `rag-ingestion` | `73ae5156-9acc-4b32-bf2d-f2a6bc1607f7` | `sha256:8d087116aa58c255511d8c20e01f6be515541a28fdab32bc8b15b512645a9845` |
| `rag-airflow` | `dcdd75c6-3d60-4f0c-8dfc-15868b9be755` | `sha256:6644024397a8244e7b9c04b103b4916f2afe31619a862bf2157dca682d0b46df` |

![Jenkins stage view](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-05_jenkins_stage_view_v2.png)

*Figure 3. Stage View of `edai2-rag-v2`: build #12 passed every stage, with no test failures.*

![Jenkins console end](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-06_jenkins_console_verified_v2.png)

*Figure 4. The end of the build #12 console, from `MCP_VERIFIED` to `RELEASE_VERIFIED helm 36 airflow e532dba3af01` and `Finished: SUCCESS`.*

![Artifact Registry images](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-07a_artifact_registry_images_v2.png)

*Figure 5. Artifact Registry `ewallet-platform`: `mcp-tools`, `rag-airflow` and `rag-ingestion` updated by build #12.*

![rag-ingestion digest](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-07b_artifact_registry_rag_ingestion_digest_v2.png)

*Figure 6. The newest `rag-ingestion` version `8d087116aa58` is tagged with the commit `e532dba3af01ef78…`.*

The console records the release in this order:

| Line | Value |
|---|---|
| `ingestion:` | `--ingest-corpus gs://…/rag-v2/corpora/fraud-policy-v2` |
| `RAG_RELEASE previous` | Helm 35, Airflow `27b63520…`, active index v2 |
| `DAG_VALIDATION` | the 7 tasks, no import errors |
| `MCP_VERIFIED` | `sha256:afe29024…`, 2 pods ready on the digest |
| `AIRFLOW_RELEASE` | `release:e532dba3af01`, not paused, 0 import errors |
| `AIRFLOW_DAG_RUN` | run `rag-release-e532dba3af01-20261214t033151`, `success`, `created: false`, `ALREADY_ACTIVE`, `PUBLISHED_AND_READ_BACK` |
| `INGESTION_VERIFIED` | MCP serves `fraud-policy-v2-20261209-58a5ae93ec63` |
| `RELEASE_VERIFIED` | Helm 36, Airflow `e532dba3af01` |

### 9.3 The DAG run

![Airflow DAG run](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-08_airflow_dag_success_v2.png)

*Figure 7. Run `rag-release-e532dba3af01-20261214t033151` on the shared Airflow: 7 tasks success, run type Manual, triggered by `jenkins`, duration 1 min 14 s.*

![publish_datahub_lineage log](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-09_airflow_datahub_task_log_v2.png)

*Figure 8. The log of `publish_datahub_lineage`: `published with readback aspects=29 visibility="VISIBLE"`, return code 0.*

The corpus was unchanged, so the run was the idempotent no-op of §5. It found the existing revision, reused its Parquet and did not republish (`NOT_REPUBLISHED_REVISION_EXISTS`). It still validated it again:

| Check | Observed |
|---|---|
| `completeness` | 3 documents, 7 registered chunks, 7 served |
| `embedding_validity` | 7 vectors of 384 dimensions, 0 invalid |
| `retrieval_quality` | 4 queries, recall@2 = 1.0, 0 empty results |
| `citation_integrity` | 0 citation errors, trusted index OK |

### 9.4 DataHub

![DataHub lineage](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-10_datahub_lineage_v2.png)

*Figure 9. DataHub lineage on GKE: the GCS corpus `fraud-policy-v2-20261209` feeds the pgvector dataset of revision `fraud-policy-v2-20261209-58a5ae93ec63` through the Airflow task.*

![DataHub assertions](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-11_datahub_assertions_v2.png)

*Figure 10. The five assertions of revision v2, all passing, last run by this release.*

### 9.5 Storage, readback and retention

![GCS publication](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-12_gcs_publication_v2.png)

*Figure 11. The publication of revision v2 on GCS: one `chunks.parquet` of 27,753 bytes. It is dated 2026-12-09 because the release reused it instead of rewriting it.*

![pgvector smoke](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-13_pgvector_smoke_v2.png)

*Figure 12. Smoke with the build #12 `rag-ingestion` image. The active revision is v2. "account takeover after SIM swap" and "payment anomaly velocity" are answered with citations of that revision. `active_validated` and `retrieval` are true, and the verdict is `PASS`.*

![PV retention](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-14_pv_retain_v2.png)

*Figure 13. The six PersistentVolumes of pgvector, Airflow metadata, Airflow data, and DataHub MySQL, OpenSearch and Kafka. All have reclaim policy `Retain` and are `Bound`.*

### 9.6 Drill: an invalid corpus cannot become active

The same release script was run from the Jenkins pod with the build #12 images and the corpus
`fraud-policy-v3-invalid`. Revision v3 already existed as `REJECTED` from 2026-12-09
(`created: false`). The drill therefore re-validated it under the full release, and validation rejected it
again.

![Drill console](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-15_drill_v3_console_v2.png)

*Figure 14. The drill output. The previous state is Helm 36 and active v2. The DAG run failed on v3 with `activation: null`, and DataHub was still `PUBLISHED_AND_READ_BACK`. The active index was unchanged, and the release ended `FAILED_ROLLED_BACK` with `EXIT=1`.*

![Drill DAG run](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-16_drill_v3_airflow_grid_v2.png)

*Figure 15. Run `rag-release-e532dba3af01-20261214t035053`, triggered by `jenkins`. Four tasks succeeded, `validate_candidate_index` failed, and `activate_revision` is `upstream_failed`. `publish_datahub_lineage` ran under `all_done`, recorded the rejection and failed the run.*

| Check on v3 | Observed |
|---|---|
| `completeness` | passed: 2 documents, 3 chunks served |
| `embedding_validity` | passed: 3 vectors, 0 invalid |
| `retrieval_quality` | **failed**: 2 queries, recall@2 = 0.5 against a minimum of 1.0 |
| `citation_integrity` | passed: 0 citation errors |

![DataHub v3 assertions](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-17_drill_v3_datahub_failed_v2.png)

*Figure 16. The v3 dataset in DataHub carries a warning. Its recall@k assertion fails, because the account-takeover query finds no account-takeover policy; the other four assertions pass.*

After the failed run, the script did the following:

1. It confirmed that the active index had not moved, so no index rollback was needed.
2. It restored the Airflow release `e532dba3`.
3. It rolled `llm-agent-mcp` back from revision 37 to revision 36.
4. It ran the smoke again on v2.

![Active revision after the drill](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-18_active_revision_after_v2.png)

*Figure 17. After the drill, the active revision is still v2, activated on 2026-12-09, and the activation log still has the same 4 rows.*

### 9.7 An agent answer on the active revision

After the drill, the owner asked the production Coordinator `ewallet-agents/fraud-coordinator` in the kagent UI to assess one transaction. This was the same request as the earlier agent evidence: payment `dc58ff4e-…`, 275,465.53 VND, channel app, `event_timestamp` 2026-06-01T00:00:00Z. The Coordinator's planner chose the tool `fraud-evidence`. The Feature-RAG Specialist then called `knowledge_search` on `feature-rag-mcp`. The MCP log records that call with the same request ID `nl-7371e7e0b54b8b196a7e9fe8d19f58cd`, status `ok`, 3.86 s (`07-agent-mcp-log.txt`).

![Agent answer, features and score](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-19a_agent_answer_features_v2.png)

*Figure 18. The request and the start of the answer: the `fraud-detector` v1 probability 0.0639895560144887 and four Feast features of the transaction.*

![Agent answer, policy citations](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-19b_agent_answer_citations_v2.png)

*Figure 19. The policy citations from RAG: `policy-payment-anomaly:0000`, `policy-account-takeover:0000` and `policy-account-takeover:0002`. All three come from `gs://…/rag-v2/corpora/fraud-policy-v2/`.*

![Agent answer, citation fields](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-19c_agent_answer_citation_json_v2.png)

*Figure 20. The structured answer. Every citation carries `corpus_revision` `fraud-policy-v2-20261209`, `feature_revision` `fraud-policy-v2-20261209-58a5ae93ec63`, the embedding revision and the source checksum. The status is `ok`, with nothing unavailable.*

The `source_checksum` values match the SHA-256 of the v2 files in the repository:
- `b276f82c…` for `policy-payment-anomaly.md`;
- `bc68002d…` for `policy-account-takeover.md`.

The chunk `policy-account-takeover:0002` exists only in v2, because the SIM-swap rule made that document longer. So the agents read the active RAG-V2 revision, not the earlier v1 publication.

### 9.8 Result

| Criterion | Result |
|---|---|
| Release from a Git commit, no manual approval, `Finished: SUCCESS` | PASS (build #12) |
| Images built by Cloud Build and deployed by digest | PASS |
| Airflow serves the released SHA, 0 import errors | PASS |
| DAG run of 7 tasks, idempotent `ALREADY_ACTIVE` | PASS |
| Lineage and assertions published, read back and visible | PASS |
| MCP serves the expected revision; smoke `PASS` | PASS |
| Invalid corpus rejected; active index unchanged; release rolled back | PASS (drill) |
| Six PVs `Retain` and `Bound` | PASS |
| The production Coordinator cites the active revision through `feature-rag-mcp` | PASS (Figures 18–20) |

## 10. Reproducibility and provenance

| Input | Value |
|---|---|
| Code | commit `e532dba3af01ef78e6f9d95307e47d14920247e7` (`release_sha` in every artifact, `release:e532dba3af01` on the DAG) |
| Corpus | `fraud-policy-v2-20261209`, manifest SHA-256 `2992a285…6afa` |
| Publication | identity `58a5ae93ec63f8b4…85de`, `gs://…/rag-v2/publications/fraud-policy-v2-20261209-58a5ae93ec63/chunks.parquet` |
| Model | `all-MiniLM-L6-v2` at `1110a243fdf4706b3f48f1d95db1a4f5529b4d41` |
| Runtime | Python 3.11.15, Feast 0.67.0, onnxruntime 1.23.2, psycopg 3.3.10, acryl-datahub 1.7.0.5 |
| Images | the three digests of §9.2 |
| Control plane | Airflow 3.3.1, DataHub v1.7 and pgvector, all on GKE |

To verify the evidence files:

```bash
(cd docs/evidence/edai2/rag/rag-v2-20261214 && sha256sum -c SHA256SUMS)
```

To repeat the run, follow the [evidence runbook](../../runbooks/edai2/llm_agent/RAG_V2_EVIDENCE_RUNBOOK.md):
- the cluster must be awake with 6 nodes, and DataHub GMS ready before the build;
- a push that touches `Jenkinsfile.rag` starts the release;
- the drill runs from the Jenkins pod.

## 11. Limitations

- **Not atomic.** MCP, Airflow and the index are changed in sequence and undone in reverse order. Each step is verified, but there is no single transaction across Helm, Airflow and PostgreSQL. A failed compensation is reported as `ROLLBACK_UNVERIFIED` and needs the operator.
- **No switch in this run.** The approved corpus was unchanged, so build #12 shows the idempotent `ALREADY_ACTIVE` path. The switch from v1 to v2 and the rollbacks in Figure 2 come from the earlier run of 2026-12-09. A new corpus version (runbook §6) would show `SWITCHED` through Jenkins.
- **Single replicas.** pgvector, Airflow and every DataHub component run one replica, so there is no high availability. The cluster runs in on-demand windows, and a push made while it sleeps is built at the next wake.
- **Git is the only trigger.** A file changed directly in GCS without a Git push is not detected.
- **Retain is not a backup.** It keeps the disk when a PVC is deleted. A dropped table, bad SQL or a zone loss still loses data. The rebuildable sources are the corpus in Git and GCS and the Parquet publications.
- **Retrieval quality.** v2 has 3 documents and 7 chunks, and is checked by 4 fixed queries. Recall@2 = 1.0 is a correctness gate, not a measure of accuracy on realistic queries or a larger corpus.
- **One agent request.** Agent use of the index is shown by one Coordinator request (§9.7). The citations are ranked by similarity to the whole investigation request; they are not selected by the LLM, and no answer-quality evaluation was run.
- **Assertions are custom.** The five assertions carry a "Data Contract" category label, but no DataHub Data Contract entity is created.
- **Runtime identity.** The `uv.lock` digest field is empty inside the images (`uv_lock_sha256: null`). The package versions and the Git SHA are recorded.

## 12. History

RAG-V2 replaces the earlier Hybrid design. That design had:
- a 6-task DAG on a laptop Airflow;
- Feast with a Redis online store;
- in-process similarity search;
- DataHub on the laptop;
- a manual CD approval.

Its evidence is kept unchanged:
- [`hybrid-20261114t151101/`](../../evidence/edai2/rag/hybrid-20261114t151101/README.md) and [`screenshots/`](../../evidence/edai2/rag/screenshots/README.md), from the Hybrid campaign of 2026-11-14;
- [`local-e2e-20261114t083158/`](../../evidence/edai2/rag/local-e2e-20261114t083158/), from the local end-to-end run.

The Hybrid design no longer runs.
