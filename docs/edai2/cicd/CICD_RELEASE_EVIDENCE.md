# CI/CD V2 Release Evidence

This report covers what CI/CD V2 actually did on the `ewallet-dev` GKE cluster in two campaigns.

**Rehearsal acceptance, 2026-11-20 to 2026-11-21 (§1–§8).**
- six selected successful CD executions across six of the seven release groups in [release-units.json](../../../jenkins/catalog/release-units.json); the seventh group, `release/agent-fleet`, is outside this evidence set (§12);
- the failures that preceded two of them;
- what each verdict proves, and what it leaves unverified.

None of these builds changed production.

**Streaming production releases, 2026-12-06 to 2026-12-07 (§9).** Two builds of `release/streaming` deployed to the production streaming workloads in `ml-platform`:
- `edai2-cd-streaming` #7 (R1) was the first production release;
- `edai2-cd-streaming` #8 (S4) shipped a dependency hotfix for a defect that an end-to-end test exposed between the two releases.

The mechanisms referred to here are described in [CICD_ARCHITECTURE.md](CICD_ARCHITECTURE.md). The procedures are in [CICD_OPERATIONS.md](CICD_OPERATIONS.md).

Every number in this report comes from one of these sources, copied byte-for-byte:
- a file archived by Jenkins;
- for §9, a read-only production check recorded during the campaign.

The rehearsal evidence is in [docs/evidence/edai2/cicd/cicd-v2-20261121/](../../evidence/edai2/cicd/cicd-v2-20261121/README.md). The production evidence is in [docs/evidence/edai2/cicd/streaming-production-20261207/](../../evidence/edai2/cicd/streaming-production-20261207/README.md). Screenshots were taken by the owner and are unedited.

## Contents

1. [Summary](#1-summary)
2. [How to read the evidence](#2-how-to-read-the-evidence)
3. [Prompt Management #5: registry gate](#3-prompt-management-5-registry-gate)
4. [MCP Agents #3: build and bounded rehearsals](#4-mcp-agents-3-build-and-bounded-rehearsals)
5. [Coordinator #2: image reuse across release groups](#5-coordinator-2-image-reuse-across-release-groups)
6. [Agent Staging #2: the Agent stack in isolated namespaces](#6-agent-staging-2-the-agent-stack-in-isolated-namespaces)
7. [RAG Pipeline #11: ingestion image rehearsal](#7-rag-pipeline-11-ingestion-image-rehearsal)
8. [Streaming #3: Block A on GKE](#8-streaming-3-block-a-on-gke) (historical rehearsal)
9. [Streaming production releases: R1 and S4](#9-streaming-production-releases-r1-and-s4)
10. [Source-to-artifact traceability](#10-source-to-artifact-traceability)
11. [Failure history](#11-failure-history)
12. [Production boundary and limitations](#12-production-boundary-and-limitations)

## 1. Summary

| Release group | Jenkins build | Source SHA | Release units (all PASS) | Images | CI (tests / failures) |
|---|---|---|---|---|---|
| Prompt Management | `edai2-cd-prompt-management` #5 | `e6b190ed97b0ce8e2ff79be293063922bdfe355d` | `prompt-registry-gate` | none | 1558 / 0 |
| MCP Agents | `edai2-cd-mcp-agents` #3 | `e6b190ed97b0ce8e2ff79be293063922bdfe355d` | `prompt-registry-gate`, `mcp-servers`, `agent-fleet` | built: `g3-byo-coordinator`, `mcp-tools` | 1558 / 0 |
| Coordinator | `edai2-cd-coordinator` #2 | `e6b190ed97b0ce8e2ff79be293063922bdfe355d` | `mcp-servers`, `agent-fleet`, `coordinator` | reused: the same two | 1558 / 0 |
| Agent Staging | `edai2-cd-agent-staging` #2 | `7f841ecdeb66d45fe4a7207fadd84518941be8ba` | `agent-staging` | built: `g3-byo-coordinator`, `mcp-tools` | 1558 / 0 |
| RAG Pipeline | `edai2-cd-rag-pipeline` #11 | `7f841ecdeb66d45fe4a7207fadd84518941be8ba` | `rag-pipeline` | built: `rag-ingestion` | 1558 / 0 |
| Streaming | `edai2-cd-streaming` #3 | `e73e85a3ecac81461d73ab790f367bb82b1f0976` | `streaming-block-a` | built: `flink-block-a`, `streaming-sinks` | 4499 / 0 |

All six builds share these properties:
- They ran the same nine stages with the result SUCCESS.
- Each was approved at the `Controlled release gate`; the console records `Approved by admin`.
- Each ended with `release-verdict.json` = `verdict: PASS, stage: rehearsal, production_changed: false`.

The five Agent-side jobs use the `llm-agent` CI profile (1558 test cases, 10 skipped). Streaming uses the `platform` profile (4499 test cases, 74 skipped).

The three SHAs are **three different releases**. Their evidence is kept apart and never combined.

The two production releases of the streaming group came two weeks later, from the P2 branch `feature/edai2-p2b-streaming-cicd`:

| Release | Jenkins build | Source SHA | Images (`flink-block-a` / `streaming-sinks`) | CI (tests / failures) | Executor verdict |
|---|---|---|---|---|---|
| R1 | `edai2-cd-streaming` #7 | `b78ff5a89fe7586de2a4d5974e4bd12aa6f1bf18` | `sha256:c1f94ce0…` / `sha256:725beaf2…` | 4815 / 0 | `RELEASE_COMPLETE`, execution `20261206t184043-c6d97d` |
| S4 | `edai2-cd-streaming` #8 | `b42bc50b3de3f41b462ba5358b2a3d12c5617271` | `sha256:b48237a4…` / `sha256:bead0cfb…` | 4815 / 0 | `RELEASE_COMPLETE`, execution `20261207t031706-e5b6f1` |

Both builds ran all twelve stages of the production path ([CICD_ARCHITECTURE.md §10.2](CICD_ARCHITECTURE.md#102-the-jenkins-executed-streaming-release)), and both report `production_changed: true`. The full digests are in §9 and §10. Streaming Build #3 (§8) stays what it was: a rehearsal that changed nothing in production.

![Jenkins controller job list](../../evidence/edai2/cicd/cicd-v2-20261121/jenkins/screenshots/CICD_01_Jenkins_Dashboard.png)

*Figure 1. The Jenkins 2.588 controller and its 11 seeded jobs, with an empty build queue and one executor.*

Figure 1 was captured early in the campaign: the Agent Staging and Streaming jobs had not run yet, and RAG still showed an earlier failure. It illustrates the controller and the job set. It is not evidence for the final runs.

## 2. How to read the evidence

Each Jenkins build archives `evidence/ci/jenkins-<job>-<n>/`. The published copy keeps, per build:
- `ci-verdict.json`, the CI status and test counts;
- `release-request.json`, with the approver, branch, SHA and environment;
- `release-plan.json`, the verified units, digests and manifest sha256;
- `image-manifest.json`, with digest, revision label, Cloud Build id, source object and readback per image;
- `image-scan.json`, the Trivy verdict per digest;
- `source-metadata.txt`, the Jenkins source snapshot's refs and bundle sha256;
- `release-verdict.json`;
- the unit verdicts (`unit-*.json`).

These files reference each other through the SHA and the digests. That cross-referencing is what §9 uses to establish traceability.

## 3. Prompt Management #5: registry gate

**Mechanism.** The group `release/prompt-management` has one unit, `prompt-registry-gate` (kind `registry-gate`). It builds no image, so the Cloud Build and Scan stages had nothing to do (`image-scan.json`: `NOT_APPLICABLE`).

**Result.** [`unit-prompt-registry-gate-verdict.json`](../../evidence/edai2/cicd/cicd-v2-20261121/prompt-management-5/json/unit-prompt-registry-gate-verdict.json) reports:
- `git-manifest: PASS`: the 13 prompt versions pinned in `prompts/manifest.json` at `e6b190ed` hash to their pinned sha256;
- `registry: PASS`: agentregistry holds each version byte-for-byte (Figure 3 shows the 13 `MATCH` lines).

![Prompt Management stage view](../../evidence/edai2/cicd/cicd-v2-20261121/prompt-management-5/screenshots/CICD_03_Prompt_Pipeline_SUCCESS.png)

*Figure 2. `edai2-cd-prompt-management` Stage View. Build #5 passed all nine stages after a 4 min 50 s wait at the release gate. Build #4 failed in Component CI because the controller lacked Python 3.11 (§10).*

![Registry gate console output](../../evidence/edai2/cicd/cicd-v2-20261121/prompt-management-5/screenshots/CICD_04_Prompt_RegistryGate_PASS.png)

*Figure 3. Console of build #5. Every pinned prompt version matches agentregistry, the gate passes, and the release verdict is a rehearsal with `production_changed: false`.*

**Interpretation.** The gate proves that the managed prompts in the registry are the reviewed bytes. The same verdict records `runtime_consumption: NOT_PROVEN`: no running agent reads these prompts, because the BYO Coordinator sends a system prompt fixed in code. Prompt management is therefore verified as registry consistency, not as runtime behaviour.

## 4. MCP Agents #3: build and bounded rehearsals

**Mechanism.** `release/mcp-agents` runs `prompt-registry-gate`, then two `bounded-rehearsal` units in `ewallet-cicd`. Both images were built from `e6b190ed`:

| Image | Digest | Cloud Build |
|---|---|---|
| `g3-byo-coordinator` | `sha256:d086248c007b04d85fe42edf186240aae162121eb9a4e112a10c4dec57d52e52` | `0c72d7a6-52e6-4539-aea5-15659156b6e9` |
| `mcp-tools` | `sha256:06e145456367635742797d976ad8671796d2a08014e0959fb2c4a7c6ba090603` | `2c58d956-beaa-4d46-b918-7c1485b8c2be` |

Both digests were read back from Artifact Registry (`registry_readback: VERIFIED`). Trivy found no HIGH or CRITICAL finding, and neither image needed an exception.

![MCP Agents stage view](../../evidence/edai2/cicd/cicd-v2-20261121/mcp-agents-3/screenshots/CICD_06_MCP_Pipeline_SUCCESS.png)

*Figure 4. `edai2-cd-mcp-agents` Stage View. Build #3 spent 6 min 21 s building images and 1 min 42 s rehearsing.*

![Cloud Build of the Coordinator image](../../evidence/edai2/cicd/cicd-v2-20261121/mcp-agents-3/screenshots/CICD_08_MCP_CloudBuild_Coordinator.png)

*Figure 5. Cloud Build `0c72d7a6`. The source is `gs://…-cicd-builds/source/e6b190ed…/g3-byo-coordinator.tar.gz`, and the pinned `gcr.io/cloud-builders/docker@sha256:fbc05705…` builder ran `build -f infra/docker/g3-byo-coordinator…`.*

![Cloud Build artifacts](../../evidence/edai2/cicd/cicd-v2-20261121/mcp-agents-3/screenshots/CICD_09_MCP_CloudBuild_Artifact.png)

*Figure 6. The same build's artifacts: the build log in the logs bucket and the pushed `g3-byo-coordinator` image.*

![Cloud Build of mcp-tools](../../evidence/edai2/cicd/cicd-v2-20261121/mcp-agents-3/screenshots/CICD_10_MCP_Tools_CloudBuild.png)

*Figure 7. Cloud Build `2c58d956`, which built `mcp-tools` from `infra/docker/llm-agent-tooling` and tagged it with the release SHA.*

**Rehearsal results.** Each smoke Job ran from the release digest inside `ewallet-cicd`:
- [`unit-mcp-servers-verdict.json`](../../evidence/edai2/cicd/cicd-v2-20261121/mcp-agents-3/json/unit-mcp-servers-verdict.json): for both `drift-mcp` and `feature-rag-mcp`, readiness returned 200, an anonymous call was refused with 401, and an authenticated `tools/list` returned 200 with `tools_missing: []`.
- [`unit-agent-fleet-verdict.json`](../../evidence/edai2/cicd/cicd-v2-20261121/mcp-agents-3/json/unit-agent-fleet-verdict.json): both Specialists served their Agent Card (200, matching name) and rejected a malformed A2A task.

Both verdicts record the digest the workloads ran before the release. For example, `mcp-cd-*` moved from `mcp-tools@sha256:999e4698…` to `06e14545…`. The workloads were parked at zero replicas afterwards.

![Release unit verdicts](../../evidence/edai2/cicd/cicd-v2-20261121/mcp-agents-3/screenshots/CICD_07_MCP_ReleaseUnits_PASS.png)

*Figure 8. Console of build #3: the registry gate, then `mcp-servers` and `agent-fleet` with their new and previous digests, then the release verdict.*

**Interpretation.** The released images start with their production configuration and authentication stack, enforce authentication, and expose the expected tool set and Agent protocol. Business answers are not exercised in `ewallet-cicd`, because Feast, KServe and the drift data are unreachable from there. Those are verified by Agent Staging (§6).

## 5. Coordinator #2: image reuse across release groups

**Mechanism.** `release/coordinator` deploys `mcp-servers`, `agent-fleet` and `coordinator`, in that order, from one SHA. It ran at the same SHA as MCP Agents #3.

The tags `g3-byo-coordinator:e6b190ed…` and `mcp-tools:e6b190ed…` already existed. `cloud_build.py` therefore checked their provenance labels and reused them instead of building. [`image-manifest.json`](../../evidence/edai2/cicd/cicd-v2-20261121/coordinator-2/json/image-manifest.json) records `reused: true`, `registry_readback: VERIFIED`, no build id, and **the same two digests as §4**.

![Coordinator stage view](../../evidence/edai2/cicd/cicd-v2-20261121/coordinator-2/screenshots/CICD_11_Coordinator_Pipeline_SUCCESS.png)

*Figure 9. `edai2-cd-coordinator` Stage View. In build #2 the image stage took 21 s, the cost of a label check and readback instead of a build.*

![Coordinator release units](../../evidence/edai2/cicd/cicd-v2-20261121/coordinator-2/screenshots/CICD_12_Coordinator_ReleaseUnits_PASS.png)

*Figure 10. Console of build #2. `mcp-servers` and `agent-fleet` already ran the reused digests; `coordinator-cd` moved from `g3-byo-coordinator@sha256:bbbd3cf2…` to `d086248c…`.*

**Result.** [`unit-coordinator-verdict.json`](../../evidence/edai2/cicd/cicd-v2-20261121/coordinator-2/json/unit-coordinator-verdict.json): the Coordinator, started with its idempotency Redis and the production Sandbox-only routing configuration, served its Agent Card and rejected a malformed task.

**Interpretation.** Reuse is safe because it is proven, not assumed. The registry's labels for the reused tag name the same revision, Dockerfile, target and builder that a fresh build would have used. Reuse also means the Coordinator group added no new artifact: its evidence is a rehearsal of artifacts built and scanned in §4.

## 6. Agent Staging #2: the Agent stack in isolated namespaces

**Mechanism.** The `agent-staging` unit deploys the real Agent runtime from release digests into `ewallet-agents-staging` and `ewallet-sandbox-staging`, verifies it end to end, and removes it. It used two images built from `7f841ecd`:

| Image | Digest | Cloud Build |
|---|---|---|
| `g3-byo-coordinator` | `sha256:967da5c3e5dd47aa5e6767caeb81debdfa617f0e5e1d4ae7354c4974c9b3b808` | `9eece995-a0dc-43b5-8e8c-0d10d106fe30` |
| `mcp-tools` | `sha256:25ccb75b9f41314c4838f080579a31770a9a3bc66f4c3512fba76a2533f0b0da` | `8be4e219-53e3-4759-9d7d-6f7596c0fe30` |

The staging runtime looks as follows.

![Agent staging workloads on GKE](../../evidence/edai2/cicd/cicd-v2-20261121/agent-staging-2/screenshots/CICD_14_AgentStaging_GKE_Workloads.png)

*Figure 11. Workloads in `ewallet-agents-staging`, all OK at 1/1.*

The Helm profile `llm-agent-staging` provides:
- the Fraud Coordinator;
- the A2A and MCP Gateways;
- both MCP servers;
- the Coordinator's idempotency Redis (a StatefulSet).

Two dependencies are operator-applied and persist between runs: `feast-staging-redis` and `fraud-detector-predictor`.

![kagent Agents in the staging namespace](../../evidence/edai2/cicd/cicd-v2-20261121/agent-staging-2/screenshots/CICD_15_AgentStaging_Kagent_Coordinator.png)

*Figure 12. The kagent UI for `ewallet-agents-staging`. The Fraud Investigation Coordinator is registered as a kagent Agent, with its image from the project's Artifact Registry.*

![kagent SandboxAgents in the staging sandbox namespace](../../evidence/edai2/cicd/cicd-v2-20261121/agent-staging-2/screenshots/CICD_16_AgentStaging_Kagent_Specialists.png)

*Figure 13. The two Specialists in `ewallet-sandbox-staging`: the feature drift specialist and the fraud evidence specialist. Both are SandboxAgents bound to the staging WorkerPool `staging-agents`; the lock icon marks sandboxed agents.*

![Staging WorkerPool deployment](../../evidence/edai2/cicd/cicd-v2-20261121/agent-staging-2/screenshots/CICD_17_AgentStaging_WorkerPool.png)

*Figure 14. `staging-agents-deployment`, the worker Deployment behind the staging WorkerPool, which hosts the Specialists' sandbox actors.*

**Result.** [`unit-agent-staging-verdict.json`](../../evidence/edai2/cicd/cicd-v2-20261121/agent-staging-2/json/unit-agent-staging-verdict.json) (execution `20261120t225842-af18d5`) reports `status: PASS`. Its steps were `preflight → helm-template → helm-install → fleet-created → ready → verified`, followed by cleanup.

| Verification | Observed result |
|---|---|
| Feature-RAG Specialist, direct SandboxAgent route | `completed`, gate PASS, `fraud_probability` 0.0639895560144887 equals the pinned answer, 16.7 s |
| Drift Specialist, direct SandboxAgent route | `completed`, gate PASS, `psi` 0.0004795543627041439 equals the pinned answer, 14.4 s |
| Coordinator fraud workflow (staging A2A Gateway) | PASS, 14.8 s |
| Coordinator drift workflow | PASS, 14.5 s |
| Coordinator combined workflow | PASS, both Specialists `ok`, 28.8 s |
| Negatives | `payments-agent.ewallet-agents-staging` and the production `fraud-coordinator.ewallet-agents` unrouted; anonymous calls to `/feature-rag/mcp` and `/drift/mcp` refused |
| Cleanup | 5 created objects (WorkerPool, 2 ServiceAccounts, 2 SandboxAgents) deleted by uid; Helm release uninstalled; `left_behind: []` |

![Agent staging stage view](../../evidence/edai2/cicd/cicd-v2-20261121/agent-staging-2/screenshots/CICD_18_AgentStaging_Pipeline_SUCCESS.png)

*Figure 15. `edai2-cd-agent-staging` Stage View. Build #2 passed all stages, with 4 min 6 s in the staging rehearsal. The earlier failed build is described in §10.*

![Agent staging verdict](../../evidence/edai2/cicd/cicd-v2-20261121/agent-staging-2/screenshots/CICD_19_AgentStaging_E2E_PASS.png)

*Figure 16. The archived staging verdict: the combined workflow with both Specialists `ok`, the four negatives, the step list ending in `cleanup`, and the verification flags.*

**Interpretation.** This is the strongest Agent evidence in the set. The released images ran as a complete Agent Platform on Substrate SandboxAgents and returned the pinned numerical answers through both the direct route and the Coordinator. Unrouted and unauthenticated paths were refused, and the run removed everything it created.

Its limits are stated in the verdict itself (`MANAGED_PROMPT_RUNTIME_NOT_YET_VERIFIED`):
- it ran in staging namespaces, not production;
- the staging Feast Redis is a seeded copy.

## 7. RAG Pipeline #11: ingestion image rehearsal

**Mechanism.** `rag-rehearsal` rolls the suspended CronJob `ewallet-cicd/rag-ingestion` to the release digest. It runs one smoke Job against an ephemeral Redis and judges the result against [rag-pipeline.contract.json](../../../jenkins/cd/rag-pipeline.contract.json). The image was built from `7f841ecd`:
- `rag-ingestion@sha256:de6446a594e21fbecd2d961d3e3771ef7d692330f2e0cb5fc02cbef1b7c2f200`;
- Cloud Build `3925636d-a7f6-47f2-9e8e-715da8a784dc`.

Trivy passed with one finding covered by the reviewed exception CVE-2026-104851 (fsspec), which expires on 2026-12-20.

![RAG release gate](../../evidence/edai2/cicd/cicd-v2-20261121/rag-pipeline-11/screenshots/CICD_20_RAG_Approval.png)

*Figure 17. The release gate of build #11 asks to approve the rehearsal release of `7f841ecd…` on `release/rag-pipeline`.*

![RAG rehearsal workloads](../../evidence/edai2/cicd/cicd-v2-20261121/rag-pipeline-11/screenshots/CICD_21_RAG_GKE_Smoke_SUCCESS.png)

*Figure 18. `ewallet-cicd` during the rehearsal. The smoke Job `rag-cd-7f841ecdeb66-11` and the ephemeral `rag-cd-redis` are running, the CronJob `rag-ingestion` is paused, and the bounded-rehearsal Deployments are parked at 0/0.*

![RAG stage view](../../evidence/edai2/cicd/cicd-v2-20261121/rag-pipeline-11/screenshots/CICD_22_RAG_Pipeline_SUCCESS.png)

*Figure 19. Full Stage View of `edai2-cd-rag-pipeline`: build #11 passed every stage. Build #10 failed at Scan images and build #9 did not complete (§10).*

**Result.** [`unit-rag-pipeline-verdict.json`](../../evidence/edai2/cicd/cicd-v2-20261121/rag-pipeline-11/json/unit-rag-pipeline-verdict.json) reports:
- `published_rows` 4 and `online_row_count` 4, with `readback_status: MATCH` against Redis database 2 of the ephemeral store;
- `recall_at_k` 1.0 and `mean_reciprocal_rank` 1.0 at `top_k` 2, `empty_retrieval_rate` 0.0 and `citation_errors` 0;
- the frozen identity: corpus `fraud-policy-v1-20261030`, `sentence-transformers/all-MiniLM-L6-v2` at revision `1110a243…`, 384 dimensions, and publication identity `b85ae796…`.

![RAG verdict](../../evidence/edai2/cicd/cicd-v2-20261121/rag-pipeline-11/screenshots/CICD_23_RAG_Verification_PASS.png)

*Figure 20. The archived RAG verdict, with `verdict: PASS`.*

**Interpretation.** The released ingestion image reproduces the production RAG publication on a tiny fixed corpus, and its online readback and retrieval quality meet the contract. Recall 1.0 on four chunks is a correctness check, not a retrieval benchmark. The production Airflow DAG was not run by this release.

## 8. Streaming #3: Block A on GKE

This section is historical rehearsal evidence. Build #3 verified a short-lived Block A campaign and then removed it. It did not deploy the production streaming workloads. The release unit it used, `streaming-block-a` (kind `streaming-verification`), has since been replaced by `streaming-image-smoke` and `streaming-production`. §9 describes the production releases.

### 8.1 Provenance and gates

Build #3 ran for release `e73e85a3ecac81461d73ab790f367bb82b1f0976`. The Jenkins source snapshot carried `release/streaming` at that SHA ([`source-metadata.txt`](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/json/source-metadata.txt)), and the console records `Approved by admin` at the release gate.

Both images were built fresh. Reuse is looked up by the release SHA, and no tag for `e73e85a3` existed:

| Image | Digest | Cloud Build | Trivy |
|---|---|---|---|
| `flink-block-a` | `sha256:ac23bbd4f4ff8b487c573830a390e8906a2ccf3464fc28e55e667af14b787c6c` | `e051f0fe-dd78-4dfe-96cc-bf80d6f0cd4d` | PASS, 0 unexcepted findings; 9 findings covered by reviewed exceptions (7 CVE ids, expiring 2026-12-20) |
| `streaming-sinks` | `sha256:2154c991da45dda969d9ff51409add22001c226fce96058d03430e9af7bf0c32` | `1ea37823-5ea6-484b-90c4-6158933b3b7e` | PASS, no findings |

![Stage view after the release gate](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/screenshots/STREAMING_Stage_View_After_Release_Gate.png)

*Figure 21. `edai2-cd-streaming` seconds after build #3 passed its release gate (paused for 11 min 28 s). Cloud Build has just started; builds #2 and #1 show their earlier failures.*

### 8.2 Image smoke

[`unit-image-smoke-verdict.json`](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/json/unit-image-smoke-verdict.json) ran `flink-block-a@sha256:ac23bbd4…` in `ewallet-cicd` and reports:
- a 7-operator job plan;
- `event_time_after_source: true`;
- one duplicate removed;
- history written;
- positive online updates.

### 8.3 The campaign

The campaign `verify-cicd-e73e85a3ecac-3` ran under the `ewallet-cicd-streaming` identity. That name is the logical campaign identifier, not a Kubernetes namespace: the workloads ran in the existing `ml-platform` namespace, and every resource carried the identifier as its `ewallet.block-a/namespace` label ([CICD_ARCHITECTURE.md §9.5](CICD_ARCHITECTURE.md#95-streaming-verification-block-a-on-gke)). The campaign ran these steps:
- preflight PASS, with Redis DB 10 `claim=CLAIMED`;
- Feast apply Job `fs-apply-cicd-e73e85a3ecac-3`;
- Redpanda, Flink JobManager and Flink TaskManager;
- topic creation, then the Flink job, then the publisher and three sink Jobs, then the validator.

![Streaming workloads on GKE](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/screenshots/CICD_25_Streaming_GKE.png)

*Figure 22. `ml-platform` during the campaign, before the sink Jobs started. `block-a-flink-jobmanager`, `block-a-flink-taskmanager` and `block-a-redpanda` are running; `block-a-topics` and `fs-apply-cicd-e73e85a3ecac-3` have completed. Completed Jobs show `0/1` pods ready.*

The sink logs give the volumes:

| Source | Records |
|---|---|
| Publisher ([log](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/json/block-a-publish.log.txt)) | 19 events in six scenario phases: 13 `normal`, 1 `out_of_order`, 1 `late_accepted`, 1 `too_late`, 2 `replayed_and_invalid`, 1 `closing` |
| Feast online sink ([log](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/json/block-a-feast.log.txt)) | 45 written, 0 dead-lettered |
| History sink ([log](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/json/block-a-history.log.txt)) | 16 records, 7 objects |
| Offline sink (raw archive) | 45 rows persisted, 90 objects created |

The offline sink's log is 57 KB of per-object write records, so it is kept in the raw archive rather than published.

### 8.4 Flink runtime

![Flink job overview](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/screenshots/CICD_26_Streaming_Flink_UI.png)

*Figure 23. Flink 1.19.1 dashboard, job `dc1d5c2c5023db9149a3f24d5b7fc061`, RUNNING for 1 min 24 s with four operators at parallelism 1.*

The graph in Figure 23 runs from the Redpanda source through `transaction-dedup` and `event-time-disposition` to `managed-31-feature-state`. Records sent and received chain consistently: 17 → 17 → 15 → 15 → 45 → 45, and backpressure is 0 %.

![Flink checkpoints](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/screenshots/CICD_26B_Streaming_Flink_Checkpoints.png)

*Figure 24. Checkpoints of the same job.*

Figure 24 shows:
- 1 triggered and 1 completed, 0 failed, 0 restored;
- checkpoint 1 is an aligned checkpoint of 96.5 KB, completed in 224 ms end to end;
- all four operators acknowledged it;
- the path is `file:/flink-data/checkpoints/verify-cicd-e73e85a3ecac-3/…/chk-1`, and there is no savepoint.

[`flink-jobs.json`](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/json/flink-jobs.json) is Flink REST state captured by the collect step. It shows the same job RUNNING after 345 s, with 4 tasks running and 0 failed.

The cleanup then deleted the session-cluster Deployments. **The job was therefore terminated by the intended cleanup, not cancelled through Flink and not failed.**

The record counts in this report come from different instants and stages. The Flink source had emitted 17 records when Figure 23 was captured. The history sink stored 16 accepted transactions after deduplication and the event-time disposition. These figures do not contradict each other.

### 8.5 Consistency verification

![Streaming stage view](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/screenshots/CICD_27_Streaming_Pipeline_SUCCESS.png)

*Figure 25. Build #3 passed all nine stages: Component CI 36 min 21 s, images 6 min 36 s, scan 2 min 36 s, rehearsal 9 min 50 s.*

![Build artifacts of the campaign](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/screenshots/STREAMING_Build_Artifacts.png)

*Figure 26. Artifacts archived for `verify-cicd-e73e85a3ecac-3`: the sink logs, the consistency report and verdict, Flink job state and the validator Job. Every `*.error.log` is 0 bytes.*

![Consistency verdict](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/screenshots/CICD_28_Streaming_Parity_PASS.png)

*Figure 27. `consistency-verdict.json` of build #3: `status: PASS`.*

[`consistency-report.json`](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/json/consistency-report.json) (schema `block-a-consistency-report-v2`) reports:

| Metric | Observed value |
|---|---|
| Online state vs replay of the offline history: MATCH / MISMATCH / MISSING / STALE / NOT_REALTIME_OWNED | 182 / 0 / 0 / 0 / 0 |
| Timestamp mismatches | 0 |
| Entities × features compared | 23 entities, 182 features, 4 feature views (`account_behavior`, `device_behavior`, `merchant_behavior`, `user_behavior`) |
| Direct offline/online comparison (Feast offline store vs Feast online store) | PASS, 182 comparisons, 0 mismatches |
| Offline point-in-time verification | PASS, 23 rows retrieved, `PIT_VALUES_VERIFIED` 23, 31 historical features |
| Source-event verification | PASS, 16 transactions, 182 comparisons |
| History repeats dropped, disposition problems | 0, none |
| Identity | campaign and run id `verify-cicd-e73e85a3ecac-3` (also in the report's `namespace` field), Git SHA `e73e85a3…` |

The validator Job ran 09:13:16–09:13:54Z and completed successfully ([`validator-job.json`](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/json/validator-job.json)). On top of the report, `streaming_verify.py` checked that its campaign identifier, run id and SHA belong to this build and found no evidence problems ([`unit-streaming-block-a-verdict.json`](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-3/json/unit-streaming-block-a-verdict.json)).

**What the metrics mean.**
- **Online state is consistent with history.** The 182 values Flink wrote to the online store (Redis DB 10, read through Feast) equal the values recomputed by replaying the accepted history. No feature is missing, stale or timestamped differently.
- **The two stores agree.** The offline store on GCS and the online store hold the same values for every compared entity and feature.
- **The run is self-contained.** Every GCS path and Redis key prefix is derived from the build's own campaign identifier, and the report's identity matches it. Data from another run cannot have produced this PASS.

**What they do not mean.** This is a correctness check of one deterministic 19-event scenario at parallelism 1. It measures neither throughput nor latency. It does not test recovery: the single checkpoint was stored on the JobManager pod's local filesystem and disappeared with the pod. Durable checkpoint recovery, failover and stateful upgrade remain unverified.

### 8.6 Cleanup

The cleanup step deleted, in `ml-platform`, the campaign-owned Jobs, Deployments, Services and ConfigMaps that carried both Block A labels for this campaign (every `block-a-*` object). Afterwards no campaign-labelled object remained. No namespace had been created, so none was deleted. By design, three things stayed:
- the campaign's GCS prefixes;
- Redis DB 10, which now holds 24 keys and the campaign's owner marker;
- the Feast apply Job, which Kubernetes removes after its 24-hour TTL.

## 9. Streaming production releases: R1 and S4

### 9.1 What changed after the rehearsal

Build #3 proved that Jenkins could build, scan and rehearse the streaming images. It did not touch the long-running workloads that serve features: the Flink session cluster with two stateful jobs, and the single Feature Writer.

The P2 branch added a production unit for them, `streaming-production` (kind `streaming-stateful`). It also added a narrow exception to the rule that Jenkins holds no production identity. For `release/streaming` only, Jenkins executes the production transaction itself, as the restricted ServiceAccount `ewallet-cicd-streaming-release`. [CICD_ARCHITECTURE.md §10.2](CICD_ARCHITECTURE.md#102-the-jenkins-executed-streaming-release) describes the mechanism. In short:
- both Flink jobs are stopped with a savepoint;
- only the container images of the JobManager StatefulSet, the TaskManager and the Feature Writer are patched;
- both jobs are restored from exactly those savepoints;
- the release is verified and recorded in a receipt annotation.

| Production workload (namespace `ml-platform`) | Role |
|---|---|
| `statefulset/streaming-flink-jobmanager`, `deployment/streaming-flink-taskmanager` (image `flink-block-a`) | Flink 1.19.1 session cluster. Job `ewallet-feature-state` computes the 31 managed features. Job `ewallet-cdc-landing` lands CDC change events in the Bronze Delta table `lakehouse-v2/bronze/transactions_cdc`. |
| `deployment/feature-writer` (image `streaming-sinks`) | The single dual-sink writer. It consumes `ewallet.features.online.v1` and writes the Delta Offline feature tables and Feast Redis DB 0 (`canonical-online`). |

### 9.2 Release history of the streaming workloads

| When (UTC) | Runtime | Images (`flink-block-a` / `streaming-sinks`) | Deployed by |
|---|---|---|---|
| 2026-12-05 | P1 baseline `p1-s1-d0125447de8a` | `01927998…` / `dcdebbf6…` | P1 owner campaign, not Jenkins |
| 2026-12-06, before R1 | P1 security-patched baseline `p1-s1-d0125447de8a-sec1` (Cloud Build `dd3bb2e4`) | `2ed1ae99…` / `c45cd7f5…` | owner campaign, not Jenkins |
| 2026-12-06 18:40–18:46 | **R1**, Jenkins #7, `b78ff5a8` | `c1f94ce0…` / `725beaf2…` | Jenkins, `RELEASE_COMPLETE` |
| 2026-12-07 03:17–03:22 | **S4**, Jenkins #8, `b42bc50b` | `b48237a4…` / `bead0cfb…` | Jenkins, `RELEASE_COMPLETE` |

The two P1 baselines were not built by Jenkins. The release contract accepts them only as *attested* baselines: their Cloud Build record and source archive tie both digests to a state fingerprint ([streaming-production.contract.json](../../../jenkins/cd/streaming-production.contract.json)). They are history and possible rollback targets, not current production.

### 9.3 R1: the first production release (Jenkins #7)

Build #7 ran from `b78ff5a8`, triggered at 17:55:53Z on 2026-12-06. The stages ran as follows:
1. **Component CI** passed in 33 min 6 s: 24 test commands, 4815 test cases, 0 failures, 77 skipped ([ci-verdict.json](../../evidence/edai2/cicd/streaming-production-20261207/r1-build7/json/ci-verdict.json)).
2. **Controlled release gate.** The owner approved it.
3. **Cloud Build** built both images fresh: builds `0a742a05-9609-45fa-b648-502706d9f5e6` and `a0821daa-2bdf-46fe-b987-83dd404fee4d`, with digest readback `VERIFIED` ([image-manifest.json](../../evidence/edai2/cicd/streaming-production-20261207/r1-build7/json/image-manifest.json)).
4. **Trivy** passed ([image-scan.json](../../evidence/edai2/cicd/streaming-production-20261207/r1-build7/json/image-scan.json)).
5. **Rehearsal.** The image smoke rehearsal passed.
6. **Production approval.** The owner approved it at the prompt `SINGLE-OWNER approval (not two-person)`.

![Jenkins Stage View after R1](../../evidence/edai2/cicd/streaming-production-20261207/r1-build7/screenshots/CICD_STREAMING_01_Jenkins_Production_SUCCESS.png)

*Figure 28. `edai2-cd-streaming` Stage View after build #7 (R1, `b78ff5a89fe7`) finished. All twelve stages are green; the two gates paused for 58 s and 10 s, and `Execute streaming production release` took 5 min 37 s. The red cells belong to earlier builds #4–#6, which stopped before any production change (§11). The screenshot predates build #8, so it shows R1 only.*

The executor ran from 18:40:43Z to 18:46:13Z ([release-verdict.json](../../evidence/edai2/cicd/streaming-production-20261207/r1-build7/json/release-verdict.json)). It worked through these steps:
1. It stopped the two running jobs of the `-sec1` runtime with savepoints `features/savepoint-450846-6403f20041fe` and `cdc-landing/savepoint-7c8c2b-7b1e851bfb49`.
2. It moved both workloads from the `-sec1` images to the R1 images.
3. It restored the jobs as `1b46b458bd4280af7397aa96fa2f5e38` and `a314b0b3633e68bb2f64084bb6254189`.
4. It recorded `previous_baseline: p1-s1-d0125447de8a-sec1` in the receipt.

The journal records intent `NORMAL_FORWARD_RELEASE` and approval mode `SINGLE_OWNER` ([transaction-journal.json](../../evidence/edai2/cicd/streaming-production-20261207/r1-build7/json/transaction-journal.json)).

![R1 executor stage log](../../evidence/edai2/cicd/streaming-production-20261207/r1-build7/screenshots/CICD_STREAMING_02_Jenkins_Production_Deploy.png)

*Figure 29. Stage log of `Execute streaming production release` in build #7. The dispatcher verified the production identity `system:serviceaccount:ewallet-ci:ewallet-cicd-streaming-release` before acting, and the executor returned `RELEASE_COMPLETE` with `production_changed: true` for execution `20261206t184043-c6d97d`. This is R1 evidence; it does not show S4.*

### 9.4 End-to-end test and the Delta version 10 defect

Between the releases, the owner's C4 test inserted exactly two tagged payments into the CDC source PostgreSQL. X (`72982dac…`) had event time 19:34:00Z and Y (`198e4983…`) had event time 19:46:51Z. They travelled the whole path on the R1 images:
1. PostgreSQL logical replication;
2. the raw topic;
3. both Flink jobs;
4. the online feature topic;
5. the Feature Writer;
6. Delta Offline, Redis and the Feature API.

The expected values came from an oracle that recomputes the managed features over the validated history:
- **Released snapshots.** Each event released the pending snapshots of earlier events: X released those of the preceding transactions D and E, and Y released X's. For every released snapshot, the Delta Offline tables, Redis and the Feature API each matched the oracle on 31 of 31 features, with 0 mismatches. This is the result recorded as `C4_FEATURE_E2E_PASS`.
- **Y.** Y did not produce a snapshot. The feature job emits a snapshot only when a later valid event advances the watermark past the window, which is the intended event-time behaviour. Y's snapshot is therefore still pending.

The test also exposed a defect in the landing job. Delta Standalone writes a log checkpoint every ten commits. Right after the landing table's version 10 commit (X), the job's Global Committer failed with `NoClassDefFoundError: scala/jdk/CollectionConverters$` inside `Checkpoints.writeCheckpoint` ([production exception record](../../evidence/edai2/cicd/streaming-production-20261207/c4-defect/production-landing-exceptions.json)). The cause was a missing jar:
- `delta-standalone` 3.2.1 declares the dependency `scala-collection-compat_2.12` 2.4.3;
- the hand-assembled delta-flink jar set in [the Flink Dockerfile](../../../infra/docker/flink-benchmark/Dockerfile) had lacked that jar since P1, and so had the `-sec1` baseline.

Earlier tests missed it because the local landing harness stopped at version 5.

The failure struck after the Delta commit and before the checkpoint file. The landing job restarted once from its last Flink checkpoint (`chk-3452`), and the restart did not duplicate the commit: X and Y each landed exactly once (versions 10 and 11). Version 10, however, has no checkpoint parquet, and the defect would recur at version 20.

A local run on the production-equivalent image reproduced it: the exception appeared at version 10 and not before ([local-v12-unfixed](../../evidence/edai2/cicd/streaming-production-20261207/c4-defect/local-v12-unfixed.log.txt)).

### 9.5 S4: the dependency hotfix (Jenkins #8)

**The change.** Commit `b42bc50b` adds three lines to the Flink Dockerfile ([L49-L50](../../../infra/docker/flink-benchmark/Dockerfile#L49-L50), [L81](../../../infra/docker/flink-benchmark/Dockerfile#L81)):
- the jar `scala-collection-compat_2.12-2.4.3.jar`, pinned by its SHA-256 `8499054aa4e490ae94703b2be653af954db5193e277673f17886bd2e57d16c90`;
- a comment explaining why.

Nothing else changed:
- no operator, watermark, state descriptor or offset handling;
- no Flink version;
- no file covered by the state contract.

The release therefore stays in class C1 (image-only), with state fingerprint `d553c51241689bccbdda5deaff324115895a54705c767f35d390f71b92d335f8`.

**Local regression before the release.** The fixed image was run against the same local harness:
- it committed versions 1–21 with 0 exceptions;
- it wrote Delta log checkpoints at versions 10 and 20 (`_last_checkpoint` = 20);
- after a stop with savepoint and a restore, it committed version 22, with 22 rows and 22 distinct transactions ([local-v21-fixed](../../evidence/edai2/cicd/streaming-production-20261207/c4-defect/local-v21-fixed.log.txt), [restore](../../evidence/edai2/cicd/streaming-production-20261207/c4-defect/local-restore-after-checkpoint.log.txt)).

The image gate passed with 0 unexcepted findings, and `tests/ci` passed with 754 tests.

**Jenkins build #8.** Jenkins does not read GitHub, so the snapshot was renewed first ([CICD_OPERATIONS.md §9.2](CICD_OPERATIONS.md#92-source-snapshot-and-controller-rollout)):
1. The bundle for `b42bc50b` (sha256 `35fe00ff209d276adc0a69def58e7c9b2c5ca5c2fcb31b41c77996d904eaccbd`, every `release/*` ref at `b42bc50b`) was baked into `jenkins-source-snapshot@sha256:cb1d07a84bcaed1f3984048fcb6d665f0c02055d81286a00cbad504c6ea71617` (Cloud Build `ccd569dc-979a-4eb1-803c-3e5fbcef8109`).
2. The controller was rolled out between 02:24Z and 02:27Z.

Build #8 was then triggered at 02:27:40Z with R1's parameters; only `EXPECTED_GIT_SHA` changed, and `ROLLBACK_BASELINE` stayed empty.

| Stage | Result | Evidence |
|---|---|---|
| Checkout and provenance | HEAD = `b42bc50b…`; snapshot bundle `35fe00ff…`; base `65948d82…` | [source-metadata.txt](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/source-metadata.txt), [jenkins-build.txt](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/jenkins-build.txt) |
| Component CI (`platform` profile, 16 components) | PASS: 24 test commands, 4815 tests, 0 failures, 0 errors, 77 skipped | [ci-verdict.json](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/ci-verdict.json) |
| Controlled release gate | `Approved by admin` (owner) | console |
| Cloud Build (fresh, `reused: false`) | `flink-block-a` build `3eff6602-a087-44b7-88eb-ecd29f182ca6`; `streaming-sinks` build `a29eed6b-0e93-4c59-8f96-9acfa2905dcc`; one source archive (sha256 `17ebf308…`); readback `VERIFIED` | [image-manifest.json](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/image-manifest.json) |
| Trivy 0.75.0 (pinned digest) | PASS. `flink-block-a`: 0 unexcepted, 9 findings under reviewed exceptions, none expired. `streaming-sinks`: no findings | [image-scan.json](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/image-scan.json) |
| Rehearsal (`streaming-image-smoke` in `ewallet-cicd`) | PASS, `production_changed: false` | [image-smoke-verdict.json](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/image-smoke-verdict.json) |
| Production approval | `SINGLE-OWNER approval (not two-person)`, `Approved by admin` (owner); plan `approval_mode: SINGLE_OWNER` | [production-plan.json](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/production-plan.json) |
| Production handoff | sha256 `be5eaae3a469d12f8e983de70aab10344d4f3daa90ca58cc6be98b1ac26c24d6` | [handoff-digest.txt](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/handoff-digest.txt), [handoff.json](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/handoff.json) |
| Execute streaming production release | `RELEASE_COMPLETE`, execution `20261207t031706-e5b6f1`, 03:17:07–03:22:52Z | [release-verdict.json](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/release-verdict.json), [transaction-journal.json](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/transaction-journal.json) |

The released digests are:
- `flink-block-a@sha256:b48237a4e5eb21b80424c392aed6862678a38159e7840477b43e77d0d5649d1a`;
- `streaming-sinks@sha256:bead0cfb143df6aa5d9581707462a54fd733869887c05a95d08e5525b03dd08e`.

The `streaming-sinks` image was rebuilt only because the release SHA changed. Its source did not change.

![Jenkins Stage View after S4](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/screenshots/CICD_STREAMING_S4_Build8_Stage_View.png)

*Figure 30. `edai2-cd-streaming` Stage View captured after build #8 finished. The build list shows `#8 STREAMING RELEASE_COMPLETE b42bc50b3de3` above #7 (R1). In the #8 row, all twelve stages are green: Component CI took 38 min 6 s, Cloud Build 6 min 51 s, the scan 2 min 6 s and the rehearsal 1 min 8 s; the two gates paused for 4 s and 9 s; the stateful release took 5 min 52 s. The Stage View shows stage outcomes only. The test, scan and executor results come from the archived files in the table above.*

**The executor's own record.** [release-verdict.json](../../evidence/edai2/cicd/streaming-production-20261207/s4-build8/json/release-verdict.json) reports:
- **Writer first, then Flink.** `released: ["writer", "flink"]`.
- **Savepoints.** Both jobs (`6186f69b…` and `3f494ca3…`) were stopped to `features/savepoint-6186f6-9ed6f8d603c2` and `cdc-landing/savepoint-3f494c-20d8eb035b00`.
- **Restore.** Both jobs were restored from exactly those paths as `ca2d82a9177b8ce0477e4291e8d447d6` (`ewallet-feature-state`) and `782a13822892d74dea199c4dbcf25cf0` (`ewallet-cdc-landing`).
- **Offsets.** `continuous (committed >= pre-release on every source partition)`.
- **No new data.** `new_input_records: 0` and `online_output_advanced: false`: there was no new input during the release.
- **Writer.** One member in its consumer group.
- **Receipt.** It names `b42bc50b…` as `release_sha`, the R1 images as `previous`, and `previous_baseline: null`, because the previous runtime was a Jenkins release and not an attested baseline.
- **Recovery.** `recovery_required: false`.

### 9.6 Production runtime after S4

The operator then checked production independently and read-only, between 03:24Z and 03:26Z. These checks did not use the executor's verdict.

| Observation | Result | Evidence |
|---|---|---|
| Running Pod image IDs | JobManager `-0` and TaskManager: `flink-block-a@sha256:b48237a4…`; `feature-writer`: `streaming-sinks@sha256:bead0cfb…`; 0 restarts | [30-runtime-identity](../../evidence/edai2/cicd/streaming-production-20261207/s4-runtime/30-runtime-identity.txt) |
| Hotfix jar in the running containers | `/opt/delta-flink-jars/scala-collection-compat_2.12-2.4.3.jar` with sha256 `8499054a…` in both the JobManager and the TaskManager; Flink 1.19.1 (`5edb5a9`) | same |
| Missing-class errors | None from job execution. The one match is an `INFO` line at JobManager start-up (Flink's Hadoop delegation-token probe; Hadoop is loaded through `pipeline.jars`). | same |
| Lease | No release lock left in `ewallet-cicd` | same |
| Jobs and checkpoints | Both RUNNING with 0 exceptions, each restored once from its release savepoint; 8 and 17 checkpoints completed, after one start-up decline each | [31-streaming-health](../../evidence/edai2/cicd/streaming-production-20261207/s4-runtime/31-streaming-health.txt) |
| Kafka consumer groups | Both Flink groups: raw `p0=5634709 p2=1 p4=2 p5=1 p7=1 p8=3 p11=2`, lag 0. Writer: `Stable`, 1 member, `p0=6 p7=12 p9=6`, lag 0. These are the same committed offsets as before the release: no reset and no replay. | same |
| Executor-equivalent readback | Images, job names and state fingerprint `d553c512…` (release checkout = contract = running image), Flink 1.19.1: `READBACK_PASS` | [32-executor-readback](../../evidence/edai2/cicd/streaming-production-20261207/s4-runtime/32-executor-readback.txt) |

![Flink running jobs after S4](../../evidence/edai2/cicd/streaming-production-20261207/s4-runtime/screenshots/CICD_STREAMING_03_Flink_Running_Jobs.png)

*Figure 31. Flink 1.19.1 dashboard after build #8. `ewallet-feature-state` (10/10 tasks) started at 10:20:48 and `ewallet-cdc-landing` (3/3 tasks) at 10:22:31, browser time UTC+7 (03:20:48Z and 03:22:31Z, inside the executor's 03:17–03:22Z window). Both are RUNNING. Job names are the stable `pipeline.name` values the executor submits. The view does not show image digests; those come from the Pod readback above.*

![Checkpoints of the CDC landing job after S4](../../evidence/edai2/cicd/streaming-production-20261207/s4-runtime/screenshots/CICD_STREAMING_04_Flink_Checkpoints.png)

*Figure 32. Checkpoints of the landing job `782a13822892d74dea199c4dbcf25cf0`, about 8.5 minutes after its restore. The latest restore (`Type: Savepoint`) is `…/savepoints/cdc-landing/savepoint-3f494c-20d8eb035b00`, the savepoint build #8 took. The counts are 50 completed, 1 failed (the start-up decline) and 1 restored. The latest checkpoint `chk-4154` is in GCS under the job's own id and was acknowledged by both operators. The figure proves a state-preserving restore and continuing checkpoints on the new image. It does not exercise the Delta log checkpoint, because no new CDC event arrived.*

### 9.7 Data integrity

The landing table was audited by replaying its `_delta_log` ([33-landing-audit](../../evidence/edai2/cicd/streaming-production-20261207/s4-runtime/33-landing-audit-post-release.txt)):
- **Versions.** The table is at version 11. Versions 1–11 each carry one Flink transaction identity (`appId` `ea15f3ff`, version = table version) and one added file.
- **Rows.** 13 rows; 13 distinct `(transaction_id, _cdc_op, _cdc_version)` triples; 13 distinct Kafka `(partition, offset)` pairs; **0 duplicates**.
- **Offsets.** The highest landed offset on every partition is the committed offset minus one, so nothing was skipped or landed twice.
- **X and Y.** X is at version 10 and Y at version 11, each exactly once.

The feature path was re-read for X after the release:
- the Delta Offline tables (all four at version 8, one row each) matched the oracle on 31 of 31 features ([35-delta-X](../../evidence/edai2/cicd/streaming-production-20261207/s4-runtime/35-delta-X.txt));
- the Feature API, served from Redis, matched on 31 of 31 ([34-api-X](../../evidence/edai2/cicd/streaming-production-20261207/s4-runtime/34-api-X.txt));
- Redis DB 0 held 182,071 keys, unchanged by the release.

### 9.8 What the production evidence shows, and what it does not

The two builds show the complete release path working on the production streaming workloads:
1. Jenkins built the release from an immutable snapshot of a reviewed SHA.
2. It tested the change with the full `platform` CI profile.
3. It built fresh images whose digests were read back from Artifact Registry.
4. It held them to the vulnerability policy and smoke-tested them.
5. After two owner approvals, it replaced the images of two stateful Flink jobs and the writer without losing state:
   - both jobs resumed from savepoints taken by the release itself;
   - committed offsets did not move backwards;
   - the landing table gained no duplicate;
   - features read before and after the release are identical.

S4 also shows the release path doing its job for a real defect. The fix was one pinned jar, so it could be shipped as an image-only C1 release, gated by the same tests and scans as any other release. The jar's presence and checksum were then confirmed inside the running containers.

These conclusions have limits:

| Limitation | Consequence |
|---|---|
| The version 20 Delta log checkpoint after the fix is proven locally, not in production | Production landing is at version 11. No transactions were created to force version 20. The first production checkpoint will be at version 20. |
| Y's feature snapshot is pending | By event-time design, it is emitted only when a later valid event advances the watermark. |
| Landing version 10 has no Delta log checkpoint | It was written by the R1 image. The log replays from version 0 (12 small files) until the version 20 checkpoint exists. |
| The `-sec1` baseline also lacks the jar | An attested rollback to `p1-s1-d0125447de8a-sec1` would reintroduce the defect. It is not a safe default rollback target ([CICD_OPERATIONS.md §9.6](CICD_OPERATIONS.md#96-failure-handling-and-recovery-boundaries)). |
| Rollback and redeployment acceptance (R2/R3) were not executed | No rollback or redeployment result is claimed. The rollback paths are implemented and unit-tested only. |
| Approval is single-owner | The production gate is a manual Jenkins input, but on `release/streaming` the approver may be the user who triggered the build. That is an owner decision for this project, not a two-person control. |
| Trivy exceptions expire on 2026-12-20 | The nine excepted `flink-block-a` findings fail the gate after that date unless they are fixed or re-reviewed. |
| Scope of the end-to-end test | C4 validates streaming ingestion and feature consistency. Historical P1 probe transactions contain a known ledger-continuity inconsistency, so no account-balance reconciliation is claimed. |
| Availability | The cluster runs in on-demand windows. After S4 both jobs were stopped with savepoints and the node pool was resized to zero (03:43Z). No 24/7 availability is claimed. |

## 10. Source-to-artifact traceability

Each row links records from different systems through the shared SHA and digest. The source object is the `git archive` of the SHA uploaded to `gs://ewallet-data-ai-platform-hg26-cicd-builds/source/<sha>/<image>.tar.gz`; `image-manifest.json` records its GCS generation and sha256.

| Source SHA | Jenkins build | Cloud Build | Image digest | Consumed by (verdict) |
|---|---|---|---|---|
| `e6b190ed…` | mcp-agents #3 | `0c72d7a6-52e6-4539-aea5-15659156b6e9` | `g3-byo-coordinator@sha256:d086248c007b04d85fe42edf186240aae162121eb9a4e112a10c4dec57d52e52` | `agent-fleet` (mcp-agents #3); `agent-fleet`, `coordinator` (coordinator #2) |
| `e6b190ed…` | mcp-agents #3 | `2c58d956-beaa-4d46-b918-7c1485b8c2be` | `mcp-tools@sha256:06e145456367635742797d976ad8671796d2a08014e0959fb2c4a7c6ba090603` | `mcp-servers` (mcp-agents #3, coordinator #2) |
| `e6b190ed…` | coordinator #2 | none (reused, labels verified) | same two digests | as above |
| `7f841ecd…` | agent-staging #2 | `9eece995-a0dc-43b5-8e8c-0d10d106fe30` | `g3-byo-coordinator@sha256:967da5c3e5dd47aa5e6767caeb81debdfa617f0e5e1d4ae7354c4974c9b3b808` | `agent-staging` (Coordinator, Specialists) |
| `7f841ecd…` | agent-staging #2 | `8be4e219-53e3-4759-9d7d-6f7596c0fe30` | `mcp-tools@sha256:25ccb75b9f41314c4838f080579a31770a9a3bc66f4c3512fba76a2533f0b0da` | `agent-staging` (MCP servers) |
| `7f841ecd…` | rag-pipeline #11 | `3925636d-a7f6-47f2-9e8e-715da8a784dc` | `rag-ingestion@sha256:de6446a594e21fbecd2d961d3e3771ef7d692330f2e0cb5fc02cbef1b7c2f200` | `rag-pipeline` |
| `e73e85a3…` | streaming #3 | `e051f0fe-dd78-4dfe-96cc-bf80d6f0cd4d` | `flink-block-a@sha256:ac23bbd4f4ff8b487c573830a390e8906a2ccf3464fc28e55e667af14b787c6c` | image smoke; Flink JobManager/TaskManager |
| `e73e85a3…` | streaming #3 | `1ea37823-5ea6-484b-90c4-6158933b3b7e` | `streaming-sinks@sha256:2154c991da45dda969d9ff51409add22001c226fce96058d03430e9af7bf0c32` | publisher, sink and validator Jobs |
| `b78ff5a8…` | streaming #7 (R1) | `0a742a05-9609-45fa-b648-502706d9f5e6` | `flink-block-a@sha256:c1f94ce066a9837c114dbcc0bfd06017d912eeb6b8f8806286a7e87902a7ed44` | production JobManager/TaskManager, execution `20261206t184043-c6d97d` |
| `b78ff5a8…` | streaming #7 (R1) | `a0821daa-2bdf-46fe-b987-83dd404fee4d` | `streaming-sinks@sha256:725beaf24e86071ccb16c33d748033de7ebaaaf53882189e10e20d3898ab1102` | production `feature-writer`, same execution |
| `b42bc50b…` | streaming #8 (S4) | `3eff6602-a087-44b7-88eb-ecd29f182ca6` | `flink-block-a@sha256:b48237a4e5eb21b80424c392aed6862678a38159e7840477b43e77d0d5649d1a` | production JobManager/TaskManager, execution `20261207t031706-e5b6f1`; running Pod image IDs (§9.6) |
| `b42bc50b…` | streaming #8 (S4) | `a29eed6b-0e93-4c59-8f96-9acfa2905dcc` | `streaming-sinks@sha256:bead0cfb143df6aa5d9581707462a54fd733869887c05a95d08e5525b03dd08e` | production `feature-writer`, same execution; running Pod image ID (§9.6) |

Prompt Management #5 consumed no image. Its traceability is the SHA in its request, its plan and the snapshot metadata.

The two production rows have two more links in the chain:
- **Snapshot.** The Jenkins source snapshot image ties the build to its bundle. For S4 that is `jenkins-source-snapshot@sha256:cb1d07a8…` with bundle `35fe00ff…`.
- **Receipt.** The release receipt is the annotation `ewallet.io/streaming-release` on the JobManager StatefulSet. It names `release_sha`, the running image pair and the previous pair, and it was read back from the live object after the release (§9.6). A later release or rollback starts from this receipt, not from the Jenkins archive.

Two caveats apply to this chain:
- **Integrity, not signatures.** The SHA-256 values and labels prove integrity within the archive, but nothing is cryptographically signed.
- **Reproducibility not re-tested.** Rebuilding an identical image from the same SHA was not tried, and immutable tags prevent it by design.

## 11. Failure history

The successful builds were preceded by failures that the gates caught. Root causes and fixes are analysed in [CICD_OPERATIONS.md §6](CICD_OPERATIONS.md#6-troubleshooting-the-verified-failures).

| Build | SHA | Stopped at | Cause → fix |
|---|---|---|---|
| prompt-management #4 | `e6b190ed` | Component CI | Controller had no Python 3.11 for `uv lock --check` → `b0ab052a`, `34fdfbb7` (new controller image) |
| agent-staging #1 | `e6b190ed` | Rehearse release units | Direct Specialist requests shared one sandbox session → `7f841ecd` |
| rag-pipeline #10 | `f9dbe884` | Scan images | Trivy findings → targeted upgrades and the reviewed fsspec exception (`e6b190ed`) |
| streaming #1 | `7f841ecd` | Component CI | `vllm_bench.sh` used `ss`, absent from the controller → `da8822c9` ([ci-verdict](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-failures/streaming-1-ci-verdict.json)) |
| streaming #2 | `da8822c9` | Build or reuse images | Relative Artifact Registry redirect during digest readback, after Cloud Build `5c998f9d` succeeded ([build record](../../evidence/edai2/cicd/cicd-v2-20261121/streaming-failures/streaming-2-cloud-build-flink-block-a.json)) → `e73e85a3` |
| streaming #4 | P2 branch, before `2e14ebc7` | Plan release units | Jenkins `withEnv` drops an empty variable, so `ROLLBACK_BASELINE_ID` was unbound under `set -u` in a normal release → `2e14ebc7` |
| streaming #5 | `2e14ebc7` | Scan images | `flink-block-a`: 45 HIGH/CRITICAL findings in the delta-flink jar set that P1 had added for the CDC landing job → dependency remediation `65c13c10`, re-attested as baseline `-sec1` (`2651c3a5`) |
| streaming #6 | `5a902443` | Prepare production handoff | `release_handoff` treated `run_ci`'s success classification `NONE` as a failure → `b78ff5a8` (R1). No production change. |

In every case the pipeline stopped before any later stage and archived its evidence. Build #6 stopped after its production approval but before the executor ran, so production was untouched. Builds #4–#6 are visible as red cells in Figure 28.

The Delta version 10 defect (§9.4) was not a pipeline failure. Every gate passed for R1, and the defect appeared at runtime under real data. It was fixed by a normal release (S4).

## 12. Production boundary and limitations

**Rehearsal acceptance (§3–§8): production was not changed.** Every release verdict reports `stage: rehearsal, production_changed: false`, and no build set `PROMOTE_TO_PRODUCTION`. The production Helm releases had the same revisions after the campaign as before it: `llm-agent` 60, `llm-agent-mcp` 19, `kagent` 10.

This is the observed outcome of the evaluated rehearsals, not a proof that RBAC made production changes impossible. The streaming identity holds namespace-wide `pods/exec` in `ml-platform`, which also hosts production-serving workloads ([CICD_ARCHITECTURE.md §11.2](CICD_ARCHITECTURE.md#112-streaming-prerequisites-b1b4)).

The Agent production promotion path is implemented in source but has no runtime evidence. That path consists of the operator handoff, the candidate SandboxAgents, the image-only Helm promotion, the fleet patch and reverse rollback.

**Streaming production releases (§9): production was changed, by design.** Builds #7 and #8 executed `streaming-production` with `production_changed: true`. Their boundary is narrower than the rehearsal identity's:
- they ran as `ewallet-cicd-streaming-release`, which may patch only three named workloads and exec only into `streaming-flink-jobmanager-0`;
- the executor refuses to run if that identity can exec into any other Pod ([CICD_ARCHITECTURE.md §10.2](CICD_ARCHITECTURE.md#102-the-jenkins-executed-streaming-release)).

The streaming limitations are listed in §9.8. In short, these remain unproven in production:
- the version 20 Delta log checkpoint after the fix;
- R2/R3 rollback and redeployment;
- Y's pending snapshot.

Also, the `-sec1` baseline is not a safe rollback target for this defect.

Other limitations of the rehearsal campaign:
- **Rehearsal scope.** Each verdict proves only what its kind checks (§3–§8). Prompt runtime consumption is `NOT_PROVEN`.
- **Streaming scale and resilience.** One 19-event campaign at parallelism 1. No throughput, latency, failover or checkpoint-recovery test was run. A stateful savepoint stop and restore was exercised later, by the production releases (§9). Throughput and failover remain untested.
- **Vulnerability exceptions.** `rag-ingestion` and `flink-block-a` pass only with reviewed exceptions that expire on 2026-12-20.
- **Time-bound access.** The streaming campaign's GCS bindings expire on 2026-11-27. The streaming identity keeps a broad `pods/exec` right in `ml-platform` ([CICD_ARCHITECTURE.md §11.2](CICD_ARCHITECTURE.md#112-streaming-prerequisites-b1b4)).
- **Cluster state.** After the campaign the cluster was put into guarded sleep: `verify --expect sleep` PASS, node pool at 0 ([evidence](../../evidence/edai2/cicd/cicd-v2-20261121/gke-sleep/verify-sleep.txt)). The staging Feast Redis must be reseeded after the next wake ([CICD_OPERATIONS.md §8.2](CICD_OPERATIONS.md#82-data-that-does-not-survive)).
- **One further build outside this set.** `edai2-cd-agent-fleet` #1 (`d84ea4e9`) also succeeded, but it predates the final releases and is not part of this evidence set.
