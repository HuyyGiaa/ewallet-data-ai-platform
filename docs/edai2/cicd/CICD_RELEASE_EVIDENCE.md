# CI/CD Release Evidence

This document reports the recorded executions of the four pipelines described in
[CICD_ARCHITECTURE.md](CICD_ARCHITECTURE.md). The main campaign, `simple-20261214`, released the Streaming,
Agents and Coordinator parts on GKE on 2026-12-14 through the way they are used every day: a push to `main`,
and a prompt change in Langfuse. The RAG-V2 release of the same morning is reported alongside it.

## Contents

1. [Evidence levels and sources](#1-evidence-levels-and-sources)
2. [Campaign method](#2-campaign-method)
3. [Streaming release: `edai2-streaming` #11](#3-streaming-release-edai2-streaming-11)
4. [Agents release: `edai2-agents` #12](#4-agents-release-edai2-agents-12)
5. [Coordinator releases: prompt-only #54 and code #56](#5-coordinator-releases-prompt-only-54-and-code-56)
6. [RAG-V2 release on GKE](#6-rag-v2-release-on-gke)
7. [Failure history](#7-failure-history)
8. [Observations](#8-observations)
9. [Summary and interpretation](#9-summary-and-interpretation)
10. [Limitations](#10-limitations)

## 1. Evidence levels and sources

The claims in this document are at one of five levels:

| Level | Meaning | Where it comes from here |
|---|---|---|
| Implemented | the code exists | the Jenkinsfiles and release scripts at `main` |
| Rendered | the configuration is produced and accepted | Helm upgrade output, applied ConfigMaps |
| Deployed | the cluster runs the new object | Helm history, image digests read back from the API server |
| Runtime observed | the running system behaves as expected | Flink restore paths, consumer group state, A2A and natural-language smoke answers |
| Experimentally validated | a fault was injected and the expected outcome observed | only the RAG drill ([§6](#6-rag-v2-release-on-gke)) |

The evidence is in two folders:

- [`docs/evidence/edai2/cicd/simple-20261214/`](../../evidence/edai2/cicd/simple-20261214/README.md): the
  Streaming, Agents and Coordinator builds (archived Jenkins artifacts, consoles, readbacks, 32 screenshots,
  `SHA256SUMS`);
- [`docs/evidence/edai2/rag/rag-v2-20261214/`](../../evidence/edai2/rag/rag-v2-20261214/README.md): the RAG-V2
  build and drill.

The raw copies are kept outside the repository in `~/ewallet-evidence/cicd/simple-20261214/`. Times are UTC unless a
screenshot shows the Flink or Langfuse UI, which display local time (UTC+7).

## 2. Campaign method

Each part was released by a real change, made the way a developer would make it:

| Part | Change | How it reached Jenkins |
|---|---|---|
| Streaming | commit `79a7bd55`: one docstring line in [`data_platform/streaming/flink/job.py`](../../../data_platform/streaming/flink/job.py) | push to `main`, picked up by polling |
| Agents | commit `9779a01f`: one docstring line in [`byo_feature_rag_specialist.py`](../../../ai_platform/llm_agent/byo_feature_rag_specialist.py) | push to `main`, picked up by polling |
| Coordinator, prompt | Langfuse prompt `fraud-coordinator-intake` version 2, label `production` | Coordinator timer |
| Coordinator, code | commit `62ca54b1`: one docstring line in [`nl_intake.py`](../../../ai_platform/llm_agent/nl_intake.py) | push to `main`, picked up by polling |

A docstring change is the smallest change that touches each part's paths. It does not change behaviour, so the
releases test the pipeline itself: change detection, tests, a fresh image build, the release and the checks. No
build was started from the Jenkins UI, no stage was skipped by hand, and each commit was pushed after the previous
build had finished.

Before the run, `main` was at `758cb27f`. The cluster had 6 nodes, with DataHub scaled to 0, and the Streaming,
Agents and Coordinator workloads were Ready ([`02-preflight.txt`](../../evidence/edai2/cicd/simple-20261214/readback/02-preflight.txt)).

## 3. Streaming release: `edai2-streaming` #11

**Build.** Started by an SCM change at 04:27Z on `79a7bd55a2c6ddeb6a5908b1425376731864f610`. The gate reported
`streaming changed since 758cb27f…: true`. The two test suites ran 15 and 26 tests, all OK. Cloud Build produced
both images fresh (`reused: false`, `registry_readback: VERIFIED`):

| Image | Cloud Build ID | Digest |
|---|---|---|
| `flink-block-a` | `cdaaab36-b568-41d2-8b58-b2cb01f4fd38` | `sha256:003af2820aa1e3c96b77fad2f390b03a96577f42cf8ae5fa4bed8a862c00a64d` |
| `streaming-sinks` | `ba929503-6229-4d8e-b29a-62f590284a5c` | `sha256:96d9ae6a7ecdefb066371d735a40331cbb18e92b658eab14c2f488fb8605c4a7` |

The build took 12 minutes: Test 20 s, Cloud Build 7 min 36 s, Deploy 4 min 36 s.

![Streaming build page](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-S1_streaming_build_page.png)

*Figure 1. Stage View of `edai2-streaming`. Build #11 ran all four stages; the builds before it ran only the first
stage because their commits did not touch the streaming paths. This shows the change gate, not the release result.*

**Release.** [`release.txt`](../../evidence/edai2/cicd/simple-20261214/jenkins/edai2-streaming-11/release.txt)
records the steps of [CICD_ARCHITECTURE.md §7](CICD_ARCHITECTURE.md#7-streaming-release) in order:

1. Feature Writer image `sha256:9d912119…` replaced by `sha256:96d9ae6a…`, rollout complete, `WRITER_VERIFIED`.
2. `ewallet-feature-state` (job `48024b27…`) stopped with savepoint
   `release-79a7bd55a2c6/features/savepoint-48024b-cc01980e7866`.
3. `ewallet-cdc-landing` (job `5cc11143…`) stopped with savepoint
   `release-79a7bd55a2c6/cdc-landing/savepoint-5cc111-60b1b70274f4`.
4. JobManager StatefulSet and TaskManager Deployment rolled to `flink-block-a@sha256:003af282…`.
5. `FLINK_VERIFIED` with new jobs `features=afe9dd783f7568323c2d3f33f921ada0` and
   `cdc-landing=19d0c0acacffec88caf84a3ebe40c507`.
6. `RELEASE_VERIFIED 79a7bd55a2c6`.

The savepoints are under `gs://ewallet-data-ai-platform-hg26-rehearsal-5gb-data/streaming-state/flink/savepoints/`.
The Flink job state before and after is archived as
[`flink-before.json`](../../evidence/edai2/cicd/simple-20261214/jenkins/edai2-streaming-11/release/flink-before.json)
and [`flink-after.json`](../../evidence/edai2/cicd/simple-20261214/jenkins/edai2-streaming-11/release/flink-after.json).

![Streaming console, release lines](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-S3_streaming_console_release.png)

*Figure 2. Console of build #11: the Writer swap, the two stops with savepoints, and `FLINK_VERIFIED` and
`RELEASE_VERIFIED`. It shows what the script reported; Figures 3 and 4 show the same result from Flink's side.*

![Flink running jobs](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-S4_flink_running_jobs.png)

*Figure 3. Flink after the release: two RUNNING jobs, with the job IDs printed by `FLINK_VERIFIED`. The jobs before
the release had different IDs (`CICD-S4pre_*` in the evidence folder).*

![Feature-state checkpoints](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-S5a_flink_checkpoints_feature_state.png)

*Figure 4. Checkpoints of `ewallet-feature-state` after the release. Latest Restore (ID 2932, type Savepoint) points
to this release's savepoint, so the job resumed its keyed state instead of starting empty. The CDC landing job
shows the same for its savepoint (ID 7776, `CICD-S5b_flink_checkpoints_cdc_landing.png`).*

**Readback.** After the build, [`05-streaming-readback.txt`](../../evidence/edai2/cicd/simple-20261214/readback/05-streaming-readback.txt)
shows the two running digests equal to the `RELEASE_VERIFIED` line, and the consumer group
`ewallet-feature-writer-v1` `Stable` with 1 member and a total lag of 0.

**Gate on other commits.** `edai2-streaming` #12 and #13 ran on the Agents and Coordinator commits and reported
`false`, so the streaming workloads were not touched again.

## 4. Agents release: `edai2-agents` #12

**A skipped build first.** `edai2-agents` #11 was queued by the Streaming commit while the executor was busy with
Streaming #11. It ran on `79a7bd55`, reported `agents changed … false` and released nothing. That is correct for that
commit. The Agents commit was pushed after Streaming #11 had finished, and #12 picked it up.

**Build.** #12 started by an SCM change at 04:47Z on `9779a01ff417544bb4a67b452974ebe7ad0849a6`, with
`agents changed since 79a7bd55…: true`. Tests: 62 passed (114 subtests) for the MCP tools and 17 passed (18 subtests)
for the Specialists. Cloud Build:

| Image | Cloud Build ID | Digest |
|---|---|---|
| `mcp-tools` | `63c8c029-7b2d-4f89-b09b-b82e69bee14e` | `sha256:7018c8a41623c81e5a4c4953569c49c1c01118a42408862a2be2badc77d8db06` |
| `g3-byo-coordinator` | `86c678e9-75d0-4144-85cc-ed28e38a7c25` | `sha256:f5c49f74949838735f0c267ea828cb951c8108e1433c8f59f58a737cb797ba09` |

Both were built fresh with `registry_readback: VERIFIED`. The build took 8 min 16 s: Test 32 s, Cloud Build 5 min 6 s,
Deploy 2 min 31 s.

![Agents build page](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-A1_agents_build_page.png)

*Figure 5. Stage View of `edai2-agents`: #12 ran every stage, and #11 below it only the first.*

**Release.** [`release.txt`](../../evidence/edai2/cicd/simple-20261214/jenkins/edai2-agents-12/release.txt):

1. `previous: llm-agent-mcp revision 38`; both Specialists on `sha256:df8bb44a…`.
2. `MCP_DEPLOYED sha256:7018c8a4…` (Helm revision 39).
3. `feature-rag-specialist READY` and `drift-specialist READY` on `sha256:f5c49f74…`.
4. `SPECIALIST feature-rag-specialist PASS`, `SPECIALIST drift-specialist PASS`.
5. `RELEASE_VERIFIED 9779a01ff417`.

![Agents console, release lines](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-A3_agents_console_release.png)

*Figure 6. Console of #12 from the previous state to `RELEASE_VERIFIED`, under the identity
`ewallet-cicd-agents-release`.*

**Smoke.** [`specialist-smoke.json`](../../evidence/edai2/cicd/simple-20261214/jenkins/edai2-agents-12/release/specialist-smoke.json)
records one A2A task per Specialist, each on the new image and tagged with the commit SHA:

| Specialist | State | Result | Pinned value | Time |
|---|---|---|---|---|
| `feature-rag-specialist` | completed, `g3-orchestration/v1` | PASS | `fraud_probability` 0.0639895560144887 | 31.3 s |
| `drift-specialist` | completed, `g3-orchestration/v1` | PASS | `psi` 0.0004795543627041439 | 28.8 s |

![Specialist smoke JSON](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-A4_agents_artifacts_smoke.png)

*Figure 7. The archived smoke record. It shows that each Specialist answered through kagent and the MCP tools with
the known value. It does not test answers outside the pinned request.*

**Readback.** [`08-agents-readback.txt`](../../evidence/edai2/cicd/simple-20261214/readback/08-agents-readback.txt):
`llm-agent-mcp` revision 39 `deployed`, both MCP Deployments with 2 ready replicas on `mcp-tools@sha256:7018c8a4…`,
and both SandboxAgents on `g3-byo-coordinator@sha256:f5c49f74…`. Revisions 37 and 38 in the same history are the RAG
drill's upgrade and its rollback ([§6](#6-rag-v2-release-on-gke)).

## 5. Coordinator releases: prompt-only #54 and code #56

### 5.1 Prompt-only release, #54

**Change.** At 05:01:57Z the owner created version 2 of `fraud-coordinator-intake` in the Langfuse UI and labelled it
`production`. Version 1, pushed from Git by `prompt_langfuse.py` during setup, was kept. Version 2 adds one sentence,
"Answer in the language of the request." Its text hashes to
`2498388873223930a69834e65d7b6fd55dd04afe76f49bdf5cf96f8e1148d0b1`; this value was recomputed independently and
matched the one the build reported.

![Langfuse prompt version 2](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-L1_langfuse_prompt_v2_production.png)

*Figure 8. Langfuse after the change: version 2 carries the `production` label. This is the only input of build #54;
there was no Git commit.*

**Build.** #54 was *Started by timer* at 05:10:00Z on `9779a01f` (no new commit). The first stage printed
`PROMPT fraud-coordinator-intake v2 24983888…` and `code changed: false; prompt changed: true` against the live
`cbb0c51b…`. Test and Cloud Build were skipped. The release reused the running image `sha256:df8bb44a…`, moved
`llm-agent` from revision 75 to 76, and ended `RELEASE_VERIFIED 9779a01ff417 … prompt fraud-coordinator-intake/v2
249838887322`. The build took 2 min 57 s.

![Coordinator console, prompt change](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-C2a_coordinator_console_prompt_change.png)

*Figure 9. Start of #54: *Started by timer*, the prompt version and sha256 from Langfuse, and the two change flags.*

![Coordinator console, release](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-C2b_coordinator_console_release.png)

*Figure 10. End of #54: rollout, the natural-language smoke verdict and `RELEASE_VERIFIED`.*

**Smoke.** One Vietnamese fraud-investigation request through the A2A Gateway:
[`smoke-verdict.json`](../../evidence/edai2/cicd/simple-20261214/jenkins/edai2-coordinator-54/release/smoke-verdict.json)
reports `verdict: COMPLETE`, request `nl-46e76ce9794feea2b0b6cd6d780c63a7`, 103.8 s, `fraud_probability`
0.0639895560144887, no unavailable Specialist.

**Readback.** [`10-coordinator-readback.txt`](../../evidence/edai2/cicd/simple-20261214/readback/10-coordinator-readback.txt):
the ConfigMap says `fraud-coordinator-intake/v2`, the same sha256 and source `langfuse`; the Deployment's
`EWALLET_NL_PROMPT_VERSION` and `EWALLET_NL_PROMPT_SHA256` hold the same values; 2 replicas are ready; revision 76 is
`deployed`.

### 5.2 Code release, #56

**Build.** #56 started by an SCM change at 05:31:11Z on `62ca54b1004f86aca3952410b470daf27729e094`, with
`code changed: true; prompt changed: false` (v2 was live). Tests: 18 passed for the Coordinator and 18 passed (23
subtests) for the intake. Cloud Build built `g3-byo-coordinator` fresh: build `2881af93-ae23-47b5-85e1-81f1cd862553`,
digest `sha256:196780606ec35d234065e7d3f682f043fe72b09e6ea9d6002dba4efcd3fbf93a`, readback `VERIFIED`.

The release moved `llm-agent` from revision 76 to 77 with the new image and the unchanged prompt v2. The smoke
returned `COMPLETE` for request `nl-753dd7ac30da0fe88efe0db3b0b6378b` in 64.9 s, and the build ended
`RELEASE_VERIFIED 62ca54b1004f`. It took 5 min 12 s: Test 12 s, Cloud Build 2 min 36 s, Deploy 2 min 12 s.

![Coordinator code build](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-C4_coordinator_code_build_page.png)

*Figure 11. Stage View of `edai2-coordinator`: #56 ran Test and Cloud Build; #54 below it ran only Deploy, because it
was a prompt-only release. #55 and #57 are timer checks with no change; #55 shows that the prompt was not released a
second time. The Stage View column shows local time and the build list UTC.*

![Coordinator code release](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-C4d_coordinator_console_code_release.png)

*Figure 12. End of #56: the new image, prompt v2 kept, `COMPLETE` smoke and `RELEASE_VERIFIED`.*

**Readback.** [`13-coordinator-code-readback.txt`](../../evidence/edai2/cicd/simple-20261214/readback/13-coordinator-code-readback.txt)
shows the Coordinator on `sha256:19678060…`, still pinned to prompt v2 with the same sha256, 2 replicas ready,
revision 77 `deployed`.

Together, #54 and #56 show the two independent change signals of the Coordinator job: a prompt release that keeps
the image, and an image release that keeps the prompt.

## 6. RAG-V2 release on GKE

The RAG job was run earlier the same morning, with its own evidence folder
[`rag-v2-20261214`](../../evidence/edai2/rag/rag-v2-20261214/README.md). Its pipeline is described in
[RAG_PIPELINE.md](../rag/RAG_PIPELINE.md#8-release-through-jenkins).

**Build #12.** Source `e532dba3af01ef78e6f9d95307e47d14920247e7`. This build was started by the owner with
*Build Now*, because the job had not yet run on `main`; its gate reported `rag changed since <none>: true`. Two test
suites passed (8 passed with 1 skipped; 57 passed). The build took about 17 minutes.

| Image | Cloud Build ID | Digest |
|---|---|---|
| `mcp-tools` | `f763aa9f-613e-4e74-99d5-830d7487d6f7` | `sha256:afe290246238224c2a1d73c31ec086df4fbea816e91658b244beaf5d33fa4a3c` |
| `rag-ingestion` | `73ae5156-9acc-4b32-bf2d-f2a6bc1607f7` | `sha256:8d087116aa58c255511d8c20e01f6be515541a28fdab32bc8b15b512645a9845` |
| `rag-airflow` | `dcdd75c6-3d60-4f0c-8dfc-15868b9be755` | `sha256:6644024397a8244e7b9c04b103b4916f2afe31619a862bf2157dca682d0b46df` |

The console reports each gate in order: Helm `llm-agent-mcp` from revision 35 to 36; Airflow on
`release:e532dba3af01` with 0 import errors; DAG run `rag-release-e532dba3af01-20261214t033151`, triggered by
`jenkins`, successful in all 7 tasks; the index `ALREADY_ACTIVE` on `fraud-policy-v2-20261209-58a5ae93ec63`, because
the corpus was unchanged; `"datahub": "PUBLISHED_AND_READ_BACK"`; MCP serving that revision.

![RAG-V2 stage view](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-05_jenkins_stage_view_v2.png)

*Figure 13. Stage View of `edai2-rag-v2`: build #12 passed every stage.*

![RAG-V2 DAG run](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-08_airflow_dag_success_v2.png)

*Figure 14. The DAG run released by build #12 on the shared Airflow: 7 tasks successful, triggered by `jenkins`.
Because the corpus was unchanged, it shows the idempotent path, not a switch to a new revision.*

**Rollback drill.** The release script was run from the Jenkins Pod with the build #12 images and the invalid
corpus `fraud-policy-v3-invalid`:

1. Validation rejected the candidate (recall@2 = 0.5).
2. `activate_revision` did not run, and the active index stayed on v2.
3. The script restored the Airflow release and rolled `llm-agent-mcp` back from revision 37 to 36.
4. The smoke ran again, and the script ended `FAILED_ROLLED_BACK` with exit 1.

![RAG-V2 drill](../../evidence/edai2/rag/rag-v2-20261214/screenshots/RAG-15_drill_v3_console_v2.png)

*Figure 15. Drill output: failed DAG run on v3, `active index unchanged`, `FAILED_ROLLED_BACK`, `EXIT=1`. This is the
only rollback in this document that was triggered on purpose and observed.*

The drill ran the release script directly, not as a Jenkins build, so it validates the script's rollback path, not
the Jenkins wiring around it. Later RAG builds (#13 to #16) ran on the CI/CD campaign's commits and reported
`false`.

## 7. Failure history

The four jobs were created on 2026-12-13. Their first builds on GKE found two defects in the Agents release, and
both are visible in the archived record of `edai2-agents` #1
([`jenkins/edai2-agents-1/`](../../evidence/edai2/cicd/simple-20261214/jenkins/edai2-agents-1/)):

1. `helm upgrade` failed: `mcpServices.identity.imageDigest must equal the image digest`. The chart refuses an MCP
   image unless its digest is also given as the identity value, and the script did not pass it.
2. The rollback then failed: `secrets "sh.helm.release.v1.llm-agent-mcp.v10" is forbidden: User
   "system:serviceaccount:ewallet-ci:ewallet-cicd-agents-release" cannot delete resource "secrets"`. Helm prunes old
   release Secrets on every upgrade and rollback, and the release account may not delete Secrets.

The build ended `ROLLBACK_FAILED: operator action needed`. Because the upgrade itself had failed, the running
workloads were not changed. Commit `134ab001` passed the digest value, added `--history-max 0` to every Helm upgrade
and rollback in the Agents and Coordinator scripts, and made both roll back to the last `deployed` revision. Agents
#2 and #3 then released successfully. This failure is the reason the release accounts are allowed to keep Helm
history without the right to delete it.

## 8. Observations

- **One declined checkpoint after each Flink restore.** After Streaming #11, each new job showed one failed checkpoint
  shortly after it started, and none afterwards: at 11:44 local the counters were 10 completed and 1 failed for
  `ewallet-feature-state`, and 28 completed and 1 failed for `ewallet-cdc-landing`. The failed entries had already
  aged out of the checkpoint history, and neither job reported an exception. The release check passed because it
  requires one completed checkpoint. The cause was not determined.
- **JUnit warning on prompt-only builds.** #54 prints `No test report files were found. Configuration error?` because
  the `post` block publishes test reports and Test was skipped. The build result is SUCCESS.
- **Timer builds.** Coordinator #53, #55 and #57 are timer builds with no change; #55, the first check after #54,
  found the live prompt equal to Langfuse and did nothing. Every Coordinator build between the
  recorded ones is either such a check or an SCM build of another part's commit.
- **Old jobs in the list.** The controller's job list after the campaign shows the four jobs green and eleven jobs of
  an earlier design still listed, one of them red
  ([`CICD-99_jenkins_jobs_after.png`](../../evidence/edai2/cicd/simple-20261214/screenshots/CICD-99_jenkins_jobs_after.png)).
  The green last builds of the four jobs in that screenshot are later no-change builds, not the releases above.
- **A wrong date in the run notes.** `notes.txt` dates `edai2-agents` #1 to 2026-12-12; the build record says
  2026-12-13 18:47Z. The notes are kept as written.

## 9. Summary and interpretation

| Part | Source | Build | Artifact | Release | Runtime |
|---|---|---|---|---|---|
| Streaming | `79a7bd55` | `edai2-streaming` #11 | `flink-block-a@003af282…`, `streaming-sinks@96d9ae6a…` | Writer, then both Flink jobs from release savepoints | jobs RUNNING and restored from the savepoints; group Stable, lag 0 |
| Agents | `9779a01f` | `edai2-agents` #12 | `mcp-tools@7018c8a4…`, `g3-byo-coordinator@f5c49f74…` | `llm-agent-mcp` r39, two SandboxAgents patched | both Specialists PASS with the pinned values |
| Coordinator, prompt | Langfuse v2 `24983888…` | `edai2-coordinator` #54 | running image reused (`df8bb44a…`) | `llm-agent` r76, ConfigMap v2 | NL request `COMPLETE`; Pod env pinned to v2 |
| Coordinator, code | `62ca54b1` | `edai2-coordinator` #56 | `g3-byo-coordinator@19678060…` | `llm-agent` r77, prompt v2 kept | NL request `COMPLETE` |
| RAG-V2 | `e532dba3` | `edai2-rag-v2` #12 | `mcp-tools@afe29024…`, `rag-ingestion@8d087116…`, `rag-airflow@66440243…` | `llm-agent-mcp` r36, Airflow, DAG run | index revision served; drill `FAILED_ROLLED_BACK` |

Each row can be followed from the commit to the running system through IDs that appear in more than one place: the
commit SHA in the Jenkins checkout, the image tag and the release line; the digest in `images.json`, `release.txt` and
the readback; the Helm revision in the release log and `helm history`; the savepoint path in the release log and the
Flink UI.

What this shows:

- A push to `main` releases exactly the part it touches. Every build of another part on the same commit reported
  `false` and changed nothing.
- The image that runs was built from the commit that triggered it, and the digest that was deployed is the digest
  Cloud Build reported and the registry returned.
- Each release was checked by the part's own behaviour on the running system, not only by a successful rollout.
- A prompt change and a code change are released independently by the same job, and the Pod's environment and its
  mounted prompt agree afterwards.

What this does not show is listed in §10.

## 10. Limitations

- **Rollback was not exercised for Streaming, Agents or Coordinator in this campaign.** Their rollback paths are
  implemented and reviewed, and `edai2-agents` #1 shows a failed rollback before the fix, but no injected failure
  was run after the fix. The RAG drill is the only observed successful rollback, and it ran outside Jenkins.
- **The changes were docstrings.** They exercise the pipeline, not a behavioural change of the workloads. The smokes
  compare against fixed known answers, which also means a change that should alter those answers would need the pins
  updated in the same commit.
- **One run per part.** The campaign shows that each path works once; it does not measure failure rates or timing
  variance.
- **No image vulnerability scan** runs in any of the four jobs.
- **The Flink declined checkpoint** after a restore is unexplained.
- **The evidence was captured with the cluster in a specific state:** 6 nodes, DataHub at 0 for the three parts and
  running for RAG, vLLM Ready. A release with vLLM unavailable would fail its smoke.
