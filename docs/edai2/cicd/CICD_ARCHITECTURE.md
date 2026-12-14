# CI/CD Architecture

This document describes how the E-Wallet platform builds and releases its deployable parts on GKE: the
Jenkins controller, the four pipeline jobs, the Cloud Build step that produces images, the per-job deploy
identities, and the release script behind each part. Everything here is read from the code at `main`; the
recorded runs are in [CICD_RELEASE_EVIDENCE.md](CICD_RELEASE_EVIDENCE.md), and day-to-day operation is in
[CICD_OPERATIONS.md](CICD_OPERATIONS.md).

## Contents

1. [Scope and design](#1-scope-and-design)
2. [System overview](#2-system-overview)
3. [The Jenkins controller](#3-the-jenkins-controller)
4. [The shared pipeline shape](#4-the-shared-pipeline-shape)
5. [Image build and provenance](#5-image-build-and-provenance)
6. [Deploy identities](#6-deploy-identities)
7. [Streaming release](#7-streaming-release)
8. [Agents release: MCP servers and Specialists](#8-agents-release-mcp-servers-and-specialists)
9. [Coordinator release and Prompt Management](#9-coordinator-release-and-prompt-management)
10. [RAG-V2 release](#10-rag-v2-release)
11. [Failure model](#11-failure-model)
12. [Limitations](#12-limitations)

## 1. Scope and design

The platform has four parts that change independently and run on the same GKE cluster:

| Part | Workloads | Namespace |
|---|---|---|
| Streaming | Feature Writer, Flink session cluster with the jobs `ewallet-feature-state` and `ewallet-cdc-landing` | `ml-platform` |
| Agents | MCP servers `feature-rag-mcp` and `drift-mcp` (Helm release `llm-agent-mcp`); Specialists `feature-rag-specialist` and `drift-specialist` (kagent SandboxAgents) | `ewallet-mcp`, `ewallet-sandbox` |
| Coordinator | `fraud-coordinator` (Helm release `llm-agent`) and its system prompt | `ewallet-agents` |
| RAG | `feature-rag-mcp` image and the ingestion DAG on the shared Airflow, the pgvector index | `ewallet-mcp`, `ewallet-airflow`, `ewallet-rag` |

Each part has one Jenkins job and one release script. The design follows from four decisions:

- **A push to `main` is the release.** The jobs poll `main` and have no parameters and no approval step. A
  change reaches production only through Git, or, for the Coordinator's prompt, through the prompt registry.
- **A job deploys only what changed.** Every job compares the new commit with its last successful one and
  stops after checkout when none of its own paths changed. A commit to one part therefore leaves the other
  parts untouched, even though all four jobs wake up for it.
- **Images are addressed by digest.** Cloud Build builds each image from a `git archive` of the exact commit,
  and the release scripts refuse any image reference that is not pinned by `sha256`. What runs can be traced
  back to a commit.
- **The release script verifies, and undoes its own change on failure.** A Kubernetes rollout that reports
  success is not enough: each script checks the part's own behaviour (consumer group membership, Flink
  restore, an A2A answer, a natural-language request) before it prints `RELEASE_VERIFIED`.

## 2. System overview

```mermaid
flowchart LR
    DEV["git push main"] ==> GH[("GitHub<br/>HuyyGiaa/ewallet-data-ai-platform")]
    LF[("Langfuse<br/>prompt label production")]
    subgraph CI["ewallet-ci namespace"]
        J["Jenkins controller<br/>1 executor"]
        J1["edai2-streaming"]
        J2["edai2-agents"]
        J3["edai2-coordinator"]
        J4["edai2-rag-v2"]
        J --- J1 & J2 & J3 & J4
    end
    GH ==>|"polled every 2 min"| J
    LF ==>|"checked every 15 min"| J3
    J1 & J2 & J3 & J4 ==>|"git archive + build request"| CB["Cloud Build<br/>runs as ewallet-cloudbuild"]
    CB ==>|"push name:sha"| AR[("Artifact Registry<br/>immutable tags")]
    J1 ==>|"ewallet-cicd-streaming-release"| ML["ml-platform<br/>Feature Writer, Flink"]
    J2 ==>|"ewallet-cicd-agents-release"| AG["ewallet-mcp, ewallet-sandbox<br/>MCP servers, Specialists"]
    J3 ==>|"ewallet-cicd-coordinator-release"| CO["ewallet-agents<br/>Coordinator"]
    J4 ==>|"ewallet-cicd-rag-release"| RG["ewallet-mcp, ewallet-airflow, ewallet-rag"]
    AR ==>|"pulled by digest"| ML & AG & CO & RG
```

*Figure 1. Components of the CI/CD system. Edge labels on the deploy edges name the Kubernetes ServiceAccount
each job deploys with. The figure is drawn from the code; it is not a screenshot of a running system.*

A job runs four stages: checkout with change detection, tests, Cloud Build, and the release script. The last
three are skipped when the change gate reports `false`. The Coordinator job has a second trigger, a timer, and a
second change signal, the prompt checksum.

## 3. The Jenkins controller

Jenkins runs as one Deployment in `ewallet-ci`, configured entirely as code in
[`infra/kubernetes/jenkins/jenkins.yaml`](../../../infra/kubernetes/jenkins/jenkins.yaml). The manifest is a
template; [`render_jenkins_runtime.py`](../../../scripts/ci/render_jenkins_runtime.py) fills in the controller
image digest and the Google service account before it is applied.

- **Configuration as code.** The `jenkins-casc` ConfigMap sets one executor
  ([`numExecutors: 1`](../../../infra/kubernetes/jenkins/jenkins.yaml#L59)), local users with sign-up disabled,
  CSRF protection, and a Job DSL seed script that declares the four jobs
  ([L78-L107](../../../infra/kubernetes/jenkins/jenkins.yaml#L78-L107)). Each job is a `pipelineJob` that reads its
  Jenkinsfile from the public GitHub repository, branch `*/main`, with a clean checkout and no lightweight
  checkout, keeps the last 20 builds and their artifacts, and forbids concurrent builds.
- **One executor.** Builds of all four jobs queue behind each other. This keeps the controller inside its
  namespace quota (4 CPU, 6 GiB limits) and guarantees that two releases never change the cluster at the
  same time. The cost is latency: a commit that wakes all four jobs is processed one job at a time.
- **Polling, not webhooks.** The controller has no Ingress, so GitHub cannot call it. Each job polls every
  2 minutes (`H/2 * * * *`). The seed script also sets the polling trigger, because a Jenkinsfile's own
  `triggers` block is read only after the job's first build.
- **No Docker daemon.** The controller builds nothing locally. Images are built by Cloud Build
  ([§5](#5-image-build-and-provenance)).
- **Secrets.** The admin user comes from the Kubernetes Secret `jenkins-admin`. The Langfuse API keys come from
  Vault through External Secrets (`langfuse-api-vault`) and are mounted read-only at
  `/var/run/ewallet-ci/langfuse` for the Coordinator job. Neither is in Git or in a Jenkinsfile.

## 4. The shared pipeline shape

The four Jenkinsfiles are short and share one structure. [`Jenkinsfile.streaming`](../../../Jenkinsfile.streaming)
is the simplest example:

| Stage | Runs when | Input | Output | On failure |
|---|---|---|---|---|
| Checkout + change detection ([L17-L29](../../../Jenkinsfile.streaming#L17-L29)) | always | the polled commit | `git-sha.txt`, `changed.txt` | build fails, nothing deployed |
| Test ([L30-L40](../../../Jenkinsfile.streaming#L30-L40)) | `CHANGED == true` | locked `uv` environments of the part's images | test output | build fails, nothing deployed |
| Cloud Build ([L41-L51](../../../Jenkinsfile.streaming#L41-L51)) | `CHANGED == true` | the commit SHA | `images.json` with one digest per image | build fails, nothing deployed |
| Deploy + verify, rollback on failure ([L52-L64](../../../Jenkinsfile.streaming#L52-L64)) | `CHANGED == true` | the digests from `images.json` | `release.txt` and the release evidence | the script rolls back ([§11](#11-failure-model)) |
| Post ([L66-L70](../../../Jenkinsfile.streaming#L66-L70)) | always | `evidence/<part>/<build tag>/` | archived build artifacts | none |

**Change detection.** The gate compares the checked-out commit with `GIT_PREVIOUS_SUCCESSFUL_COMMIT` and matches
the changed file names against the job's `PATHS` regular expression
([Streaming](../../../Jenkinsfile.streaming#L12), [Agents](../../../Jenkinsfile.agents#L13),
[Coordinator](../../../Jenkinsfile.coordinator#L15), [RAG](../../../Jenkinsfile.rag#L22)). It reports `true` when
there is no previous successful build or that commit is unknown, so a new job or a rewritten history always
releases. The paths of each job cover its source code, its Dockerfiles, its release script and its own
Jenkinsfile. Some paths are shared on purpose: the Helm chart `infra/helm/llm-agent-platform/` belongs to the
Agents, Coordinator and RAG jobs, because all three render it.

Comparing against the last *successful* build, rather than the previous commit, means that a failed release
is retried on the next push even if that push touches nothing of the part. A build that skips because nothing
changed still counts as successful, so the comparison window moves forward with every commit.

**Evidence.** Every stage writes into `evidence/<part>/${BUILD_TAG}/`, and the `post` block archives that
folder whatever the result. Test reports are also published as JUnit for the Agents, Coordinator and RAG jobs.
These archives are the raw evidence used in [CICD_RELEASE_EVIDENCE.md](CICD_RELEASE_EVIDENCE.md).

## 5. Image build and provenance

[`scripts/ci/cloud_build.py`](../../../scripts/ci/cloud_build.py) is the only build path. It uses the Python
standard library and the Google REST APIs, authenticated as `ewallet-jenkins` through Workload Identity.

1. **Exact source.** [`source_archive`](../../../scripts/ci/cloud_build.py#L129-L136) refuses to run unless the
   checkout `HEAD` equals the release SHA, then produces `git archive <sha>`: only the tracked files of that
   commit, never the workspace.
2. **Create-only staging.** [`stage_source`](../../../scripts/ci/cloud_build.py#L168-L191) uploads the archive to
   `source/<sha>/<image>.tar.gz` with `ifGenerationMatch=0`. If the object already exists, it is reused only when
   its MD5 equals the new archive; Jenkins can create objects but not overwrite them.
3. **Build request.** [`build_request`](../../../scripts/ci/cloud_build.py#L146-L165) runs the repository
   Dockerfile with a digest-pinned `gcr.io/cloud-builders/docker` builder, as the service account
   `ewallet-cloudbuild`, and tags the image `<registry>/<name>:<sha>`. It adds four provenance labels (revision,
   Dockerfile, target, builder) and the build argument `EWALLET_RELEASE_SHA`.
4. **Result.** [`build_image`](../../../scripts/ci/cloud_build.py#L194-L227) polls the build, stores its record and
   log as `cloud-build-<image>.json` and `.log`, and requires exactly one digest for the tag.
5. **Registry readback.** Artifact Registry tags are immutable
   ([`immutable_tags = true`](../../../infra/terraform/gcp/modules/artifact_registry/main.tf#L9)).
   [`build_or_reuse`](../../../scripts/ci/cloud_build.py#L318-L333) looks the tag up first. An existing image is
   reused only if its labels match this SHA, Dockerfile, target and builder
   ([`reuse_existing`](../../../scripts/ci/cloud_build.py#L300-L315)); a conflicting image fails the build. After a
   new build, the tag is read back and must resolve to the digest Cloud Build reported.

The output `images.json` records, per image: `digest_ref`, `build_id`, `source_object` with its GCS generation,
`source_sha256`, Dockerfile and target, `reused` and `registry_readback`. The deploy stage reads only
`digest_ref` from this file, so the image that runs is the image this build produced or verified.

The IAM behind this is in [`infra/terraform/gcp/modules/cicd_build/main.tf`](../../../infra/terraform/gcp/modules/cicd_build/main.tf).
`ewallet-jenkins` has a custom build-submitter role, may act as `ewallet-cloudbuild` only, and may create and read
objects in the source bucket. `ewallet-cloudbuild` may push to the one Artifact Registry repository. Neither has
any Kubernetes rights; deployment rights are Kubernetes RBAC ([§6](#6-deploy-identities)).

## 6. Deploy identities

The controller's own ServiceAccount, `ewallet-ci/jenkins`, can do one thing in the cluster: mint tokens for the
four release ServiceAccounts. Before a release, [`identity.sh`](../../../scripts/ci/identity.sh#L5-L18) requests a
1-hour token for the job's account, writes a private kubeconfig (`umask 077`) and checks with `kubectl auth whoami`
that it authenticates as that account; the Jenkinsfile deletes the file with a shell `trap` when the stage ends.
Every release log starts with the line `identity system:serviceaccount:ewallet-ci:<account>`.

| Account | RBAC file | What it may change |
|---|---|---|
| `ewallet-cicd-streaming-release` | [`streaming-release.yaml`](../../../infra/kubernetes/jenkins/rbac/streaming-release.yaml) | in `ml-platform` only: `get`/`patch` of the Deployments `feature-writer` and `streaming-flink-taskmanager` and the StatefulSet `streaming-flink-jobmanager` (by name), and `exec` into the Pod `streaming-flink-jobmanager-0` only |
| `ewallet-cicd-agents-release` | [`agents-release.yaml`](../../../infra/kubernetes/jenkins/rbac/agents-release.yaml) | in `ewallet-mcp`: the Helm release objects, through the RAG account's Role `rag-release`; in `ewallet-sandbox`: `get`/`patch` of the two named SandboxAgents; in `kagent`: a port-forward for the A2A smoke |
| `ewallet-cicd-coordinator-release` | [`coordinator-release.yaml`](../../../infra/kubernetes/jenkins/rbac/coordinator-release.yaml) | in `default`: Helm release storage; in `ewallet-agents`: the object kinds of the Coordinator chart; in `langfuse`: a port-forward to read the prompt |
| `ewallet-cicd-rag-release` | [`rag-v2-release.yaml`](../../../infra/kubernetes/jenkins/rbac/rag-v2-release.yaml) | in `ewallet-mcp`: the Helm release objects; in `ewallet-airflow`: the Airflow Deployment; in `ewallet-rag`: release Jobs |

Each account can also mint nothing but its own token, and each RoleBinding is in a named namespace. The chart renders
NetworkPolicies into peer namespaces (`ewallet-agents`, `feature-store`, `fraud-serving`), so the RAG account holds a
peer Role there that the Agents and Coordinator accounts reuse. The Coordinator account also has one ClusterRole,
`coordinator-release-observed`, limited to `get` on one named ClusterRole and ClusterRoleBinding, so that Helm can read
the observability objects the chart renders; it changes nothing outside its namespaces.

Two rights are wider than a release strictly needs, and both are visible in the files: the Coordinator and RAG
accounts may read Secrets in the namespace whose Helm release they manage, because Helm stores release state there,
and the Agents account reuses the whole RAG Role in `ewallet-mcp`. None of the accounts may delete Secrets, which is
why every `helm upgrade` and `helm rollback` passes `--history-max 0` ([§11](#11-failure-model) explains how this
was found).

## 7. Streaming release

**Pipeline.** [`Jenkinsfile.streaming`](../../../Jenkinsfile.streaming) runs the Flink tests
(`test_processing`, `test_cdc_landing_job`) and the sink tests (`test_feature_writer`, `test_offline_feature_writer`)
in the two locked image environments, then builds `flink-block-a` and `streaming-sinks`.

**Release.** [`streaming_release.sh`](../../../scripts/ci/streaming_release.sh) changes two things, and each only
when its image differs from the running one:

1. **Feature Writer** ([`writer_release`](../../../scripts/ci/streaming_release.sh#L56-L68)). The Writer consumes
   the online feature topic and writes the Delta offline store and Redis. The script sets the new image, waits for
   the rollout, then waits until the Writer is again the single member of the consumer group
   `ewallet-feature-writer-v1` ([`writer_consuming`](../../../scripts/ci/streaming_release.sh#L70-L78)). A running
   Pod is not enough here: a Writer that starts but never joins its group would leave the online store stale. On
   failure the previous image is restored.
2. **Flink** ([`flink_release`](../../../scripts/ci/streaming_release.sh#L116-L172)). Both jobs carry state (keyed
   feature state, the Delta committer of the CDC landing job), so the image cannot simply be rolled. The script:
   - records the overview and requires exactly one RUNNING job per pipeline name and GCS savepoint and checkpoint
     directories; otherwise it stops with `nothing changed`;
   - stops both jobs **with a savepoint** into `savepoints/release-<sha12>/<job>`
     ([L135-L145](../../../scripts/ci/streaming_release.sh#L135-L145)). If the second stop fails, the first job is
     resubmitted from its savepoint on the old image;
   - sets the new image on the JobManager StatefulSet and the TaskManager Deployment and waits for 4 task slots
     ([`flink_set_image`](../../../scripts/ci/streaming_release.sh#L80-L91));
   - submits both jobs from exactly those savepoints ([`submit`](../../../scripts/ci/streaming_release.sh#L93-L98));
   - requires each new job to be RUNNING, to report its restore path equal to the release savepoint, and to have
     completed at least one checkpoint ([`jobs_healthy`](../../../scripts/ci/streaming_release.sh#L100-L114)).

The JobManager REST port accepts no network peers, so the script drives Flink from inside the JobManager Pod:
[`streaming_probe.py`](../../../scripts/ci/streaming_probe.py) is piped into the Pod's Python for REST calls, and
the `flink` CLI submits jobs. That is the reason for the single `pods/exec` right.

On a Flink failure after the stop, the script cancels whatever the new image started, puts the previous image
back, and resubmits the same savepoints ([L161-L171](../../../scripts/ci/streaming_release.sh#L161-L171)). State
is never reset: both the forward path and the rollback path start from the savepoint taken by this release.

The same script has two operator commands, `stop --label` and `resume`, for a GKE sleep: the Flink session
cluster keeps no jobs across a node pool scale-down, so the jobs are stopped with savepoints before and resumed
from them after ([`operator_stop`](../../../scripts/ci/streaming_release.sh#L193-L206),
[`operator_resume`](../../../scripts/ci/streaming_release.sh#L208-L225)).

## 8. Agents release: MCP servers and Specialists

**Pipeline.** [`Jenkinsfile.agents`](../../../Jenkinsfile.agents) tests the MCP tools and their authenticator
(`test_phase_d_tools`, `test_mcp_production_authenticator`) and the two Specialists
(`test_g3_byo_feature_rag_specialist`, `test_agi_drift_specialist`), then builds `mcp-tools` (target `mcp-server`)
and `g3-byo-coordinator`, the BYO agent runtime image that both Specialists and the Coordinator run.

**Release.** [`agents_release.sh`](../../../scripts/ci/agents_release.sh) records the live state first: the last
Helm revision whose status is `deployed` (a failed upgrade is also marked `superseded`, so "previous revision"
would be wrong) and the image of each SandboxAgent ([L64-L66](../../../scripts/ci/agents_release.sh#L64-L66)). It
then:

1. upgrades `llm-agent-mcp` with `--reuse-values`, the new `mcpServices.image`, and the identity values
   `imageDigest` and `gitSha` that the chart checks against the image ([L80-L85](../../../scripts/ci/agents_release.sh#L80-L85));
2. patches each SandboxAgent with a JSON patch whose first operation is a `test` of the previous image, so the
   script never overwrites an image someone else set in the meantime, and waits for the new generation and
   `Ready` ([`set_agent_image`](../../../scripts/ci/agents_release.sh#L28-L36));
3. sends one A2A task per Specialist through a port-forward to the kagent controller
   ([`smoke`](../../../scripts/ci/agents_release.sh#L38-L46)).

The smoke is [`specialist_e2e.py`](../../../scripts/ci/specialist_e2e.py). A task counts only if it reaches
`completed` and returns a valid `g3-orchestration/v1` SpecialistEvidence object with this request's ID; the
verdict then compares the numbers with pinned known answers
([`classify`](../../../scripts/ci/specialist_e2e.py#L152), [`PRODUCTION`](../../../scripts/ci/specialist_e2e.py#L237-L251)):
`fraud_probability = 0.0639895560144887` for the Feature-RAG Specialist and `psi = 0.0004795543627041439` for the
Drift Specialist, with a relative tolerance of 1e-9. The Feature-RAG task calls `feature_lookup`, `fraud_scoring`
and `knowledge_search`, and the Drift task calls `drift_detection`, so the smoke also exercises the MCP servers
deployed in step 1.

On failure, [`rollback`](../../../scripts/ci/agents_release.sh#L68-L78) patches back each Specialist it changed
(again only if it still carries this release's image) and rolls Helm back to the recorded revision.

## 9. Coordinator release and Prompt Management

The Coordinator turns an analyst's natural-language request into a typed request with an LLM, and its system
prompt is managed in Langfuse, not in Git. The job therefore has two triggers
([L13](../../../Jenkinsfile.coordinator#L13)): SCM polling for code, and a 15-minute timer for the prompt.

**Change signals.** The first stage ([L21-L44](../../../Jenkinsfile.coordinator#L21-L44)) computes two flags:

- `code changed`: the usual path gate;
- `prompt changed`: [`coordinator_release.sh prompt`](../../../scripts/ci/coordinator_release.sh#L39-L47) fetches the
  prompt labelled `production` from Langfuse through a port-forward
  ([`prompt_langfuse.py`](../../../ops/llm_agent/prompt_langfuse.py#L67)) and builds a ConfigMap whose annotations
  hold the prompt version and the sha256 of its text ([`configmap`](../../../ops/llm_agent/prompt_langfuse.py#L38-L48)).
  The flag is `true` when that sha256 differs from the one on the live ConfigMap
  `fraud-coordinator-intake-prompt-managed`.

Tests and Cloud Build run only for a code change ([L45-L67](../../../Jenkinsfile.coordinator#L45-L67)). The deploy
stage runs for either flag; for a prompt-only change it reuses the image the Coordinator is running
([L73-L77](../../../Jenkinsfile.coordinator#L73-L77)).

**Release.** [`coordinator_release.sh release`](../../../scripts/ci/coordinator_release.sh#L78-L121):

1. saves the live ConfigMap as `previous-configmap.json` and records the last `deployed` Helm revision;
2. applies the new prompt ConfigMap;
3. upgrades `llm-agent` with the image and `managedPrompt.{enabled, version, sha256}`. The version and sha256
   become environment variables of the Coordinator Pod, so a new prompt is a new Pod template and a new Helm
   revision, which is what makes a prompt release roll back with `helm rollback`;
4. waits for the `fraud-coordinator` rollout;
5. sends one natural-language fraud request through the A2A Gateway and judges the answer with
   `replay_verdict.py e2e nl-fraud` ([`smoke`](../../../scripts/ci/coordinator_release.sh#L49-L76)). This request goes
   through the whole agent path: the LLM intake with the new prompt, the Specialists and the MCP tools.

**Why the Pod checks the prompt itself.** Applying the ConfigMap before the upgrade means the old Pods see a new
file. They do not use it: the prompt is read once at startup by
[`system_prompt_from_env`](../../../ai_platform/llm_agent/nl_intake.py#L432-L469), which refuses to start unless the
mounted prompt has source `langfuse`, the version from `EWALLET_NL_PROMPT_VERSION`, and a sha256 equal to
`EWALLET_NL_PROMPT_SHA256`. A Pod therefore runs exactly the prompt its own spec pins, or does not start.

On failure the script rolls Helm back and re-applies the previous ConfigMap
([L98-L108](../../../scripts/ci/coordinator_release.sh#L98-L108)). After a rolled-back *prompt* release, Langfuse
still labels the failed version `production`, so the next timer run detects the same difference and tries again
until the label is moved back ([CICD_OPERATIONS.md §5](CICD_OPERATIONS.md#5-when-a-release-fails)).

## 10. RAG-V2 release

RAG has its own job, `edai2-rag-v2`, defined in [`Jenkinsfile.rag`](../../../Jenkinsfile.rag) with the release
script [`rag_release.sh`](../../../scripts/ci/rag_release.sh). It shares the controller, the change gate, Cloud Build
and the identity mechanism with the other three jobs, and adds a second gate, `INGEST_PATHS`
([L23](../../../Jenkinsfile.rag#L23)): ingestion runs only when the ingestion pipeline itself changed. The approved
corpus location is a constant in the Jenkinsfile, so it can change only through Git.

1. Run the locked RAG and MCP tests.
2. Build `mcp-tools`, `rag-ingestion` and `rag-airflow` with Cloud Build.
3. Record the previous state: Helm revision, Airflow image and release SHA, active index revision.
4. Validate the DAG with the new image: 7 tasks, tag `release:<sha12>`, no import errors.
5. Upgrade `feature-rag-mcp` with Helm, and verify the rollout, the running digest and a smoke Job.
6. When no RAG run is active ([`airflow_idle`](../../../scripts/ci/rag_release.sh#L123)), patch the shared Airflow to
   the new image and check through its API that the DAG reports `release:<sha12>` with 0 import errors.
7. If the ingestion paths changed, trigger `rag-release-<sha12>-<time>` on the approved corpus, wait for it, require
   `"datahub": "PUBLISHED_AND_READ_BACK"`, and run the smoke on the resulting revision.

On failure, [`fail`](../../../scripts/ci/rag_release.sh#L170-L175) undoes the index (only if it moved), the Airflow
image and the Helm release, in that order, and verifies each step. It ends `FAILED_ROLLED_BACK` (exit 1), or
`ROLLBACK_UNVERIFIED` (exit 2) if a step could not be verified. An invalid corpus never reaches the agents, because
the DAG's validation task rejects it before `activate_revision`. The pipeline itself is described in
[RAG_PIPELINE.md](../rag/RAG_PIPELINE.md).

## 11. Failure model

Each release script ends with one line that says what state the cluster is in:

| Final line | Meaning |
|---|---|
| `RELEASE_VERIFIED <sha12> …` | every changed workload runs the new digest and passed the part's own check |
| `… FAIL: … (nothing changed)` | a precondition failed before the first change |
| `… FAIL: …; ROLLED_BACK …` | a change was made, verification failed, and the previous state was restored and checked |
| `ROLLBACK_FAILED …` | the previous state could not be restored; an operator must act |

RAG uses `RELEASE_VERIFIED`, `FAILED_ROLLED_BACK` and `ROLLBACK_UNVERIFIED` for the same three outcomes.

The rollback paths are designed around what each part can lose. The Streaming rollback restarts Flink from the
release savepoint, so it never loses or replays state beyond that point. The Agents rollback is guarded by the JSON
`test` operation, so it never overwrites a newer image. The Coordinator rollback restores both the Helm revision
and the ConfigMap, so the restored Pods find the prompt they are pinned to.

One failure shaped this model. The first Agents build on GKE (`edai2-agents` #1, 2026-12-13) failed in
`helm upgrade` because the chart requires `mcpServices.identity.imageDigest`, and its rollback then failed because
Helm tried to delete old release Secrets that the account may not delete. Commit `134ab001` added the digest value
and `--history-max 0` to every upgrade and rollback, and changed both scripts to roll back to the last `deployed`
revision rather than to whatever came before. The record is analysed in
[CICD_RELEASE_EVIDENCE.md §7](CICD_RELEASE_EVIDENCE.md#7-failure-history).

## 12. Limitations

- **Rollback is implemented but was not exercised for Streaming, Agents or Coordinator in the recorded campaign.**
  Only the RAG rollback has a recorded drill ([CICD_RELEASE_EVIDENCE.md §6](CICD_RELEASE_EVIDENCE.md#6-rag-v2-release-on-gke)).
- **No image vulnerability scan.** None of the four Jenkinsfiles scans images before deploying them.
- **Not atomic across systems.** A release changes several objects in sequence (Writer then Flink; MCP then
  Specialists; ConfigMap then Helm; Helm, Airflow and index for RAG). Consistency comes from verifying each step and
  compensating in reverse, not from a transaction.
- **Polling latency and serial execution.** A commit is seen within 2 minutes and a prompt within 15, and the single
  executor processes the four jobs one after another.
- **The cluster must be awake.** A release swaps running workloads. When GKE sleeps, Jenkins sleeps with it and
  processes the next commit after the wake; the Flink jobs must be resumed first.
- **The shared runtime image is released by two jobs.** `g3-byo-coordinator` is built by the Agents job for the
  Specialists and by the Coordinator job for the Coordinator, so the two can run different builds of the same image
  name until both jobs have released the same commit.
- **Removed jobs stay on the controller.** The seed script declares four jobs but does not delete jobs it no longer
  declares, so eleven jobs of an earlier pipeline design are still listed in the UI. They are not triggered by the
  current pipelines.
- **The prompt check runs every 15 minutes even when nothing changes.** Each check is a short build with a Langfuse
  port-forward; it adds about 100 builds a day to the history of `edai2-coordinator`.
