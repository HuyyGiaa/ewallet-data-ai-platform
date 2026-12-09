# CI/CD V2 Architecture

This document describes how EDAI-2 tests, builds, scans and releases its components:
- the mechanisms CI/CD V2 implements;
- the reasons behind the main design choices;
- the boundary between what was exercised on the `ewallet-dev` GKE cluster and what exists only in source.

It covers two stages of evidence that must not be confused.

**Rehearsal acceptance (2026-11-20/21).** These builds ended in rehearsals and changed no production workload. They included the historical Block A streaming campaign of Streaming Build #3 (§9.5).

**Streaming production releases (2026-12-06/07).** For `release/streaming` only, Jenkins also executes a stateful production release of the official streaming workloads (§10.2). It did so twice:
- R1, Jenkins #7, the first deployment;
- S4, Jenkins #8, a dependency hotfix.

[CICD_OPERATIONS.md](CICD_OPERATIONS.md) explains how to run and troubleshoot the system. [CICD_RELEASE_EVIDENCE.md](CICD_RELEASE_EVIDENCE.md) reports the real executions.

## Contents

1. [Design goals](#1-design-goals)
2. [System overview](#2-system-overview)
3. [Jenkins runtime and the immutable source snapshot](#3-jenkins-runtime-and-the-immutable-source-snapshot)
4. [The shared pipeline](#4-the-shared-pipeline)
5. [Continuous integration](#5-continuous-integration)
6. [Image build and provenance](#6-image-build-and-provenance)
7. [Vulnerability gate](#7-vulnerability-gate)
8. [Release orchestration](#8-release-orchestration)
9. [Rehearsal mechanisms](#9-rehearsal-mechanisms)
10. [The production boundary](#10-the-production-boundary)
11. [Identities, isolation and least privilege](#11-identities-isolation-and-least-privilege)
12. [Limitations](#12-limitations)

## 1. Design goals

CI/CD V2 was rebuilt around one constraint: **a release must be traceable from a reviewed Git SHA to the digest that ran, and nothing may reach production by side effect.** The earlier pipeline let a change-detection scope select deployment handlers directly. V2 separates the concerns:

- **Components** say what to test and which images to build ([catalog.py](../../../scripts/ci/catalog.py)).
- **Release units** say what is deployed, how, and in which order ([release_units.py](../../../scripts/ci/release_units.py)). Changing a file can never deploy anything by itself.
- **Jenkins does not use GitHub as its source.** Every job checks out a Git bundle baked into an image, so a release needs a deliberate snapshot rebuild and controller rollout (§3.2).
- **Every gate fails closed.** A missing registry permission, a scanner error, an empty test run or a stale plan stops the release. None of them is skipped.
- **Jenkins holds no general production identity.** Rehearsals run in dedicated namespaces (`ewallet-cicd` and the two Agent staging namespaces). The historical streaming campaign ran in the shared `ml-platform` namespace under a separate identity whose rights were broader than its task (§11.2). An Agent production promotion is an operator-run transaction on a verified Jenkins handoff (§10.1).
- **One narrow, owner-approved exception.** For `release/streaming`, Jenkins runs the same production transaction itself, as a ServiceAccount that can patch three named workloads and exec into one named Pod. The exception covers nothing else (§10.2).
- **Stateful workloads are released without losing state.** A Flink release stops each job with a savepoint, changes only the container image, and restores from exactly that savepoint. A change that would make the state unreadable is refused before anything is touched (§10.2).

## 2. System overview

```mermaid
flowchart LR
    dev["Reviewed commit<br/>(release SHA)"] --> snap["source_snapshot.py build/verify<br/>Git bundle + refs"]
    snap --> img["jenkins-source-snapshot<br/>image (by digest)"]
    img --> init["Jenkins init container<br/>bundle sha256 check"]
    init --> ctrl["Jenkins controller<br/>CasC + Job DSL, 11 jobs"]
    ctrl --> pipe["componentPipeline.groovy"]
    pipe --> ci["run_ci.py<br/>uv-locked tests, JUnit"]
    pipe --> gate{{"input: Controlled<br/>release gate"}}
    gate --> plan["release_request + release_policy"]
    plan --> cb["Cloud Build<br/>(ewallet-cloudbuild)"]
    cb --> ar[("Artifact Registry<br/>immutable tags")]
    ar -->|"digest readback"| plan
    ar --> scan["Trivy via Cloud Build<br/>image_scan.py policy"]
    scan --> disp["release_dispatch.py<br/>typed executors + Lease locks"]
    disp --> r1["ewallet-cicd<br/>bounded / RAG rehearsals"]
    disp --> r2["ewallet-agents-staging<br/>ewallet-sandbox-staging"]
    disp --> r4["agentregistry<br/>read-only gate"]
    disp --> pg{{"input: Production approval<br/>(SINGLE_OWNER on release/streaming)"}}
    pg --> ho["release_handoff.py<br/>handoff sha256"]
    ho --> sx["release_dispatch.py --jenkins<br/>identity ewallet-cicd-streaming-release"]
    sx --> sr["streaming_release.py<br/>stop with savepoint, patch image, restore"]
    sr --> prod["ml-platform (production)<br/>Flink JM StatefulSet + TM, feature-writer"]
    ho -.->|"Agent groups"| op["operator: production_release.py<br/>(implemented, not executed)"]
    pipe -.->|archiveArtifacts| ev[("Jenkins archive<br/>evidence/ci/BUILD_TAG")]
```

*Figure 1. CI/CD V2 components. Every solid arrow corresponds to code that ran on the cluster:*
- *the rehearsal paths in November;*
- *the streaming production path in builds #7 and #8.*

*The dashed operator path for the Agent groups is implemented but has never run. The historical Block A campaign target of Build #3 is described in §9.5. No current release unit uses it.*

The controller runs on GKE in namespace `ewallet-ci`. Release workloads land in four kinds of targets:
- the CD namespace `ewallet-cicd`;
- the two Agent staging namespaces;
- the Prompt Registry, which is only read;
- for `release/streaming` only, the production streaming workloads in `ml-platform`, released by Jenkins as `ewallet-cicd-streaming-release` (§10.2).

Until the P2 change, a fifth target existed: a per-build Block A campaign in `ml-platform`. It ran once successfully, as Build #3, and was then replaced (§9.5).

## 3. Jenkins runtime and the immutable source snapshot

### 3.1 Controller

The controller is rendered from a single template, [jenkins.yaml](../../../infra/kubernetes/jenkins/jenkins.yaml). [render_jenkins_runtime.py](../../../scripts/ci/render_jenkins_runtime.py#L15-L35) substitutes:
- two images, each accepted only as `name@sha256:<digest>`;
- five 40-character SHAs;
- the Jenkins Google service account.

The rendered Deployment has these properties:
- **Single replica, `Recreate` strategy.** It uses one executor (`numExecutors: 1`) and the 32 GiB PVC `jenkins-home` for build history.
- **Hardened pods.** Non-root user 1000, `readOnlyRootFilesystem`, all capabilities dropped, `RuntimeDefault` seccomp ([jenkins.yaml L163-L242](../../../infra/kubernetes/jenkins/jenkins.yaml#L163-L242)).
- **No default service-account token.** `automountServiceAccountToken: false`. The controller receives a projected, one-hour token instead ([L258-L261](../../../infra/kubernetes/jenkins/jenkins.yaml#L258-L261)), used only for its namespace-scoped Roles.
- **Restricted network.** A default-deny NetworkPolicy plus an allow-list: DNS, outbound HTTPS (TCP 443) to any address, and the GKE metadata endpoints for Workload Identity ([L281-L333](../../../infra/kubernetes/jenkins/jenkins.yaml#L281-L333)).

Configuration as Code seeds the jobs with Job DSL ([L78-L139](../../../infra/kubernetes/jenkins/jenkins.yaml#L78-L139)). Each pipeline job is defined as follows:
- `cpsScm` checks out `/opt/ewallet-source/repository.bundle`, not a network remote.
- `disableConcurrentBuilds()` is set, and log rotation keeps 10 builds.
- A fixed parameter set applies. Release jobs have no default SHA and `DEPLOY_APPROVED=false`.

| Job | Branch in the bundle | Jenkinsfile (profile) | Purpose |
|---|---|---|---|
| `edai2-ml-ci`, `edai2-agent-ci`, `edai2-docs-change-detection` | `proof/{ml,agent,docs}` | `Jenkinsfile.ml`, `Jenkinsfile.llm-agent`, `Jenkinsfile` | CI-only proofs |
| `edai2-agent-negative` | `proof/agent` | `Jenkinsfile.llm-agent` | `INTENTIONAL_GATE_FAILURE=true`: must fail before any release action |
| `edai2-cd-rag-pipeline`, `-mcp-agents`, `-agent-fleet`, `-coordinator`, `-prompt-management`, `-agent-staging` | `release/<group>` | `Jenkinsfile.llm-agent` (profile `llm-agent`) | Release groups |
| `edai2-cd-streaming` | `release/streaming` | `Jenkinsfile` (profile `platform`) | Streaming release group |

Each Jenkinsfile is three lines: it loads [componentPipeline.groovy](../../../jenkins/pipeline/componentPipeline.groovy) and passes a profile.

### 3.2 Why a Git bundle instead of a Git remote

The jobs' SCM is a local Git bundle, so pipeline execution does not fetch source from GitHub and the configured SCM needs no GitHub credential. This is a source-of-truth decision, not network isolation: the controller's NetworkPolicy allows outbound HTTPS to any address ([jenkins.yaml L320-L324](../../../infra/kubernetes/jenkins/jenkins.yaml#L320-L324)), so the configuration does not block GitHub at the network level.

[source_snapshot.py](../../../scripts/ci/source_snapshot.py) builds the bundle in a throw-away bare clone ([`build`, L82](../../../scripts/ci/source_snapshot.py#L82)). The bundle contains:
- `release/<group>` for every group in [release-units.json](../../../jenkins/catalog/release-units.json), at the reviewed SHA;
- `proof/{ml,agent,docs}` at the same SHA;
- `base` at the change-detection base, which must be an ancestor;
- `provenance/*` refs for historical commits that tests read by SHA.

The output is the bundle plus a `source-metadata.txt` that records every ref and the bundle's sha256. [`verify`](../../../scripts/ci/source_snapshot.py#L112) re-reads the bundle with git alone.

The bundle is copied into a `busybox`-based image ([Dockerfile](../../../infra/docker/jenkins-source-snapshot/Dockerfile)). The controller's init container refuses to start Jenkins unless the bundle's sha256 equals the recorded value ([jenkins.yaml L173-L183](../../../infra/kubernetes/jenkins/jenkins.yaml#L173-L183)).

As a result, a branch pushed to GitHub changes nothing for the Jenkins jobs. A new release SHA requires:
- a new bundle;
- a new snapshot image, referenced by digest;
- a controller rollout.

The cost is deliberate. A release cannot silently follow a moving branch, and the exact source Jenkins tested is pinned by a digest in the Deployment.

## 4. The shared pipeline

[componentPipeline.groovy](../../../jenkins/pipeline/componentPipeline.groovy) only orders stages and passes parameters. Policy lives in `scripts/ci/*.py`, where it is unit-tested.

```mermaid
flowchart TD
    A["Checkout and provenance<br/>HEAD == EXPECTED_GIT_SHA"] --> B["Validate catalog and detect scope"]
    B --> C["Component CI<br/>ci-verdict.json"]
    C --> N{"INTENTIONAL_GATE_FAILURE?"}
    N -- yes --> X["exit 42 before any release"]
    N -- no --> D{"DEPLOY_APPROVED<br/>and CI == PASS?"}
    D -- no --> Z["end: CI only"]
    D -- yes --> E{{"Controlled release gate<br/>(input, approver recorded)"}}
    E --> F["Verify release branch<br/>origin/release/group == SHA"]
    F --> G["Plan release units"]
    G --> H["Build or reuse images<br/>(skipped with IMAGE_MANIFEST)"]
    H --> I["Scan images"]
    I --> J["Rehearse release units"]
    J --> P{"PROMOTE_TO_PRODUCTION?"}
    P -- no --> Q["archive evidence"]
    P -- yes --> R{{"Production approval<br/>(approver != trigger;<br/>SINGLE_OWNER on release/streaming)"}}
    R --> S["Prepare production handoff<br/>(plan + handoff sha256)"]
    S --> T{"group executor?"}
    T -- operator --> U["READY_FOR_OPERATOR_PROMOTION"]
    T -- "jenkins (release/streaming)" --> V["Execute streaming production release<br/>RELEASE_COMPLETE or failure state"]
    U --> Q
    V --> Q
```

*Figure 2. Stage order and gates of the shared pipeline ([L45-L277](../../../jenkins/pipeline/componentPipeline.groovy#L45-L277)). For an attested baseline rollback, `ROLLBACK_BASELINE` replaces the Cloud Build stage with `Attested baseline images` ([L137-L168](../../../jenkins/pipeline/componentPipeline.groovy#L137-L168)); that path has not been run.*

Five properties matter for the rest of this document:

- **A release refuses anything but a CI PASS** ([L112-L115](../../../jenkins/pipeline/componentPipeline.groovy#L112-L115)). `NOT_APPLICABLE` means no test ran, so it is refused too.
- **The approval is a Jenkins `input` step** with `submitterParameter`. The approver's id flows into the release request ([L116-L123](../../../jenkins/pipeline/componentPipeline.groovy#L116-L123)).
- **Release-branch verification** compares `refs/remotes/origin/release/<group>` inside the bundle with `EXPECTED_GIT_SHA` ([L125-L134](../../../jenkins/pipeline/componentPipeline.groovy#L125-L134)).
- **Evidence is always archived.** The `finally` block records JUnit and archives `evidence/ci/<BUILD_TAG>/**` with fingerprints, even on failure ([L279-L283](../../../jenkins/pipeline/componentPipeline.groovy#L279-L283)). Empty JUnit is tolerated only when CI decided nothing needed testing.
- **The whole pipeline runs under a 90-minute timeout**, which includes the time an approval waits. Builds #7 and #8 each took under an hour, with component CI the largest part (33–38 min).

## 5. Continuous integration

**Catalog.** [components.json](../../../jenkins/catalog/components.json) defines 17 components. Each one declares source paths, locked Python projects, check and test commands, and the images it builds. Profiles select subsets:
- `platform` covers 16 components;
- `llm-agent` covers 7;
- `ml` covers 5.

`python3 -m scripts.ci.catalog validate` checks the catalog and the release units together.

**Change detection.** [change_detection.py](../../../scripts/ci/change_detection.py#L55-L111) computes the files changed between the merge base and `EXPECTED_GIT_SHA`. It maps them to components and adds the reverse dependency closure, so a change in a shared library also tests its dependents. Jenkins passes `TARGET_BRANCH` as an immutable base SHA inside the bundle, not as a moving branch.

**Execution.** [run_ci.py](../../../scripts/ci/run_ci.py) runs the selected components' commands ([`execute_components`, L134](../../../scripts/ci/run_ci.py#L134)):
- Each project runs `uv lock --check` and `uv sync --locked`, so a lock file that drifts from `pyproject.toml` fails CI.
- Each test command gets a JUnit report injected ([L90-L114](../../../scripts/ci/run_ci.py#L90-L114)).

The verdict ([L305-L344](../../../scripts/ci/run_ci.py#L305-L344)) is one of three values:

| Verdict | Condition |
|---|---|
| `PASS` | Every command passed and every test command reported at least one test case. |
| `FAILED` | A command failed, a test command executed no test case (`NO_TESTS_EXECUTED`), or the scope was empty without a reason. |
| `NOT_APPLICABLE` | Nothing needed testing, for a stated reason. |

**Pinned tools.** The controller image has no Helm. [provision_tools.py](../../../scripts/ci/provision_tools.py) fetches the version named in [ci-tools.json](../../../jenkins/ci-tools.json) and verifies the archive and the binary against pinned SHA-256 values; any mismatch fails closed.

The controller image itself pins its Python interpreters with `UV_PYTHON_DOWNLOADS=manual`, so CI never downloads an interpreter at run time ([Dockerfile](../../../infra/docker/jenkins-controller/Dockerfile)).

## 6. Image build and provenance

### 6.1 Building from an exact SHA

Jenkins has no Docker daemon. [cloud_build.py](../../../scripts/ci/cloud_build.py) works as follows:
1. Jenkins authenticates as `ewallet-jenkins` through Workload Identity.
2. It uploads `git archive <sha>` (tracked files of that commit only) to the build bucket ([`source_archive`](../../../scripts/ci/cloud_build.py#L121), [`stage_source`](../../../scripts/ci/cloud_build.py#L160)).
3. It submits a Cloud Build that runs as `ewallet-cloudbuild` with a pinned `gcr.io/cloud-builders/docker@sha256:…` builder ([`build_request`, L138-L157](../../../scripts/ci/cloud_build.py#L138-L157)).

The image is tagged `<name>:<sha>` and carries four labels ([L131-L135](../../../scripts/ci/cloud_build.py#L131-L135)):
- `org.opencontainers.image.revision` (the SHA);
- the Dockerfile;
- the build target;
- the builder digest.

Each manifest entry records the source object with its GCS generation, the source sha256, the Cloud Build id and the pushed digest.

### 6.2 Reuse and digest readback

Artifact Registry tags are immutable, so the same `<name>:<sha>` can never be pushed twice. [`build_or_reuse`](../../../scripts/ci/cloud_build.py#L310-L325) therefore first looks the tag up:

- **Tag exists:** [`reuse_existing`](../../../scripts/ci/cloud_build.py#L292-L307) accepts it only if all four labels match this SHA, Dockerfile, target and builder. A tag built from another revision fails the release.
- **Tag absent:** the image is built, then the tag is read back. It must resolve to exactly the digest Cloud Build reported.

Reuse is visible in the real evidence. Coordinator #2 consumed the two images that MCP Agents #3 had built from the same SHA, and recorded `reused: true` with `registry_readback: VERIFIED` (see [CICD_RELEASE_EVIDENCE.md §5](CICD_RELEASE_EVIDENCE.md#5-coordinator-2-image-reuse-across-release-groups)).

The registry client ([`Registry`, L233-L289](../../../scripts/ci/cloud_build.py#L233-L289)) is a read-only Docker Registry v2 client. It:
- authenticates with the OAuth token;
- disables automatic redirects for the authenticated request;
- follows a blob redirect **without** the credential.

Artifact Registry answers a config-blob request with `302 Location: /artifacts-downloads/...`, a **relative** URL. Since commit `e73e85a3` the client resolves the location against the registry URL and refuses any non-https target ([L252-L261](../../../scripts/ci/cloud_build.py#L252-L261)). Streaming Build #2 failed exactly here ([CICD_OPERATIONS.md §6.2](CICD_OPERATIONS.md#62-streaming-build-2-relative-registry-redirect)).

With `REGISTRY_LOOKUP=off` the job always builds, performs no readback, and records `SKIPPED_BY_PARAMETER`. All six successful builds used `required`.

```mermaid
flowchart LR
    sha["Git SHA"] --> bundle["bundle ref<br/>release/group"]
    bundle --> jb["Jenkins build<br/>EXPECTED_GIT_SHA"]
    sha --> tar["git archive -> GCS object<br/>(generation, sha256)"]
    tar --> cbld["Cloud Build id"]
    cbld --> tag["name:sha + 4 labels"]
    tag --> dig["digest (readback)"]
    dig --> man["image-manifest.json"]
    man --> trivy["image-scan.json"]
    man --> planj["release-plan.json<br/>(manifest sha256)"]
    planj --> unit["unit verdict<br/>(image, release_sha)"]
```

*Figure 3. Source-to-artifact chain as recorded in the archived JSON files of each build.*

## 7. Vulnerability gate

[image_scan.py](../../../scripts/ci/image_scan.py) scans every image of the manifest by digest. The scanner is the pinned `aquasec/trivy:0.75.0@sha256:…`, run as a Cloud Build step (Jenkins has no Docker daemon). Trivy always writes its JSON report; the policy is decided in Python ([`evaluate`, L65](../../../scripts/ci/image_scan.py#L65), [`gate`, L123](../../../scripts/ci/image_scan.py#L123)):

| Outcome | Meaning |
|---|---|
| `PASS` | No HIGH or CRITICAL finding with a fix (`--ignore-unfixed`) that is not covered by an unexpired exception. |
| `VULNERABLE` | Such a finding exists; each one is listed. |
| `SCANNER_ERROR` | The scan failed or produced no readable report. Never a pass. |

Exceptions live in [vulnerability-exceptions.json](../../../jenkins/security/vulnerability-exceptions.json). Each exception:
- names a CVE, a package, the images it covers, a reason and an expiry;
- applies only to that id and package in those images;
- stops applying once it has expired, and the expiry is reported.

The images released in this campaign carry these exceptions, **all expiring on 2026-12-20**:

| Image | Covered CVEs | Mitigation recorded in the exception |
|---|---|---|
| `rag-ingestion` | CVE-2026-104851 (fsspec) | Fixed fsspec requires a gcsfs upgrade outside this release |
| `flink-block-a` | CVE-2026-35194 (flink-table-planner, flink-table-runtime), CVE-2023-47248 (pyarrow), CVE-2025-4565 and CVE-2026-0994 (protobuf), CVE-2026-59939 (httplib2), CVE-2026-114605 and CVE-2026-128089 (dnspython) | Versions pinned by Apache Flink's Python runtime. For the Flink SQL issue: the job's SQL is fixed in the repository, no SQL gateway exists, and the JobManager REST port admits no network peer (§11.3). |

A `PASS` for these two images therefore means **no unexcepted fixable HIGH or CRITICAL finding**, not "no known vulnerabilities". The other released images (`mcp-tools`, `g3-byo-coordinator`, `streaming-sinks`) passed with no excepted findings.

The gate also blocked a real release. P1 had added a delta-flink jar set for the CDC landing job, and in Streaming Build #5 it produced 45 HIGH or CRITICAL findings in `flink-block-a`. The release stopped before any rehearsal. The dependencies were upgraded (`65c13c10`) rather than excepted. The production `flink-block-a` images of R1 and S4 pass with the same nine reviewed exceptions as the table above, and with no other finding ([CICD_RELEASE_EVIDENCE.md §11](CICD_RELEASE_EVIDENCE.md#11-failure-history)).

## 8. Release orchestration

### 8.1 Request, plan, verification

After the gate, three steps turn the approved scope into an executable plan:

1. [release_request.py](../../../scripts/ci/release_request.py#L21-L48) writes the request. It contains the components from the scope (restricted to the job profile), the approver, the triggering user, the branch, the SHA, the environment and the context. The stage is `rehearsal` unless the production gate set it.
2. [release_policy.py](../../../scripts/ci/release_policy.py) runs twice. Its `images` mode lists the images the selected units need, which is all Cloud Build is allowed to build. Its `build` mode creates the plan ([L252-L291](../../../scripts/ci/release_policy.py#L252-L291)). The plan:
   - selects the group's units from `release/<group>` ([`select_units`](../../../scripts/ci/release_policy.py#L224-L244)); an unknown branch is an error;
   - requires at least one changed component of the group;
   - pins every image by digest and requires it to be built from the release SHA;
   - records the manifest's sha256;
   - orders units by `depends_on`.
3. [release_dispatch.py](../../../scripts/ci/release_dispatch.py) re-verifies the plan against the catalog, the units, the checked-out SHA and the manifest bytes ([`verify_release_plan`](../../../scripts/ci/release_policy.py#L292-L371)) before running anything.

### 8.2 Typed executors and locks

The executor is chosen from the unit's `kind`, never from a path in the plan ([`commands_for`, L62-L78](../../../scripts/ci/release_dispatch.py#L62-L78)). An edited plan therefore cannot reach an arbitrary script.

[`dispatch_rehearsal`](../../../scripts/ci/release_dispatch.py#L84-L122) runs the units in order under their locks and stops at the first failure. Units that did not run are listed in `not_run`. The release verdict always states `stage`, `production_changed` and the locks held.

Locks are Kubernetes Leases in `ewallet-cicd` ([release_lock.py](../../../scripts/ci/release_lock.py)):
- created with POST, so an existing lock returns 409 and is never overwritten;
- deleted only at the exact resourceVersion the holder created;
- acquired in sorted order, so two releases with overlapping locks cannot deadlock ([`hold`, L216](../../../scripts/ci/release_lock.py#L216)).

The rehearsal builds held `prompt-registry`, `cicd-agent-platform`, `cicd-rag-pipeline`, `agent-staging` and `block-a-verification`. The streaming production releases held `cicd-streaming` for the image smoke and `streaming-production` for the stateful release.

### 8.3 Release units

[release-units.json](../../../jenkins/catalog/release-units.json) defines 12 units in 7 groups. Status uses the evidence levels of this report: *runtime observed* means a real Jenkins build on `ewallet-dev` executed the unit.

| Kind | Units | Stage | Executor | Status |
|---|---|---|---|---|
| `registry-gate` | `prompt-registry-gate` | rehearsal | [registry_gate.py](../../../scripts/ci/registry_gate.py) | Runtime observed |
| `bounded-rehearsal` | `mcp-servers`, `agent-fleet`, `coordinator`, `streaming-image-smoke` | rehearsal | [bounded_cd.py](../../../scripts/ci/bounded_cd.py) | Runtime observed (`streaming-image-smoke` in streaming #7 and #8) |
| `rag-rehearsal` | `rag-pipeline` | rehearsal | [rag_pipeline.sh](../../../scripts/ci/deploy/rag_pipeline.sh) | Runtime observed |
| `agent-staging` | `agent-staging` | rehearsal | [agent_staging.py](../../../scripts/ci/agent_staging.py) | Runtime observed |
| `streaming-stateful` | `streaming-production` | production (executed by Jenkins) | [streaming_release.py](../../../scripts/ci/streaming_release.py) inside [production_release.py](../../../scripts/ci/production_release.py) | Runtime observed: streaming #7 (R1) and #8 (S4), both `RELEASE_COMPLETE` |
| `sandbox-candidate` | `agent-fleet-candidate` | production | [sandbox_candidate.py](../../../scripts/ci/sandbox_candidate.py) | Implemented, not executed |
| `helm-image-promotion` | `mcp-servers-production`, `coordinator-production` | production | [promote.py](../../../scripts/ci/promote.py) | Implemented, not executed |
| `fleet-image-promotion` | `agent-fleet-production` | production | [fleet_promote.py](../../../scripts/ci/fleet_promote.py) | Implemented, not executed |
| *(removed)* `streaming-verification` | *(removed)* `streaming-block-a` | rehearsal | [streaming_verify.py](../../../scripts/ci/streaming_verify.py) | Historical: runtime observed in Streaming Build #3 only (§9.5) |

## 9. Rehearsal mechanisms

The rehearsal kinds prove different things. Their limits are part of the design. §9.5 is kept as a historical description: its kind no longer exists in the catalog.

### 9.1 `registry-gate`: Prompt Management

[registry_gate.py](../../../scripts/ci/registry_gate.py#L64-L72) runs two fail-closed checks:
1. Every prompt pinned in `infra/helm/llm-agent-platform/prompts/manifest.json` exists and hashes to its pinned sha256.
2. `ops/llm_agent/prompt_registry.py verify-all` confirms every pinned version is byte-identical in agentregistry. An empty registry URL fails.

The gate publishes nothing. Its verdict also records `runtime_consumption: NOT_PROVEN`:
- the BYO Coordinator sends the system prompt fixed in `ai_platform/llm_agent/nl_intake.py`;
- the Specialists are typed-only.

So registry consistency is proven, but runtime prompt consumption is not.

### 9.2 `bounded-rehearsal`: MCP servers, Specialists, Coordinator

[bounded_cd.py](../../../scripts/ci/bounded_cd.py#L258-L361) reads a contract such as `jenkins/cd/mcp-servers.contract.json` and then:
1. refuses any manifest outside `ewallet-cicd`;
2. rolls the workload to the release digest and reads the digest back;
3. runs a smoke Job from the same image ([cd_smoke.py](../../../scripts/ci/cd_smoke.py)) and compares its summary with the contract;
4. **parks the workload at zero replicas**, or restores the previous workload if the verdict fails.

The smoke modes check concrete behaviour:
- **`mcp`:** readiness, refusal of an anonymous call, and an authenticated `tools/list` with no missing tool.
- **`agent`:** the Agent Card is served and a malformed A2A task is rejected.

A per-run token lives only in a temporary ConfigMap, because Jenkins cannot read or write Secrets.

These rehearsals prove that the released image starts with its production configuration and authentication. They do not exercise business answers: Feast, KServe and drift data are unreachable from `ewallet-cicd`.

### 9.3 `rag-rehearsal`: RAG ingestion

[rag_pipeline.sh](../../../scripts/ci/deploy/rag_pipeline.sh) works in `ewallet-cicd`:
1. rolls the suspended CronJob `rag-ingestion` to the new digest;
2. runs one smoke Job against an ephemeral Redis;
3. judges the Job with [verify_rag_smoke.py](../../../scripts/ci/verify_rag_smoke.py) against [rag-pipeline.contract.json](../../../jenkins/cd/rag-pipeline.contract.json);
4. removes the Job and the Redis, or restores the previous CronJob on failure.

A PASS requires all of the following:
- the release SHA in the image;
- the frozen corpus, chunking and embedding identity;
- an exact online readback;
- the retrieval quality in the contract.

The rehearsal does not prove that the production Airflow DAG ran.

### 9.4 `agent-staging`: the real Agent stack in isolation

[agent_staging.py](../../../scripts/ci/agent_staging.py) deploys the real Agent runtime into `ewallet-agents-staging` and `ewallet-sandbox-staging`, verifies it, and removes it ([`run`, L390](../../../scripts/ci/agent_staging.py#L390)):

1. **Preflight** ([L183](../../../scripts/ci/agent_staging.py#L183)), read-only:
   - the contract names only staging namespaces;
   - the images are release digests;
   - the CRDs are served;
   - every staging Secret exists (metadata only);
   - no earlier run is left behind.
2. **Install.** `helm template` the staging profile ([values-staging.yaml](../../../infra/helm/llm-agent-platform/values-staging.yaml)), refuse any object outside the staging namespace, then `helm install llm-agent-staging` with `HELM_DRIVER=configmap`, so Jenkins never writes a Secret.
3. **Create the fleet.** The WorkerPool `staging-agents`, two ServiceAccounts and two SandboxAgents, created create-only and labelled with the execution id. Then wait for readiness.
4. **Verify** ([L292](../../../scripts/ci/agent_staging.py#L292)):
   - each Specialist directly through the kagent SandboxAgent route, with pinned answers ([specialist_e2e.py](../../../scripts/ci/specialist_e2e.py)); every request carries its own `contextId`, so each opens a separate sandbox session;
   - the Coordinator fraud, drift and combined workflows through the staging A2A Gateway;
   - security negatives: undeclared and production A2A hosts unrouted, anonymous MCP refused.
5. **Clean up, always** ([L349](../../../scripts/ci/agent_staging.py#L349)): delete exactly the objects this run created (same uid and label), then `helm uninstall`. Anything not proven gone is reported in `left_behind`.

Nothing falls back to production. Two staging dependencies are operator-applied and persist between runs: `feast-staging-redis`, seeded from production by an owner-run script, and `fraud-detector-predictor`.

### 9.5 `streaming-verification`: Block A on GKE

**Historical.** This kind was the streaming rehearsal of the November campaign, and Streaming Build #3 (`e73e85a3`) is its only successful run. The P2 change replaced it in [release-units.json](../../../jenkins/catalog/release-units.json) with two units:
- `streaming-image-smoke`, a bounded rehearsal in `ewallet-cicd`;
- `streaming-production`, the stateful production release (§10.2).

`streaming_verify.py` and `block_a_cloud.sh` remain in the repository, but no release unit invokes them. The description below records how Build #3 worked. It does not describe the current production streaming workloads.

This kind ran two commands, dispatched by `release_dispatch.py` as it was at `e73e85a3` (that branch was removed by the P2 change):

1. **Image smoke** in `ewallet-cicd` ([streaming.contract.json](../../../jenkins/cd/streaming.contract.json)). It runs Block A's event semantics on a deterministic scenario and builds the real Flink job far enough to prove that watermarks follow event time. It does not start a Flink cluster.
2. **A full campaign.** [streaming_verify.py](../../../scripts/ci/streaming_verify.py) drives the reviewed Block A operator [block_a_cloud.sh](../../../scripts/streaming/block_a_cloud.sh) in a fixed order ([`plan_steps`, L128](../../../scripts/ci/streaming_verify.py#L128)): render, preflight, registry apply, deploy, run, collect, cleanup.
   - **Preflight claims** a non-production Redis database.
   - **Registry apply** is create-only.
   - **Deploy** starts Redpanda and the Flink JobManager and TaskManager.
   - **Run** creates the topics, submits the Flink job, and starts the publisher and the online, offline and history sink Jobs.
   - **Collect** reads Flink REST state and runs the validator Job.
   - **Cleanup** always runs.

Each build gets a logical campaign identifier, `verify-cicd-<sha12>-<build>` ([`campaign_namespace`, L69](../../../scripts/ci/streaming_verify.py#L69)). It is **not** a Kubernetes namespace. The Block A workloads run in the existing `ml-platform` namespace: every operator command uses `kubectl -n ml-platform` ([block_a_cloud.sh L41](../../../scripts/streaming/block_a_cloud.sh#L41)). The code calls the identifier `namespace`, and the report has a `namespace` field, but in both places the value is the campaign identifier.

The identifier is used for:
- campaign ownership;
- the `ewallet.block-a/namespace` label on every campaign resource;
- the GCS prefixes and the Feast registry path;
- the Redis campaign identity;
- the report's identity.

[`verify_evidence`](../../../scripts/ci/streaming_verify.py#L143-L187) accepts a PASS only when:
- the consistency report's campaign identifier, run id and campaign id are this build's;
- its Git SHA is the release SHA;
- offline verification, source-event parity and the direct offline/online comparison pass with a non-zero number of comparisons;
- Flink reports at least one job and none failed.

Objects left over from another run cannot satisfy these checks.

The comparison itself is implemented in [consistency.py](../../../data_platform/streaming/verification/consistency.py):
- online values are read through Feast `get_online_features` ([L328](../../../data_platform/streaming/verification/consistency.py#L328)), i.e. from the claimed Redis database;
- offline values are read through Feast from the campaign's GCS offline root ([L365](../../../data_platform/streaming/verification/consistency.py#L365));
- the two are compared feature by feature ([L479](../../../data_platform/streaming/verification/consistency.py#L479)).

Cleanup deletes, in `ml-platform`, only the Jobs, Deployments, Services and ConfigMaps that carry both `app.kubernetes.io/part-of=ewallet-block-a` and this campaign's `ewallet.block-a/namespace` label ([block_a_cloud.sh L425-L438](../../../scripts/streaming/block_a_cloud.sh#L425-L438)). No namespace is created or deleted. Two things remain by design: the campaign's GCS prefixes and the claimed Redis database.

## 10. The production boundary

With `PROMOTE_TO_PRODUCTION=true`, a passing rehearsal is followed by a second Jenkins `input`, the production approval ([componentPipeline.groovy L205-L219](../../../jenkins/pipeline/componentPipeline.groovy#L205-L219)). Who may answer it depends on the group:
- **Agent groups:** someone other than the user who triggered the build.
- **`release/streaming`:** by owner decision, the triggering owner may answer it too. [release_policy.py](../../../scripts/ci/release_policy.py#L191-L201) then records the approval mode as `SINGLE_OWNER`, never as two-person. The prompt itself reads `SINGLE-OWNER approval (not two-person)`.

Jenkins then builds a production plan and archives a handoff directory ([release_handoff.py `build`](../../../scripts/ci/release_handoff.py#L82)). The handoff binds these records to one sha256, which is printed on the console:
- the plan and the manifest;
- the CI and scan verdicts;
- the build record and the source metadata.

What happens next depends on the group's `executor` in [release-units.json](../../../jenkins/catalog/release-units.json):

| Executor | Groups | Who runs the production transaction | Runtime status |
|---|---|---|---|
| `operator` (default) | Agent groups | The operator, with their own identity, after verifying the handoff (§10.1) | Implemented, not executed |
| `jenkins` | `release/streaming` only | Jenkins, as the restricted identity `ewallet-cicd-streaming-release` (§10.2) | Executed by streaming #7 (R1) and #8 (S4) |

Both paths run the same transaction, [production_release.py](../../../scripts/ci/production_release.py#L310). The transaction:
- takes a lock checkpoint and writes a durable journal entry before each mutation;
- verifies the runtime;
- ends in one of these states: `RELEASE_COMPLETE`, `FAILED_NOTHING_CHANGED`, `FAILED_ROLLED_BACK`, `ROLLBACK_FAILED` or `RECOVERY_REQUIRED` ([L33-L42](../../../scripts/ci/production_release.py#L33-L42)).

### 10.1 Operator promotion (Agent groups)

Jenkins ends with `READY_FOR_OPERATOR_PROMOTION`. The operator verifies the handoff ([`verify`](../../../scripts/ci/release_handoff.py#L223)) and runs the transaction with their own identity. For the Agent units the transaction:
- runs `sandbox-candidate` (create, verify, always delete), then `helm-image-promotion`, then `fleet-image-promotion`;
- uses `helm upgrade --atomic`, with a [release_state.py](../../../scripts/ci/release_state.py) check that the change touches only image identity;
- applies a guarded JSON patch for the non-Helm SandboxAgents;
- rolls back in reverse order on failure.

**None of this has run.** The evaluated Agent CD builds all set `PROMOTE_TO_PRODUCTION=false`, and every verdict reports `production_changed: false`. The Agent production transaction, its rollback and its recovery plan are implemented and unit-tested only.

### 10.2 The Jenkins-executed streaming release

**Why Jenkins executes it.** The streaming release has to stop and resubmit Flink jobs through the Flink CLI inside the JobManager, because the REST port admits no network peer (§11.3). It must also read Kafka offsets before and after. A manual operator run would repeat these steps by hand at every release. The owner therefore allowed one exception to D1: Jenkins may run the streaming transaction, but only as a dedicated identity that can do nothing else.

**The identity.**
- [streaming_identity.py](../../../scripts/ci/streaming_identity.py#L53-L73) runs only on the controller. It requests a one-hour token for `ewallet-ci/ewallet-cicd-streaming-release` and writes a private kubeconfig (mode 0600) outside the archived evidence.
- The dispatcher's `--jenkins` mode ([release_dispatch.py L141-L163](../../../scripts/ci/release_dispatch.py#L141-L163)) refuses three things: any group whose executor is not `jenkins`, any other context, and any other principal. Before acting, it verifies the handoff the same way an operator would.
- The Role grants are listed in [streaming-release.proposed.yaml](../../../infra/kubernetes/jenkins/rbac/streaming-release.proposed.yaml). Every grant uses exact `resourceNames`:
  - `get`/`patch` on `statefulset/streaming-flink-jobmanager`;
  - `get`/`patch` on `deployment/streaming-flink-taskmanager` and `deployment/feature-writer`;
  - `get` on Pod `streaming-flink-jobmanager-0`;
  - `pods/exec` into that one Pod;
  - Leases in `ewallet-cicd`.
- Nothing else is granted: no Secrets, no ConfigMaps, no Pod creation, no other namespace.

Exec can be limited to one Pod only because the JobManager is a one-replica StatefulSet with the stable Pod name `-0` ([streaming-jobmanager-statefulset.proposed.yaml](../../../infra/kubernetes/streaming-block-a/streaming-jobmanager-statefulset.proposed.yaml)). With a Deployment, the Pod name is random and only a namespace-wide grant would work. Before any mutation, the executor asks the API server whether the identity could exec into another Pod, list Pods, read Secrets or create Jobs. If any answer is yes, it refuses to run ([`DENIED_PROBES`, L132-L134](../../../scripts/ci/streaming_release.py#L132-L134)).

The two RBAC files still carry their original "proposal" header. They were applied with owner approval before R1. Both production builds logged `production identity verified: system:serviceaccount:ewallet-ci:ewallet-cicd-streaming-release` ([CICD_RELEASE_EVIDENCE.md Figure 29](CICD_RELEASE_EVIDENCE.md#93-r1-the-first-production-release-jenkins-7)).

**Release classes: only image-only changes run.** Flink restores keyed state only if operator ids, state descriptors and serialization are unchanged. [state_contract.py](../../../data_platform/streaming/flink/state_contract.py#L39-L48) therefore reduces the state-relevant facts of nine source files to one fingerprint ([`fingerprint`, L179](../../../data_platform/streaming/flink/state_contract.py#L179)). The facts are:
- uids, descriptors and topology functions;
- key functions and consumer groups;
- landing transaction ids and the Flink version.

The executor computes the fingerprint for the running image (from its own files, read in the JobManager) and for the release checkout ([`_check_state`, L412](../../../scripts/ci/streaming_release.py#L412)). It then classifies the release ([L12-L22](../../../scripts/ci/streaming_release.py#L12-L22)):

| Class | Change | Executor behaviour |
|---|---|---|
| C1 image-only | Same fingerprint and Flink version (`d553c512…`, 1.19.1 for R1 and S4) | Runs |
| C2 state change | uid, descriptor, layout, topology, groups or writer idempotency ids | `BLOCKED_STATE_INCOMPATIBLE` before any mutation; a separate owner campaign |
| C3 bootstrap or cutover | Start from empty state, offset reset, `--allowNonRestoredState` | Never |
| C4 runtime configuration | ConfigMaps, resources, replicas | Not a release. Only the container image is patched, with a JSON patch that tests the object uid and the current image. |

The executor accepts the running runtime only if one of two conditions holds:
- its images match the last release receipt;
- it is an *attested baseline*: a runtime not built by Jenkins, whose Cloud Build record and source archive the contract ties to both digests and the fingerprint ([streaming-production.contract.json](../../../jenkins/cd/streaming-production.contract.json)).

Anything else is `BLOCKED_STATE_COMPATIBILITY_UNVERIFIED`.

**The sequence** ([`run`, L919](../../../scripts/ci/streaming_release.py#L919); [`release_flink`, L746](../../../scripts/ci/streaming_release.py#L746)):

```mermaid
sequenceDiagram
    participant X as streaming_release.py
    participant K as Kubernetes API (ml-platform)
    participant JM as JobManager Pod -0 (Flink CLI, Kafka admin)
    X->>K: readback: images, receipt, RBAC denial probes
    X->>JM: job identity, state fingerprint, committed offsets
    Note over X: BLOCKED here changes nothing
    X->>K: patch feature-writer image, wait for one member, backlog drained
    X->>JM: stop feature job, then landing job, with savepoint (drain=false)
    X->>JM: record output-topic boundary
    X->>K: patch JobManager StatefulSet and TaskManager image (uid and image tested)
    X->>K: wait for rollout and free TaskManager slots
    X->>JM: submit feature job, then landing job, from exactly those savepoints
    X->>JM: verify RUNNING, restored path, a checkpoint after restore, offsets >= pre-release
    X->>K: verify running JobManager imageID = release digest
    X->>K: write receipt annotation ewallet.io/streaming-release
```

*Figure 4. One streaming release. Each call goes through the restricted identity. The exit code of a command is never taken as proof: every step is confirmed by reading state back.*

The design choices behind the sequence:
- **No drain.** The jobs are stopped with `drain=false`. Draining would advance the watermark to +∞ and fire every pending event-time window, emitting premature feature snapshots.
- **Only fresh savepoints.** The executor restores only from savepoints it has just taken, never an older one.
- **Writer first.** The Feature Writer is released first because it holds no local state.
- **The receipt.** It is written only after verification. It records the release SHA, the running and previous image pairs, and the baseline the previous runtime was attested as. The next release and any explicit rollback check their starting point against it.

**Failure handling.** Flink state and the Delta and Redis writes are not one transaction, so the executor decides from what has already happened ([L59-L83](../../../scripts/ci/streaming_release.py#L59-L83)):

| Failure point | Outcome |
|---|---|
| Before any mutation | `FAILED_NOTHING_CHANGED` |
| Feature job stopped, landing stop failed | Restore the feature job; `ROLLED_BACK` |
| New image failed before any external output (output topics still at the boundary, no landing checkpoint after the restore), including a rollout that never became ready | Previous images and the release savepoints; `ROLLED_BACK`, verified |
| New image already produced output, or output cannot be measured | `RECOVERY_REQUIRED`, no further mutation |
| Lock or identity cannot be proven | `RECOVERY_REQUIRED` |
| A rollback step fails, or the JobManager Pod is not replaced | `ROLLBACK_FAILED` |

`RECOVERY_REQUIRED` is deliberately not automated. `python -m scripts.ci.production_release recovery-plan --journal <file>` turns the journal into an owner procedure ([L246-L263](../../../scripts/ci/production_release.py#L246-L263)). The procedure:
- lists the savepoints, image patches, submitted jobs and output boundary;
- forbids restoring a pre-release savepoint over output the new image already wrote;
- forbids `--allowNonRestoredState`, offset resets and bootstrap.

**Explicit rollback** to an attested baseline is a separate release intent, `ATTESTED_BASELINE_ROLLBACK` (`ROLLBACK_BASELINE` parameter). The executor allows it only when the receipt names that baseline as the verified previous deployment. Neither the rollback nor a redeployment has been executed. After R1 and S4, the receipt's `previous_baseline` is `null`, so no attested baseline is currently a valid rollback target.

### 10.3 What the boundary does and does not prove

The boundary described here is a **release-path** boundary. For the Agent groups, the only designed route to production is the operator workflow. For streaming, it is the restricted Jenkins identity.

It is not a complete **permission** boundary for the historical streaming rehearsal identity. `ewallet-cicd-streaming` still holds namespace-wide `pods/exec` in `ml-platform`, where production-serving workloads run (§11.2). No current release unit uses that identity.

`production_changed: false` in the rehearsal verdicts is what those runs recorded about their own actions, not an independent proof that no change was possible. `production_changed: true` in the streaming verdicts of #7 and #8 was independently confirmed by reading back the running Pod image IDs ([CICD_RELEASE_EVIDENCE.md §9.6](CICD_RELEASE_EVIDENCE.md#96-production-runtime-after-s4)).

## 11. Identities, isolation and least privilege

### 11.1 Identities

| Identity | Used for | Rights (source) |
|---|---|---|
| `ewallet-ci/jenkins` (KSA) → `ewallet-jenkins` (GSA) | Controller, CI, Cloud Build submission, registry reads, rehearsals | Jobs, Deployments, ConfigMaps, pods and Leases in `ewallet-cicd`, with no Secret verbs; get/list/watch on pods and services in `ewallet-prompts` ([batch-b-isolated.yaml](../../../infra/kubernetes/jenkins/rbac/batch-b-isolated.yaml)); the Agent staging Roles in the two staging namespaces plus kagent port-forward ([agent-staging-cd.proposed.yaml](../../../infra/kubernetes/jenkins/rbac/agent-staging-cd.proposed.yaml)) |
| `ewallet-cloudbuild` (GSA) | Builds and Trivy scans | Push to the approved Artifact Registry repository |
| `ewallet-ci/ewallet-cicd-streaming` (KSA) | The historical Block A campaign (Build #3); no current release unit | Defined in [streaming-cd-identity.proposed.yaml](../../../infra/kubernetes/jenkins/rbac/streaming-cd-identity.proposed.yaml); see §11.2 |
| `ewallet-ci/ewallet-cicd-streaming-release` (KSA) | The streaming production release (`release/streaming`, builds #7 and #8) | Named workloads and one exec Pod in `ml-platform`, Leases in `ewallet-cicd` ([streaming-release.proposed.yaml](../../../infra/kubernetes/jenkins/rbac/streaming-release.proposed.yaml)); see §10.2 |
| KSA `training` → GSA `ewallet-training` | Streaming sink writes to GCS | Two conditional bucket bindings (§11.2, B3) |

For Build #3, Jenkins obtained the historical campaign identity by requesting a one-hour TokenRequest token for that one ServiceAccount. The kubeconfig was written outside the archived evidence and removed after the unit. Without the identity, the unit was `BLOCKED`; it never fell back to the Jenkins identity. On the P2 branch, [streaming_identity.py](../../../scripts/ci/streaming_identity.py) applies the same pattern, but mints only `ewallet-cicd-streaming-release` (§10.2).

The `.proposed.yaml` RBAC files for Agent staging, the streaming campaign and the streaming release were applied with owner approval before their runs. The same applies to the JobManager StatefulSet. Their header comments still describe them as proposals.

### 11.2 Streaming prerequisites B1–B4

These prerequisites belong to the historical Block A campaign of Build #3 (§9.5). The production release identity does not use them (§10.2).

| | Prerequisite | Classification |
|---|---|---|
| **B1** | Streaming SA and RBAC: Jenkins may mint tokens only for this SA. In `ml-platform` the SA may create and delete Jobs, Deployments, Services and ConfigMaps, read pods and logs, `create pods/exec`, and read the one Secret `feast-online-redis-stream`. In `feature-store` it may exec into `redis-0` only. | Reusable campaign configuration |
| **B2** | NetworkPolicy `block-a-flink-jobmanager-ingress`: the JobManager accepts only the TaskManager on 6123/6124; port 8081 admits no network peer ([manifest](../../../infra/kubernetes/streaming-block-a/jobmanager-ingress.networkpolicy.yaml)). | Persistent security control (also the mitigation behind the Flink CVE exception) |
| **B3** | Two IAM-conditioned bindings for `ewallet-training` on the rehearsal bucket: object create limited to the campaign prefixes, and object user on the registry prefix. **They expire 2026-11-27.** | Time-limited permission |
| **B4** | Secret `ml-platform/feast-online-redis-stream` points to Redis DB 10. Only the `db=` option changed; host and password stayed byte-identical. | Data-bearing configuration |

**Redis isolation.** Production features live in DB 0 of `feature-store/redis`. Earlier rehearsals hold DB 8 and DB 9. The preflight claims a database only if it is empty or already owned by the same campaign; otherwise it reports `CONFLICT`. After Build #3, DB 10 holds that campaign's keys and owner marker, so a new campaign on DB 10 would be refused until the owner frees it or points B4 at another database.

**Residual risk: `pods/exec` in `ml-platform`.** The operator submits the Flink job with `kubectl exec` into the JobManager pod. Pod names are generated, so the Role cannot use `resourceNames`. The streaming SA can therefore exec into any pod in `ml-platform`, including the production-serving `feature-api` and `fraud-api` and `mlflow` with its database, and could run arbitrary commands there. The streaming rehearsal shares that namespace with production workloads; it does not run in a dedicated namespace.

Two factors limit, but do not remove, the exposure:
- the token lasts one hour;
- only the Jenkins ServiceAccount may mint it, and only for this one SA.

A compromised Jenkins controller or a misused token could still reach those pods. The privilege is broader than the task needs.

Two hardening options exist, and neither is implemented:
- run Block A in a dedicated namespace;
- remove the three streaming RoleBindings while Streaming CD is not in use.

### 11.3 Network controls

| Control | Effect |
|---|---|
| `jenkins-default-deny` + `jenkins-runtime-allow` | The controller accepts traffic only on 8080 from its own namespace. Egress is limited to DNS, outbound HTTPS to any address (which includes public endpoints such as GitHub) and the metadata server. |
| `block-a-flink-jobmanager-ingress` | No pod can reach the Flink REST API. Operators reach it only through `kubectl port-forward`, which goes through the kubelet and is not subject to NetworkPolicy. |
| Prompt Registry access ([prompt-registry-access.proposed.yaml](../../../infra/kubernetes/jenkins/prompt-registry-access.proposed.yaml)) | Lets the controller reach agentregistry on the pod port 8080 for the read-only gate. |

## 12. Limitations

- **Agent production promotion is not runtime-verified.** This covers the operator handoff path, `helm --atomic` promotion, the fleet patch, reverse rollback and journal recovery (§10.1).
- **The streaming production path is verified on its forward path only.** Builds #7 and #8 completed it (§10.2). These parts have not run:
  - attested baseline rollback and redeployment (R2/R3);
  - the `ROLLED_BACK` branches;
  - `RECOVERY_REQUIRED` handling.

  The `-sec1` baseline lacks the jar that S4 added, so it is not a safe rollback target for that defect.
- **Single-owner production approval on `release/streaming`.** The gate is a recorded manual decision, not a two-person control.
- **Rehearsals are bounded by design.** Bounded rehearsals check start-up, authentication and protocol behaviour, not business answers. The RAG rehearsal does not run the production Airflow DAG.
- **Prompt runtime consumption is not proven.** The registry gate proves registry consistency only.
- **The historical streaming rehearsal verified one small, deterministic campaign.** It ran with parallelism 1 and pod-local `file://` checkpoints, with no savepoint. The production releases later exercised a stateful upgrade of the long-running jobs, with GCS savepoints. Failover recovery and throughput remain untested.
- **Trivy exceptions expire on 2026-12-20** (§7). After that date the `rag-ingestion` and `flink-block-a` scans fail until the dependencies are upgraded or the exceptions are re-reviewed.
- **Residual privileges remain.** The streaming SA holds namespace-wide `pods/exec` in `ml-platform`, alongside production-serving workloads (§11.2). The Agent staging Role's `get` on Secrets allows reading values in the two staging namespaces; those namespaces hold only staging credentials.
- **Snapshot rebuilds are manual.** Every new release SHA needs a snapshot rebuild and a controller rollout, and an owner runs them ([CICD_OPERATIONS.md §2](CICD_OPERATIONS.md#2-preparing-a-release)).
- **On-demand cluster.** `ewallet-dev` runs in owner-approved awake windows and sleeps at zero nodes in between. The streaming jobs are stopped with savepoints before each sleep and resumed manually after a wake. Neither Jenkins nor the streaming workloads are claimed to be available 24/7.
- **Jenkins logic is validated in two layers.** Groovy is checked by parse and text-contract tests. CPS behaviour and Job DSL resolution are confirmed only by the real controller runs.
