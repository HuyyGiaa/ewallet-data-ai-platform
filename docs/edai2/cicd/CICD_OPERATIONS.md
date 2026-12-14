# CI/CD Operations

This document explains how to use and operate the four Jenkins jobs from day to day: how a change is released,
how to follow a build, what to do when a release fails, and how the pipelines behave around a GKE sleep. The
design behind each step is in [CICD_ARCHITECTURE.md](CICD_ARCHITECTURE.md), and the recorded runs are in
[CICD_RELEASE_EVIDENCE.md](CICD_RELEASE_EVIDENCE.md). Every command, including the one-time setup, is in the
runbook [CICD_SIMPLE_RUNBOOK.md](../../runbooks/edai2/CICD_SIMPLE_RUNBOOK.md).

## Contents

1. [Access](#1-access)
2. [Releasing a code change](#2-releasing-a-code-change)
3. [Releasing a prompt change](#3-releasing-a-prompt-change)
4. [Following a build](#4-following-a-build)
5. [When a release fails](#5-when-a-release-fails)
6. [GKE sleep and wake](#6-gke-sleep-and-wake)
7. [Capacity](#7-capacity)
8. [RAG-V2 releases](#8-rag-v2-releases)
9. [One-time setup](#9-one-time-setup)
10. [Known operational issues](#10-known-operational-issues)

## 1. Access

Jenkins and Langfuse have no Ingress. Both are reached through a `kubectl port-forward` from an operator
workstation that holds the cluster credentials:

| UI | Port-forward | Sign-in |
|---|---|---|
| Jenkins | `kubectl -n ewallet-ci port-forward svc/jenkins 8080:8080`, then http://127.0.0.1:8080 | user and password from the Secret `jenkins-admin` in `ewallet-ci` |
| Langfuse | `kubectl -n langfuse port-forward svc/langfuse-web 3000:3000`, then http://127.0.0.1:3000 | user `admin@ewallet.local`, password in the Vault record `agent-platform/langfuse-admin-password` |
| Flink | `kubectl -n ml-platform port-forward svc/streaming-flink-jobmanager 8081:8081` | none (read the jobs, do not cancel them from the UI) |

Passwords are read from the Secret or Vault when needed and are never written into a file in the repository,
a build log or a ticket.

## 2. Releasing a code change

A code change is released by pushing it to `main`. Nothing is clicked in Jenkins.

1. Push the commit to `main`.
2. Within 2 minutes all four jobs poll and see the new commit. Each job compares the commit with its last
   successful build and checks its own paths ([CICD_ARCHITECTURE.md §4](CICD_ARCHITECTURE.md#4-the-shared-pipeline-shape)).
3. A job whose paths did not change prints `<part> changed since <sha>: false` and finishes in seconds.
4. The job whose paths changed runs the tests, Cloud Build and the release script, which ends with
   `RELEASE_VERIFIED`.

The controller has one executor, so the jobs run one after another. When several parts are released in
sequence, push the next commit only after the previous build has finished. Otherwise a queued job may be checked
out on an earlier commit and report `false` for a change that comes later; it then releases at the next poll
after that build. This happened once during the evidence run (`edai2-agents` #11, see
[CICD_RELEASE_EVIDENCE.md §4](CICD_RELEASE_EVIDENCE.md#4-agents-release-edai2-agents-12)), and it did not lose the
change.

Which job a file belongs to is decided by the `PATHS` expression at the top of each Jenkinsfile. A change to the
Helm chart `infra/helm/llm-agent-platform/` releases the Agents, Coordinator and RAG parts, in the order the
executor picks them.

## 3. Releasing a prompt change

The Coordinator's system prompt is managed in Langfuse, as prompt `fraud-coordinator-intake`. A prompt change
needs no Git commit:

1. Open the prompt in the Langfuse UI and create a new version.
2. Give the new version the label `production`.
3. Within 15 minutes the timer of `edai2-coordinator` starts a build. The build reports `code changed: false;
   prompt changed: true`, skips Test and Cloud Build, and releases the new prompt with the image that is already
   running.
4. The build ends with `RELEASE_VERIFIED … prompt fraud-coordinator-intake/v<N> <sha12>`.

To check what is running afterwards, read the ConfigMap annotations and the Pod environment:

```bash
kubectl -n ewallet-agents get configmap fraud-coordinator-intake-prompt-managed \
  -o jsonpath='{.metadata.annotations}'
kubectl -n ewallet-agents get deploy fraud-coordinator \
  -o jsonpath='{range .spec.template.spec.containers[0].env[?(@.name=="EWALLET_NL_PROMPT_VERSION")]}{.value}{end}'
```

The version and sha256 in both places must be the same. A Pod whose mounted prompt does not match the version
and sha256 in its own environment refuses to start
([CICD_ARCHITECTURE.md §9](CICD_ARCHITECTURE.md#9-coordinator-release-and-prompt-management)).

Moving the `production` label back to an earlier version is also a prompt change, and it is released the same
way. A new version without the `production` label is ignored.

## 4. Following a build

A build's page in Jenkins shows the Stage View: four stages, of which the last three are grey ("skipped due to
when conditional") when nothing changed. The console shows the change decision near the top and the release
lines at the end. Each release script prints lines with a fixed prefix (`STREAMING_RELEASE`, `AGENTS_RELEASE`,
`COORDINATOR_RELEASE`, `RAG_RELEASE`), so `grep` on the prefix gives the release in a few lines.

Every build archives `evidence/<part>/<build tag>/`:

| File | Content |
|---|---|
| `git-sha.txt`, `changed.txt` (Coordinator: `code-changed.txt`, `prompt-changed.txt`) | the commit and the change decision |
| test output (`test-*.txt` or `junit-*.xml`) | the test runs |
| `build/cloud-build-<image>.json`, `.log` | the Cloud Build record and log of each image |
| `images.json` | digest, build ID, source object and readback result of each image |
| `release.txt` | the release script's log |
| `release/…` | Helm output, smoke verdicts, Flink job state before and after, previous ConfigMap |

The Jenkins controller keeps the last 20 builds of each job. For the Coordinator, whose timer adds about four
builds an hour, that is about five hours, so an evidence build has to be copied out of the controller soon after
it runs.

## 5. When a release fails

Every release script ends with one line that says what state the cluster is in:

| Final line | Meaning | What to do |
|---|---|---|
| `RELEASE_VERIFIED …` | released and verified | nothing |
| `… FAIL: … (nothing changed)` | a precondition failed before any change | fix the cause and push again |
| `… FAIL: …; ROLLED_BACK …` | a change was made, verification failed, the previous state was restored and checked | read `release.txt` and the files it names, fix, push again |
| `ROLLBACK_FAILED …` | the previous state could not be restored | operator action, below |

RAG ends with `RELEASE_VERIFIED`, `FAILED_ROLLED_BACK` (exit 1) or `ROLLBACK_UNVERIFIED` (exit 2).

Because the change gate compares with the last *successful* build, a failed part is released again by the next
push to `main`, whatever that push changes.

**Manual recovery after `ROLLBACK_FAILED`.** The first `previous:` line of `release.txt` always records the
revision and images to return to.

- **Streaming.** The release savepoints are in the lines `stopped <job> savepoint gs://…`. Set the previous image
  on `feature-writer`, `streaming-flink-jobmanager` and `streaming-flink-taskmanager`, then resume both jobs from
  those savepoints with `scripts/ci/streaming_release.sh resume <features savepoint> <cdc-landing savepoint>`.
- **Agents.** `helm -n ewallet-mcp rollback llm-agent-mcp <revision> --history-max 0`, then patch each SandboxAgent in
  `ewallet-sandbox` back to the previous image.
- **Coordinator.** `helm -n default rollback llm-agent <revision> --history-max 0`, then re-apply
  `release/previous-configmap.json` from the build's artifacts.

**After a rolled-back prompt release.** The Coordinator Pods are back on the previous prompt, but Langfuse still
labels the failed version `production`. The next timer run sees the same difference and tries again every 15
minutes. Move the `production` label back to the previous version, or save a corrected version, to stop it.

## 6. GKE sleep and wake

A release replaces running workloads, so it needs the cluster awake. Jenkins runs on the same cluster and sleeps
with it; after a wake it polls again and releases whatever is new on `main`.

The Flink session cluster keeps no jobs across a node-pool scale-down. Before a sleep, stop both jobs with
savepoints; after the wake, resume them from those savepoints:

```bash
scripts/ci/streaming_release.sh stop --label sleep-$(date -u +%Y%m%d)    # prints the resume command
scripts/ci/streaming_release.sh resume gs://…/features/savepoint-… gs://…/cdc-landing/savepoint-…
```

`resume` waits until both jobs are RUNNING, restored from the given savepoints, with one completed checkpoint.
After a wake, the MCP servers go back to 2 replicas each and the Coordinator autoscaler is un-paused; the exact
commands are in [CICD_SIMPLE_RUNBOOK.md §2](../../runbooks/edai2/CICD_SIMPLE_RUNBOOK.md#2-daily-use).

## 7. Capacity

The release workloads share six `cpu-pool` nodes with the rest of the platform. With Langfuse, Vault and External
Secrets running, the six nodes hold everything except DataHub and vLLM together. DataHub is needed only by the
RAG release, which publishes and reads back lineage, so it is kept at 0 replicas and started before a RAG release.

vLLM (`vllm-primary`, 2 CPU and 6 GiB requested) runs only on a node labelled `ewallet.io/g3-llm=true`, and it is
Ready about five minutes after it is scheduled. The Coordinator and Specialist smokes call the LLM, so a release of
those parts fails its smoke if vLLM is not Ready.

The Jenkins controller has a limit of 3 CPU and 4 GiB. Tests run inside the controller; Cloud Build does the
image builds, so the controller never needs the resources of a Docker build.

## 8. RAG-V2 releases

The RAG job follows §2, with two differences:

- **DataHub must be running**, because the ingestion DAG publishes lineage and the release requires
  `"datahub": "PUBLISHED_AND_READ_BACK"`. Scale DataHub up before pushing a RAG change.
- **Ingestion runs only for ingestion changes.** A change to the MCP code alone upgrades `feature-rag-mcp` and
  Airflow and skips the DAG run.

The full procedure, with the evidence commands and the invalid-corpus drill, is in the
[RAG-V2 evidence runbook](../../runbooks/edai2/llm_agent/RAG_V2_EVIDENCE_RUNBOOK.md).

## 9. One-time setup

The setup is done once per cluster, in this order, with the commands in
[CICD_SIMPLE_RUNBOOK.md §1](../../runbooks/edai2/CICD_SIMPLE_RUNBOOK.md#1-one-time-setup-in-this-order):

1. Write the Langfuse records into Vault.
2. Admit `ewallet-ci` and `langfuse` to the External Secrets store.
3. Create the Langfuse bucket and identity, then install Langfuse.
4. Push the Git copy of the Coordinator prompt to Langfuse as version 1 with the label `production`
   (`ops/llm_agent/prompt_langfuse.py push`).
5. Apply the four release identities from `infra/kubernetes/jenkins/rbac/`.
6. Render and apply `infra/kubernetes/jenkins/jenkins.yaml` with the controller image digest and the Jenkins Google
   service account.

The Google side (Cloud Build identities, the source bucket and Artifact Registry) is in Terraform,
`infra/terraform/gcp/modules/cicd_build/` and `infra/terraform/gcp/modules/artifact_registry/`.

## 10. Known operational issues

- **Eleven old jobs are still listed.** Job DSL does not delete jobs that the seed script no longer declares, so
  the jobs of the earlier pipeline design are still on the controller. One of them, `edai2-agent-negative`, shows a
  red last build. They are not triggered by the current pipelines; removing them is a manual step in the Jenkins UI.
- **A prompt-only Coordinator build prints `No test report files were found. Configuration error?`.** The `post`
  block publishes JUnit reports, and a build that skipped the Test stage has none. The build result stays SUCCESS.
- **The Coordinator timer adds a build every 15 minutes.** Each one is a few seconds long and shows `code changed:
  false; prompt changed: false`. Together with the 20-build history this pushes older Coordinator builds out of
  Jenkins within hours.
- **Each Flink job declines one checkpoint shortly after a restore.** It was seen after the release of
  `edai2-streaming` #11; later checkpoints complete and the release check (one completed checkpoint) still passes.
  The cause has not been determined ([CICD_RELEASE_EVIDENCE.md §8](CICD_RELEASE_EVIDENCE.md#8-observations)).
