# CI/CD runbook: push to main, then test, build and deploy (RAG, Streaming, Agents, Coordinator)

Design: [CICD_ARCHITECTURE.md](../../edai2/cicd/CICD_ARCHITECTURE.md). Day-to-day use:
[CICD_OPERATIONS.md](../../edai2/cicd/CICD_OPERATIONS.md). Recorded runs (campaign `simple-20261214`):
[CICD_RELEASE_EVIDENCE.md](../../edai2/cicd/CICD_RELEASE_EVIDENCE.md).

Rubric rows 34 (MCP servers + data Specialists), 35 (Coordinator, system prompt from Prompt Management) and
36 (streaming feature jobs to the offline and online store), with RAG as the template. Each part has one
Jenkins job that polls `main`, runs a few tests, builds its images with Cloud Build, deploys them to GKE by
digest, verifies the result and rolls back on failure. There is no manual step and no approval gate.

| Job | Jenkinsfile | Runs when these change | Verify | Rollback |
|---|---|---|---|---|
| `edai2-streaming` | `Jenkinsfile.streaming` | `data_platform/streaming/`, `configs/streaming/`, Flink/sinks Dockerfiles | Writer back in its consumer group; both Flink jobs RUNNING, restored from this release's savepoint, with a completed checkpoint | previous image, same savepoints |
| `edai2-agents` | `Jenkinsfile.agents` | MCP tools, Specialists, BYO runtime, chart | one A2A task per Specialist with pinned known answers (`fraud_probability`, `psi`) | Specialists' previous image, `helm rollback llm-agent-mcp` |
| `edai2-coordinator` | `Jenkinsfile.coordinator` | Coordinator code, chart, **or a new `production` prompt in Langfuse** (checked every 15 min) | one natural-language fraud request through the A2A Gateway, judged by `replay_verdict e2e nl-fraud` | `helm rollback llm-agent` + previous prompt ConfigMap |
| `edai2-rag-v2` | `Jenkinsfile.rag` | RAG code, its MCP tools and image, the Airflow DAG, the corpus (ingestion only for the pipeline subset) | DAG run success, DataHub lineage read back, MCP serves the expected index revision | index, Airflow image and Helm restored (`RAG_V2_RUNBOOK.md`) |

Secrets: none in Git or in a Jenkinsfile. Langfuse's credentials live in Vault (`agent-platform/langfuse-*`)
and reach Kubernetes through ESO (`infra/kubernetes/external-secrets/langfuse.yaml`); Jenkins gets only the
Langfuse API key pair (Secret `langfuse-api-vault`, mounted read-only). Each job deploys with a 1 h token of
its own ServiceAccount (`infra/kubernetes/jenkins/rbac/*-release.yaml`).

## 0. Variables

```bash
export KUBECONFIG=~/.cache/ewallet-cloud-lab/kubeconfig
CTX=gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev
KEYDIR=~/ewallet-evidence/vault/private          # Vault CA + operator token (VAULT_ESO_RUNBOOK.md)
UV=~/miniconda3/envs/fintech/bin/uv
```

## 1. One-time setup (in this order)

1. **Langfuse records in Vault.** Open the Vault port-forward of `VAULT_ESO_RUNBOOK.md`, then:
   ```bash
   kubectl --context $CTX -n ewallet-vault port-forward pod/vault-0 8200:8200 &
   OP=$KEYDIR/operator-token.json CA=$KEYDIR/ca.crt scripts/vault/seed_langfuse.sh   # WRITTEN or EXISTS per record
   ```
2. **ESO store admits the two new namespaces** (`ewallet-ci`, `langfuse`):
   ```bash
   kubectl --context $CTX apply -f infra/kubernetes/external-secrets/cluster-secret-store.yaml
   ```
3. **Langfuse** (GCS bucket + its identity, then the stack):
   ```bash
   scripts/langfuse/langfuse.sh gcp
   KUBE_CONTEXT=$CTX scripts/langfuse/langfuse.sh install
   KUBE_CONTEXT=$CTX scripts/langfuse/langfuse.sh status
   ```
4. **First Coordinator prompt in Langfuse** (the Git copy `fraud-coordinator-intake/v1.md` becomes version 1,
   label `production`). The API keys are read from the ESO Secret into a private temporary directory:
   ```bash
   K=$(mktemp -d); chmod 700 $K
   for k in public-key secret-key; do kubectl --context $CTX -n ewallet-ci get secret langfuse-api-vault \
     -o jsonpath="{.data.$k}" | base64 -d > $K/$k; done
   kubectl --context $CTX -n langfuse port-forward svc/langfuse-web 3000:3000 &
   python3 -m ops.llm_agent.prompt_langfuse push --keys-dir $K \
     --file infra/helm/llm-agent-platform/prompts/fraud-coordinator-intake/v1.md
   rm -rf $K
   ```
5. **Release identities** (the RAG one already exists; Agents and Coordinator reuse its peer Roles):
   ```bash
   for f in rag-v2-release streaming-release agents-release coordinator-release; do
     kubectl --context $CTX apply -f infra/kubernetes/jenkins/rbac/$f.yaml; done
   ```
6. **Jenkins** with the four jobs (same controller image as now):
   ```bash
   IMG=$(kubectl --context $CTX -n ewallet-ci get deploy jenkins -o jsonpath='{.spec.template.spec.containers[0].image}')
   python3 -m scripts.ci.render_jenkins_runtime --controller-image "$IMG" \
     --jenkins-gsa ewallet-jenkins@ewallet-data-ai-platform-hg26.iam.gserviceaccount.com --output /tmp/jenkins.yaml
   kubectl --context $CTX apply -f /tmp/jenkins.yaml
   kubectl --context $CTX -n ewallet-ci rollout status deploy/jenkins --timeout=10m
   ```

## 2. Daily use

* **Code change:** push to `main`. Within 2 minutes all four jobs start; each one whose files changed tests,
  builds and deploys, the others print `changed … false` and finish in seconds (all four have the same gate).
* **Prompt change (no code):** in the Langfuse UI (`kubectl -n langfuse port-forward svc/langfuse-web 3000:3000`,
  user `admin@ewallet.local`, password = Vault record `agent-platform/langfuse-admin-password`) open prompt
  `fraud-coordinator-intake`, save a new version and give it the label `production`. Within 15 minutes
  `edai2-coordinator` deploys it (same image, new prompt version and sha256).
* **Jenkins UI:** `kubectl -n ewallet-ci port-forward svc/jenkins 8080:8080`, http://127.0.0.1:8080 (user from
  Secret `jenkins-admin`). Each build archives `evidence/<part>/<build tag>/` (test output, Cloud Build
  manifest with digests, release log, verdicts).

### GKE sleep and wake

A release swaps *running* workloads, so it expects them to be up. The Flink session cluster keeps no job
across a sleep, and the agent stack sleeps at 0 replicas:

```bash
# before sleep: stop both Flink jobs with savepoints (prints the resume command)
scripts/ci/streaming_release.sh stop --label sleep-$(date -u +%Y%m%d)
# after wake: resume them from those savepoints (RUNNING, restored, one checkpoint)
scripts/ci/streaming_release.sh resume gs://…/features/savepoint-… gs://…/cdc-landing/savepoint-…
# after wake: the MCP servers back to the replicas of their Helm release
kubectl --context $CTX -n ewallet-mcp scale deploy feature-rag-mcp drift-mcp --replicas=2
# after wake: the Coordinator autoscaler un-paused (it sleeps with paused-replicas=0)
kubectl --context $CTX -n ewallet-agents annotate scaledobject fraud-coordinator autoscaling.keda.sh/paused-replicas-
```

**Capacity on 6 nodes.** With Langfuse, Vault and ESO added, 6 `cpu-pool` nodes hold everything except
DataHub *and* vLLM together. DataHub serves only the RAG release (lineage publish + read-back), so keep it
at 0 and start it just before a RAG run:

```bash
kubectl --context $CTX -n ewallet-datahub scale deploy,sts --all --replicas=0   # Agents/Coordinator/Streaming runs
kubectl --context $CTX -n ewallet-datahub scale deploy,sts --all --replicas=1   # before a RAG run
```

vLLM (`vllm-primary`, 2 CPU / 6 GiB request) runs only on a node labelled `ewallet.io/g3-llm=true`; if it
stays Pending, label the node with the most free CPU (`kubectl describe nodes | grep -A3 Allocated`):
`kubectl --context $CTX label node <node> ewallet.io/g3-llm=true`. Its startup probe sends one real
request, so it is Ready about 5 minutes after it is scheduled.

## 3. What a failed release leaves

Every release script prints one final line:

| Line | Meaning | Action |
|---|---|---|
| `RELEASE_VERIFIED …` | deployed and verified | none |
| `FAIL: … (nothing changed)` | stopped before any change | fix the cause, push again |
| `FAIL: …; ROLLED_BACK …` | changed, verification failed, previous state restored | read the archived evidence |
| `ROLLBACK_FAILED …` | previous state not restored | operator: see below |

Manual recovery:
* Streaming: the release savepoints are printed (`stopped … savepoint gs://…`); submit the jobs from them with
  the previous image (`kubectl -n ml-platform set image …`, then `flink run -s <savepoint>` in the JobManager).
* Agents: `helm -n ewallet-mcp rollback llm-agent-mcp <revision>`; `kubectl -n ewallet-sandbox patch sandboxagent …`.
* Coordinator: `helm -n default rollback llm-agent <revision>`; re-apply `release/previous-configmap.json`.
* Coordinator, prompt release rolled back: the pods are on the previous prompt again, but Langfuse still labels
  the new version `production`, so the 15-minute check retries it. Move the label back to the previous version
  in the Langfuse UI (or fix the prompt and save a new `production` version).
The previous revision and images are always the first `previous:` line of the release log.

## 4. Owner run and evidence (rows 34, 35, 36)

One run per part, each started the way the job is used every day: a push to `main` (plus, for the
Coordinator, a prompt-only change in Langfuse). Nothing is clicked in Jenkins. Screenshots go to
`~/ewallet-evidence/cicd/simple-$(date -u +%Y%m%d)/` first; which of them enter `docs/` is decided in the
docs rewrite. First proven run: streaming #2, agents #2, coordinator #10 (2026-12-14, `main` 49fde8e7).

### 4.0 Before the run

```bash
kubectl --context $CTX get nodes                                         # 6 Ready
kubectl --context $CTX -n ewallet-datahub get deploy,sts                 # all 0 (RAG not in this run)
kubectl --context $CTX -n ewallet-agents get deploy vllm-primary fraud-coordinator a2a-gateway   # 1/1, 2/2, 1/1
kubectl --context $CTX -n ewallet-mcp get deploy                         # feature-rag-mcp 2/2, drift-mcp 2/2
kubectl --context $CTX -n langfuse get pods                              # 5 Running
kubectl --context $CTX get externalsecret -A                             # 2 × SecretSynced
```

Keep three port-forwards open in their own terminals during the run:

```bash
kubectl --context $CTX -n ewallet-ci port-forward svc/jenkins 8080:8080              # http://127.0.0.1:8080
kubectl --context $CTX -n ml-platform port-forward svc/streaming-flink-jobmanager 8081:8081   # http://127.0.0.1:8081
kubectl --context $CTX -n langfuse port-forward svc/langfuse-web 3000:3000           # http://127.0.0.1:3000
```

Logins (values never pasted anywhere):
* Jenkins: `kubectl --context $CTX -n ewallet-ci get secret jenkins-admin -o jsonpath='{.data.username}' | base64 -d`, same for `password`.
* Langfuse: user `admin@ewallet.local`, password
  `kubectl --context $CTX -n langfuse get secret langfuse-vault -o jsonpath='{.data.admin-password}' | base64 -d`
  (the ESO copy of Vault record `agent-platform/langfuse-admin-password`).

Jenkins has one executor: jobs triggered by the same push run one after another (Streaming ≈ 20–30 min,
Agents ≈ 10 min, Coordinator ≈ 6 min).

### 4.1 Row 36 — Streaming (`edai2-streaming`)

**Trigger.** One commit touching only the streaming paths, e.g. a comment line in
`data_platform/streaming/flink/job.py`, pushed to `main`.

**Watch.** The build starts within 2 minutes (*Started by an SCM change*). Stages: Checkout + change
detection > Test > Cloud Build > Deploy + verify. The console must end with:

```
STREAMING_RELEASE WRITER_VERIFIED sha256:…
STREAMING_RELEASE stopped ewallet-feature-state savepoint gs://…/release-<sha12>/features/savepoint-…
STREAMING_RELEASE stopped ewallet-cdc-landing savepoint gs://…/release-<sha12>/cdc-landing/savepoint-…
STREAMING_RELEASE FLINK_VERIFIED sha256:… jobs features=<id> cdc-landing=<id>
STREAMING_RELEASE RELEASE_VERIFIED <sha12> writer sha256:… flink sha256:…
```

| # | Screenshot | Shows |
|---|---|---|
| S1 | Jenkins `edai2-streaming` build page: *Started by an SCM change*, commit, all stages green | push > auto CI/CD, no manual step |
| S2 | Console: the `Ran … OK` test lines and the Cloud Build JSON (`digest_ref`, `registry_readback: VERIFIED`) | test + build by digest |
| S3 | Console: the five `STREAMING_RELEASE` lines above | deploy, savepoint handover, verify |
| S4 | Flink UI > Running Jobs: `ewallet-feature-state`, `ewallet-cdc-landing` RUNNING | jobs back on the new image |
| S5 | Flink UI > each job > Checkpoints > Overview: *Restored* = the release savepoint path, ≥ 1 completed | state carried over, not reset |
| S6 | terminal: the readback below | Writer feeds offline + online store again |

```bash
kubectl --context $CTX -n ml-platform get deploy feature-writer -o jsonpath='{.spec.template.spec.containers[0].image}{"\n"}'
kubectl --context $CTX -n ml-platform get sts streaming-flink-jobmanager -o jsonpath='{.spec.template.spec.containers[0].image}{"\n"}'
kubectl --context $CTX -n ml-platform exec streaming-redpanda-0 -c redpanda -- rpk group describe ewallet-feature-writer-v1 | head -6
# both digests = the RELEASE_VERIFIED line; group Stable, MEMBERS 1
```

### 4.2 Row 34 — MCP servers + Specialists (`edai2-agents`)

**Trigger.** A comment line in `ai_platform/llm_agent/byo_feature_rag_specialist.py`, pushed to `main`.

**Watch.** Console ends with:

```
AGENTS_RELEASE previous: llm-agent-mcp revision <n>; feature-rag-specialist sha256:…; drift-specialist sha256:…
AGENTS_RELEASE MCP_DEPLOYED sha256:…
AGENTS_RELEASE feature-rag-specialist READY sha256:…
AGENTS_RELEASE drift-specialist READY sha256:…
SPECIALIST feature-rag-specialist PASS
SPECIALIST drift-specialist PASS
AGENTS_RELEASE RELEASE_VERIFIED <sha12> mcp sha256:… specialists sha256:…
```

| # | Screenshot | Shows |
|---|---|---|
| A1 | Jenkins `edai2-agents` build page, all stages green, *Started by an SCM change* | auto CI/CD |
| A2 | Console: the two pytest summaries and the Cloud Build JSON for `mcp-tools` and `g3-byo-coordinator` | test + build |
| A3 | Console: the `AGENTS_RELEASE` / `SPECIALIST … PASS` lines | MCP + Specialists deployed and answering over A2A |
| A4 | Build > *Build Artifacts* > `evidence/agents/<tag>/release/` (the smoke JSON) | pinned known answers |
| A5 | terminal: the readback below | live = released digests |

```bash
helm --kube-context $CTX -n ewallet-mcp history llm-agent-mcp --max 2
kubectl --context $CTX -n ewallet-mcp get deploy -o custom-columns=N:.metadata.name,READY:.status.readyReplicas,IMG:.spec.template.spec.containers[0].image
kubectl --context $CTX -n ewallet-sandbox get sandboxagent -o custom-columns=N:.metadata.name,IMG:.spec.byo.deployment.image,READY:.status.conditions[-1:].status
```

### 4.3 Row 35 — Coordinator + Prompt Management (`edai2-coordinator`)

Two runs: a **prompt-only** release (the rubric point: the system prompt comes from the Prompt Management
tool), then optionally a code release.

**Run 1: new prompt version in Langfuse, no Git change.**
1. Langfuse UI > project `ewallet` > *Prompts* > `fraud-coordinator-intake` > *New version*. Keep the
   text, append one sentence (e.g. *"Answer in the language of the request."*), tick *Set the "production"
   label* and save. **Screenshot L1**: the prompt list/version view, v2 with label
   `production` (v1 still listed).
2. Within 15 minutes `edai2-coordinator` starts by itself (*Started by timer*). Its first stage prints
   `PROMPT fraud-coordinator-intake v2 <sha256>` and `code changed: false; prompt changed: true (live <v1 sha>)`;
   Test and Cloud Build are skipped (no code change) and the live image is reused. Console ends with:

```
COORDINATOR_RELEASE previous: llm-agent revision <n>; new: image sha256:<live digest>, prompt fraud-coordinator-intake/v2 <sha12>
COORDINATOR_RELEASE DEPLOYED image sha256:… prompt fraud-coordinator-intake/v2
{"verdict": "COMPLETE", "case": "nl-fraud", … }
COORDINATOR_RELEASE RELEASE_VERIFIED <sha12> image sha256:… prompt fraud-coordinator-intake/v2 <sha12>
```

**Run 2 (optional): code release.** A comment line in `ai_platform/llm_agent/nl_intake.py` pushed to `main`:
same lines, with Test and Cloud Build run and a new image digest.

| # | Screenshot | Shows |
|---|---|---|
| L1 | Langfuse prompt `fraud-coordinator-intake`, v2 labelled `production` | Prompt Management tool |
| C1 | Jenkins `edai2-coordinator` build page, *Started by timer*, stages (Test/Build skipped on run 1) | prompt change deployed with no manual step |
| C2 | Console: `PROMPT … v2 <sha>`, `prompt changed: true`, and the `COORDINATOR_RELEASE` lines with `"verdict": "COMPLETE"` | deploy + NL smoke |
| C3 | terminal: the readback below | the pods run the Langfuse prompt, sha equal to Langfuse |
| C4 | (run 2) Jenkins build page with Test + Cloud Build run | code path |

```bash
kubectl --context $CTX -n ewallet-agents get cm fraud-coordinator-intake-prompt-managed \
  -o jsonpath='{.metadata.annotations.ewallet\.io/prompt-version} {.metadata.annotations.ewallet\.io/prompt-sha256} {.metadata.annotations.ewallet\.io/prompt-source}{"\n"}'
kubectl --context $CTX -n ewallet-agents get deploy fraud-coordinator -o json \
  | python3 -c "import json,sys; c=json.load(sys.stdin)['spec']['template']['spec']['containers'][0]; print(c['image']); [print(e['name'],e['value']) for e in c['env'] if 'PROMPT' in e['name']]"
helm --kube-context $CTX -n default history llm-agent --max 2
```

The NL request and the verdict are archived under *Build Artifacts* > `evidence/coordinator/<tag>/release/`.

### 4.4 RAG last (`edai2-rag-v2`, needs DataHub)

RAG runs last because its ingestion publishes lineage to DataHub and reads it back, and DataHub does not fit
next to vLLM on 6 nodes. The Coordinator run is over by then, so vLLM may give way.

1. DataHub up, and wait until GMS is Ready (3–5 min; a push before that fails at publish and rolls back):
   ```bash
   kubectl --context $CTX -n ewallet-agents scale deploy vllm-primary --replicas=0      # frees 2 CPU / 6 GiB
   kubectl --context $CTX -n ewallet-datahub scale deploy,sts --all --replicas=1
   kubectl --context $CTX -n ewallet-datahub rollout status deploy/datahub-gms --timeout=15m
   ```
2. **One-time:** the job was last built from the retired branch `feature/edai2-rag-v2`, and Jenkins polls the
   branch of the last build. Click *Build Now* on `edai2-rag-v2` once; from then on it polls `main`. This
   build already ingests (its previous successful commit is on the old branch) and is a valid full run.
3. Evidence run: a comment change in `Jenkinsfile.rag` pushed to `main` (*Started by an SCM change*). What to
   accept and what to capture: [RAG_V2_EVIDENCE_RUNBOOK.md](llm_agent/RAG_V2_EVIDENCE_RUNBOOK.md) §2–§4,
   screenshot names in its §9.
4. Afterwards: DataHub back to 0 and vLLM back to 1 (section 2, *Capacity*).

### 4.5 After the run

* Record the three build numbers, `main` SHA and the released digests in the evidence folder (`notes.txt`).
* Leave GKE awake only as long as needed; before sleep run `streaming_release.sh stop` (section 2).
