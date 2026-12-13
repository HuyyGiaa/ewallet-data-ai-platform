# CI/CD runbook: push to main → test → build → deploy (RAG, Streaming, Agents, Coordinator)

Rubric rows 34 (MCP servers + data Specialists), 35 (Coordinator, system prompt from Prompt Management) and
36 (streaming feature jobs to the offline and online store), with RAG as the template. Each part has one
Jenkins job that polls `main`, runs a few tests, builds its images with Cloud Build, deploys them to GKE by
digest, verifies the result and rolls back on failure. There is no manual step and no approval gate.

| Job | Jenkinsfile | Runs when these change | Verify | Rollback |
|---|---|---|---|---|
| `edai2-streaming` | `Jenkinsfile.streaming` | `data_platform/streaming/`, `configs/streaming/`, Flink/sinks Dockerfiles | Writer back in its consumer group; both Flink jobs RUNNING, restored from this release's savepoint, with a completed checkpoint | previous image, same savepoints |
| `edai2-agents` | `Jenkinsfile.agents` | MCP tools, Specialists, BYO runtime, chart | one A2A task per Specialist with pinned known answers (`fraud_probability`, `psi`) | Specialists' previous image, `helm rollback llm-agent-mcp` |
| `edai2-coordinator` | `Jenkinsfile.coordinator` | Coordinator code, chart, **or a new `production` prompt in Langfuse** (checked every 15 min) | one natural-language fraud request through the A2A Gateway, judged by `replay_verdict e2e nl-fraud` | `helm rollback llm-agent` + previous prompt ConfigMap |
| `edai2-rag-v2` | `Jenkinsfile.rag` | RAG code and corpus | see `RAG_V2_RUNBOOK.md` | see there |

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

* **Code change:** push to `main`. Within 2 minutes each job whose files changed starts by itself; the others
  record `changed: false` and stop after the change detection stage.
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
The previous revision and images are always the first `previous:` line of the release log.

## 4. Evidence for the report

See section 5 (filled after the first GKE run): screenshots and files per part.
