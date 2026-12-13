# Jenkins on GKE (namespace `ewallet-ci`)

One internal Jenkins controller (configuration as code, no Ingress, no Docker socket). Four pipeline jobs poll
`main` of the public GitHub repository and deploy with no manual step, each only when its own files changed:

| Job | Jenkinsfile | Deploys | Release script | Identity (`rbac/`) |
|---|---|---|---|---|
| `edai2-rag-v2` | `Jenkinsfile.rag` | feature-rag MCP + RAG DAG | `scripts/ci/rag_release.sh` | `rag-v2-release.yaml` |
| `edai2-streaming` | `Jenkinsfile.streaming` | Feature Writer + Flink jobs (savepoints) | `scripts/ci/streaming_release.sh` | `streaming-release.yaml` |
| `edai2-agents` | `Jenkinsfile.agents` | MCP servers + 2 Specialists | `scripts/ci/agents_release.sh` | `agents-release.yaml` |
| `edai2-coordinator` | `Jenkinsfile.coordinator` | Coordinator + Langfuse prompt | `scripts/ci/coordinator_release.sh` | `coordinator-release.yaml` |

Images are built by Cloud Build (`scripts/ci/cloud_build.py`, identity `ewallet-jenkins` through Workload Identity)
and deployed by digest. The controller's own token may only mint a 1 h token for each release ServiceAccount.
Secrets: `jenkins-admin` (created by the operator) and the Langfuse API keys from Vault (ESO Secret
`langfuse-api-vault`, mounted at `/var/run/ewallet-ci/langfuse`). None are in Git.

`jenkins.yaml` is a template: render it with
`python3 -m scripts.ci.render_jenkins_runtime --controller-image <digest ref> --jenkins-gsa <email> --output <file>`.
Operations: `docs/runbooks/edai2/CICD_SIMPLE_RUNBOOK.md`.
