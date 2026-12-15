# Platform Infrastructure and Security

This report covers:

- how the cloud infrastructure is provisioned with Terraform;
- how access to the cluster and its services is controlled;
- how secrets are handled;
- how traffic inside the cluster is restricted.

Public access through the external gateway is described in its own reports ([External Gateway](../gateway/EXTERNAL_GATEWAY_ARCHITECTURE.md)). This report closes with the parts of the design that are not yet built.

## 1. Infrastructure as code (Terraform)

All GCP resources are declared with Terraform under [`infra/terraform/gcp/`](../../../infra/terraform/gcp). The code is split by service, so each concern can be reviewed and planned on its own:

| Directory | Purpose |
|---|---|
| `bootstrap/` | Remote state bucket (versioning, uniform bucket-level access, public access prevention) |
| `environments/dev/` | The development environment root module that composes the service modules |
| `modules/project_services` | Required Google APIs |
| `modules/network` | VPC, subnetwork, firewall |
| `modules/gke` | GKE cluster and CPU node pool |
| `modules/iam`, `modules/workload_identity` | Service accounts, project IAM, Workload Identity bindings |
| `modules/storage` | Data and CI build buckets |
| `modules/artifact_registry` | Container image repository |
| `modules/dataproc` | Dataproc Serverless prerequisites for the Spark jobs |
| `modules/cicd_build` | Cloud Build service account and permissions |
| `modules/jenkins_vm` | Optional VM for Jenkins (Jenkins currently runs on GKE instead) |

**GKE module safeguards.** The module ([`modules/gke/main.tf`](../../../infra/terraform/gcp/modules/gke/main.tf)) enables Workload Identity and a master authorized-networks list. It contains validation rules that reject an empty list and reject `0.0.0.0/0`, so the control plane can never be exposed publicly by mistake.

**Execution record.** The foundation provisioning record ([`r2_terraform_plan.json`](../../evidence/cloud/r2_terraform_plan.json), source `02fffb2`):

| Step | Result |
|---|---|
| Bootstrap | Applied: the state bucket |
| First environment apply | 42 resources created. 3 Workload Identity bindings failed, because the GKE identity pool did not exist before the cluster |
| Recovery plan | 1 create, 42 unchanged; the next plan showed no changes |
| Foundation state | 43 managed resources: 13 enabled services, 6 service accounts, 17 IAM bindings (project, bucket and service-account), the network, subnetwork and firewall, the Artifact Registry repository, 2 buckets, and the Dataproc prerequisites |
| GKE | The cluster module is guarded by `enable_gke` (off by default, for cost). After it was enabled, the environment outputs report `gke_cluster_name = ewallet-dev` (read-only output capture, 2026-10-29). The output is null while GKE is disabled ([`outputs.tf`](../../../infra/terraform/gcp/environments/dev/outputs.tf)), so this confirms the cluster is managed by the `gke` module |

Neither the plan binary nor any credentials are stored. The runbook is [`docs/cloud/terraform_gcp_foundation.md`](../../cloud/terraform_gcp_foundation.md).

## 2. Access control

| Layer | Mechanism |
|---|---|
| Cluster control plane | Master authorized networks: two `/32` operator addresses |
| Operator access to UIs (Grafana, kagent, Agent Registry, Jenkins, Kubeflow, MLflow) | `kubectl port-forward` from an authorized network ([UI runbook](../../runbooks/edai2/UI_REPLAY.md)). Grafana, kagent UI, Agent Registry and the Feature API lookup can also be published temporarily through the [external gateway](../gateway/EXTERNAL_GATEWAY_ARCHITECTURE.md) (Istio, Basic Auth, rate limits, HTTPS), only during supervised campaigns; it is private and offline otherwise |
| Workload identity to GCP | Workload Identity: pods use Kubernetes service accounts mapped to GCP service accounts, so no key files exist |
| CI/CD | Jenkins deploys with one short-lived ServiceAccount token per job, each limited by namespace-scoped RBAC to the objects of its own part ([CI/CD architecture §6](../cicd/CICD_ARCHITECTURE.md#6-deploy-identities)) |
| LLM, MCP and A2A traffic | agentgateway with client keys, per-agent tool authorization and rate limits ([LLM Platform §3.2](../llm/LLM_PLATFORM.md#4-agentgateway), [Agent operations §11](../agents/AGENT_PLATFORM_OPERATIONS.md#11-gateway-security-policies)) |

## 3. In-cluster network security

**Mesh.** The agent namespaces run in Istio ambient mode, which provides mTLS and workload identities.

**Policies.** The Helm chart ([`templates/security.yaml`](../../../infra/helm/llm-agent-platform/templates/security.yaml), [`templates/cross-namespace.yaml`](../../../infra/helm/llm-agent-platform/templates/cross-namespace.yaml)) adds two layers:

- **NetworkPolicies** (Calico): default-deny plus explicit allows for each flow, for example agentgateway to vLLM, specialist to mcp-gateway and Alloy to Loki;
- **Istio AuthorizationPolicies**: a server accepts a request only from the expected service-account principal.

Egress to the Kubernetes API server is pinned to the exact API server addresses.

**Chart tests.** The chart tests verify these properties on every change:

- RBAC verbs;
- NetworkPolicy peers;
- the absence of `nodes/proxy`;
- digest-pinned images;
- non-root containers with no host access.

See [Testing §3.4](../testing/TESTING.md#34-chart-and-security-contracts).

## 4. Secret management

**Storage and injection.**

- Credentials (API keys, MCP service tokens, the Redis password, the Grafana admin password) are Kubernetes Secrets scoped to the namespace that uses them.
- They are injected as environment variables or files and never placed in images, Helm values or logs.

**Rotation.** Rotation follows a documented lifecycle ([`g3_credential_lifecycle.md`](https://github.com/HuyyGiaa/ewallet-data-ai-platform/blob/bd800075ed7055a58e626269b3f1d59997a8e53f/docs/llm_agent/g3_credential_lifecycle.md), removed from the tree, kept in Git history): a new key is issued, consumers roll, and the old key is revoked. The MCP negative tests confirm that a revoked token is rejected.

**Leak checks.**

- Log shipping redacts known secret patterns.
- A scan of the shipped logs found no credential values ([Observability §4](../observability/OBSERVABILITY.md#4-logs)).

## 5. Limitations and future work

- **External gateway.** Implemented with an Istio gateway and Gateway API, not NGINX, and accepted on GKE on 2026-11-24 ([architecture](../gateway/EXTERNAL_GATEWAY_ARCHITECTURE.md), [evidence](../gateway/EXTERNAL_GATEWAY_EVIDENCE.md)). It is public only during supervised campaigns; the Fraud API is not published.
- **Centralised secrets.** Vault is implemented and was verified on GKE with synthetic credentials (Campaign A2); the production migration has not run, and nothing of it is deployed today. See [Vault](VAULT.md).
- **Configuration management.** No Ansible playbooks exist. The only VM-oriented module (`jenkins_vm`) is unused, because Jenkins runs on GKE.
- **A/B experimentation.** Model, agent and LLM A/B are implemented and tested locally. None has run on GKE. See [ML](../mlops/ML_AB_DESIGN.md), Agent and [LLM](LLM_AB_DESIGN.md).
- **Evidence.** The Terraform run is documented by its recorded plan and apply results. No terminal or console screenshot of it was kept.
