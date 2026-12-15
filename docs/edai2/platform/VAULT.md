# Centralized secret management with HashiCorp Vault and External Secrets Operator

E-Wallet keeps its application credentials in a single HashiCorp Vault. The External Secrets Operator
(ESO) copies each credential into the namespace that uses it, as an ordinary Kubernetes Secret, through
one shared ClusterSecretStore. Applications keep reading Secrets exactly as before: no pod holds a Vault
token, address or CA. Vault unseals itself through Google Cloud KMS, so a restart, a node drain or a
cluster wake needs no human step.

This report describes the current implementation (called *Vault V2* in the repository), how it works,
and what was observed when it ran on the real GKE cluster. Operating procedures are in the
[deployment and migration runbook](../../runbooks/edai2/VAULT_ESO_RUNBOOK.md) and the
[GKE rehearsal runbook](../../runbooks/edai2/VAULT_GKE_REHEARSAL.md).

## Current state

| | |
|---|---|
| **Implemented in source** | Vault server configuration, KV and authentication bootstrap, policies, the Cloud KMS Terraform module, the ESO installation, one ClusterSecretStore, three ExternalSecrets, opt-in consumer overlays, an administration CLI, preflight checks and a rehearsal driver |
| **Verified on real GKE** | Campaign A2, `vault-rehearsal-20261128T094830Z` (2026-11-28), with **synthetic** credentials: Cloud KMS auto-unseal, ESO synchronization, the real Feature API image end to end, negative tests, rotation, rollback, a persistent-volume recovery, a full GKE sleep and wake, and a clean removal ([acceptance report](../../evidence/edai2/vault/gke_rehearsal_vault-rehearsal-20261128T094830Z/README.md)) |
| **Current GKE state** | Vault and ESO are **not** running. A2 removed them and their disks, and the cluster is asleep at 0 nodes. The Cloud KMS key ring, key, service account and IAM bindings remain provisioned |
| **Not yet executed** | **Campaign B, the production credential migration.** No production credential is stored in Vault and no production workload reads a Vault-managed Secret ([plan](../../runbooks/edai2/VAULT_GKE_ACCEPTANCE_CAMPAIGN.md)) |

## Scope

Vault V2 manages three credentials. Each is one Vault record, read by one or more consumers:

| Vault record (mount `ewallet`, KV v2) | Kubernetes Secret written by ESO | Consumers |
|---|---|---|
| `ml-platform/feast-online-redis#connection_string` | `ml-platform/feast-online-redis-vault` | Feature API, Fraud API |
| `agent-platform/vllm-api-key#api-key` | `ewallet-agents/vllm-api-key-vault` | vLLM (server side), agentgateway (towards vLLM) |
| `agent-platform/agentgateway-client-key#api-key` | `ewallet-agents/agentgateway-client-key-vault` | agentgateway validator, ModelConfig `ewallet-global-llm` and the agents that use it |

The Feature API and the Fraud API read the same Feast Redis credential, so they share one record instead
of two copies.

**Deliberately kept outside Vault:**

- the Redis server password itself (`feature-store/redis`);
- MLflow, Grafana and Jenkins credentials;
- the edge gateway's basic-auth;
- the Coordinator idempotency Redis;
- all MCP credentials.

The MCP credentials are generated per release by
[`g3_mcp_credentials.py`](../../../ops/llm_agent/g3_mcp_credentials.py), and that release-scoped lifecycle
is their rotation mechanism. Moving them into Vault would override it, so they stay Kubernetes-only.

## Architecture

```mermaid
flowchart TB
  subgraph GCP["Google Cloud (Terraform module vault_kms)"]
    KMS["Cloud KMS key<br/>ewallet-vault/vault-unseal"]
    GSA["Service account<br/>ewallet-vault-unseal"]
    GSA -- "encrypterDecrypter + viewer<br/>(on the key only)" --> KMS
  end
  subgraph VNS["namespace ewallet-vault"]
    V["Vault 2.0.4, 1 replica<br/>KV v2 'ewallet' · Kubernetes auth · audit device"]
    D[("PD 5 Gi: Raft data")]
    A[("PD 1 Gi: audit log")]
    V --- D
    V --- A
  end
  V -- "Workload Identity<br/>(KSA ewallet-vault/vault)" --> GSA
  subgraph ENS["namespace external-secrets"]
    ESO["ESO 2.14.0 controller"]
    R["ServiceAccount eso-vault-reader<br/>(identity only)"]
  end
  CSS{{"ClusterSecretStore ewallet-vault<br/>namespaces: ml-platform, ewallet-agents"}}
  ESO -- "HTTPS :8200, TLS verified with vault-ca<br/>login: role eso-ewallet-reader as eso-vault-reader" --> V
  ESO --> CSS
  subgraph ML["namespace ml-platform"]
    ES1["ExternalSecret feast-online-redis"] --> S1["Secret feast-online-redis-vault"]
    S1 --> FA["Feature API"]
    S1 --> FR["Fraud API"]
  end
  subgraph AG["namespace ewallet-agents"]
    ES2["ExternalSecret vllm-api-key"] --> S2["Secret vllm-api-key-vault"]
    ES3["ExternalSecret agentgateway-client-key"] --> S3["Secret agentgateway-client-key-vault"]
    S2 --> VL["vLLM, agentgateway backend"]
    S3 --> GW["agentgateway validator, ModelConfig"]
  end
  CSS --> ES1
  CSS --> ES2
  CSS --> ES3
```

Three trust boundaries:

- **Vault and ESO.** ESO verifies Vault's certificate against the published CA. Vault verifies the
  reader's ServiceAccount token through the Kubernetes TokenReview API and maps it to exactly one role,
  matching name, namespace and audience.
- **ESO and the namespaces.** An ExternalSecret may use the store only from a listed namespace. ESO writes
  only the target Secret named by the ExternalSecret, in the ExternalSecret's own namespace.
- **Applications and Secrets.** An application sees an ordinary Secret. It never connects to Vault.

### Design decisions

| Decision | Reason and trade-off |
|---|---|
| Vault 2.0.4 from the official chart `vault-0.34.1`, image pinned by digest, one replica with integrated Raft storage | One secret store for the platform. A 3-node Raft cluster would triple the cost of a lab that sleeps most of the day; the price is no high availability (*Limitations*) |
| KV version 2 | Every write is a new version with metadata, so a rotation can be inspected and reverted. The reader policy grants `read` on `data/` only, never `metadata/` |
| Cloud KMS auto-unseal (`seal "gcpckms"`) through Workload Identity | Vault decrypts its root key with a KMS key at every start, so a wake needs no operator. No service-account key file exists. The cost is a hard dependency on KMS and its IAM at every start |
| Kubernetes authentication with a single reader role | ESO proves its identity with a short-lived, audience-bound ServiceAccount token; Vault issues a 5-minute token with one read-only policy |
| ESO instead of the Vault Agent Injector or the CSI driver | Workloads already consume `secretKeyRef`. ESO needs no sidecar, no mutating webhook in the pod path and no application change |
| One ClusterSecretStore with an exact namespace list | One provider configuration, one CA reference and one reader identity. A new consumer needs one ExternalSecret. The trade-off is that both trusted namespaces share one reader (*Security architecture*) |
| New target Secret names (`*-vault`), original Secrets never adopted | Each original Secret remains untouched, so a rollback only switches the reference back |
| Opt-in consumer overlays | A consumer moves to Vault only through an explicit Helm overlay or patch, never by changing the chart defaults |

## Cloud KMS auto-unseal and Workload Identity

**Infrastructure.** The Terraform module [`vault_kms`](../../../infra/terraform/gcp/modules/vault_kms/main.tf)
creates seven resources when `enable_vault_kms` is true:

- the Cloud KMS API;
- key ring `ewallet-vault` and key `vault-unseal` in `asia-southeast1`: a software key with no scheduled
  rotation, protected by `prevent_destroy` and `deletion_policy = "PREVENT"`;
- service account `ewallet-vault-unseal`;
- two key-scoped, non-authoritative IAM members on the key: `cryptoKeyEncrypterDecrypter` and `viewer`
  (the seal needs `cryptoKeys.get` at start-up);
- one `workloadIdentityUser` member for `serviceAccount:<project>.svc.id.goog[ewallet-vault/vault]`.

The module has no dependency on the GKE or Workload Identity modules, so a plan targeted at it cannot pull
in the node pool. The plan guard [`vault_kms_terraform.py`](../../../ops/gcp/vault_kms_terraform.py)
accepts only a plan with exactly those creates, and [`kms_preflight.py`](../../../scripts/vault/kms_preflight.py)
checks the live resources read-only. The resources were created on 2026-11-25
([provisioning record](../../evidence/edai2/vault/p4b3r2_kms_completion_20261125/README.md)).

**Vault configuration.** [`values-gke.yaml`](../../../infra/kubernetes/vault/values-gke.yaml) carries:

- the seal stanza `seal "gcpckms" { project, region, key_ring = "ewallet-vault", crypto_key = "vault-unseal" }`;
- no `credentials` parameter: Application Default Credentials come from the GKE metadata server, through
  the annotation `iam.gke.io/gcp-service-account` on the chart's ServiceAccount `ewallet-vault/vault`.

[`values-local.yaml`](../../../infra/kubernetes/vault/values-local.yaml) is identical except for the
seal. On kind, a throwaway transit "unsealer" Vault ([`unsealer.py`](../../../scripts/vault/rehearsal/unsealer.py))
stands in for KMS, and every result there is labelled `SIMULATED_AUTO_UNSEAL`.

**Initialization and recovery keys.**
[`ops/vault/cli.py init`](../../../ops/vault/cli.py) reads the seal type first:

- Under auto-unseal it creates **3 recovery keys with threshold 2**. The key file is created exclusively
  with mode 0600 outside the repository and held open *before* Vault is asked to initialize, then forced
  to disk.
- A lost answer or a failed write is reported as `vault_initialised_keys_not_stored` or
  `vault_init_outcome_unknown`. The procedure is then to stop and never initialize again.
- Recovery keys **cannot unseal** Vault: `unseal` refuses on an auto-unsealed Vault and submits nothing.
  They only authorize root generation, together with the `vault-admin` login.

**Readiness means unsealed.** The readiness probe calls `/v1/sys/health?standbyok=true&uninitcode=204`:

- an uninitialized Vault is Ready, so the bootstrap can proceed;
- an initialized but sealed Vault answers 503 and is NotReady.

A failed auto-unseal (KMS unreachable, IAM removed, key version disabled) is therefore visible as a pod that
is not Ready, and the Service sends ESO nowhere.

**Observed on GKE.** Vault reported `seal_type: gcpckms`, `sealed: false` and no manual unseal in four
situations:

- right after initialization;
- after a pod restart;
- after its volumes were released and rebound;
- after a full GKE sleep and wake, on new nodes.

A manual `unseal` was refused with 0 keys submitted.

![Cloud KMS auto-unseal records on GKE](../../evidence/edai2/vault/gke_rehearsal_vault-rehearsal-20261128T094830Z/screenshots/a2-v2-kms-auto-unseal.png)

*Figure 1. Campaign A2, after the rehearsal phases (terminal, `jq` over the driver's `results.jsonl`).
Every auto-unseal record shows `seal_type: gcpckms`, `sealed: false`, `manual_unseal: none` and the label
`KMS_GKE`. The restart record carries no seal type in its JSON; its phase checked the seal type before
writing it. This establishes the normal unseal path on real GKE. It does not show Vault's behaviour when
KMS is unavailable, which was not provoked on GKE.*

## Vault server

**Storage and TLS.**

- Integrated Raft storage on a 5 Gi Persistent Disk (`data-vault-0`) and a file audit device on its own
  1 Gi disk (`audit-vault-0`), both `standard-rwo`.
- The listener accepts TLS 1.2 or later only, with a certificate from a namespace-scoped cert-manager CA
  ([`certificate.yaml`](../../../infra/kubernetes/vault/certificate.yaml)). The certificate names
  `vault.ewallet-vault.svc.cluster.local` and the Raft peer address.
- The UI, the agent injector and the CSI provider are disabled. The Services are ClusterIP only.
- No PodDisruptionBudget: with one replica the chart's budget would block every drain without protecting
  availability. A drain restarts Vault, and it unseals itself.

**Bootstrap.** `ops/vault/cli.py configure` applies
[`bootstrap.json`](../../../infra/kubernetes/vault/bootstrap.json) through
`apply_bootstrap` in [`admin.py`](../../../ops/vault/admin.py):

- the audit device;
- the KV v2 mount `ewallet`;
- Kubernetes authentication, with token audience `vault`;
- three policies and two roles:

| Role or token | Bound identity | Policy | Allowed |
|---|---|---|---|
| role `eso-ewallet-reader` | `external-secrets/eso-vault-reader`, audience `vault` | [`eso-ewallet-reader.hcl`](../../../infra/kubernetes/vault/policies/eso-ewallet-reader.hcl) | `read` on `ewallet/data/ml-platform/*` and `ewallet/data/agent-platform/*`; token `lookup-self` and `revoke-self`. No list, no metadata, no write, no `sys/`. Token TTL 5 min (max 15), no default policy |
| role `vault-admin` | `ewallet-vault/vault-admin` ([ServiceAccount](../../../infra/kubernetes/vault/admin-serviceaccount.yaml)) | [`root-generation.hcl`](../../../infra/kubernetes/vault/policies/root-generation.hcl) | start, read, cancel and feed a root-generation attempt. Nothing else. TTL 15 min |
| orphan operator token | none | [`secret-operator.hcl`](../../../infra/kubernetes/vault/policies/secret-operator.hcl) | create and update values and read metadata under the two prefixes; never read a value. 720 h, not renewable |

**Token lifecycle.**

- The initial root token applies the bootstrap and creates the operator token, and is then revoked
  (`retire-root`).
- Later administrative changes need a temporary root. That requires both the `vault-admin` login and 2 of
  the 3 recovery keys, and the token is revoked after use.
- Root generation stays authenticated: the Vault 2.0 default, with no `enable_unauthenticated_access`.
- Routine operation needs no root.
- Values are written only from stdin (`put --stdin`). Every comparison
  ([`shadow_compare.sh`](../../../scripts/vault/shadow_compare.sh)) prints a status, never a value.

## Credential delivery with ESO

**Installation.** [`values.yaml`](../../../infra/kubernetes/external-secrets/values.yaml) installs the
official chart `external-secrets 2.14.0`, with all images pinned by digest, in a restricted Pod Security
namespace.

- ClusterSecretStores are processed.
- ClusterExternalSecret, PushSecret and ClusterPushSecret are disabled. Nobody can fan a Secret out to
  every namespace, and ESO never writes to Vault.

**The store.** [`cluster-secret-store.yaml`](../../../infra/kubernetes/external-secrets/cluster-secret-store.yaml)
defines:

- ClusterSecretStore `ewallet-vault`, with server `https://vault.ewallet-vault.svc.cluster.local:8200`,
  mount `ewallet` and KV `v2`;
- `conditions.namespaces: [ml-platform, ewallet-agents]`;
- the CA, from ConfigMap `external-secrets/vault-ca`;
- Kubernetes authentication as `eso-vault-reader`, with audience `vault`.

`eso-vault-reader` is an identity only: no pod runs as it, it has no RBAC and it mounts no token. For
each synchronization, the controller:

1. requests a short-lived token for the reader;
2. logs in to `eso-ewallet-reader`;
3. reads the mapped key;
4. writes the target Secret;
5. revokes its Vault token.

The CA is published by [`publish_ca.sh`](../../../scripts/vault/publish_ca.sh). It copies only `ca.crt`
from `ewallet-vault/vault-ca`, and refuses to overwrite a ConfigMap it did not create.

**ExternalSecrets.** [`ml-platform.yaml`](../../../infra/kubernetes/external-secrets/ml-platform.yaml)
and [`ewallet-agents.yaml`](../../../infra/kubernetes/external-secrets/ewallet-agents.yaml) map the three
records in *Scope*. Each uses:

- `refreshInterval: 1h`;
- `creationPolicy: Owner` on a new name: ESO owns the target, and deleting the ExternalSecret deletes it;
- `deletionPolicy: Retain`: if the Vault entry disappears, the last good value is kept.

**Consumers.** Every switch is opt-in and changes only a Secret name:

- **Feature API:** [`values-vault-eso.yaml`](../../../infra/helm/ewallet-serving/values-vault-eso.yaml)
  sets `featureApi.redisSecret.name: feast-online-redis-vault`.
- **Fraud API:** the strategic-merge patch
  [`fraud-api-eso.patch.yaml`](../../../infra/kubernetes/fraud-serving/fraud-api-eso.patch.yaml)
  changes only that one environment reference.
- **Agent Platform:** [`values-vault-eso.yaml`](../../../infra/helm/llm-agent-platform/values-vault-eso.yaml)
  moves `vllm.apiKeySecret`, `agentgateway.clientKeySecret` and `modelConfig.apiKeySecret` in **one** Helm
  upgrade. A client and its validator therefore never disagree.

Each switch is made only after `shadow_compare.sh` reports `SHADOW_MATCH`, so the value the consumer reads
does not change at the moment of the switch.

The repository still contains an older direct loader (`featureApi.vault` and
[`ai_platform/inference/vault.py`](../../../ai_platform/inference/vault.py)). It stays disabled: the
current bootstrap defines no application roles, so a pod cannot log in to Vault.

**Observed on GKE.** Campaign A2 used a twin of the store, `ewallet-vault-rehearsal`. It has the same
reader identity, limited to the temporary rehearsal namespaces and to a narrower role
([`eso-vault-rehearsal.hcl`](../../../scripts/vault/rehearsal/eso-vault-rehearsal.hcl)) that reads only
three synthetic records.

- The store became `True Valid`.
- ESO's three Deployments were available, with 25 CRDs.
- The ExternalSecrets became `SecretSynced`, with each value equal to Vault's by hash prefix.
- A `redis-cli` consumer authenticated with the ESO-written connection string.

![Vault, ESO and the rehearsal workloads on GKE](../../evidence/edai2/vault/gke_rehearsal_vault-rehearsal-20261128T094830Z/screenshots/a2-v1-vault-eso-gke.png)

*Figure 2. Campaign A2, after the rehearsal phases (terminal, `kubectl get` on `ewallet-dev`). StatefulSet
`vault` 1/1, the three ESO Deployments 1/1, and the rehearsal's Feature API and Redis 1/1. These are
temporary rehearsal workloads, later removed; production namespaces were not involved.*

**Feature API end to end.** The real Feature API image ran as release `rehearsal-serving`:

1. It started on its original Secret.
2. It was switched to the ESO-written Secret with the same `--reuse-values` overlay upgrade that production
   would use.
3. It was rolled back and upgraded again.

Seven lookups returned HTTP 200 with 31 features (`BASELINE_OK`): baseline, after the switch, after the
rollback, after the re-upgrade, after a credential rotation, after the volume recovery, and after the GKE
wake.

![ESO synchronization and Feature API lookups](../../evidence/edai2/vault/gke_rehearsal_vault-rehearsal-20261128T094830Z/screenshots/a2-v3-eso-sync-feature-api.png)

*Figure 3. Campaign A2 (terminal). ExternalSecret `feast-online-redis` is `SecretSynced` through
`ewallet-vault-rehearsal`; the lookup records show `class: BASELINE_OK`, HTTP 200 and 31 features. Lookup
records keep their verdict in `class`, so their `result` field is empty. The consumer is the real Feature
API image reading a synthetic credential, not the production deployment.*

## Security architecture

**Namespace and path boundaries.** Three independent controls decide who can obtain which value:

1. **The store's condition** lists exactly `ml-platform` and `ewallet-agents`, by name. A label selector
   would let anyone who may label a namespace join. `ewallet-sandbox`, `ewallet-ci`, `ewallet-ingress` and
   `ewallet-mcp` are excluded.
2. **The reader policy** limits the readable paths to two prefixes.
3. **Kubernetes RBAC** decides who may create ExternalSecrets in the two namespaces.

The condition does not limit which path an allowed ExternalSecret requests. Because one reader serves both
trusted namespaces, an ExternalSecret in `ml-platform` could request an `agent-platform/` value. This is
an accepted consequence of the shared-reader design; the earlier per-namespace readers prevented it, at
the cost of one store, role and policy per namespace.

**Network.** [`network-policy.yaml`](../../../infra/kubernetes/vault/network-policy.yaml) denies ingress
to Vault except from the ESO controller pods on port 8200. Egress stays open for TokenReview, the GKE
metadata server and Cloud KMS.

**Tested rejections on GKE.** Each case below failed for its own reason and left no target Secret:

| Attempt | Rejected as |
|---|---|
| a path outside the reader's policy | `vault-permission-denied` |
| a key that does not exist | `vault-key-missing` |
| a ServiceAccount not bound to the role | `service-account-not-bound-to-role` |
| a same-named reader in a consumer namespace | `role-bound-to-other-namespace` |
| a store using the wrong token audience | `token-audience-rejected` (store `InvalidProviderConfig`) |
| a store trusting another CA | `tls-untrusted-ca` |
| a namespace outside the store's condition | `store-not-allowed-in-namespace` |
| a non-ESO pod connecting to Vault | blocked by NetworkPolicy; the same pod reached Redis |

The reader's own token read its permitted path (HTTP 200) and received 403 for listing, metadata, writes and
`sys/` paths. After configuration:

- the retired root token was rejected (403);
- the operator token could not delete an auth role (403);
- a client trusting the wrong CA was refused.

In the recovery-key ceremony, one key was insufficient and a forged share was rejected (HTTP 400). Two
genuine keys and the `vault-admin` login generated a root token, which was used and then rejected after
retirement (403).

**Accepted lab risk.** The CI identity holds `roles/container.developer`, which includes
`container.serviceAccounts.createToken`. CI, cluster administrators and the ESO controller can therefore
request tokens for `eso-vault-reader` or `vault-admin`. This is accepted for the lab and is not an isolation
boundary.

**Recovery material.** With a single owner, the three recovery keys sit in one file on the owner's
offline media. A retained Vault disk is unreadable without the KMS key, so the key is never disabled or
destroyed.

## Persistence, rotation and recovery

**Rotation.**

- `put` writes version N+1 and keeps older versions.
- ESO updates the target within an hour, or at once after a `force-sync` annotation.
- Consumers read at start-up, so a restart completes the rotation.

On GKE the rehearsal proved this in both directions:

1. A deliberately wrong version 2 reached the consumer, which then failed authentication.
2. Version 3 restored it.
3. A real rotation followed. The synthetic Redis server's password was changed with `CONFIG SET` (data
   kept) and written as version 4.
4. ESO reconciled, the consumer worked with the new credential, the retired one was refused, and the
   Feature API returned `BASELINE_OK` after a restart.

**Rollback.** Every consumer rollback is a reference switch: a Helm rollback or `rollout undo` back to
the untouched original Secret. On GKE, the Feature API's Helm rollback and re-upgrade kept `BASELINE_OK`.

**Volume retention.**

1. Before any risky step, both Vault volumes are switched from `Delete` to `Retain`.
2. In the rehearsal, both claims were then deleted on purpose. The PVs became `Released` while the disks
   stayed.
3. The runbook's recovery cleared the claim references and recreated the PVCs by volume name.
4. Vault came back initialized and auto-unsealed, with KV version 4, a fresh ESO reconciliation and a
   working consumer.

The cleanup later reset the reclaim policy to `Delete` for exactly the recorded volumes.

**Sleep and wake.**

1. The cluster was put to sleep with Vault installed, after recording a recovery manifest that included the
   rehearsal workloads.
2. While asleep, both Vault disks stayed `READY` and unattached.
3. After the wake, each claim was bound again to the same PV and the same Compute Engine disk recorded at
   installation.
4. Vault unsealed itself through Cloud KMS, KV version 4 was intact, ESO reconciled, and the Feature API
   lookup returned `BASELINE_OK`.

![Vault disks retained while GKE is asleep](../../evidence/edai2/vault/gke_rehearsal_vault-rehearsal-20261128T094830Z/screenshots/a2-v4-vault-disks-asleep.png)

*Figure 4. Campaign A2, cluster asleep at 0 nodes (Google Cloud Console, Compute Engine › Disks). 18 disks:
the 16 production disks plus the two Vault disks, selected (`pvc-23d01472…` 1 GB, audit; `pvc-ea76b2eb…`
5 GB, data), none in use. This is the state between the two wakes, which cannot be recreated afterwards.*

![Vault recovered after the GKE wake](../../evidence/edai2/vault/gke_rehearsal_vault-rehearsal-20261128T094830Z/screenshots/a2-v5-recovery-after-wake.png)

*Figure 5. Campaign A2, after the second wake (terminal). `vault-after-wake` reports `initialized: true`,
`seal_type: gcpckms` (expected `gcpckms`), `sealed: false` and `manual_unseal: none`. `lookup-after-wake`
returns `BASELINE_OK` with 31 features, and `data-survived` passes. One single-replica Vault survived a
node-pool replacement; this is recovery, not high availability.*

**Cleanup by recorded identity.** The rehearsal driver records each volume's claim, PV and disk at
installation (`volumes.json`). Its cleanup:

1. refuses any namespace without the campaign label;
2. checks the claim to PV to disk chain against that record;
3. deletes exactly those objects;
4. counts a disk as deleted only on an HTTP 404 naming that exact disk. Any other error is `unknown` and
   fails.

![Production disks after cleanup](../../evidence/edai2/vault/gke_rehearsal_vault-rehearsal-20261128T094830Z/screenshots/a2-v6-clean-and-asleep.png)

*Figure 6. Campaign A2, after the cleanup and the final sleep (Compute Engine › Disks). 16 of 16 disks, all
production, none in use; both Vault disks are gone. The screenshot shows the disk list only. The 404
results for both recorded disk IDs and the 0-node state are in the
[acceptance report](../../evidence/edai2/vault/gke_rehearsal_vault-rehearsal-20261128T094830Z/README.md).*

## Runtime verification

**Campaign A2 on GKE.** The run used the cluster `ewallet-dev` (`asia-southeast1-b`, GKE 1.36.4), synthetic
credentials and six owner-approved blocks. The driver wrote 112 records with no failure.

The first attempt, a 2-node partial wake, stopped at its own safety check: the wake profile held the
KServe webhook server at zero while its fail-closed pod webhook stayed registered. The cluster was put back
to sleep, and the campaign completed with the standard 5-node procedure.

Production was compared with its baseline four times. Each comparison covered:

- Helm release revisions;
- the original Redis Secret;
- the Feature API image and Secret reference;
- the LoadBalancer Services;
- the edge gateway's Service type.

All four were unchanged. The cluster ended asleep at 0 nodes, with the 16 production disks unchanged and a
fresh recovery manifest equal to the platform's. The
[acceptance report](../../evidence/edai2/vault/gke_rehearsal_vault-rehearsal-20261128T094830Z/README.md)
has the block timeline, approvals, published results and cost estimate.

**kind.** The same driver ran the full campaign on kind with the transit stand-in seal
([`rehearsal_v2_kind_vault-rehearsal-20261125T074917Z`](../../evidence/edai2/vault/rehearsal_v2_kind_vault-rehearsal-20261125T074917Z/README.md),
129 records, no failure). The kind run additionally covers two kind-only phases:

- **the Agent Platform keys**, with the real agentgateway and vLLM images: 200 with the Vault-delivered
  client key; 401 for wrong, missing or backend keys; a coordinated restart for rotation;
- **the seal-unreachable drill**: Vault never opens its listener, exits after about 110 s and recovers by
  itself when the seal returns, while synchronized Secrets and consumers keep working.

Five interrupted runs and one interrupted cleanup
([`rehearsal_v2_faults_kind_20261125`](../../evidence/edai2/vault/rehearsal_v2_faults_kind_20261125/README.md))
show that a stopped run refuses its normal phases and cleans up from its exact volume state.

**Static tests.**

- [`test_vault_eso.py`](../../../tests/ops/test_vault_eso.py) pins the store, the policies, the rendered
  controller flags, the overlays and the untouched MCP Secrets.
- `test_vault_tools.py` covers the CLI, recovery keys and seal handling.
- `test_vault_rehearsal.py` covers driver safety, cleanup and the runbook blocks.
- `test_vault_kms_terraform.py` and `test_vault_kms_preflight.py` cover the KMS module, its plan guard and
  the KMS preflight.

## Limitations

- **Single replica.** While Vault is down, no new value is delivered; Secrets already synchronized keep
  working.
- **KMS dependency.** A disabled key version, a removed IAM binding or a KMS outage keeps Vault sealed at
  its next start. This behaviour is verified on kind only.
- **Shared reader.** One reader can read both prefixes for both trusted namespaces.
- **Delayed delivery.** The refresh interval is one hour, so rotations use `force-sync` and a restart.
- **ESO's privileges.** ESO is trusted to mint tokens for the reader identity and to write Secrets in the
  listed namespaces.
- **Not verified on GKE:**
  - the committed store `ewallet-vault` with production consumers;
  - the Agent Platform keys through Vault;
  - Vault's behaviour while KMS is unreachable.
- **Production migration (Campaign B) has not run.** The production Feature API, Fraud API and Agent
  Platform still read their original Secrets.
- **Footprint.** Vault and ESO add about 140m CPU and 384 MiB memory in requests and 6 GiB of Persistent
  Disk. The KMS key costs about US$0.06 a month per active version, including while the cluster sleeps.

## Operations

| Task | Where |
|---|---|
| Deploy, seed, switch consumers, rotate, roll back, administer tokens | [VAULT_ESO_RUNBOOK.md](../../runbooks/edai2/VAULT_ESO_RUNBOOK.md) |
| Rehearse on GKE or kind with synthetic credentials | [VAULT_GKE_REHEARSAL.md](../../runbooks/edai2/VAULT_GKE_REHEARSAL.md), driver [`gke_rehearsal.sh`](../../../scripts/vault/gke_rehearsal.sh) |
| Migrate production credentials (Campaign B, pending) | [VAULT_GKE_ACCEPTANCE_CAMPAIGN.md](../../runbooks/edai2/VAULT_GKE_ACCEPTANCE_CAMPAIGN.md) |
| Read-only checks before any change | [`gke_preflight.py`](../../../scripts/vault/gke_preflight.py), [`kms_preflight.py`](../../../scripts/vault/kms_preflight.py) |
| Cluster wake and sleep | [`cloud_lab.py`](../../../ops/gcp/cloud_lab.py), [CLOUD_LAB_RUNBOOK.md](../../runbooks/edai2/CLOUD_LAB_RUNBOOK.md) |
