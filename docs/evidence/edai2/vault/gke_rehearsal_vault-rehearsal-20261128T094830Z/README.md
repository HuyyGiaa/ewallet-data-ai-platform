# Evidence: Vault V2 GKE Campaign A2 `vault-rehearsal-20261128T094830Z`

**Verdict: LIVE GKE PASS.** Vault V2 (Cloud KMS auto-unseal, one ClusterSecretStore, ESO) ran on the
real `ewallet-dev` cluster with **synthetic** secrets. It unsealed itself through Cloud KMS, survived
a GKE sleep and wake on its retained disks, fed the Feature API through ESO, and was removed without
a trace. The cluster ended asleep with the platform unchanged.

The first attempt, a 2-node partial wake, **failed at T1** and is kept below. The campaign finished
with the runbook's existing 5-node procedure (blocks 1–6), each block approved separately by the owner.

This is **not** Campaign B: no production credential moved to Vault, and no production workload
reads from Vault. The design is in [VAULT.md](../../../../edai2/platform/VAULT.md).

| | |
|---|---|
| Campaign | `vault-rehearsal-20261128T094830Z`, Campaign A2 (Vault V2, synthetic) |
| Date | 2026-11-28, read-only preflight 09:48 UTC, final sleep 12:12 UTC |
| Environment | GKE `ewallet-dev` (`asia-southeast1-b`, GKE 1.36.4-gke.2377000), project `ewallet-data-ai-platform-hg26`; `cpu-pool` e2-standard-4 |
| Software | Vault 2.0.4 (chart 0.34.1, pinned digest), External Secrets Operator 2.14.0, the real Feature API image (`…/fraud-api@sha256:dbaf8b70…`) in the rehearsal release `rehearsal-serving` |
| Source | branch `experiment/edai2-vault-clustersecretstore` at `4f29315b`; during the campaign only documentation files were modified locally |
| Driver | [`scripts/vault/gke_rehearsal.sh`](../../../../../scripts/vault/gke_rehearsal.sh) and [`ops/gcp/cloud_lab.py`](../../../../../ops/gcp/cloud_lab.py), run block by block from [VAULT_GKE_REHEARSAL.md](../../../../runbooks/edai2/VAULT_GKE_REHEARSAL.md) |
| Raw origin | the owner's local directory `~/ewallet-evidence/vault/vault-rehearsal-20261128T094830Z/` (94 files and its own `SHA256SUMS`); not modified |

Labels used below: **LIVE GKE PASS**, **LIVE GKE FAIL**, **OFFLINE PASS** (kind or tests only),
**NOT VERIFIED**, **DEFERRED**.

## 1. What A2 had to prove

Campaign A (2026-11-24) proved the V1 design on GKE with Shamir unseal. V2 changed three things that
only a real cluster can test:

- **Cloud KMS auto-unseal** (`gcpckms`) with Workload Identity and no key file;
- **one shared ClusterSecretStore** with one reader identity, instead of a store per namespace;
- **recovery keys** that authorise a root-generation ceremony but can never unseal.

A2 also had to show that Vault's data survives a GKE sleep, where the nodes disappear and the
disks are re-attached to new nodes, and that Vault comes back without anyone typing an unseal key.

## 2. Results at a glance

| Step | Result | What it showed |
|---|---|---|
| P0 read-only preflight | **LIVE GKE PASS** | billing open; KMS preflight 11/11; GKE preflight READY; manifest and disks as recorded |
| T1: 2-node partial wake | **LIVE GKE FAIL** | the `vault-a2` profile held the KServe webhook server at 0 (section 3) |
| T-F2: plain sleep | **LIVE GKE PASS** | back to 0 nodes, nothing installed, every disk kept |
| Block 1: full wake, 5 nodes | **LIVE GKE PASS** | 54 held workloads and 2 paused ScaledObjects restored; preflight PASS |
| Block 2: Vault, ESO, Feature API | **LIVE GKE PASS** | 12 phases, Cloud KMS auto-unseal, negative tests, rotation, `Retain` drill |
| Block 3: guarded sleep | **LIVE GKE PASS** | asleep with the two Vault disks kept |
| Block 4: full wake, after-wake | **LIVE GKE PASS** | same disks, unsealed by Cloud KMS, KV version 4, ESO and Feature API OK |
| Block 5: cleanup | **LIVE GKE PASS** | everything of the rehearsal deleted; both disks 404 |
| Block 6: final guarded sleep | **LIVE GKE PASS** | 0 nodes; fresh recovery manifest equal to the platform's |

The driver wrote **112 records with no FAIL** ([`results/results.jsonl`](results/results.jsonl)).
`denied` records are expected rejections. The block times and approvals are in
[`campaign-summary.json`](campaign-summary.json).

## 3. The T1 failure and the switch to 5 nodes

P5 had prepared a cheaper run on 2 nodes: the cloud-lab profile `vault-a2` woke only the rehearsal's
namespaces and held every other production workload at 0.

**What failed.** After the wake, `verify_partial` refused the cluster 10 times in a row:

> webhook `inferenceservice.kserve-webhook-server.pod-mutator` (MutatingWebhookConfiguration) fails
> closed and `kserve/kserve-webhook-server-service` has no ready endpoint

The profile held `kserve/kserve-controller-manager`, the server behind that webhook, at 0. The
gate did its job, so nothing was installed
([`01-t1-failure.json`](results/01-t1-failure.json),
[`01-t1-verify-partial.json`](results/01-t1-verify-partial.json),
[`01-t1-kserve-webhooks.json`](results/01-t1-kserve-webhooks.json)).
The webhook only matches pods labelled `serving.kserve.io/inferenceservice`, so the real risk was
small. The gate was still not bypassed.

**Why the profile was not just extended.** Adding the KServe controller was checked read-only first
([`01-t1-recovery-safety-check.json`](results/01-t1-recovery-safety-check.json)).
The cluster has two production InferenceServices with `minReplicas: 1` in raw-deployment mode
([`01-t1-inferenceservices.json`](results/01-t1-inferenceservices.json)). A running controller would
reconcile their predictors, which the profile was holding at 0. That cannot be prevented without
changing production objects, so the step was stopped before any change.

**Recovery.** T-F2 put the cluster back to sleep with a plain sleep (`SAFE_TO_SLEEP`, no guarded flag)
([`02-t-f2-summary.json`](results/02-t-f2-summary.json)). The partial wake left 54 production
workloads at 0 replicas ([`02-t-f2-held-at-zero.txt`](results/02-t-f2-held-at-zero.txt)). Nothing
was missing or added, and every disk and the recovery manifest were unchanged.

**The switch.** The owner chose the runbook's existing 5-node procedure over reworking the partial
wake. A read-only check confirmed that `wake-full` restores every recorded workload, including the
KServe controller, both predictors and the two paused ScaledObjects. It also re-checked capacity,
quota and both preflights ([`03-full-readiness-summary.json`](results/03-full-readiness-summary.json)).
The partial-wake procedure remains in the runbook as a failed, historical option.

## 4. What ran on GKE

```text
Cloud KMS ewallet-vault/vault-unseal ◄── Workload Identity (GSA ewallet-vault-unseal, no key file)
        │  seal "gcpckms"
Vault 2.0.4 (ewallet-vault, 1 replica, Raft on PD 5 Gi + audit PD 1 Gi, TLS from cert-manager)
        │  Kubernetes auth, role eso-vault-rehearsal (one reader identity)
ESO 2.14.0 (external-secrets) ── ClusterSecretStore ewallet-vault-rehearsal (namespace condition)
        │  ExternalSecrets → ordinary Secrets
vault-rehearsal: synthetic Redis + Feature API (real image, release rehearsal-serving)
```

The rehearsal store is a twin of the committed `ewallet-vault` store, restricted to the rehearsal
namespaces. Production namespaces were never targeted.

## 5. Cloud KMS auto-unseal: LIVE GKE PASS

| Record | `seal_type` | `sealed` | Manual unseal |
|---|---|---|---|
| `vault-uninitialised` | `gcpckms` (recovery seal) | true, pod Ready (bootstrap) | — |
| `vault-init` | `gcpckms`, recovery keys 3, threshold 2 | — | — |
| `auto-unsealed` (after init) | `gcpckms` | **false** | none |
| `restart-auto-unsealed-eso-resumed` (pod restart) | checked by its phase | **false** | none |
| `rebound-initialised-auto-unsealed` (Released-PV recovery) | `gcpckms` | **false** | none |
| `vault-after-wake` (after the GKE sleep) | `gcpckms`, expected `gcpckms` | **false** | none |

A manual `unseal` was refused, with 0 keys submitted. One recovery key was insufficient, and a forged
share was rejected with HTTP 400. Two genuine keys plus the `vault-admin` Kubernetes login generated a
root token, which read the configuration and was then retired (403).

![Cloud KMS auto-unseal records](screenshots/a2-v2-kms-auto-unseal.png)

*V2: every auto-unseal record of the run: `gcpckms`, `sealed: false`, `manual_unseal: none`, label
`KMS_GKE`. The restart record carries no seal type; its phase checked it.*

## 6. ESO and the ClusterSecretStore: LIVE GKE PASS

- The 3 ESO Deployments were available, with 25 CRDs. The Vault CA was published once, and a second
  publish left it unchanged.
- ClusterSecretStore `ewallet-vault-rehearsal` was `True Valid` for exactly `vault-rehearsal` and
  `vault-rehearsal-agents`, through one reader identity, `external-secrets/eso-vault-reader`.
- The synthetic values were seeded (`ml-platform/rehearsal-redis` and two agent-platform paths). Their
  ExternalSecrets became `SecretSynced` and own their targets, and each value equals Vault's by hash prefix.
- A `redis-cli` consumer completed `PING` and `SET`/`GET` with the ESO-managed connection string, and
  the shadow comparison reported `SHADOW_MATCH`.

![Vault and ESO workloads on GKE](screenshots/a2-v1-vault-eso-gke.png)

*V1: on `ewallet-dev`, StatefulSet `vault` 1/1, the three ESO Deployments 1/1, and the rehearsal's
Feature API and Redis 1/1.*

## 7. Feature API end to end: LIVE GKE PASS

The real Feature API image ran in its own release, `rehearsal-serving`. It was switched from its
original Secret to the ESO-managed `feast-online-redis-vault` by a Helm upgrade.

Every lookup returned HTTP 200 with 31 features (`BASELINE_OK`):

- baseline;
- after the switch (the G9 business lookup `BUSINESS_LOOKUP_PASS`);
- after a Helm rollback, and after the re-upgrade;
- after a credential rotation;
- after the Released-PV recovery;
- after the GKE sleep and wake ([`07-block4-lookup-after-wake.json`](results/07-block4-lookup-after-wake.json)).

![ESO SecretSynced and the Feature API lookups](screenshots/a2-v3-eso-sync-feature-api.png)

*V3: ExternalSecret `feast-online-redis` `SecretSynced` through `ewallet-vault-rehearsal`; the
lookups with `class: BASELINE_OK`, HTTP 200, 31 features. Lookup records keep their result in `class`;
their `result` field is empty by design.*

## 8. Negative tests, rotation and rollback: LIVE GKE PASS

Each negative test failed for its expected reason, and none produced a target Secret:

| Attempt | Rejected as |
|---|---|
| a path outside the reader's policy | `vault-permission-denied` |
| a missing key | `vault-key-missing` |
| a ServiceAccount not bound to the role | `service-account-not-bound-to-role` |
| a same-named reader in another namespace | `role-bound-to-other-namespace` |
| a store with the wrong token audience | `token-audience-rejected` (store `InvalidProviderConfig`) |
| a store trusting another CA | `tls-untrusted-ca` |
| a namespace outside the store's condition | `store-not-allowed-in-namespace` |
| a non-ESO pod calling Vault | blocked by NetworkPolicy; the same pod reached Redis |

The reader's own token read its path (200) and got 403 on everything else tried. Vault's Services are
ClusterIP only. After configuration, the root token was retired and rejected (403), and the operator
token cannot administer Vault (403).

**Rotation.**

- KV version 2, deliberately wrong, reached the consumer, which failed authentication. That proves the
  new value was used.
- Version 3 restored it.
- A real rotation then changed the Redis server password, keeping the data, and stored it as version 4.
  ESO reconciled, the consumer worked with the new credential, the retired one was refused, and the
  Feature API returned `BASELINE_OK` after a restart.

**Rollback.** A Helm rollback of the Feature API and the re-upgrade both kept `BASELINE_OK`.

## 9. Persistent Disks, sleep and wake: LIVE GKE PASS

**Inside block 2.** Vault's two volumes were switched to `Retain` and their claims deleted. The PVs
became `Released` while both disks stayed. Vault was then rebound to the same volumes: still
initialised, unsealed by Cloud KMS, KV version 4, ESO re-synced, consumer and Feature API OK.

**Across a real GKE sleep.**

1. Block 3 recorded a mid-campaign manifest. Compared with the platform's, it only adds the 6 rehearsal
   workloads ([`06-block3-manifest-mid-vs-original.txt`](results/06-block3-manifest-mid-vs-original.txt)).
2. Block 3 then slept with Vault installed. Both Vault disks stayed `READY` and unattached
   ([`06-block3-vault-disks-asleep.txt`](results/06-block3-vault-disks-asleep.txt)).
3. Block 4 woke 5 new nodes. Each claim came back on the same PV and the same disk recorded in
   [`05-block2-vault-volumes.json`](results/05-block2-vault-volumes.json)
   ([`07-block4-vault-pv-after-wake.json`](results/07-block4-vault-pv-after-wake.json)).
4. `after-wake` then showed Vault unsealed by Cloud KMS with its data intact (`data-survived`, KV
   version 4), a new ESO reconciliation, and the consumer and Feature API OK.

![The two Vault disks kept while GKE is asleep](screenshots/a2-v4-vault-disks-asleep.png)

*V4: Compute Engine › Disks while the cluster had 0 nodes. 18 disks: the 16 production disks plus the
two Vault disks (`pvc-23d01472…` 1 GB and `pvc-ea76b2eb…` 5 GB, selected), none in use.*

![Vault recovered after the GKE wake](screenshots/a2-v5-recovery-after-wake.png)

*V5: after the wake, `vault-after-wake` shows `initialized: true`, `seal_type: gcpckms` (expected
`gcpckms`), `sealed: false`, `manual_unseal: none`; `lookup-after-wake` `BASELINE_OK` with 31 features;
`data-survived` PASS.*

## 10. Production integrity: LIVE GKE PASS

`production-unchanged` passed 4 times: in the rollback and lifecycle phases, after the wake and in
`verify-clean`. Each run compared the following against the baseline:

- the 18 Helm releases and their revisions;
- the `feast-online-redis` Secret's resourceVersion;
- the production Feature API's image and Secret;
- the LoadBalancer Services;
- the edge gateway's Service type;
- the `ewallet-agents` Secret references.

Both guarded sleeps prepared exactly the 3 approved Deployments and paused exactly 2 ScaledObjects.
`plan-sleep` returned `SAFE_AFTER_REVERSIBLE_PREPARATION`; its only uncovered target,
`ewallet-mcp/feature-rag-mcp`, was approved by the owner. Every wake restored them, and
`verify --expect awake` reported no failure.

**Not Ready after the wakes:**

- `kubeflow/ml-pipeline-persistenceagent` and `ml-pipeline-scheduledworkflow` stayed in `Init`. The
  2026-11-24 manifest already recorded them as not Ready, so this is not a new failure
  ([`04-block1-not-ready-after-wake.txt`](results/04-block1-not-ready-after-wake.txt)).
- `vllm-primary` was still starting when checked after block 4.

## 11. Cleanup and final state: LIVE GKE PASS

**Before deleting anything,** the cleanup checked that the namespaces carry this campaign's label,
that ESO objects exist only in the rehearsal namespaces, and that each claim → PV → disk chain is
exactly the recorded one.

**What it removed:**

- the namespaces `vault-rehearsal`, `vault-rehearsal-agents`, `vault-rehearsal-denied`,
  `external-secrets` and `ewallet-vault`;
- the releases `rehearsal-serving`, `rehearsal-agents`, `external-secrets` and `vault`;
- this campaign's ClusterSecretStores and ESO's CRDs;
- the local synthetic material.

**Both disks are gone.** `gcloud compute disks describe` answers HTTP 404 for exactly
`pvc-23d01472-060c-4dd4-a30a-14126377bad3` and `pvc-ea76b2eb-afc4-44e3-bd75-74ca3b675d30`
([`08-block5-vault-disks-404.txt`](results/08-block5-vault-disks-404.txt)). The 16 production disks
keep their ID, size, type, creation time and status
([`08-block5-production-disks-compare.txt`](results/08-block5-production-disks-compare.txt)).

**Block 6** slept with a fresh recovery manifest: 83 workloads, replica for replica equal to the
2026-11-24 manifest ([`09-block6-final-manifest-vs-original.txt`](results/09-block6-final-manifest-vs-original.txt),
[`09-block6-recovery-manifest-header.json`](results/09-block6-recovery-manifest-header.json)).
The final state is:

- 0 nodes, instance group 0/0;
- no VM, forwarding rule, static IP or LoadBalancer;
- 16 unattached production disks;
- no rehearsal namespace and 0 ESO CRDs.

![The production disks after cleanup](screenshots/a2-v6-clean-and-asleep.png)

*V6: Compute Engine › Disks after block 6. 16 of 16, both Vault disks gone, none in use. The
screenshot shows the disks only. The 0 nodes and the disk identities rest on
[`09-block6-verify-sleep.json`](results/09-block6-verify-sleep.json) and the 404 results above.*

## 12. Cost

These are **estimates** from `cloud_lab.py` list prices (Cloud Billing Catalog, read 2026-11-06), **not
billing data**. The day's billed cost was NOT VERIFIED; the Billing report lags by up to a day.

| | Estimate |
|---|---|
| Node time | about 6.7 node-hours: T1 at 2 nodes for about 0.35 h; blocks 1–3 and 4–6 at 5 nodes for about 0.7 h and 0.5 h |
| Nodes at US$0.1779 per node-hour | about US$1.19 |
| Cluster fee while awake (the free tier may offset it) | about US$0.16 |
| Campaign total | **about US$1.2–1.4** |
| Asleep, unchanged by A2 | about US$0.11 per hour plus the cluster fee (mostly Cloud Storage) |

The failed T1 window cost roughly US$0.15 of that.

## 13. Screenshots

The six screenshots V1–V6 of the
[agreed checklist](../p5_offline_optimization_20261128/SCREENSHOT_CHECKLIST.md) were captured by the
owner and are **byte-identical copies** of the originals. `sha256sum -c SHA256SUMS.txt` passes 6/6 in
[`screenshots/`](screenshots/).

| # | File | SHA-256 (first 16) | Shows |
|---|---|---|---|
| V1 | `a2-v1-vault-eso-gke.png` | `03b838ed2502c25f` | Vault, ESO and the rehearsal workloads Ready |
| V2 | `a2-v2-kms-auto-unseal.png` | `809c6f41ef81b40c` | Cloud KMS auto-unseal records |
| V3 | `a2-v3-eso-sync-feature-api.png` | `6c017d575f3238ee` | ESO `SecretSynced` and the Feature API lookups |
| V4 | `a2-v4-vault-disks-asleep.png` | `13a007f65e0a1191` | both Vault disks kept while asleep |
| V5 | `a2-v5-recovery-after-wake.png` | `422e126c7683dd41` | Vault recovered after the wake |
| V6 | `a2-v6-clean-and-asleep.png` | `a9d76920f96b2065` | 16 production disks, both Vault disks gone |

They contain no credential, token, recovery key, Secret value or billing identifier. The terminal
screenshots show the operator's local username and hostname. The Console screenshots show the
project's display name and the account avatar initial.

## 14. Contents and withheld material

| Path | What it is |
|---|---|
| `screenshots/*.png` (6), `screenshots/SHA256SUMS.txt` | the owner's screenshots and their checksums |
| `results/results.jsonl` | every driver record of the run, unchanged (112) |
| `results/00-*` | P0 read-only preflight: summary, KMS gates, GKE gates, the 2-node plan |
| `results/01-*`, `results/02-*` | T1 failure, the safety check that stopped option 1, T-F2 |
| `results/03-*`, `results/04-*` | readiness of the 5-node procedure; workloads not Ready after block 1 |
| `results/05-*` to `results/09-*` | Vault volumes, sleeps, the wake, cleanup, final manifest comparison |
| `campaign-summary.json` | **derived**: timeline, approvals, final state, cost estimate |
| `SHA256SUMS` | checksums of `campaign-summary.json` and `results/` |

**Withheld:**

- the block logs (local paths and full `kubectl` command lines);
- the billing API answers (they contain the billing account ID);
- the cluster description;
- the full disk inventories;
- both recovery manifests (operational wake records; only their header and comparisons are published);
- the lookup payloads other than one example;
- `registry.db`;
- the private directory, which held the synthetic recovery keys and tokens and was deleted by the cleanup.

The published results were checked: no IPv4 address except the certificate SAN `127.0.0.1`, no local
path, no email address, no billing ID, no token or key value. Fields such as `root_token_revoked` and
`recovery_keys: 3` are names and counts.

## 15. Limitations and remaining work

| Item | State |
|---|---|
| Production credentials in Vault (Campaign B) | **DEFERRED**: not started; production still reads its original Secrets |
| The committed ClusterSecretStore `ewallet-vault` on GKE | NOT VERIFIED: A2 used its rehearsal twin |
| Agent Gateway and vLLM keys through Vault (`agents` phase) | **OFFLINE PASS** only (kind); the phase is kind-only |
| Vault with Cloud KMS unreachable | **OFFLINE PASS** only (kind, transit seal); never provoked on GKE, by design |
| The 2-node partial wake (`vault-a2`) | **LIVE GKE FAIL** at T1; not recommended |
| Billed cost of the day | NOT VERIFIED |
| Terraform reconciliation (KMS module in the shared state, node-pool drift) | DEFERRED to its own workstream |

## Verification

```bash
cd docs/evidence/edai2/vault/gke_rehearsal_vault-rehearsal-20261128T094830Z
sha256sum -c SHA256SUMS
(cd screenshots && sha256sum -c SHA256SUMS.txt)
```
