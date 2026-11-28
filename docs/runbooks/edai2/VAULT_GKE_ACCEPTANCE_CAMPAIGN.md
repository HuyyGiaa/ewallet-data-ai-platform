# Campaign B: production credential migration to Vault (pending)

**Status: prepared, not executed.** This is the gate-by-gate plan for moving the real credentials of
`ewallet-dev` into Vault ([VAULT.md](../../edai2/platform/VAULT.md)) and switching the production
consumers to the ESO-written Secrets. Commands come from
[VAULT_ESO_RUNBOOK.md](VAULT_ESO_RUNBOOK.md) (cited as *RB step N*) and `ops/gcp/cloud_lab.py`.

Nothing here runs without the owner's explicit approval of the campaign. Every **[OWNER]** step is
performed by the owner personally. Nothing on this page wakes GKE by itself.

**What is already proven.** The same files and commands ran on GKE with synthetic credentials in
Campaign A2 ([report](../../evidence/edai2/vault/gke_rehearsal_vault-rehearsal-20261128T094830Z/README.md)):

- Cloud KMS auto-unseal, also after a sleep and wake;
- ESO and the shared-store model;
- the Feature API overlay switch and its Helm rollback;
- the negative tests and the volume retention drill.

Campaign B adds only what touches production:

- the real credentials;
- the committed store `ewallet-vault`;
- the production Feature API, Fraud API and, optionally, Agent Platform releases.

## 1. Prerequisites

| Item | Requirement |
|---|---|
| Source | the merged Vault V2 implementation on `main`; clean tree |
| Cloud KMS | step 0 of the runbook complete; `python3 scripts/vault/kms_preflight.py --mode cloud --project ewallet-data-ai-platform-hg26` READY |
| Cluster | `ewallet-dev`, `asia-southeast1-b`, `cpu-pool` asleep; context `gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev`, `KUBECONFIG=~/.cache/ewallet-cloud-lab/kubeconfig` |
| Wake manifest | the newest `recovery-manifest` (after A2: `~/ewallet-evidence/vault/vault-rehearsal-20261128T094830Z/recovery-manifest`), checked with `cloud_lab.py diff-manifest` before the wake |
| Read-only preflight | `scripts/vault/gke_preflight.py --mode preinstall` READY (asleep: only `cert-manager-ready` NOT_CHECKED) |

`scripts/vault/gke_preflight.py` is read-only and fails closed: a failed or unreadable query is FAIL,
never PASS and never "absent".

| Mode | When | Checks |
|---|---|---|
| `preinstall` | G1 | no earlier Vault or ESO namespace, CRD, release, PVC, Vault PV in any phase, or chart cluster object; cert-manager CRDs and, when awake, its Deployments; `standard-rwo`; `feast-online-redis` present and non-empty; `ewallet-serving` release, drift and overlay scope |
| `consumer-switch` | G8, before the upgrade | cluster awake; `vault` release deployed; ESO's 3 Deployments available; ExternalSecret `SecretSynced`; target owned by the ExternalSecret and non-empty; `SHADOW_MATCH`; Feature API available and still on `feast-online-redis`; release drift and overlay scope |

## 2. Risks

| Class | Risk | Handling |
|---|---|---|
| **Owner-accepted lab risk** | The CI identity holds `roles/container.developer`, which includes `container.serviceAccounts.createToken`. CI, cluster administrators and the ESO controller can request tokens for `vault-admin` (start or cancel a root-generation ceremony, never finish it without 2 recovery keys) and for `eso-vault-reader` (read what the reader may read). **This is not an isolation boundary** | Documented; no IAM change in this campaign |
| IMPORTANT | `standard-rwo` deletes a disk with its PVC | `Retain` on both Vault PVs right after G2 (RB step 2); never delete the namespace or the PVCs |
| IMPORTANT | The online store may not hold the fixture entity (§4) | The G1 baseline decides the G9 verdict class; no materialization in this campaign |
| IMPORTANT | `init` succeeds in Vault but the recovery keys never reach disk | `init` creates and holds the key file first; such a failure is `vault_initialised_keys_not_stored` or `vault_init_outcome_unknown`. Stop; never initialize again (RB *Recovery*) |
| IMPORTANT | Cloud KMS or its IAM unavailable at a Vault start | Vault stays NotReady (Ready means unsealed); synced Secrets keep working. Fix step 0; never change the seal type |
| OPTIONAL | GKE upgrades nodes mid-campaign (REGULAR channel) | Vault restarts and unseals itself through Cloud KMS |
| OPTIONAL | Vault keeps its certificate until restart; cert-manager renews at day 75 | Each wake restarts Vault |

## 3. Campaign gates

Campaign ID `vault-gke-<UTC timestamp>` (`$CID`). Working directory `~/ewallet-evidence/vault/$CID/`
(mode 700); recovery material only on the owner's offline media. On every command:
`export KUBECONFIG=~/.cache/ewallet-cloud-lab/kubeconfig`, plus `--context $CTX` (`--kube-context` for helm).
`P="python3 scripts/vault/gke_preflight.py --kubeconfig $KUBECONFIG --context $CTX --out ~/ewallet-evidence/vault/$CID/preflight"`.

| Gate | Owner approval | Actions (RB = runbook step) | Pass when | Stop / rollback |
|---|---|---|---|---|
| **G1 Wake and baseline** | **[OWNER] approve the wake** | `cloud_lab.py diff-manifest --manifest $MANIFEST`; `CLOUD_LAB_APPROVED=yes python3 ops/gcp/cloud_lab.py wake-full --manifest $MANIFEST --nodes 5 --confirm-cluster ewallet-dev --execute`; `cloud_lab.py verify --expect awake --manifest $MANIFEST`; `$P --mode preinstall` until `cert-manager-ready` passes; `kms_preflight.py --mode cloud`; record the `feast-online-redis` resourceVersion, `helm -n ml-platform history ewallet-serving`, the Feature API `secretKeyRef` and every release revision (`helm --kube-context $CTX list -A -a -o json > ~/ewallet-evidence/vault/$CID/helm-g1.json`); baseline lookup and its G1 class (§4) | both preflights READY; G1 class `BASELINE_OK` or `BASELINE_DATA_UNAVAILABLE`; workloads healthy | Unhealthy platform or preflight not READY: stop, then sleep (§6) |
| **G2 Vault** | **[OWNER] approve the Kubernetes mutations and the PV `Retain` patch** | RB 2: namespace, certificate, `helm install vault … -f infra/kubernetes/vault/values-gke.yaml`, NetworkPolicy, `vault-admin` ServiceAccount; `Retain` on both PVs | pod Running; PVCs Bound; PVs `Retain`; no PDB; Services ClusterIP only; `$V status`: `initialized: false`, `seal_type: gcpckms` | Vault does not start (`error parsing Seal configuration`): step 0 incomplete; fix it. Certificate error: `helm uninstall vault` (no data yet) |
| **G3 Initialize** | **[OWNER-ONLY]** | RB 3: `$V init --keys-out $KEYDIR/vault-keys.json`; copy the file to the two offline media | 3 recovery keys, threshold 2; `$V status`: `initialized: true`, `sealed: false`, `seal_type: gcpckms`, with no unseal command | Already initialized: **stop**, never initialize again |
| **G4 Configure** | included | RB 4: `configure --keys-file`, `describe --keys-file`, `operator-token`, `retire-root`, then the root probe `configure --keys-file` | `configure` lists `audit, kv, kubernetes-auth`, the policies `eso-ewallet-reader, root-generation, secret-operator` and the roles `eso-ewallet-reader, vault-admin`; `operator_token_created: true, orphan: true`; `root_token_revoked: true`; the root probe fails with `returned 403`. No secret is read or written | Partial `configure`: re-run it (idempotent) before retiring root |
| **G5 Seed** | **[OWNER] approve copying the credential** | RB 5: `feast-online-redis` → `$V put --token-file $OP --path ml-platform/feast-online-redis --key connection_string --stdin`; `$V versions`; the Agent Platform records only with G8b | `version: 1`; `feast-online-redis` resourceVersion equal to G1 | Missing or empty Secret, or `put` refused: stop |
| **G6 ESO and the store** | included in G2 | RB 6: ESO namespace and `helm install external-secrets`, `publish_ca.sh`, `kubectl create -f infra/kubernetes/external-secrets/cluster-secret-store.yaml` | 3 Deployments Ready; `ewallet-vault` Ready; no ClusterExternalSecret or PushSecret | Install failed: `helm uninstall external-secrets` (nothing depends on it yet) |
| **G7 Shadow sync** | included | RB 7: `kubectl create -f infra/kubernetes/external-secrets/ml-platform.yaml`; wait `SecretSynced`; `shadow_compare.sh … feast-online-redis feast-online-redis-vault` | `SHADOW_MATCH`, exit 0; `feast-online-redis` unchanged | Any other status: stop; consumers unchanged |
| **G8 Consumer switch** | **[OWNER] approve the production release change** | `$P --mode consumer-switch` READY; record the revision; RB 8a `helm upgrade ewallet-serving … --reuse-values -f infra/helm/ewallet-serving/values-vault-eso.yaml`; after G9, the Fraud API patch. **G8b** (Agent Platform, optional, separate approval): RB 5, 7 and 8b for both keys, one upgrade | rollout complete; Feature API references `feast-online-redis-vault`; no `EWALLET_VAULT_*` | Preflight not READY: do not upgrade. Readiness fails: RB 9 |
| **G9 Business lookup** | included | the §4 call with `GATE=g9`, same fixture | a §4 G9 class other than `REGRESSION_AFTER_MIGRATION` | 503, 504 or timeout: one retry after 30 s; then `REGRESSION_AFTER_MIGRATION`: RB 9, confirm the G1 class, stop |
| **G10 Negative tests** | **[OWNER] approve the test objects** | §5: precheck, `create` from `negative-tests.yaml`, causes, label cleanup | each expected cause; every target Secret NotFound; nothing left with the label; `feast-online-redis` still `SecretSynced` | A target Secret appears or a cause differs: **stop**, delete the test objects, RB 9, investigate |
| **G11 Rollback drill** | **[OWNER] approve** | §4 *G11 rollback drill*, then §4 *Final state after G11* | rollback call in the G1 class, re-upgrade call in the G9 class; every final-state check holds | re-upgrade fails: RB 9, confirm the G1 class, **`CAMPAIGN_B_FAILED_AT_G11`**, go to G12 |
| **G12 Sleep** | **[OWNER] approve the guarded sleep, the KEDA pause and each `--also-approve` target for this `$CID`** | §6 | `verify --expect sleep` passes; 0 VMs; Vault and ESO still installed; both PVCs Bound, PVs `Retain`; no LoadBalancer | `SLEEP_BLOCKED`: report it; never add flags or targets without approval |

### Capture checkpoints

The campaign pauses at these points until the owner has taken the screenshots (§7). Nothing is
reconstructed afterwards.

| After | Screenshots | Then |
|---|---|---|
| G3 (`$V status`) | B1 | G4 |
| G7 `SHADOW_MATCH` | B2 | G8 (owner approval) |
| G8 rollout and G9 verdict | B3, B4 | G10 |
| G10 rejections, **before deleting the test objects** | B5 | G10 cleanup |
| G12 verified | B6 | done |

## 4. Feature API business lookup

**Fixture.** [`lookup-request.json`](../../evidence/edai2/keda/g5b_20261107T204930Z/validation/smoke/lookup-request.json)
from G5-B: real entity IDs from the Gold data, `event_timestamp` 2026-06-01T00:00:00Z, and 5
feature names. A lookup only reads Redis; it never writes. Assessment:

- On 2026-11-07 it returned HTTP 200 with all 5 features (oldest feature timestamp 2026-05-31T23:59:56Z).
- The 424 `missing_feature` that G3-A1 saw on 2026-11-21 came from a deliberately synthetic body
  with made-up IDs, not from this fixture.
- The online store (`feature-store/redis`) is a StatefulSet with `appendonly yes` on a 2 GiB PVC,
  so the materialized rows should survive sleeps.
- **It cannot be confirmed while the cluster is asleep.** No materialization or other write is part of this campaign.

**What the codes mean** ([`feast_online.py`](../../../ai_platform/inference/feast_online.py)): HTTP 424
(`missing_feature`, `stale_feature`, `invalid_feature_timestamp`) only follows a successful Redis read
that returned no or old values. Any Redis connection or authentication failure is 503
(`feature_backend_error`), a timeout 504 (`feature_timeout`). `/health/ready` runs a real Redis read
per feature view, so a wrong credential fails readiness. A credential problem therefore never
appears as a 424.

**Call (G1, G9, G11)**, the same fixture each time, through a local port-forward. `$GATE` is
`g1`, `g9`, `g11-rollback` or `g11-reupgrade`. The body holds feature values from the synthetic
dataset and error codes, never a credential:

```bash
kubectl --context $CTX -n ml-platform port-forward svc/feature-api 18080:80 >/dev/null 2>&1 &
code=$(curl -sS --max-time 30 -o ~/ewallet-evidence/vault/$CID/lookup-$GATE.json -w '%{http_code}' \
  -H 'content-type: application/json' \
  --data-binary @docs/evidence/edai2/keda/g5b_20261107T204930Z/validation/smoke/lookup-request.json \
  http://127.0.0.1:18080/v1/features/lookup); rc=$?
ready=$(curl -sS --max-time 30 -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/health/ready); rrc=$?
jq -cn --arg g "$GATE" --arg c "$code" --argjson e "$rc" --arg r "$ready" --argjson re "$rrc" \
  --slurpfile b ~/ewallet-evidence/vault/$CID/lookup-$GATE.json \
  '{gate: $g, http: $c, curl_exit: $e, ready_http: $r, ready_curl_exit: $re,
    features: (($b[0].features // {}) | keys), error_code: $b[0].error.code}' \
  | tee -a ~/ewallet-evidence/vault/$CID/lookup-results.jsonl
```

(`--slurpfile` fails on an empty body; then record `curl_exit` and `http` by hand: that case is
never a pass.)

**G1 baseline class** (decides whether the campaign may continue):

| G1 class | Condition | Next |
|---|---|---|
| `BASELINE_OK` | `curl_exit 0`, `http 200`, the 5 fixture feature names, `ready_http 200` | continue |
| `BASELINE_DATA_UNAVAILABLE` | `curl_exit 0`, `http 424` with `error_code` `missing_feature`, `stale_feature` or `invalid_feature_timestamp`, and `ready_http 200` | continue; G9 can at most prove the Secret integration |
| `BASELINE_UNHEALTHY` | anything else: 503, 504, another 5xx, 422, `curl_exit` ≠ 0 (timeout, no connection), `http 000`, or readiness ≠ 200 | **stop before G2**; nothing has changed yet; go to G12 |

**G9 verdict classes** (exactly one; HTTP 424 is never a business success). A 503, 504, timeout or
no response is retried once after 30 s; if it persists it is a regression, never a pass:

| Class | Condition |
|---|---|
| `BUSINESS_LOOKUP_PASS` | G1 `BASELINE_OK`, and G9 `curl_exit 0`, `http 200`, the same 5 feature names, `ready_http 200` |
| `SECRET_INTEGRATION_PASS_BUSINESS_LOOKUP_UNAVAILABLE` | G1 `BASELINE_DATA_UNAVAILABLE`, and G9 the same 424 `error_code` with `ready_http 200` on the switched pod (readiness opens Redis with the new Secret). The Secret integration is proven; a business lookup is not claimed |
| `REGRESSION_AFTER_MIGRATION` | anything else: worse than G1 (200 → 424), any 5xx, `curl_exit` ≠ 0, readiness ≠ 200. Roll back (RB 9), confirm the G1 class is back, then stop |

**G11 rollback drill.** Record the revision, roll back (RB 9), wait for the rollout, run the call
with `GATE=g11-rollback`; it must give the G1 class. Then run RB 8 again (including
`$P --mode consumer-switch`), wait for the rollout, and run the call with `GATE=g11-reupgrade`;
it must give the G9 class. If the re-upgrade does not reach the G9 class: RB 9 again, confirm the
G1 class on `feast-online-redis` (the safe state), record **`CAMPAIGN_B_FAILED_AT_G11`**, leave
Vault and ESO installed, and go to G12. Never retry the switch without a diagnosis.

### Final state after G11 (READ-ONLY; must all hold before G12)

| Check | Command | Expected |
|---|---|---|
| Consumer | `kubectl --context $CTX -n ml-platform get deploy feature-api -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="EWALLET_REDIS_CONNECTION_STRING")].valueFrom.secretKeyRef.name}'` | `feast-online-redis-vault` |
| Store and sync | `kubectl --context $CTX get clustersecretstore/ewallet-vault; kubectl --context $CTX -n ml-platform get externalsecret/feast-online-redis` | Ready `True` / `SecretSynced` |
| Readiness and lookup | the §4 call with `GATE=final` | `ready_http 200`; the G9 class |
| Existing Secret | `kubectl --context $CTX -n ml-platform get secret feast-online-redis -o jsonpath='{.metadata.resourceVersion}'` | equal to G1 |
| No test objects | `kubectl --context $CTX -n ml-platform get externalsecret,secretstore,serviceaccount -l ewallet.io/vault-campaign=$CID` | `No resources found` |
| Other releases | the command below | only `ml-platform/ewallet-serving` (three new revisions: G8, G11 rollback, G11 re-upgrade), `ewallet-vault/vault` and `external-secrets/external-secrets` |

```bash
cd ~/ewallet-evidence/vault/$CID && helm --kube-context $CTX list -A -a -o json > helm-final.json
jq -n --slurpfile a helm-g1.json --slurpfile b helm-final.json \
  '[$a[0][], $b[0][]] | group_by(.namespace + "/" + .name)
   | map(select(length != 2 or .[0].revision != .[1].revision)) | map(.[0].namespace + "/" + .[0].name)'
```

Any difference from the expected list or table: stop, record it, and explain it before G12.

## 5. G10 negative tests: five cases, created and removed by label

The trust model (ClusterSecretStore `ewallet-vault`, one reader role `eso-ewallet-reader`;
[VAULT.md, *Security architecture*](../../edai2/platform/VAULT.md#security-architecture)) is tested with the committed
template [`negative-tests.yaml`](../../../infra/kubernetes/external-secrets/negative-tests.yaml). A case "the
ml-platform reader cannot read agent-platform paths" does not exist: one reader serves both trusted
namespaces by design. Objects: ServiceAccounts `vault-neg-intruder` and `eso-vault-reader` (same name as the real
reader, in `ml-platform`), SecretStores `vault-neg-wrong-sa` and `vault-neg-wrong-ns`, the cluster-scoped test
store `vault-neg-wrong-aud`, and ExternalSecrets `vault-neg-out-of-prefix`, `vault-neg-wrong-sa`,
`vault-neg-wrong-ns`, `vault-neg-wrong-aud` (all in `ml-platform`) and `vault-neg-sandbox` (in
`ewallet-sandbox`). Every object carries `ewallet.io/vault-campaign=$CID`. No existing object is changed;
`ewallet-vault` is only referenced.

| Case | ExternalSecret | Expected cause | Target Secret |
|---|---|---|---|
| Path outside the reader's prefixes: `ewallet-vault` asks for `mcp-platform/out-of-prefix-probe` | `ml-platform/vault-neg-out-of-prefix` | `permission denied` (ESO log) | must not exist |
| Namespace not in the store's list | `ewallet-sandbox/vault-neg-sandbox` | ESO log: `using cluster store "ewallet-vault" is not allowed from namespace "ewallet-sandbox": denied by spec.condition` (no Vault call; the ExternalSecret status only says `could not get secret data from provider`) | must not exist |
| Wrong ServiceAccount: `vault-neg-intruder` logs in to role `eso-ewallet-reader` | `ml-platform/vault-neg-wrong-sa` | `service account name not authorized` | must not exist |
| Same-named reader in a consumer namespace: `ml-platform/eso-vault-reader` | `ml-platform/vault-neg-wrong-ns` | `namespace not authorized` | must not exist |
| Wrong JWT audience: the real reader with audience `kubernetes` | `ml-platform/vault-neg-wrong-aud` | `invalid audience` | must not exist |

```bash
N="vault-neg-out-of-prefix vault-neg-wrong-sa vault-neg-wrong-ns vault-neg-wrong-aud"
# 1. Precheck (READ-ONLY): must print nothing
for o in serviceaccount/vault-neg-intruder serviceaccount/eso-vault-reader secretstore/vault-neg-wrong-sa secretstore/vault-neg-wrong-ns \
         $(for n in $N; do echo externalsecret/$n secret/$n; done); do
  kubectl --context $CTX -n ml-platform get $o -o name --ignore-not-found
done
kubectl --context $CTX -n ewallet-sandbox get externalsecret/vault-neg-sandbox secret/vault-neg-sandbox -o name --ignore-not-found
kubectl --context $CTX get clustersecretstore vault-neg-wrong-aud -o name --ignore-not-found
# 2. Create (MUTATING, test objects only)
sed "s/__CID__/$CID/g" infra/kubernetes/external-secrets/negative-tests.yaml | kubectl --context $CTX create -f -
# 3. Each must fail, with its own cause, and leave no Secret
for n in $N; do kubectl --context $CTX -n ml-platform wait --for=condition=Ready=False externalsecret/$n --timeout=120s; done
kubectl --context $CTX -n ewallet-sandbox wait --for=condition=Ready=False externalsecret/vault-neg-sandbox --timeout=120s
logs=$(kubectl --context $CTX -n external-secrets logs deploy/external-secrets --since=15m)
for pair in "vault-neg-out-of-prefix:permission denied" "vault-neg-wrong-sa:service account name not authorized" \
            "vault-neg-wrong-ns:namespace not authorized" "vault-neg-wrong-aud:invalid audience"; do
  n=${pair%%:*}; want=${pair#*:}
  got=$(grep -F "\"$n\"" <<<"$logs" | grep -oE 'permission denied|service account name not authorized|namespace not authorized|invalid audience' | sort -u | paste -sd,)
  [ "$got" = "$want" ] && echo "$n: $want" || echo "$n: MISSING or WRONG cause (got: ${got:-none})"
done
grep -F '"vault-neg-sandbox"' <<<"$logs" | grep -c 'is not allowed from namespace \\"ewallet-sandbox\\": denied by spec.condition'   # >= 1
kubectl --context $CTX -n ml-platform get secret $N; kubectl --context $CTX -n ewallet-sandbox get secret vault-neg-sandbox   # NotFound each
# -> pause: B5
# 4. Cleanup (MUTATING): only this campaign's objects, then prove nothing is left
for ns in ml-platform ewallet-sandbox; do
  kubectl --context $CTX -n $ns delete externalsecret,secretstore,serviceaccount -l ewallet.io/vault-campaign=$CID --wait=true
  kubectl --context $CTX -n $ns get externalsecret,secretstore,serviceaccount,secret -l ewallet.io/vault-campaign=$CID   # No resources found
done
kubectl --context $CTX delete clustersecretstore -l ewallet.io/vault-campaign=$CID --wait=true
kubectl --context $CTX get clustersecretstore -l ewallet.io/vault-campaign=$CID                                          # No resources found
```

PASS: the precheck prints nothing; each ExternalSecret reaches Ready `False`; the loop prints each
name with exactly its expected cause; the sandbox ExternalSecret's log lines carry `denied by spec.condition`; all five target Secrets are NotFound; cleanup leaves nothing with the
label. **Any target Secret that appears, or a missing or different cause, is a failure:** capture
it, delete the test objects, roll the consumer back (RB 9) and stop. An unrelated failure (for
example Vault unreachable or sealed) never counts as a denial. The real
`ml-platform/ExternalSecret/feast-online-redis` stays `SecretSynced` throughout; check it after cleanup.

## 6. Sleep (G12) and early stop

The approved guarded-sleep workflow, as used by the G3-B campaigns:

```bash
python3 ops/gcp/cloud_lab.py record-manifest --campaign $CID --out ~/ewallet-evidence/vault/$CID/recovery-manifest
python3 ops/gcp/cloud_lab.py plan-sleep --manifest docs/evidence/edai2/cloud_lab/sleep_20261106T163042Z
# guarded_preparation.not_covered lists PDBs outside the approved record; earlier campaigns: ewallet-mcp/feature-rag-mcp
CLOUD_LAB_APPROVED=yes CLOUD_LAB_GUARDED_SLEEP_APPROVAL=ewallet-dev:$CID CLOUD_LAB_KEDA_PAUSE_APPROVAL=ewallet-dev:$CID \
  python3 ops/gcp/cloud_lab.py sleep --scale-pdb-guarded --pause-keda --manifest docs/evidence/edai2/cloud_lab/sleep_20261106T163042Z \
  --campaign $CID --also-approve <each not_covered target the owner approved for this $CID> --execute --confirm-cluster ewallet-dev
python3 ops/gcp/cloud_lab.py verify --expect sleep --manifest ~/ewallet-evidence/vault/$CID/recovery-manifest
kubectl --context $CTX -n ewallet-vault get pvc; kubectl --context $CTX get pv | grep vault-0     # Bound; Retain
```

Each `--also-approve` target needs the owner's authorization for this `$CID`; an earlier campaign's approval does not carry over. Vault has no PDB, so it never appears in `not_covered`. The sleep keeps Vault, ESO and their PVCs installed.

**Early stop:** record sanitized observations; keep `feast-online-redis` untouched; roll the
consumer back if it was switched (RB 9); keep Vault and its PVCs; leave ESO unless it was never
used (RB *Recovery*); then ask for the sleep above. Never leave the cluster awake because a step failed.

## 7. Owner screenshots

The owner takes every screenshot personally; none is generated or reconstructed. They complement
Campaign A2's V1–V6 and show only what A2 could not: production objects.

| # | Content |
|---|---|
| B1 | `$V status` after G3: `initialized: true`, `sealed: false`, `seal_type: gcpckms` |
| B2 | ClusterSecretStore `ewallet-vault` Ready, ExternalSecret `ml-platform/feast-online-redis` `SecretSynced`, and `SHADOW_MATCH` |
| B3 | the production Feature API Deployment referencing `feast-online-redis-vault` (Console › Workloads, no *Data* tab) |
| B4 | the G9 lookup through the Feature API's Swagger UI (port-forward), with its verdict class |
| B5 | the G10 rejections and the NotFound target Secrets |
| B6 | after G12: 0 nodes; Vault PVCs Bound with PVs `Retain` |

Save them in `docs/evidence/edai2/vault/gke_$CID/screenshots/` with `SHA256SUMS.txt`, and write the report
as for Campaign A2.

**Never visible in any screenshot:**

- a recovery key or `vault-keys.json`, or any Vault token;
- a ServiceAccount JWT;
- the Redis password or `connection_string`;
- any decoded Secret, or a Secret's YAML or *Data* tab;
- a full environment listing or a private key.

Clear the terminal scrollback before each terminal capture. A screenshot that shows a credential is
rejected, and the credential is treated as exposed and rotated.

## 8. Resources and cost

| Component | Requests | Limits |
|---|---|---|
| Vault (1 pod) | 100m CPU, 256 Mi | 500m, 512 Mi |
| ESO controller | 20m, 64 Mi | 200m, 256 Mi |
| ESO webhook | 10m, 32 Mi | 100m, 128 Mi |
| ESO cert-controller | 10m, 32 Mi | 100m, 128 Mi |
| **Total** | **140m CPU, 384 Mi** | 900m, 1 Gi |
| Disks | 5 GiB data + 1 GiB audit, pd-balanced, zone b | — |

- No new node pool, LoadBalancer, IP address, DNS record, KMS key or IAM binding.
- The 6 GiB of disk cost roughly US$0.6 per month, awake or asleep; with `Retain`, a disk keeps costing
  until it is deleted.
- Awake cost is the usual 5-node cost for the campaign (G1–G12, about 2–3 h).

## 9. Owner-only actions

| When | Action |
|---|---|
| Before G1 | Approve the campaign and the wake |
| G2 | Approve the Kubernetes mutations and the PV `Retain` patch |
| G3 | Run `init` personally; store `vault-keys.json` on two offline encrypted media; never paste a recovery key or token into chat or a screenshot |
| G5 | Approve copying each existing credential into Vault |
| G8 | Approve each production release change (G8, and G8b separately) |
| G10–G11 | Approve the negative-test objects and the rollback drill |
| Checkpoints | Take screenshots B1–B6 (§3) |
| G12 | Approve the guarded sleep, the KEDA pause and each `--also-approve` target for this campaign |
