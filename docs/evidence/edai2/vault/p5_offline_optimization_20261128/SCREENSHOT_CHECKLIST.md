# Campaign A2: owner screenshot checklist

Six screenshots, V1–V6, are the official visual evidence of Campaign A2 (owner decision, 2026-11-28).
They go with blocks 1–6 in
[VAULT_GKE_REHEARSAL.md §9](../../../../runbooks/edai2/VAULT_GKE_REHEARSAL.md#gke-run-blocks-16-the-recommended-procedure).
The list was written for the two-node run, which failed at T1; its checkpoints map to blocks 2, 3, 4 and 6
of the 5-node procedure. This list replaces the earlier 15-screenshot plan, which is kept in the Git history.

**Captured:** all six, in Campaign A2 `vault-rehearsal-20261128T094830Z`
([report](../gke_rehearsal_vault-rehearsal-20261128T094830Z/README.md)). V6 was captured as the Console
disk list instead of the terminal view below; the report cites the technical evidence for the rest.

## Three kinds of evidence

| Kind | What it is | Where |
|---|---|---|
| **Technical evidence** | JSON, logs, test results, resource inventories, checksums. It decides PASS or FAIL | `$REHEARSAL_DIR` (`results.jsonl`, verify, plan and diff JSON, `preflight-p0/`) |
| **Visual evidence** | V1–V6 below: Vault's key functions and the states that cannot be reproduced later | `$REHEARSAL_DIR/screenshots/` |
| **Campaign B evidence** | Vault integrated with the real E-Wallet production workloads | Campaign B, not A2 (see the end of this page) |

## Rules

- **The screenshots are not a technical gate.** A2 passes or fails on its gates and `BLOCK … PASS` lines.
  A missing screenshot never stops the campaign.
- **You** capture them by hand. **Claude** records the technical evidence, reminds you of each screenshot
  at its checkpoint, and never captures one or describes it as taken.
- **Capture while the next approval is pending.** Each checkpoint below is a point where the run already
  stops, because the next step needs your approval. Take the screenshot *before* you export the next
  `A2_APPROVAL=<step>:$ID` or block approval. No pause is added and no gate is removed.
- **V4 and V5 show states that cannot be recreated.** V4 is the only moment when the cluster is asleep
  while it holds the Vault disks; the second wake (block 4) re-attaches them. V5 is the last view of the recovered Vault, because
  block 5 deletes it.
- **If you decide not to capture one,** the campaign continues once the next step is approved. The
  acceptance report then marks that screenshot `SCREENSHOT_NOT_CAPTURED`. The visual evidence counts as
  complete only when all six files exist.
- A screenshot is never an approval.
- The pre-T1 checks (billing, the KMS key, quota, the disks) are machine-readable in
  `$REHEARSAL_DIR/preflight-p0/` and need no screenshot.

## The six screenshots

Campaign `vault-rehearsal-20261128T094830Z`. Save them in `$REHEARSAL_DIR/screenshots/`.

| # | Checkpoint (capture before) | Screen or read-only command | Expected | Technical evidence |
|---|---|---|---|---|
| **V1** | after `BLOCK 2 PASS` (before the block 3 approval) | Console › Kubernetes Engine › Workloads, namespaces `ewallet-vault`, `external-secrets`, `vault-rehearsal` | StatefulSet `vault` 1/1 OK; the 3 ESO Deployments OK; the rehearsal's `feature-api` and Redis OK | `results.jsonl` (phases `vault`, `eso`), `vault-describe.json`, `verify-partial.json` |
| **V2** | after `BLOCK 2 PASS` (before the block 3 approval) | `jq -c 'select(.step \| test("auto-unseal")) \| {step, result, seal_type, manual_unseal, label}' "$REHEARSAL_DIR/results.jsonl"` | every line `PASS`, `manual_unseal: none`, `label: KMS_GKE`; `seal_type: gcpckms` on `auto-unsealed` (init) and `rebound-initialised-auto-unsealed`. The restart records carry no seal type, but their phase checked it | `results.jsonl`, `preflight-p0/kms-cloud/kms-gates-cloud.jsonl` |
| **V3** | after `BLOCK 2 PASS` (before the block 3 approval) | `kubectl --context $CTX -n vault-rehearsal get externalsecret,secret`, then `jq -c 'select(.step \| test("^(secrets-synced\|lookup-.*)$")) \| {step, result, class, http, features_returned}' "$REHEARSAL_DIR/results.jsonl"` | ExternalSecrets `SecretSynced` True; `secrets-synced` `PASS`; each lookup `class: BASELINE_OK`, HTTP 200, 31 features (lookup records keep their result in `class`) | `results.jsonl` (`secrets-synced`, `lookup-*`), `lookup-*.json`, `baseline.json` |
| **V4** | after `BLOCK 3 PASS` (before the block 4 approval). **Cannot be recreated** | Console › Compute Engine › Disks, filter `pvc-`, and Compute Engine › Instance groups | 18 disks: the 16 production disks plus the two Vault disks (5 GB, 1 GB), none in use; instance group size 0 | `recovery-manifest-mid/`, both Vault disks `READY` and unattached (`gcloud compute disks describe`), `recovery-manifest-mid-verify-sleep.json` |
| **V5** | after `BLOCK 4 PASS` (before the block 5 approval). **Cannot be recreated** | `grep -E '"step": ?"(vault-after-wake\|lookup-after-wake)"' "$REHEARSAL_DIR/results.jsonl" \| jq -c .` | `seal_type: gcpckms`, `expected_seal_type: gcpckms`, `sealed: false`, `manual_unseal: none`; `lookup-after-wake` `PASS` | `results.jsonl`, `gate-after-wake`, `lookup-after-wake.json` |
| **V6** | after `BLOCK 6 PASS` | the terminal commands below | 0 nodes; the two recorded Vault disks `absent`; the `pvc-` disks identical to the 16 of P0 | `cleanup`, `clean-verified` and `gate-clean` records, the HTTP 404 of both disks, `recovery-manifest-verify-sleep.json` |

**V6: one terminal screenshot.** Every command is read-only. `$R inspect` is the driver's read-only
phase; it still runs after cleanup.

```bash
kubectl --context "$CTX" get nodes                                                    # No resources found
gcloud compute instance-groups managed list --filter="name~cpu-pool" --format="table(name,size,targetSize)"   # 0 0
jq -r '.[] | "\(.claim)  \(.disk | split("/")[-1])"' "$REHEARSAL_DIR/volumes.json"     # the two Vault disk identities
$R inspect; tail -n 1 "$REHEARSAL_DIR/results.jsonl" | jq -c .disks                   # each of them: "absent"
gcloud compute disks list --filter="name~^pvc-" --format="value(name)" | sort \
  | diff - "$REHEARSAL_DIR/preflight-p0/live-disks.txt" && echo "pvc- disks identical to the 16 of P0"
jq -c 'select(.step | IN("cleanup", "clean-verified", "gate-clean")) | {step, result, vault_volumes, disks}' "$REHEARSAL_DIR/results.jsonl"
```

A disk count alone proves nothing. The proof that the two rehearsal disks are deleted is that their
**recorded identities** (`volumes.json`, taken from the PVs when Vault was installed) are `absent`.
`disk_state` reports `absent` only on an HTTP 404 that names that exact disk; any other error is
`unknown` and fails. The cleanup and `verify-clean` records show the same. The `diff` shows that no
production disk was added or removed.

**If a block fails:** an optional terminal screenshot of the failed line and `$R inspect`, named
`a2-fail-<block>.png`. The failure record in `results.jsonl` is the evidence.

**Optional, not part of V1–V6:** the next day, Console › Billing › Reports for the
campaign day.

## Not captured for A2 (machine-readable instead)

| Earlier screenshot | Evidence instead |
|---|---|
| Billing open, the KMS key, the disks before T1 | `preflight-p0/p0-summary.json`, `kms-cloud/kms-gates-cloud.jsonl`, `disks.json`, `diff-manifest.json`, `SHA256SUMS` |
| Two nodes Ready, the partial verify | `verify-partial.json`; `gke-preflight` and `kms-preflight` in `results.jsonl` |
| KMS API traffic | not captured: `seal_type: gcpckms` with `manual_unseal: none` shows the KMS unseal |
| Each separate PASS | `results.jsonl` and the gate records |

## Kept for Campaign B

A2 uses only synthetic secrets in the rehearsal namespaces. These belong to Campaign B, so A2 does not
duplicate them:

- production E-Wallet workloads (the Feature API in `ml-platform` and the other consumers) reading secrets
  that ESO syncs from Vault;
- ExternalSecrets and the ClusterSecretStore in the production namespaces;
- a production secret rotation and its effect on the services;
- KMS API traffic by credential during production use;
- the whole platform healthy with Vault integrated;
- the billing report of the production migration.

## Acceptance report

A2 gets its own acceptance report when the campaign ends; it does not wait for Campaign B. The report
contains:

- each gate's result, labelled LIVE GKE PASS, LIVE GKE FAIL, OFFLINE PASS, NOT VERIFIED or DEFERRED;
- the technical evidence with checksums;
- V1–V6, each one present or `SCREENSHOT_NOT_CAPTURED`;
- the cleanup;
- estimated and, once available, billed cost;
- the final state. Blocks 1–6 restore the platform themselves; on the two-node path, `PLATFORM_RESTORATION_PENDING` applied until R1/R2.
