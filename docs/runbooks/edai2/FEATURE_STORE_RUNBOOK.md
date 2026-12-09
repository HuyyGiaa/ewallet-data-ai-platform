# Feature Store runbook

This runbook deploys the Feature Store and reproduces its verification on GKE:
batch incremental materialization through Airflow, and a streaming campaign
through Redpanda and Flink. The design is explained in
[FEATURE_STORE.md](../../edai2/mlops/FEATURE_STORE.md). The commands are the ones
used for the verified runs of 2026-11-12 and 2026-11-14, with every run-specific
value turned into a variable.

## Safety classes

Every block is labelled. Run a block only when its class is acceptable.

| Label | Effect |
|---|---|
| `READ-ONLY` | Reads local files, GCS, Kubernetes or Redis; changes nothing |
| `LOCAL` | Creates local files, environments, images or local Airflow/DataHub state; no cloud write |
| `DRY-RUN` | Validates and renders manifests or plans; applies nothing |
| `K8S-MUTATION` | Creates or deletes Kubernetes objects or Secrets |
| `GCS-WRITE` | Creates objects in GCS (create-only; nothing is overwritten or deleted, except the campaign's `registry.db`) |
| `REDIS-WRITE` | Claims a Redis database or writes features to it |
| `COST` | Changes the cluster's node count, and so its cost |

Rules that apply everywhere:

- Never use Redis DB 0 (production) or Secret `feast-online-redis` for
  verification. Never run `FLUSHDB`/`FLUSHALL` and never delete an owner marker.
- Use a new registry ID, DagRun ID and streaming namespace for every run. Do not
  reuse the IDs of earlier runs.
- Never print Secret values, Redis connection strings, tokens or kubeconfig
  contents, and never save them in evidence.
- Images are referenced only by digest and must be built from the commit that
  is checked out.

## 0. Prerequisites

| Item | Requirement |
|---|---|
| Tools | `git`, `docker`, `gcloud`, `kubectl` with the GKE auth plugin, `uv` (one lock per project), `python3` |
| Python environments | `uv sync --locked --project ai_platform/features/feast` (export, retrieval check); `--project data_platform/metadata/datahub` (DataHub publisher); `--project infra/docker/streaming-sinks` (local `check-report`). Airflow 3 in its own environment for the batch DAG |
| GCP | Project `ewallet-data-ai-platform-hg26`, cluster `ewallet-dev` (`asia-southeast1-b`), Artifact Registry repository `ewallet-platform`, data bucket for the dataset (`rehearsal-5gb-v1` → `ewallet-data-ai-platform-hg26-rehearsal-5gb-data`) |
| Kubernetes | Namespace `ml-platform` with KSA `training` (Workload Identity → GSA `ewallet-training`); namespace `feature-store` with the Redis StatefulSet ([`infra/kubernetes/feast-online/`](../../../infra/kubernetes/feast-online)) |
| Redis | `maxmemory-policy noeviction`; one empty database per run, in 2–7 for batch and 8–15 for streaming |
| Capacity | About 9 CPU of shared workloads plus about 2.3 CPU per streaming campaign. The rehearsal cluster used 5 nodes |
| Local RAM | DataHub quickstart needs about 5 GiB. Check `free -g` and start one heavy stack at a time |

### 0.1 Bucket layout

```text
gs://<bucket>/
  features/offline/snapshots/<dataset>/<feature-run>/<snapshot>/      immutable Offline snapshot
      _control/export_manifest.json
      feat_{user,account,device,merchant}_behavior/
  features/registries/<dataset>/online/<registry-id>/registry.db       one Feast registry per run
  features/_iam-probe/<probe-id>.json                                 IAM probe objects
  streaming-features/campaigns/<ns>/runs/<ns>/offline/feat_<view>/    streaming Offline Parquet
  streaming-features/campaigns/<ns>/runs/<ns>/_provenance/<view>/     Kafka offset manifests
  streaming-history/<ns>/                                             accepted-event history
```

### 0.2 IAM on the bucket

Grant `ewallet-training` only conditional bucket bindings (the bucket uses
uniform bucket-level access). Never grant project-wide storage roles,
`storage.admin` or `storage.objectAdmin`.

| Role | Condition (prefixes) |
|---|---|
| `roles/storage.objectViewer` | objects and list prefixes `features/`, `streaming-features/`, `streaming-history/` |
| `roles/storage.objectUser` | `features/registries/<dataset>/online/fs11-*` and `…/online/verify-fs12-*` (Feast overwrites `registry.db` with a generation check, which needs delete) |
| `roles/storage.objectCreator` | `streaming-features/campaigns/verify-fs12-*`, `streaming-history/verify-fs12-*`, `features/_iam-probe/` |

Give every binding an expiry. Registry IDs must therefore start with `fs11-`
and streaming namespaces with `verify-fs12-`.

```bash
# [READ-ONLY] list the bindings and their condition titles
gcloud storage buckets get-iam-policy "gs://$B" --format=json \
  | python3 -c 'import json,sys;[print(b["role"],b.get("condition",{}).get("title")) for b in json.load(sys.stdin)["bindings"]]'
```

## 1. Access, checkout and images

```bash
# [READ-ONLY] cluster credentials in a separate kubeconfig, via the IAM-authenticated DNS endpoint
export KUBECONFIG=$HOME/.cache/ewallet-fs-cloud/kubeconfig
gcloud container clusters get-credentials ewallet-dev --zone asia-southeast1-b \
  --project ewallet-data-ai-platform-hg26 --dns-endpoint
export KUBE_CONTEXT=gke_ewallet-data-ai-platform-hg26_asia-southeast1-b_ewallet-dev
kubectl --context "$KUBE_CONTEXT" get namespaces >/dev/null && echo GKE_OK

# [READ-ONLY] a clean checkout of main
cd <repository>
git switch main && git pull --ff-only && test -z "$(git status --short)"
export APPROVED_SHA="$(git rev-parse HEAD)" GIT_SHA="$(git rev-parse HEAD)"
export IMAGE_REPO=asia-southeast1-docker.pkg.dev/ewallet-data-ai-platform-hg26/ewallet-platform
export EV="$HOME/ewallet-evidence/fs-$(date -u +%Y%m%dT%H%M%SZ)"; mkdir -p "$EV"
```

### 1.1 Wake the cluster

```bash
# [READ-ONLY]
python3 ops/gcp/cloud_lab.py --kubeconfig "$KUBECONFIG" status | tee "$EV/gke-before.txt"
# [COST] resize the existing pool; do not use wake-minimal, which scales other Deployments to 0
gcloud container clusters resize ewallet-dev --node-pool cpu-pool --num-nodes 5 \
  --zone asia-southeast1-b --project ewallet-data-ai-platform-hg26 --quiet
kubectl --context "$KUBE_CONTEXT" -n feature-store rollout status statefulset/redis --timeout=600s
```

Right after a wake, `kubectl logs`/`exec` can fail with "No agent available"
until the Konnectivity agents are ready. Wait and retry.

### 1.2 Images

Reuse the images if they already exist for `APPROVED_SHA`:

```bash
# [READ-ONLY]
for n in feast-online streaming-sinks flink-block-a; do
  gcloud artifacts docker images describe "$IMAGE_REPO/$n:$APPROVED_SHA" \
    --format='value(image_summary.fully_qualified_digest)'
done | tee "$EV/IMAGES.txt"
```

Otherwise build, probe and push them:

```bash
# [LOCAL] build from the clean checkout and check that the modules import
docker build --build-arg SOURCE_SHA="$APPROVED_SHA" -f ai_platform/inference/Dockerfile -t "$IMAGE_REPO/feast-online:$APPROVED_SHA" .
docker build --build-arg SOURCE_SHA="$APPROVED_SHA" -f infra/docker/streaming-sinks/Dockerfile -t "$IMAGE_REPO/streaming-sinks:$APPROVED_SHA" .
docker build --build-arg SOURCE_SHA="$APPROVED_SHA" -f infra/docker/flink-benchmark/Dockerfile -t "$IMAGE_REPO/flink-block-a:$APPROVED_SHA" .
docker run --rm --entrypoint python "$IMAGE_REPO/feast-online:$APPROVED_SHA" -c \
  'import ai_platform.features.feast.online_operator, ai_platform.features.feast.validation.iam_probe; print("FEAST_OK")'
docker run --rm --entrypoint python "$IMAGE_REPO/streaming-sinks:$APPROVED_SHA" -c \
  'import data_platform.streaming.verification.consistency, data_platform.streaming.feast.service; print("SINKS_OK")'
docker run --rm --entrypoint python "$IMAGE_REPO/flink-block-a:$APPROVED_SHA" -c \
  'import data_platform.streaming.flink.job; print("FLINK_OK")'
# [GCS-WRITE: Artifact Registry] push the immutable tags, then resolve the digests as above
for n in feast-online streaming-sinks flink-block-a; do docker push "$IMAGE_REPO/$n:$APPROVED_SHA"; done
```

```bash
# [READ-ONLY] export digest references only
export FEATURE_IMAGE="$(sed -n 1p "$EV/IMAGES.txt")" SINKS_IMAGE="$(sed -n 2p "$EV/IMAGES.txt")" FLINK_IMAGE="$(sed -n 3p "$EV/IMAGES.txt")"
export FEATURE_IMAGE_SOURCE_SHA=$APPROVED_SHA SINKS_IMAGE_SOURCE_SHA=$APPROVED_SHA FLINK_IMAGE_SOURCE_SHA=$APPROVED_SHA
source scripts/mlops/lib/common.sh && require_digest_pinned_images FEATURE_IMAGE SINKS_IMAGE FLINK_IMAGE
```

### 1.3 Dataset and snapshot

```bash
export DATASET_VERSION=rehearsal-5gb-v1
export B=ewallet-data-ai-platform-hg26-rehearsal-5gb-data          # the only bucket allowed for this dataset
export FEATURE_RUN_ID=<DP3 feature run, e.g. ab-20261110225456-optimized-feat-r261110225459>
export SNAPSHOT_ID=<Feast snapshot, e.g. feast-r5gb-20261111-214544>
export SNAPSHOT_PREFIX="features/offline/snapshots/$DATASET_VERSION/$FEATURE_RUN_ID/$SNAPSHOT_ID"
export MANIFEST_SHA="$(gcloud storage cat "gs://$B/$SNAPSHOT_PREFIX/_control/export_manifest.json" | sha256sum | cut -d' ' -f1)"
```

The values above are the snapshot of the verified runs. A new snapshot comes
from the export in
[`export_gold_to_parquet.py`](../../../ai_platform/features/feast/sources/export_gold_to_parquet.py),
which writes a new snapshot ID and never overwrites an existing one ([LOCAL]
plus [GCS-WRITE]). Check any snapshot before using it:

```bash
# [READ-ONLY] tables present, and Feast point-in-time retrieval matches the Parquet rows
#             (writes only the local --output file; the verified run used --as-of 2026-05-20T12:00:00.5Z)
gcloud storage ls "gs://$B/$SNAPSHOT_PREFIX/"
uv run --locked --project ai_platform/features/feast python -m ai_platform.features.feast.validation.snapshot_retrieval \
  --snapshot-root "gs://$B/$SNAPSHOT_PREFIX" --expected-manifest-sha256 "$MANIFEST_SHA" \
  --as-of <UTC instant inside the snapshot> --sample-size 5 --output "$EV/historical_retrieval.json"
```

### 1.4 Prove the Jobs' permissions

```bash
# [DRY-RUN] render the probe Job
FEAST_ONLINE_IMAGE="$FEATURE_IMAGE" PROBE_BUCKET="$B" PROBE_SNAPSHOT_PREFIX="$SNAPSHOT_PREFIX" \
  PROBE_EXPECTED_MANIFEST_SHA256="$MANIFEST_SHA" scripts/mlops/feature_store_iam_probe.sh "fs-iam-probe-$(date -u +%Y%m%d%H%M%S)"
# [K8S-MUTATION + GCS-WRITE] run it: creates one probe object; expect "status": "PASS"
FEAST_ONLINE_IMAGE="$FEATURE_IMAGE" PROBE_BUCKET="$B" PROBE_SNAPSHOT_PREFIX="$SNAPSHOT_PREFIX" \
  PROBE_EXPECTED_MANIFEST_SHA256="$MANIFEST_SHA" scripts/mlops/feature_store_iam_probe.sh "fs-iam-probe-$(date -u +%Y%m%d%H%M%S)" --execute \
  | tee "$EV/iam-probe.json"
```

The probe passes only if the manifest reads with the right digest, the snapshot
lists, a create in `features/_iam-probe/` succeeds once and is then refused
(412), and writes to `lakehouse/` or `features/offline/` and a list of
`lakehouse/` are refused (403).

## 2. Redis: pick empty databases and point the verification Secrets at them

```bash
# [READ-ONLY] size and owner marker of every database, and memory
R() { kubectl --context "$KUBE_CONTEXT" -n feature-store exec statefulset/redis -c redis -- \
      sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" exec redis-cli --no-auth-warning -n "$0" "$@"' "$@"; }
for db in $(seq 0 15); do echo "db $db size $(R $db DBSIZE) owner $(R $db EXISTS __ewallet_feature_store_campaign_owner_v1__)"; done | tee "$EV/redis-db-scan.txt"
R 0 INFO memory | grep -E '^used_memory:|^maxmemory:'
```

Choose `ROW11_DB` in 2–7 and `ROW12_DB` in 8–15 with size 0 and no owner.

```bash
# [K8S-MUTATION] repoint the two verification-only Secrets without printing the connection string
export ROW11_DB=<empty db in 2-7> ROW12_DB=<empty db in 8-15>
for pair in "feast-online-redis-rehearsal:$ROW11_DB" "feast-online-redis-stream:$ROW12_DB"; do
  name=${pair%%:*} db=${pair#*:}
  kubectl --context "$KUBE_CONTEXT" -n ml-platform get secret feast-online-redis -o jsonpath='{.data.connection_string}' \
    | base64 -d | sed -E 's/,db=[0-9]+//; s/$/,db='"$db"'/' \
    | kubectl --context "$KUBE_CONTEXT" -n ml-platform create secret generic "$name" \
        --from-file=connection_string=/dev/stdin --dry-run=client -o yaml \
    | kubectl --context "$KUBE_CONTEXT" -n ml-platform apply -f - >/dev/null
  kubectl --context "$KUBE_CONTEXT" -n ml-platform label secret "$name" app.kubernetes.io/part-of=ewallet-fs-verify --overwrite
done
```

### 2.1 Redis restart and ownership

The owner marker includes a fingerprint of the Redis server's `run_id`. After a
Redis restart the fingerprint changes, and every run against the old database
stops. This is intended. Do not rewrite the marker. Choose a new empty database
and a new registry or campaign ID. If persistence, data or ownership is
uncertain, use a dedicated Redis instance.

## 3. Batch incremental materialization

The current path is the canonical Delta source in 3.5. Sections 3.1 and 3.3–3.4
were written for the historical Parquet-snapshot mode (FS-11); 3.5 reuses 3.2,
the dry-run/execute pattern of 3.3 and the checks of 3.4, with the differences it
states. Section 3.1 applies to snapshot mode only.

### 3.1 Bootstrap a new registry (snapshot mode)

The DAG refuses a FeatureView that has never been materialized. A new registry
therefore needs one explicit base load. The base load is setup, not
incremental evidence; keep its output separate.

```bash
export FS11_ID="fs11-r5gb-$(date -u +%Y%m%d%H%M)"
export FEAST_OFFLINE_DATA_ROOT="gs://$B/$SNAPSHOT_PREFIX"
export ONLINE_REGISTRY_URI="gs://$B/features/registries/$DATASET_VERSION/online/$FS11_ID/registry.db"
export FEAST_ONLINE_IMAGE="$FEATURE_IMAGE" ONLINE_STORE_ID=rehearsal-online EXECUTION_POLICY=verification
export FEAST_REDIS_SECRET=feast-online-redis-rehearsal REDIS_CAMPAIGN_ID="$FS11_ID"
export ESTIMATED_REDIS_BYTES=<entities in base + incremental windows × 512>   # 120000000 for the verified windows
export EWALLET_C1_EVIDENCE_ROOT="$EV/row11" O="$EV/row11/bootstrap"; mkdir -p "$O"
J=scripts/mlops/feast_online_job.sh
# [DRY-RUN] without --execute, every call below only prints its Job
# [REDIS-WRITE] claim the database (CLAIMED, or OWNED on a retry)
$J "fs11-claim-$(date -u +%H%M%S)" --execute -- claim | tee "$O/01-redis-claim.json"
# [GCS-WRITE] create the registry with the four FeatureViews
$J "fs11-apply-$(date -u +%H%M%S)" --execute -- apply | tee "$O/02-apply.json"
# [READ-ONLY Job] each view's source time range and watermark
$J "fs11-state0-$(date -u +%H%M%S)" --execute -- state | tee "$O/03-state-before.json"
```

Choose `BASE_START < BASE_END` inside the time range of all four views, and
leave genuine rows after `BASE_END` for the incremental run. For the 5 GB
snapshot the verified run used `[2026-05-31T12:00Z, 18:00Z)` as the base and
`18:00Z → 23:00Z` as the incremental window.

```bash
export BASE_START=<UTC> BASE_END=<UTC>
# [REDIS-WRITE + GCS-WRITE] base load, then state and readback
$J "fs11-base-$(date -u +%H%M%S)" --execute -- materialize --start "$BASE_START" --end "$BASE_END" | tee "$O/04-base-materialize.json"
$J "fs11-state1-$(date -u +%H%M%S)" --execute -- state | tee "$O/05-state-after.json"
$J "fs11-base-read-$(date -u +%H%M%S)" --execute -- parity --cutover "$BASE_END" \
  --sample-window-start "$BASE_START" --sample-size 5 | tee "$O/06-base-readback.json"
```

Continue only if the claim is `CLAIMED`/`OWNED`, `02` lists four views, every
`materialized_end` in `05` equals `BASE_END`, and `06` is `PASS` with non-zero
comparisons.

### 3.2 Start DataHub and the isolated Airflow

```bash
# [LOCAL] DataHub quickstart (about 5 GiB RAM; check free -g first)
DATAHUB_PYTHON="$HOME/miniconda3/envs/datahub/bin/python" DATAHUB_PULL_IMAGES=false DATAHUB_MAPPED_GMS_PORT=18080 \
  ./data_platform/metadata/datahub/runtime/start_datahub.sh start
curl -fsS http://127.0.0.1:18080/health && export DATAHUB_GMS_URL=http://127.0.0.1:18080
# [LOCAL] Airflow 3 with its own AIRFLOW_HOME, database and port 8094
A=scripts/mlops/fs11_isolated_airflow.sh
$A start && $A airflow dags list-import-errors && $A airflow dags unpause feast_incremental_materialization
```

The Airflow tasks inherit this shell's `KUBECONFIG`, `KUBE_CONTEXT`,
`EWALLET_C1_EVIDENCE_ROOT` and `DATAHUB_GMS_URL`. If DataHub requires a token,
export `DATAHUB_GMS_TOKEN` in the shell; never put it in DagRun parameters.

### 3.3 Dry run, then execute

```bash
# [LOCAL] the request; target_end is the end of the incremental window
python3 - "$EV/fs11-dry.json" <<'PY'
import json, os, sys
json.dump({"mode": "dry_run", "approval": "", "data_bucket": os.environ["B"],
  "dataset_version": os.environ["DATASET_VERSION"], "feature_run_id": os.environ["FEATURE_RUN_ID"],
  "feast_snapshot_id": os.environ["SNAPSHOT_ID"], "online_registry_id": os.environ["FS11_ID"],
  "online_store_id": "rehearsal-online", "estimated_redis_bytes": int(os.environ["ESTIMATED_REDIS_BYTES"]),
  "target_end": os.environ["TARGET_END"], "streaming_cutover": "", "max_window_hours": 6, "sample_size": 5,
  "expected_manifest_sha256": os.environ["MANIFEST_SHA"], "feast_online_image": os.environ["FEATURE_IMAGE"],
  "feast_redis_secret": "feast-online-redis-rehearsal", "git_sha": os.environ["APPROVED_SHA"]},
  open(sys.argv[1], "x"), indent=2)
PY
wait_run() { until s=$($A airflow dags state feast_incremental_materialization "$1" 2>/dev/null | tail -1 | cut -d, -f1); [[ $s == success || $s == failed ]]; do sleep 20; done; echo "$1 $s"; }

# [DRY-RUN] eight tasks; renders Jobs and DataHub records, changes nothing
export FS11_DRY="manual__fs11-dry-$(date -u +%Y%m%dT%H%M%SZ)"
$A airflow dags trigger feast_incremental_materialization --run-id "$FS11_DRY" --conf "$(tr -d '\n' < "$EV/fs11-dry.json")"
wait_run "$FS11_DRY"

# [LOCAL] the execute request differs only in mode and the dry run's approval token
TOKEN=$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["approval_token_for_this_window"])' "$EWALLET_C1_EVIDENCE_ROOT/$FS11_DRY/01-config.json")
python3 -c 'import json,sys;c=json.load(open(sys.argv[1]));c.update(mode="execute",approval=sys.argv[3]);json.dump(c,open(sys.argv[2],"x"),indent=2)' \
  "$EV/fs11-dry.json" "$EV/fs11-exec.json" "$TOKEN"

# [K8S-MUTATION + REDIS-WRITE + GCS-WRITE + DataHub write] the incremental run (about 15 minutes)
export FS11_RUN="manual__fs11-$(date -u +%Y%m%dT%H%M%SZ)"
$A airflow dags trigger feast_incremental_materialization --run-id "$FS11_RUN" --conf "$(tr -d '\n' < "$EV/fs11-exec.json")"
wait_run "$FS11_RUN"
RUN_DIR="$EWALLET_C1_EVIDENCE_ROOT/$FS11_RUN"
sha256sum "$RUN_DIR"/*.json > "$RUN_DIR/SHA256SUMS"; echo "$APPROVED_SHA" > "$RUN_DIR/GIT_SHA"
```

### 3.4 Check the result

```bash
# [READ-ONLY]
python3 - "$RUN_DIR" <<'PY'
import json, sys
from pathlib import Path
d = Path(sys.argv[1]); load = lambda n: json.loads((d / n).read_text())
w, m, r, h = load("03-window.json"), load("04-materialize.json"), load("06-readback.json"), load("08-datahub-lineage.json")
print("decision", w["decision"]["state"], w["decision"]["start"], "->", w["decision"]["end"])
print("job", m["job_name"], m["evidence"]["registry_generation_before"], "->", m["evidence"]["registry_generation_after"])
print("readback", r["status"], r["evidence"]["comparisons"], "comparisons", r["evidence"]["mismatch_count"], "mismatches")
print("datahub", h.get("verification_status"))
PY
```

Accept the run only if the DagRun is `success` and the decision is `NEW_WINDOW`
(or a `PARTIAL` that loads only the views that need it). The registry generation
must change, readback must show non-zero comparisons and 0 mismatches, and
DataHub must report `PASS` when `DATAHUB_GMS_URL` names a real GMS; without one the
stage reports `DISABLED` and publishes nothing (the materialization is unaffected).
`COMPLETED` and `NO_NEW_DATA` are valid no-ops, not incremental loads.

To view the result:

- Airflow at http://127.0.0.1:8094: DAG `feast_incremental_materialization`,
  then the run, then the Graph view.
- DataHub at http://localhost:9002: search `materialize_window`, then open the
  Lineage tab.

If DataHub shows no lineage although the task passed, check the OpenSearch disk.
Above the 95 % flood-stage watermark the indices turn read-only and index writes
are lost. Free disk, remove the read-only block, then restore the indices of only
the affected URNs through `POST /openapi/operations/elasticSearch/restoreIndices`.
Never run a full reindex with `clean`.

### 3.5 Canonical Delta source (FS-01)

`source_kind=canonical` runs the same DAG against the canonical Delta tables
(`gs://<bucket>/lakehouse-v2/features`) instead of a Parquet snapshot. It is for
verification stores only (`canonical-verify` DB 1, `rehearsal-online` DBs 2–7). It
refuses DB 0, and the DAG pins `C1_EXECUTION_POLICY=verification`. The production
DB 0 stays on the P1 path: bootstrap (7.2), then the Feature Writer.

What the stages do in this mode:

- `source` runs a read-only `inspect` Job. It checks the four views and 31 features,
  and attests one Delta version per table.
- `window` reads the state record that the materialize Job keeps in the claimed
  database. A store without progress needs an explicit `initial_start`.
- `materialize` refuses in two cases:
  - a table moved past its attested version with a commit that changes rows inside
    the window;
  - since the recorded progress, a commit removed rows or added rows at or before
    `materialized_end` (`HISTORICAL_CORRECTIONS_PENDING`). A DP3 correction reaches
    Redis only through OnlineCorrections, or through a fresh verification database.
- `datahub` registers each canonical Delta table
  (`gs://<bucket>/lakehouse-v2/features/feat_*`) as a DataHub dataset
  (`datasetProperties` and the contract `schemaMetadata`, with its attested Delta
  version), and publishes four edges from each table through `materialize_window` to
  its Feast Online FeatureView. The job metadata carries the attested Delta versions.
  A `NEW_WINDOW` run writes 15 aspects and reads every one back. As in snapshot mode,
  a `COMPLETED` or `NO_NEW_DATA` run is `SKIPPED`, and without `DATAHUB_GMS_URL` the
  stage reports `DISABLED`.

The streaming cutover is the P1 feature-state `T0`. Feature Writer rows lie at or
after it and are never loaded by this DAG.

```bash
# [LOCAL] F9 Feast image with the canonical operator (Dockerfile prints F9_FEAST_IMPORT_PASS)
docker build -f infra/kubernetes/kfp/image/Dockerfile.feast -t "$IMAGE_REPO/f9-feast-prep:fs01-${APPROVED_SHA:0:8}" .
# [GCS-WRITE: Artifact Registry] push; the KFP pin F9_FEAST_IMAGE is not changed
docker push "$IMAGE_REPO/f9-feast-prep:fs01-${APPROVED_SHA:0:8}"
export CANONICAL_IMAGE="$IMAGE_REPO/f9-feast-prep@$(gcloud artifacts docker images describe \
  "$IMAGE_REPO/f9-feast-prep:fs01-${APPROVED_SHA:0:8}" --format='value(image_summary.digest)')"
```

Pick an empty database in 2–7 and point `feast-online-redis-rehearsal` at it
(section 2). Then write the request:

```bash
export FS01_ID="fs01-$(date -u +%Y%m%d%H%M)" B=ewallet-data-ai-platform-hg26-rehearsal-5gb-data
export CUTOVER=2026-12-05T14:56:12.904908Z ESTIMATED_REDIS_BYTES=120000000
# [LOCAL] request; feature_run_id and feast_snapshot_id only label the run in this mode
python3 - "$EV/fs01-initial-dry.json" <<'PY'
import json, os, sys
json.dump({"mode": "dry_run", "approval": "", "data_bucket": os.environ["B"],
  "dataset_version": "rehearsal-5gb-v1", "feature_run_id": "canonical-delta",
  "feast_snapshot_id": "canonical-delta", "online_registry_id": os.environ["FS01_ID"],
  "online_store_id": "rehearsal-online", "estimated_redis_bytes": int(os.environ["ESTIMATED_REDIS_BYTES"]),
  "source_kind": "canonical", "initial_start": "2026-05-31T12:00:00Z", "target_end": "2026-05-31T18:00:00Z",
  "streaming_cutover": os.environ["CUTOVER"], "max_window_hours": 6, "sample_size": 5,
  "expected_manifest_sha256": "", "feast_online_image": os.environ["CANONICAL_IMAGE"],
  "feast_redis_secret": "feast-online-redis-rehearsal", "git_sha": os.environ["APPROVED_SHA"]},
  open(sys.argv[1], "x"), indent=2)
PY
```

Dry-run the request as in 3.3. Then claim the database once, with the request that the
dry run recorded:

```bash
# [REDIS-WRITE] owner marker only; expect CLAIMED (OWNED on a retry)
CFG="$EWALLET_C1_EVIDENCE_ROOT/$FS01_DRY/01-config.json"
export FEAST_SOURCE_KIND=canonical DATA_BUCKET=$B FEAST_ONLINE_IMAGE=$CANONICAL_IMAGE \
  ONLINE_STORE_ID=rehearsal-online EXECUTION_POLICY=verification FEAST_REDIS_SECRET=feast-online-redis-rehearsal \
  REDIS_CAMPAIGN_ID=$FS01_ID DATASET_VERSION=rehearsal-5gb-v1 FEATURE_RUN_ID=canonical-delta SNAPSHOT_ID=canonical-delta \
  FEAST_OFFLINE_DATA_ROOT="gs://$B/lakehouse-v2/features" ONLINE_REGISTRY_URI="redis-state://rehearsal-online/$FS01_ID" \
  MATERIALIZATION_REQUEST_B64="$(python3 -c 'import json,sys,base64;print(base64.b64encode(json.dumps(json.load(open(sys.argv[1]))["request"],sort_keys=True).encode()).decode())' "$CFG")"
scripts/mlops/feast_online_job.sh "fs01-claim-$(date -u +%H%M%S)" --execute -- claim | tee "$EV/fs01-claim.json"
```

Execute the initial request with the dry run's approval token (3.3), then check it (3.4).
For the next window, write a new request with `initial_start: ""` and a later `target_end`
(at most `max_window_hours` after the recorded end), then dry-run it and execute it.

In this mode the registry generation in `04-materialize.json` stays `null`: progress
is the state record in the claimed database, and 3.4's generation check does not
apply. Accept a run when the DagRun is `success`, the decision is `NEW_WINDOW` (or a
`PARTIAL` that loads only the views that need it), readback is `PASS` with 155
comparisons and 0 mismatches, and `08-datahub-lineage.json` reports `PASS` with 15
aspects verified when DataHub is configured.

To check DataHub beyond the readback, query the graph: the four canonical URNs must
exist, and `searchAcrossLineage` from `materialize_window` must return four upstream
tables. In the UI, open `materialize_window`, then Lineage, then Explorer.

Expected results:

| Run | Expected result |
|---|---|
| Initial | `NEW_WINDOW` from `initial_start`; readback `PASS` |
| Incremental | `NEW_WINDOW` from the recorded end; readback `PASS` |
| Same request again (new run ID, same token) | `COMPLETED`; materialize `SKIPPED` |
| `initial_start` on a store with progress | `window` fails (`initial_start was given …`) |
| `target_end` after the cutover | `config` fails |
| Materialize pod killed | Attempt 1 fails. The automatic retry starts attempt 2, which reloads the same window idempotently: Feast skips rows that are not newer than the stored ones, and progress is written only after the load |

Before and after the campaign, record `R 0 DBSIZE` and `R 0 INFO memory` (section 2).
They must not change because of this campaign.

#### Cleanup of a verification database (optional)

Keeping the database claimed is always allowed. To remove its feature keys, use the
existing `ops.mlops.online_parity drop` command (in the F9 image). It deletes only this
project's keys (`*ewallet_fraud_online`), never runs `FLUSHDB`, and refuses DB 0. Do not
use `DEL` loops, `FLUSHDB` or `FLUSHALL`.

Check the identity and ownership of the database first, and stop if any check fails:

```bash
export CLEAN_DB=<verification db, 2-7> CLEAN_CAMPAIGN=<its FS01_ID>
# [READ-ONLY] the number is a rehearsal-online database, never 0
[[ $CLEAN_DB =~ ^[2-7]$ ]] && echo DB_IN_BINDING
# [READ-ONLY] the owner marker names this campaign and store; record the sizes
R "$CLEAN_DB" GET __ewallet_feature_store_campaign_owner_v1__ \
  | python3 -c 'import json,sys,os;o=json.load(sys.stdin);assert (o["campaign_id"],o["online_store_id"])==(os.environ["CLEAN_CAMPAIGN"],"rehearsal-online"),o;print("OWNER_OK")'
R "$CLEAN_DB" DBSIZE | tee "$EV/cleanup-db$CLEAN_DB-before.txt"; R 0 DBSIZE | tee "$EV/cleanup-db0-before.txt"
```

Continue only after `DB_IN_BINDING` and `OWNER_OK`. The Job selects the database
explicitly with `--db`; the Secret supplies only the host and password:

```bash
# [K8S-MUTATION + REDIS-WRITE] project keys of CLEAN_DB only
cat <<EOF | kubectl --context "$KUBE_CONTEXT" apply -f -
apiVersion: batch/v1
kind: Job
metadata: {name: fs01-drop-db${CLEAN_DB}, namespace: ml-platform}
spec:
  backoffLimit: 0
  activeDeadlineSeconds: 900
  ttlSecondsAfterFinished: 86400
  template:
    metadata:
      labels: {app.kubernetes.io/name: feast-online-operator, app.kubernetes.io/component: online-drop}
    spec:
      serviceAccountName: feast-offline-reader
      restartPolicy: Never
      securityContext: {runAsNonRoot: true, runAsUser: 65532, runAsGroup: 65532, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: drop
          image: ${CANONICAL_IMAGE}
          command: ["python", "-m", "ops.mlops.online_parity", "--features-root", "/unused",
                    "--registry", "/tmp/registry.db", "--db", "${CLEAN_DB}", "drop"]
          env:
            - {name: HOME, value: /tmp}
            - name: EWALLET_REDIS_CONNECTION_STRING
              valueFrom: {secretKeyRef: {name: feast-online-redis-rehearsal, key: connection_string}}
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: ["ALL"]}}
          volumeMounts: [{name: tmp, mountPath: /tmp}]
      volumes: [{name: tmp, emptyDir: {sizeLimit: 1Gi}}]
EOF
kubectl --context "$KUBE_CONTEXT" -n ml-platform wait --for=condition=complete job/fs01-drop-db$CLEAN_DB --timeout=900s
kubectl --context "$KUBE_CONTEXT" -n ml-platform logs job/fs01-drop-db$CLEAN_DB | tee "$EV/cleanup-db$CLEAN_DB-drop.json"
# [READ-ONLY] expect "status": "DROPPED", "redis_db": CLEAN_DB, keys_remaining 2; DB 0 unchanged
R "$CLEAN_DB" DBSIZE; R 0 DBSIZE | diff - "$EV/cleanup-db0-before.txt" && echo DB0_UNCHANGED
```

The two keys that remain are the owner marker and the FS-01 state record. Do not run
FS-01 against that database again: its state record still claims progress that the
dropped keys held. A new campaign claims another empty database.

## 4. Streaming campaign

```bash
# [READ-ONLY] campaign variables; every path derives from the namespace
export BLOCK_A_NAMESPACE="verify-fs12-$(date -u +%Y%m%d%H%M%S)"
export APPROVED_DATA_BUCKET=$B OFFLINE_FEATURE_ROOT="gs://$B/streaming-features"
export FEAST_OFFLINE_DATA_ROOT="$OFFLINE_FEATURE_ROOT/campaigns/$BLOCK_A_NAMESPACE/runs/$BLOCK_A_NAMESPACE/offline"
export HISTORY_ROOT="gs://$B/streaming-history/$BLOCK_A_NAMESPACE"
export ONLINE_REGISTRY_URI="gs://$B/features/registries/$DATASET_VERSION/online/$BLOCK_A_NAMESPACE/registry.db"
export ONLINE_STORE_ID=rehearsal-stream FEAST_REDIS_SECRET=feast-online-redis-stream
export FEAST_SNAPSHOT_ID=$SNAPSHOT_ID BLOCK_A_ESTIMATED_REDIS_BYTES=10000000 BLOCK_A_EVIDENCE_ROOT="$EV/row12"
unset FEAST_ONLINE_IMAGE REDIS_CAMPAIGN_ID ESTIMATED_REDIS_BYTES
S=scripts/streaming/block_a_cloud.sh
```

```bash
# [DRY-RUN] render the stack and Jobs, and print what each step would do
$S render "$BLOCK_A_NAMESPACE" > "$EV/row12-render.yaml"
$S preflight "$BLOCK_A_NAMESPACE"
$S deploy "$BLOCK_A_NAMESPACE"
$S run "$BLOCK_A_NAMESPACE"
```

Check the render before executing. It must contain the Redpanda and Flink
Deployments and the six Jobs, with every image as a digest, labels for exactly
this namespace, and the derived Offline root.

```bash
# [REDIS-WRITE] claim the campaign database; expect preflight=PASS claim=CLAIMED
$S preflight "$BLOCK_A_NAMESPACE" --execute --approve-redis-claim
# [GCS-WRITE] the campaign's registry (create-only; refuses an existing registry)
FEAST_ONLINE_IMAGE="$SINKS_IMAGE" EXECUTION_POLICY=verification REDIS_CAMPAIGN_ID="$BLOCK_A_NAMESPACE" \
  SNAPSHOT_ID="$FEAST_SNAPSHOT_ID" ESTIMATED_REDIS_BYTES="$BLOCK_A_ESTIMATED_REDIS_BYTES" \
  scripts/mlops/feast_online_job.sh "fs12-apply-$(date -u +%H%M%S)" --execute -- apply | tee "$EV/row12-registry-apply.json"
# [K8S-MUTATION] Redpanda and Flink
$S deploy "$BLOCK_A_NAMESPACE" --execute
# [K8S-MUTATION + GCS-WRITE + REDIS-WRITE] topics, Flink job, writers, scenario
$S run "$BLOCK_A_NAMESPACE" --execute
# [K8S-MUTATION] validator Job and evidence collection; exits non-zero unless verification=PASS
$S collect "$BLOCK_A_NAMESPACE" --execute
```

### 4.1 Check the result

```bash
# [READ-ONLY] independent digest check of the report
RUN_DIR="$BLOCK_A_EVIDENCE_ROOT/$BLOCK_A_NAMESPACE"
uv run --locked --project infra/docker/streaming-sinks python -m data_platform.streaming.verification.cli \
  check-report --report "$RUN_DIR/consistency-report.json" | tee "$RUN_DIR/check-report.txt"
sha256sum "$RUN_DIR"/* > "$RUN_DIR/SHA256SUMS"; echo "$APPROVED_SHA" > "$RUN_DIR/GIT_SHA"

# [READ-ONLY] Flink Dashboard at http://127.0.0.1:8081 (Ctrl-C to stop the forward)
kubectl --context "$KUBE_CONTEXT" -n ml-platform port-forward svc/block-a-flink-jobmanager 8081:8081
# [READ-ONLY] Jobs, Offline files and Online keys
kubectl --context "$KUBE_CONTEXT" -n ml-platform get jobs -l app.kubernetes.io/part-of=ewallet-block-a -o wide
gcloud storage ls --recursive "$FEAST_OFFLINE_DATA_ROOT/" | grep '\.parquet$' | awk -F/ '{print $(NF-1)}' | sort | uniq -c
R "$ROW12_DB" DBSIZE
```

Accept the campaign only if `collect` and `check-report` both exit 0 and the
report shows the following:

- `status` is PASS, with `entities_compared` above 0;
- `direct_offline_online_comparison` is PASS, with 0 mismatches;
- `comparison.counts` has `MISMATCH`, `MISSING` and `STALE` all at 0;
- `offline_verification` reports `PIT_VALUES_VERIFIED` for every row retrieved.

On the dashboard, the Flink job must be `RUNNING` with every task running and
no failed checkpoints. Close the port-forward when you are done. If a forward
from an earlier session is still open, find it with
`pgrep -a kubectl | grep port-forward` and stop it by PID.

### 4.2 Clean up the campaign

```bash
# [K8S-MUTATION] deletes only objects labelled with this namespace; GCS data, Redis keys, registry and evidence remain
$S cleanup "$BLOCK_A_NAMESPACE" --execute
```

A failed campaign keeps its objects until this cleanup, so its logs can be
collected first. Never reuse a completed Job as evidence for a new run. Clean
up, then run a new namespace.

## 5. Stop and sleep

```bash
# [LOCAL]
scripts/mlops/fs11_isolated_airflow.sh stop
./data_platform/metadata/datahub/runtime/start_datahub.sh stop
# [READ-ONLY] expect SAFE_TO_SLEEP
python3 ops/gcp/cloud_lab.py --kubeconfig "$KUBECONFIG" plan-sleep
# [COST]
CLOUD_LAB_APPROVED=yes python3 ops/gcp/cloud_lab.py --kubeconfig "$KUBECONFIG" sleep --execute --confirm-cluster ewallet-dev
kubectl --context "$KUBE_CONTEXT" get nodes          # expect: No resources found
```

Keep Redis keys, registries, GCS objects, DataHub records and evidence. Redis
loss is repaired by materializing again, never by flushing.

## 6. Local checks without the cluster

These checks need no cloud access and should pass before any cloud run:

```bash
# [LOCAL] Feast, planning, operator, DataHub lineage, IAM probe
uv run --locked --project ai_platform/features/feast --with pytest python -m pytest -q \
  tests/unit/test_feast_incremental_plan.py tests/unit/test_feast_incremental_orchestration.py \
  tests/integration/test_feast_online_operator.py tests/unit/test_feast_snapshot_retrieval.py \
  tests/unit/test_feast_selection_from_dp3.py tests/unit/test_feature_store_iam_probe.py
# [LOCAL] streaming: Flink operators, writers, validator, runner render and safety checks
uv run --locked --project infra/docker/streaming-sinks --with pytest python -m pytest -q tests/streaming
# [LOCAL] the DAG imports and has eight ordered tasks (Airflow environment)
python -m unittest tests.unit.test_feast_materialization_dag
```

`tests/integration/test_feast_online_operator.py` also runs a real Feast
claim, apply, materialization and parity against a disposable loopback Redis.
The test flushes that Redis, so never point it at a shared one. Like the real
store, it must have bounded memory and `noeviction`:

```bash
# [LOCAL]
docker run -d --rm --name fs-test-redis -p 127.0.0.1:16379:6379 redis:7.4.2-alpine \
  redis-server --maxmemory 256mb --maxmemory-policy noeviction
EWALLET_TEST_REDIS_URL=redis://127.0.0.1:16379 uv run --locked --project ai_platform/features/feast \
  --with pytest python -m pytest -q tests/integration/test_feast_online_operator.py
docker stop fs-test-redis
```

The local stack of real Redpanda, Flink, writers, Feast and Redis in Docker
(used for the replay check) is described in the
[C runbook, section 3.1](C_DATA_PLATFORM_RUNBOOK.md#31-local-rehearsal).

## 7. Production Online Store and Fraud API integration

Sections 1–6 verify the Feature Store on isolated databases. This section covers the
canonical 5 GB path into production. Step states: `ACCEPTED`, `READY_TO_RUN`,
`IMPLEMENTATION_PENDING`, `OWNER_APPROVAL_REQUIRED`. Labels as in the
[safety classes](#safety-classes).

| Item | State | Basis |
|---|---|---|
| Feast 0.68 Offline over canonical Delta (`lakehouse-v2/features`, DuckDB) | `ACCEPTED` | DATA-R1 G-FEAST-1 on GKE: 3,887 lookups, 31 features, 0 mismatches (`~/ewallet-evidence/data-r1/final-iam/DATA_R1_LIFECYCLE_CLOSURE_REPORT.md`); ML-R1 KFP run read the same tables (`~/ewallet-evidence/ml-r1/integration/ML_R1_GCP_ACCEPTANCE_REPORT.md` §4) |
| Production Online ownership | rule | Redis DB 0 through Secret `feast-online-redis` serves the Fraud API. It is the only `canonical-online` store (`EXECUTION_POLICY=production` in `scripts/mlops/feast_online_job.sh`). Owner decision 2026-12-06: canonical 5 GB (`rehearsal-5gb-v1`) is the only production dataset; the binding admits only it and refuses `canonical-100gb-v1` (whose GCS data is kept). The Feature Writer, the Feature API and DB 0 use the registry `features/registries/rehearsal-5gb-v1/online/production-v1/registry.db`. Before the first writer start, `online-bootstrap-job.yaml.tmpl` with `BOOTSTRAP_MODE=check` decodes every DB 0 project key (read-only) and counts canonical keys, bootstrap-added keys and keys of other entities; nothing is flushed or overwritten (C_DATA_PLATFORM §0.6) |
| Canonical bootstrap | `ACCEPTED` on GKE (P1 2026-12-05) | `ops/mlops/online_parity.py bootstrap` through `infra/kubernetes/streaming-block-a/online-bootstrap-job.yaml.tmpl`. Window 2026-05-31 22:00–24:00: DB 13 rehearsal 8,689 keys, compare 0 mismatches, rerun refused, rollback to 0; then DB 0 additive 8,689 keys (173,382 → 182,071, 0 existing keys, compare PASS). DB 0 rollback manifest sha256 `ee68bc8a…` in `~/ewallet-evidence/p1/gcp-20261205T124023Z/06-redis/`. The keys survived a Redis restart (AOF) |
| Streaming incremental updates | `ACCEPTED` on GKE for the path (P1 final 2026-12-06: Flink → Writer → Delta + DB 0 → Feature API, values equal); known limitation: bootstrap window defect, fix `LOCAL_PASS`, not deployed; existing checkpoints keep the affected window state (C_DATA_PLATFORM §0.6). P1 lifecycle `P1_LIFECYCLE_ACCEPTED_WITH_KNOWN_LIMITATIONS` | The single Feature Writer inserts absent `(entity, event_timestamp)` keys into the canonical Delta tables and mirrors the stored row to Redis (`data_platform/streaming/sinks/feature_writer.py`) |
| DP3 corrections in Redis | `ACCEPTED` on GKE DB 0 (P1 final 2026-12-06: DP3 v2 correction → Writer → Feature API) | Feast skips a write whose timestamp is not newer than the stored one, so a DP3 correction at the same key never arrives by push. Every 60 s the Feature Writer reads the Change Data Feed of DP3's commits since its last recorded table version (Delta app transaction `<group>/online-corrections`). For each touched entity it writes the current canonical latest row through Feast with `skip_dedup`. A Redis row newer than canonical can only be a key DP3 deleted, so it is replaced too. The value always comes from the current snapshot, so an older correction cannot win. It runs only while the single replica owns every online partition. Residual: an entity whose canonical rows were all deleted keeps its last Redis row (counted as `entities_without_rows`; Feast has no per-entity delete) |
| Zero rolling values for a new event | Correct by design (P1 check) | Each 24 h/7 d/5 m feature of a row at T covers `[T − window, T)`: strictly earlier events of that entity. A new event whose entity's newest history is months old (P1 local run: May history, December event) therefore gets 0 counts, sums and rates. These are true values, not missing data, and DP3 computes the same (parity 62/0). A second event of the same entity inside the window gets non-zero values |
| 31-feature parity, DB 0 vs canonical | `READY_TO_RUN` (`READ_ONLY` compare) | `online_parity.py compare`; FAILs on DB 0 today (ML-R1 report §7) |
| Feature freshness | rule | Rows keep their real timestamps. The Fraud API rejects any feature older than 10 minutes (`StaleFeatureError`), so a bootstrapped May 2026 row is never served as current; live freshness comes only from new CDC events |
| Fraud API on canonical features | Feature lookup `ACCEPTED` on GKE; predict needs KServe (P3) | P1 GKE: official Feature API `/v1/features/lookup` on DB 0 returned 31 features (HTTP 200) at feature time + 30 s and 424 `stale_feature` now. Same `FeastOnlineAdapter` as `/v1/fraud/predict`. Local P1 run: Feast 0.68 bootstrap and Feast 0.67 writer, read by the Fraud API's Feast 0.66 adapter, 31 features at the new event's timestamp |
| Redis rollback and recovery | rule | below |

DB 13 was used by ML-R1 as an isolated parity database and emptied afterwards. It is
never production, but do not assume it is free: check `DBSIZE` and key owners before use,
and clean up only with the bootstrap's rollback manifest or `drop` (project keys only,
never `FLUSHDB`). Never overwrite DB 0 without an explicit owner approval naming the
window, the source version and the rollback.

### 7.1 Read-only checks on DB 0 (`READ_ONLY`)

```bash
R 0 DBSIZE
R 0 INFO memory | grep -E '^used_memory:|^maxmemory:|^maxmemory_policy:'
R 0 INFO persistence | grep -E '^aof_enabled:|^aof_last_write_status:'
```

`R` is the helper from section 2. Then run the compare-only parity: the ML-R1 Job's first
block (`== db0-readonly`) compares DB 0 with `lakehouse-v2/features` without writing.
**PASS** for production integration: 0 missing, 0 mismatched, 0 stale in the sample.

### 7.2 Canonical bootstrap (`REDIS-WRITE`)

Runs in the Feast 0.68 environment (the `f9-feast-prep` image on GKE, as the ML-R1
parity Job), reading the canonical Delta features read-only:

```bash
P="python -m ops.mlops.online_parity --features-root /data/features --registry /tmp/registry.db"
$P --db <isolated db> bootstrap --start <window start> --end <window end> --rollback-manifest /tmp/boot.json
$P --db <isolated db> compare --as-of <window end> --sample-size 20         # expect PASS
$P --db <isolated db> rollback --manifest /tmp/boot.json                    # cleanup: only the keys it added
```

On GKE the same commands run as the Job in `infra/kubernetes/streaming-block-a/online-bootstrap-job.yaml.tmpl`
(KSA `feast-offline-reader`, inline read-only GCS FUSE volume, pod label
`feast-online-operator`). `BOOTSTRAP_MODE=rehearsal` runs bootstrap, compare, a refused
rerun and the rollback; `keep` runs bootstrap and compare (the only mode allowed on DB 0).
The Job prints the manifest as gzip+base64 with its SHA-256: decode it from `kubectl logs`
and check the hash before the pod is removed.

`--rollback-manifest` lists the Feast keys of every canonical entity in the window before
writing. If any of them already exists the run stops; `--allow-existing` first saves their
values (Redis `DUMP`) in the manifest. After the run the manifest records the keys it added.
`rollback` deletes exactly those keys and restores the saved ones, and touches nothing else.
Copy the manifest out of the pod (`kubectl cp`) before the pod ends. Local P1 check:
8 keys added, a rerun refused, `--allow-existing` saved 8 keys and its rollback restored
them, rollback deleted the 8 added keys, and an unrelated key survived every step.

The window covers the rows to load: one row per entity, the latest inside it. Feast
skips a row whose timestamp is not newer than the stored one, so a rerun changes nothing
and a newer streaming value is never replaced. The command refuses a Redis without
bounded `noeviction` memory or with less than 10 % free.

**Production key check (`READ_ONLY`).** `$P --db 0 legacy-check --rollback-manifest /tmp/boot.json`
SCANs `*ewallet_fraud_online`, decodes each key's entity and looks it up in the canonical
feature tables. Output: `project_keys`, `canonical_added_by_bootstrap`,
`canonical_collisions` (canonical entity keys not added by the recorded bootstrap),
`other_entities` (keys from earlier datasets) and `undecodable`. Keys that are not
canonical are reported, never deleted.

**DB 0 (`OWNER_APPROVAL_REQUIRED`).** Before: run the read-only checks of 7.1 and record
`DBSIZE`, `used_memory` and the owner marker; estimate the load (entities × about 512 B).
Then run the same command with `--db 0 --production-db0 --rollback-manifest <file>` and
`EWALLET_DB0_BOOTSTRAP_APPROVED=yes` in that command's environment only, followed by
`compare`. Without all three, the command refuses DB 0. Do not pass `--allow-existing`
on DB 0 unless the owner approved overwriting the listed keys.

Run the bootstrap **before** the Feature Writer starts. On its first start the writer
records each feature table's current Delta version as its correction baseline, so DP3
commits made between the bootstrap and that start would not be mirrored. If one
happened, rerun the bootstrap for its window first.

### 7.3 Rollback and recovery

- Redis keeps data on its PVC with append-only persistence (`infra/kubernetes/feast-online/redis.yaml`),
  capped at 768 MB with `noeviction`. A full instance rejects writes to every database, DB 0 included.
- Loss or corruption is repaired by materializing again from the Offline store, never by `FLUSHDB` or `FLUSHALL`.
- Before any DB 0 write, record `DBSIZE` and `used_memory` and keep the previous registry
  object. Rollback of a bootstrap is `rollback --manifest <file>` (stop the Feature Writer
  first, so no added key carries newer streaming data). Unknown production keys are never deleted.

### 7.4 Evidence to capture after the integration is implemented

| Evidence | Screenshot (suggested) | PASS |
|---|---|---|
| DB 0 bootstrap Job and readback | `fs_prod_01_bootstrap_job.png` | Job Complete; readback non-zero comparisons, 0 mismatches |
| Compare-only parity on DB 0 | `fs_prod_02_db0_parity.png` | 0 missing, 0 mismatched, 0 stale |
| Feature Writer running, offsets advancing | `fs_prod_03_feature_writer.png` | consumer lag falls; no dead-letter growth |
| Fraud API prediction with a fresh feature timestamp | `fs_prod_04_fraud_api_fresh.png` | HTTP 200, timestamp inside the expected window |

Store raw output in `~/ewallet-evidence/fs-prod-<UTC>/`. The historical FS-11/FS-12
evidence (2026-11-12, 2026-11-14) stays valid only for the isolated batch and
streaming verification it covers.
