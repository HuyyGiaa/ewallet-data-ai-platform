# canonical-100gb-v2: final 100 GB campaign runbook

The owner runs every long command. Each phase ends with its screenshots and its
docs update. Do not move to the next phase until that is done. The shot names
mirror the 5 GB rehearsal evidence; the `G-*` shots are new and close the
reviewer's gap on 2026-12-04: no proof of the 100 GB generation, and no
duplicate proof.

Screenshots go to `~/ewallet-evidence/100gb-v2/<phase>/` first. The owner moves
them into `docs/evidence/` when the official doc is updated. Every terminal shot
must show the command, `git rev-parse --short HEAD` and `date -u`.

Dataset identity (`data_platform/config/dataset_identity.py`, commit 95f25784):

| Field | Value |
|---|---|
| Version | `canonical-100gb-v2` |
| Bucket / prefix | `gs://ewallet-data-ai-platform-hg26-data/source/canonical-100gb-v2/` |
| Generator config | `data_platform/generation/config/settings_merchant_history.yaml` |
| Shards / seed | 3,721 / 7001 (12,500 users, 300 merchants, 100,000 transactions per shard) |
| Target | 100,000,000,000 bytes ±5% |
| Expected logical transactions | 372,100,000 |
| Expected added duplicates | 7,442,000 (2.00%, `duplicate_rate_offline: 0.02`) |

## Phase 1: generation (GKE asleep)

Preconditions: GKE asleep (`kubectl get nodes` shows none or fails),
`df -h ~` shows at least 25 GB free, and the laptop is on power and cool.

Shell setup used by every command below:

```bash
cd ~/Develop/ewallet-data-ai-platform
export GCP_PROJECT_ID=ewallet-data-ai-platform-hg26 EWALLET_DATA_BUCKET=ewallet-data-ai-platform-hg26-data DATAHUB_GMS_URL=http://datahub.invalid
UV=~/miniconda3/envs/fintech/bin/uv
mkdir -p ~/ewallet-evidence/100gb-v2/gen ~/ewallet-gen-staging
```

**G-01 configuration (context only).** Open `settings_merchant_history.yaml` in
the editor showing the offline knobs: `schema_evolution`, `skew_ratio_hour`,
`skew_ratio_channel`, `channel_loyal_weight`, `duplicate_rate_offline`,
`merchant_skew_*`, `fraud.prevalence` and `merchant_history`. The proof that the
data follows them is G-09b. Streaming knobs (`late_arrival_rate`,
`duplicate_rate_stream`, bursts) are shot in the streaming phase, not here.

**G-02 profile and calibration.** In one terminal:

```bash
cat configs/generation/cloud-canonical-100gb.yaml
python3 -m json.tool ~/ewallet-gen-staging/calibration-100gb-v2-merchant-history.json | grep -A7 derived_plan
```

**G-03 dry run.** Run the command below without `--execute`. Shoot the tail,
which shows the bucket, source_root, ten physical tables, 372,100,000
transactions and `DRY RUN`.

```bash
$UV run --locked --project data_platform/generation python -m ops.gcp.generate_source_dataset \
  --config data_platform/generation/config/settings_merchant_history.yaml \
  --environment gcp --dataset-version canonical-100gb-v2 --global-seed 7001 --shard-count 3721 \
  --users-per-shard 12500 --merchants-per-shard 300 --transactions-per-shard 100000 \
  --workers 6 --staging-dir ~/ewallet-gen-staging
```

**Execute.** Run the same command with `--execute`, wrapped so wall time and
peak memory are recorded. The 5 GB doc lists the missing wall time as a
limitation.

```bash
date -u | tee ~/ewallet-evidence/100gb-v2/gen/started.txt
/usr/bin/time -v <the command above> --execute 2>&1 | tee ~/ewallet-evidence/100gb-v2/gen/generate.log
```

Expect 5–6 hours. If it is interrupted, rerun the same command: verified shards
are skipped.

**G-04 in progress.** About an hour in: the terminal showing shard progress,
next to `htop`, which shows the 6 workers.

**G-05 GCS console during upload.** In the GCS Console, open
`source/canonical-100gb-v2/`. The shot shows the shard folders and the object
count growing.

**G-06 completion.** The end of `generate.log`: the final summary, plus
`Elapsed (wall clock)` and `Maximum resident set size` from `time -v`.

**G-07 GCS console final.** Show `_control/` (`plan.json`,
`dataset_manifest.json`) and the prefix's total size (Bucket details →
Observability, or `gcloud storage du -s -r`).

## Phase 2: source gate and data profile (GKE asleep)

```bash
cd ~/ewallet-evidence/100gb-v2/gen
python -m ops.gcp.verify_source_dataset --bucket ewallet-data-ai-platform-hg26-data \
  --dataset-version canonical-100gb-v2 --output source-gate.json
gcloud storage cp gs://ewallet-data-ai-platform-hg26-data/source/canonical-100gb-v2/_control/{plan.json,dataset_manifest.json} .
python -m data_platform.generation.src.sharded.profile_manifest --plan plan.json \
  --manifest dataset_manifest.json --output profile.json
```

Run the Python commands from the repository root with `PYTHONPATH` set to it,
or prefix the paths.

- **G-08 source gate PASS.** Shows `source-gate.json`: status,
  `manifest_sha256`, 3,721 shards, total bytes within 95–105 GB. Record
  `manifest_sha256`; every DagRun needs it.
- **G-09 volume and duplicates at source.** Shows `profile.json`: physical bytes,
  logical vs physical transactions, added duplicates (expected 7,442,000 = 2.00%),
  and the V1/V2 schema-evolution split.

- **G-09b configured properties on the real data.** Reads every shard's Parquet
  columns from GCS and judges each property against the config: 13 checks
  covering duplicate count and rate, duplicates repeating the transaction, V1/V2
  schema and cutover, event-time range, hour, channel and merchant skew, fraud
  prevalence, and SCD2 merchant-history change rates. It takes about 2–3 hours
  with 16 workers (about 45 GB read, under 1 GB RAM). Shoot the final table and
  `STATUS: PASS`.

  ```bash
  $UV run --locked --project data_platform/generation python -m ops.gcp.verify_dataset_properties \
    --dataset-version canonical-100gb-v2 --workers 16 \
    --output ~/ewallet-evidence/100gb-v2/gen/properties.json 2>&1 | tee ~/ewallet-evidence/100gb-v2/gen/properties.log
  ```

  For a quick look first, `--sample-every 20` reads 187 shards in about 10 minutes.
  The evidence run is the full one.

Tell Claude the `manifest_sha256`. Claude then switches the campaign defaults
(`KNOWN_SOURCE_MANIFESTS`, DAG params, Feast and ML) to v2 and seals v2
(`publishable=False`).

## Phase 3: DP1–DP3 baseline and optimized

Same procedure and screenshot list as the 5 GB campaign
(`edai1_campaign_runbook.md`), with `--dataset-version canonical-100gb-v2`.
Claude writes the exact commands after Phase 2. Extra shots:

- **G-10 duplicate proof after DP2.** The Silver validation of `transactions`
  shows physical rows 379,542,000 in and 372,100,000 logical rows out, with
  exactly 7,442,000 removed. Shoot the Airflow task log or the validation JSON,
  plus the Trino count query (`count(*)` vs `count(distinct transaction_id)` on
  Bronze and on Silver).
- **G-11 merchant skew at 100 GB.** A Trino query: the top 5% of merchants'
  share of transactions on Silver (expected about 80%,
  `merchant_skew_traffic_pct`). This replaces the historical 500k image.

## Phase 4: ML

Bounded-window Feast materialization only, never a full Redis bootstrap.
Training set and KFP follow the 5 GB ML runbook. Claude writes the commands
after Phase 3.

## Docs

After each phase, Claude drafts the replacement text for the matching section
of the official docs (5 GB → 100 GB) into `~/ewallet-evidence/100gb-v2/doc-drafts/`.
The owner applies it to `docs/edai1/` and adds the screenshots.
