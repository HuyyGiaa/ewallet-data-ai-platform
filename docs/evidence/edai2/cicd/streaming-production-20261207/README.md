# Streaming production release evidence (2026-12-06 to 2026-12-07)

**Historical.** This is the evidence of the streaming production releases R1 and S4 under the earlier CI/CD V2
design (jobs `edai2-cd-streaming` #7 and #8, single-owner approval). That design was replaced on 2026-12-13; the
current streaming release is `edai2-streaming`, reported in
[CICD_RELEASE_EVIDENCE.md §3](../../../../edai2/cicd/CICD_RELEASE_EVIDENCE.md#3-streaming-release-edai2-streaming-11).
The files are kept unchanged as a record.
The historical rehearsal evidence of Streaming Build #3 stays unchanged in [`../cicd-v2-20261121/`](../cicd-v2-20261121/README.md).

**How it was copied.** Every file is a byte-preserving copy (`cp -p`) of one of these sources, with no edits:
- an artifact Jenkins archived for `edai2-cd-streaming` #7 or #8;
- a read-only verification output recorded by the operator during the campaign;
- an owner screenshot.

`SHA256SUMS` covers every file in this directory.

**Raw archive.** The full raw archive stays outside Git, in the owner's `~/ewallet-evidence/p2/p2c-20261206/`
(`r1-final/` for #7, `c4-final/` for the C4 end-to-end test and the hotfix, and `s4/` for #8, verification and sleep). It holds:
- full Jenkins consoles, per-command CI logs and Cloud Build logs;
- the source snapshots and their rendered controller manifests;
- the sleep and wake receipts.

## Layout

| Directory | Content | Source SHA |
|---|---|---|
| `r1-build7/` | `edai2-cd-streaming` #7 (R1, first production release) | `b78ff5a89fe7586de2a4d5974e4bd12aa6f1bf18` |
| `c4-defect/` | Production exception record of the CDC landing job at Delta version 10; local reproduction and local hotfix regression | R1 images; the fix is `b42bc50b…` |
| `s4-build8/` | `edai2-cd-streaming` #8 (S4 dependency hotfix) | `b42bc50b3de3f41b462ba5358b2a3d12c5617271` |
| `s4-runtime/` | Independent read-only production checks after #8 (03:24–03:26Z), and the Flink UI screenshots | `b42bc50b…` |

**`json/` of each build.** Each build's `json/` directory holds:
- `ci-verdict.json`;
- `image-manifest.json` (Cloud Build id, source object and sha256, digest, `registry_readback`);
- `image-scan.json` (the Trivy policy result);
- `production-plan.json`;
- `handoff.json` and `handoff-digest.txt`;
- the executor's `release-verdict.json` and `transaction-journal.json`;
- the snapshot's `source-metadata.txt`.

`s4-build8/json/` also holds:
- `jenkins-build.txt`;
- `image-smoke-verdict.json`, the rehearsal unit `streaming-image-smoke`.

For #7, `source-metadata.txt` comes from the R1 source snapshot directory. It is the same file the snapshot image carried.

## Screenshots

All screenshots were taken by the owner and are unedited. Three of them keep their original names, and the remaining two were renamed:

| Published file | Original file | What it shows |
|---|---|---|
| `r1-build7/screenshots/CICD_STREAMING_01_Jenkins_Production_SUCCESS.png` | same name | Stage View after #7 (R1) finished: every stage of #7 green; #4–#6 failures visible below |
| `r1-build7/screenshots/CICD_STREAMING_02_Jenkins_Production_Deploy.png` | same name | Stage log of #7 `Execute streaming production release`: identity verified, `RELEASE_COMPLETE`, execution `20261206t184043-c6d97d` |
| `s4-build8/screenshots/CICD_STREAMING_S4_Build8_Stage_View.png` | `Screenshot From 2026-12-07 10-26-34.png` | Stage View after #8 (S4) finished: build list shows `#8 STREAMING RELEASE_COMPLETE b42bc50b3de3` |
| `s4-runtime/screenshots/CICD_STREAMING_03_Flink_Running_Jobs.png` | same name | Flink 1.19.1 Running Jobs after #8: `ewallet-cdc-landing` and `ewallet-feature-state` RUNNING |
| `s4-runtime/screenshots/CICD_STREAMING_04_Flink_Checkpoints.png` | same name | Checkpoints of `ewallet-cdc-landing` job `782a13822892d74dea199c4dbcf25cf0`, restored from the #8 release savepoint |

**Time zones.** The screenshots mix two time zones:
- **UTC:** the Jenkins build list (`#8 02:27`).
- **The browser's local time, UTC+7:** the Jenkins Stage View row dates (`12 07 09:27`) and the Flink UI times (`10:22:31` = 03:22:31Z).

**Not published.**
- `Screenshot From 2026-12-07 10-20-04.png` is not published. It shows #8 still running in `Execute streaming production release`, so it cannot show a completed release.
- Two later screenshots in the owner folder show an unrelated chat application and are not evidence.
- No screenshot of the #8 approval dialogs exists. Both approvals are recorded in the console (`Approved by admin`, twice) and in `production-plan.json` / `handoff.json` (`production_approved_by: admin`, approval mode `SINGLE_OWNER`).

## Notes on specific files

- **`c4-defect/*.log.txt`.** The `.txt` suffix was added to the original `*.log` names, because the repository ignores `*.log`.
- **`c4-defect/local-*`.** These files come from local runs on the operator workstation with production-equivalent images. They are not production evidence.
- **`s4-runtime/30-runtime-identity.txt`.** It contains one JobManager start-up log excerpt. Its `NoClassDefFoundError` for `org/apache/hadoop/conf/Configuration` is an `INFO` line from Flink's delegation-token probe, not a job failure; Hadoop is loaded through `pipeline.jars`, not the system classpath.
- **`s4-runtime/34-api-X.txt` and `35-delta-X.txt`.** They re-read the C4 transaction X's features (event time 2026-12-06T19:34:00Z) after #8. The release created no new transactions.

## Checks

Before publication the following checks were run:
1. **Integrity.** Every screenshot matches by sha256 the original in the owner's screenshot folder, and every JSON file parses.
2. **Text secret scan.** The text files were scanned for these patterns, and none matched:
   - GCP access tokens and authorization headers;
   - credential-bearing URLs;
   - ServiceAccount JWTs and private keys;
   - kubeconfig data and passwords;
   - local home paths and e-mail addresses.
3. **Visual review.** Each screenshot was opened and reviewed by eye. Browser tabs and the URL `localhost:8080` (a port-forward) are visible in the #8 Stage View; no credential is visible.
