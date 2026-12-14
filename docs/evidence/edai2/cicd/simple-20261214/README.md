# CI/CD evidence: campaign `simple-20261214`

This folder holds the published evidence for the Streaming, Agents and Coordinator releases described in
[CICD_RELEASE_EVIDENCE.md](../../../../edai2/cicd/CICD_RELEASE_EVIDENCE.md). The RAG-V2 release of the same day
has its own folder, [`docs/evidence/edai2/rag/rag-v2-20261214/`](../../rag/rag-v2-20261214/README.md).

## Provenance

| Field | Value |
|---|---|
| Campaign | `simple-20261214` |
| Date | 2026-12-14, 04:20Z to 05:45Z |
| Cluster | GKE `ewallet-dev` (asia-southeast1-b), 6 nodes, DataHub scaled to 0 |
| Jenkins | in-cluster controller in `ewallet-ci`, jobs defined in [`jenkins.yaml`](../../../../../infra/kubernetes/jenkins/jenkins.yaml) |
| `main` before the campaign | `758cb27f1ef1edde4d11e00c7ae7cf39209f4638` |
| Trigger commits | `79a7bd55a2c6ddeb6a5908b1425376731864f610` (Streaming), `9779a01ff417544bb4a67b452974ebe7ad0849a6` (Agents), `62ca54b1004f86aca3952410b470daf27729e094` (Coordinator code); each adds one docstring line |
| Prompt change | Langfuse prompt `fraud-coordinator-intake` version 2, label `production`, saved by `admin` at 05:01:57Z; no Git change |
| Screenshots | taken by the owner during the run and copied byte for byte |

Each trigger commit was pushed only after the previous build had finished, because the controller has one executor.

## Builds

| Build | Started | Source | Result |
|---|---|---|---|
| `edai2-streaming` #11 | 04:27:10Z, SCM change | `79a7bd55` | `RELEASE_VERIFIED`, 12 min |
| `edai2-agents` #11 | 04:27Z, SCM change | `79a7bd55` | `agents changed … false`, no release |
| `edai2-agents` #12 | 04:47:10Z, SCM change | `9779a01f` | `RELEASE_VERIFIED`, 8 min 16 s |
| `edai2-coordinator` #54 | 05:10:00Z, timer | `9779a01f` | prompt-only release, `RELEASE_VERIFIED`, 2 min 57 s |
| `edai2-coordinator` #56 | 05:31:11Z, SCM change | `62ca54b1` | code release, `RELEASE_VERIFIED`, 5 min 12 s |
| `edai2-agents` #1 | 2026-12-13 18:47Z, SCM change | `090e5027` | historical failure, `ROLLBACK_FAILED` (kept for the failure analysis) |

## Layout

| Path | Content | Raw or derived |
|---|---|---|
| `jenkins/<job>-<build>/` | the files the build archived under `evidence/<part>/<build tag>/`: test output, JUnit XML, Cloud Build records and logs, `images.json`, release logs, smoke verdicts | raw, copied from the controller's `archive/` |
| `jenkins/<job>-<build>/console.txt` | the build's console log | derived: Jenkins' `log` file with ANSI colour codes and Jenkins hyperlink annotations removed; no text was changed |
| `readback/` | read-only `kubectl` and `helm` output captured right after each release, and the pre-run checks | raw terminal output |
| `notes.txt` | the operator's running notes (build numbers, SHAs, digests, timings) written during the run | raw; one known error: it dates `edai2-agents` #1 to 2026-12-12, the build record says 2026-12-13 18:47Z |
| `screenshots/` | 32 PNG screenshots | raw |
| `SHA256SUMS` | sha256 of every file in this folder except this README and itself | generated after copying |

Two files were left out: a screenshot of an unrelated chat window and a duplicate dashboard screenshot cut off at
the bottom. `CICD-S4b_flink_cdc_landing_after.png` was saved by the screenshot tool under its default name
(`Screenshot From 2026-12-14 11-43-41.png`) and renamed when copied; the bytes are unchanged.

## Screenshots

Times shown in the Jenkins UI are UTC. Times shown in the Flink and Langfuse UIs are local time, UTC+7.

| File | Shows |
|---|---|
| `CICD-S0_streaming_build_running.png` | `edai2-streaming` #11 while Cloud Build was running |
| `CICD-S4pre_a_flink_cdc_landing_before.png`, `CICD-S4pre_b_flink_feature_state_before.png` | the two Flink jobs before the release (job IDs `5cc11143…` and `48024b27…`) |
| `CICD-S1_streaming_build_page.png`, `CICD-S1b_streaming_build_11_status.png` | Stage View and build #11 page |
| `CICD-S2_streaming_console_test_build.png`, `CICD-S3_streaming_console_release.png` | console: tests, Cloud Build manifest, release lines |
| `CICD-S4_flink_running_jobs.png`, `CICD-S4b_flink_cdc_landing_after.png` | the two jobs after the release |
| `CICD-S5a_flink_checkpoints_feature_state.png`, `CICD-S5b_flink_checkpoints_cdc_landing.png` | Latest Restore of each job is this release's savepoint |
| `CICD-S6_streaming_readback.png` | terminal readback of `readback/05-streaming-readback.txt` |
| `CICD-A0_agents_build_running.png` | `edai2-agents` #12 running, #11 skipped below it |
| `CICD-A1_agents_build_page.png`, `CICD-A1b_agents_build_12_status.png` | Stage View and build #12 page |
| `CICD-A2_agents_console_test_build.png`, `CICD-A3_agents_console_release.png` | console: tests, Cloud Build manifest, release lines |
| `CICD-A4_agents_artifacts_smoke.png` | archived `specialist-smoke.json` |
| `CICD-A5_agents_readback.png` | terminal readback of `readback/08-agents-readback.txt` |
| `CICD-L0_langfuse_new_version_form.png`, `CICD-L1_langfuse_prompt_v2_production.png` | the new prompt version in Langfuse |
| `CICD-C1_coordinator_build_page.png`, `CICD-C1b_coordinator_build_54_status.png` | Stage View and build #54 page (*Started by timer*) |
| `CICD-C2a_coordinator_console_prompt_change.png`, `CICD-C2b_coordinator_console_release.png` | console of #54 |
| `CICD-C3_coordinator_readback.png` | terminal readback of `readback/10-coordinator-readback.txt` |
| `CICD-C4_coordinator_code_build_page.png`, `CICD-C4b_coordinator_build_56_status.png` | Stage View and build #56 page |
| `CICD-C4c_coordinator_console_code_change.png`, `CICD-C4d_coordinator_console_code_release.png` | console of #56 |
| `CICD-C4e_coordinator_code_readback.png` | terminal readback of `readback/13-coordinator-code-readback.txt` |
| `CICD-99_jenkins_jobs_after.png` | the controller's job list after the campaign |

## Security review

Every text file was searched for private keys, bearer tokens, Langfuse keys (`pk-lf-`, `sk-lf-`), GitHub and Google
tokens, kubeconfig credentials and `password=` assignments before it was copied; there were no matches. The
release kubeconfigs are created in the job workspace and deleted by a shell `trap`, so they are not archived. The
smoke request contains synthetic identifiers only.

## Verifying

```bash
cd docs/evidence/edai2/cicd/simple-20261214 && sha256sum -c SHA256SUMS
```
