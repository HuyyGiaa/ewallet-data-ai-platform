# AB-1 — Langfuse Prompt Management for the Coordinator intake

Status: **implemented and verified locally; not deployed.** No GKE resource, Jenkins job, Agent Registry
content, Global ModelConfig or agentgateway route was changed. The committed prompt manifest approves no
Langfuse prompt yet, so every chart profile renders exactly as before AB-1.

## 1. Who is authoritative for what

| Concern | Authority | Where |
|---|---|---|
| Which prompt version may run (identity, sha256, the one approved Langfuse version number) | **Git** | [`prompts/manifest.json`](../../../infra/helm/llm-agent-platform/prompts/manifest.json) and the Git copy of the bytes |
| Content, version history, labels, metadata of `provider: langfuse` entries | **Langfuse** | prompt `ewallet/fraud-coordinator-intake` |
| Content of `provider: registry` entries (all entries before AB-1), Agent catalog, governance | **agentregistry** (unchanged) | [`prompt_registry.py`](../../../ops/llm_agent/prompt_registry.py), [`registry_catalog.py`](../../../ops/llm_agent/registry_catalog.py) |
| Model, endpoint, credential reference | **Global ModelConfig** (unchanged) | `ewallet-global-llm` |

Each manifest entry has exactly one provider; an entry without `provider` is `registry`. The registry
resolver refuses a `langfuse` entry, `verify-all` reports it `EXTERNAL`, the catalog never publishes it, and
the chart refuses `managedPrompt.source` values that differ from the entry's provider. A Langfuse label
(`production`, `latest`, `ab-candidate`) is a mutable pointer: it is recorded as evidence but never selects
what is released.

## 2. Flow

```text
Git manifest entry (provider langfuse, langfuse_name, langfuse_version, sha256)
  → prompt_langfuse.py resolve   GET /api/public/v2/prompts/<name>?version=N&resolve=false  (Basic auth)
      checks: approved entry · Git bytes = sha256 · name · version · type text · string body
              · config.ewallet = {prompt: <key>, sha256: <sha>} · sha256(body) = Git sha256
  → prompt_langfuse.py configmap  fraud-coordinator-intake-prompt-managed
      system.md + prompt.json {agent, version, sha256, source: langfuse, langfuse_name, langfuse_version}
  → Helm (managedPrompt.enabled, source: langfuse) pins version, sha256, Langfuse name and version as env
  → Coordinator start-up (nl_intake.system_prompt_from_env): every pin must match the mounted artifact,
      else ManagedPromptError and the pod never becomes Ready; logs nl_prompt.resolved (no body)
  → every Chat Completions request: messages[0] = that system prompt; span attribute
      ewallet.prompt.sha256 = sha256 of the message actually sent
```

The Coordinator holds no Langfuse credential and never calls Langfuse.

## 3. Failure policy (no fallback anywhere)

| Condition | Where | Result |
|---|---|---|
| Key not in manifest, not `provider: langfuse`, no explicit integer version, Git copy ≠ sha256 | resolver | `NOT_APPROVED`, before any request |
| No host / no key pair | resolver | `UNAVAILABLE` / `CREDENTIALS_MISSING`, before any request |
| HTTP 401/403 | resolver | `CREDENTIALS_REJECTED` |
| HTTP 404 (version absent) | resolver | `NOT_PUBLISHED`; no retry with another version or label |
| Connection error, timeout, 5xx | resolver | `UNAVAILABLE`; no Git or built-in fallback |
| Not JSON, oversized, chat type, non-string body, other name/version, missing or wrong `config.ewallet` | resolver | `MISMATCH` |
| Body sha256 ≠ Git | resolver | `TAMPERED` |
| Missing mount; version, sha256, source, Langfuse name or version differ from the Helm pins | Coordinator | `ManagedPromptError` at start-up; old pods keep serving |
| `source` ≠ manifest provider, unknown source, non-integer Langfuse version | Helm | render fails |
| Manifest has Langfuse entries but the gate has no Langfuse host | Jenkins gate | `FAIL` |
| An entry names any provider other than `registry` or `langfuse` (typo, empty, null) | Jenkins gate (`git-manifest`), registry `verify-all` | `FAIL` / `MISMATCH`; never skipped as `EXTERNAL` |

Invariant: every pinned entry is verified by the registry, selected for the Langfuse check, or fails the
manifest check. The Langfuse check verifies the same `--prompts-dir` its entries were selected from. With no
Langfuse entry the Langfuse check is `NOT_APPLICABLE`, which is not a Langfuse PASS.

## 4. Commands

Offline tests. CI runs them in two components of `jenkins/catalog/components.json`:

```bash
# prompt-management: resolver, Coordinator consumption, chart (Langfuse and registry modes)
uv run --locked --project infra/docker/llm-agent-tooling --group test python -m pytest -q \
  tests/llm_agent/test_ab1_langfuse_prompt.py tests/llm_agent/test_v2p2_managed_prompt.py
# ci-platform (covers tests/ci): the gate, including the provider invariant and the exact verify-all argv
uv run --locked --project infra/docker/llm-agent-tooling --group test python -m pytest -q tests/ci/test_registry_gate.py
```

These use fake Langfuse/registry servers and a fake gate runner. The real-server checks, including the
gate with `provider: langfuse` fixture manifests and a real subprocess runner, are the integration run below.

Local Langfuse and the integration run (laptop only; ~4.8 GiB memory caps, refuses below 6 GiB free):

```bash
scripts/ab/langfuse_local.sh up
set -a; . "$(scripts/ab/langfuse_local.sh env-file)"; set +a
EVID=~/ewallet-evidence/ab1/local-$(date -u +%Y%m%dT%H%M%SZ)
uv run --locked --project infra/docker/llm-agent-tooling --group test \
  python -m scripts.ab.langfuse_local_integration --evidence-dir "$EVID"
scripts/ab/langfuse_local.sh down        # keeps volumes; `purge` deletes them and the env file
```

Single operations (credentials from the environment; nothing secret is printed):

```bash
python -m ops.llm_agent.prompt_langfuse resolve   --prompt fraud-coordinator-intake/v2
python -m ops.llm_agent.prompt_langfuse configmap --prompt fraud-coordinator-intake/v2 > cm.yaml
python -m ops.llm_agent.prompt_langfuse publish   --prompt fraud-coordinator-intake/v2   # Git bytes only
python -m ops.llm_agent.prompt_langfuse verify-all
python scripts/ci/registry_gate.py --registry "$PROMPT_REGISTRY_URL" --langfuse-host "$LANGFUSE_BASE_URL" \
  --evidence-dir <dir> --git-sha "$(git rev-parse HEAD)"
```

## 5. Approving a Langfuse prompt (owner step, not done in AB-1)

1. Add the prompt file under `prompts/<agent>/vN.md` and a manifest entry with `provider: langfuse`,
   `langfuse_name`, `langfuse_version` and `sha256`. The integration run writes a proposed entry to
   `ab1-local-integration.json` → `candidate.proposed_manifest_entry`.
2. `publish` it to the target Langfuse; it fails if Langfuse assigns a different version number. Fix by review, never
   by editing the number to fit.
3. Give the Jenkins `prompt-registry-gate` a Langfuse host and a read-only key pair (credential binding to
   `LANGFUSE_PUBLIC_KEY`/`LANGFUSE_SECRET_KEY`); from then on the gate fails closed without them.
4. Set `managedPrompt: {enabled: true, version: <key>, source: langfuse}` in the release values.

## 6. Evidence procedure (owner captures screenshots)

Run §4 first. Do not reuse benchmark or earlier screenshots. Hide: `LANGFUSE_SECRET_KEY`/`sk-lf-…`, the
public key, the UI password, the env file path's contents, any `Authorization` header and session cookies.
Prompt text may be shown (it contains no data).

### AB1-01 — Langfuse prompt version and approval metadata

| Item | Value |
|---|---|
| Open | Browser `http://localhost:13000` → log in with `LF_UI_EMAIL`/`LF_UI_PASSWORD` from the env file → project `ewallet-prompts-local` → Prompts → `ewallet/fraud-coordinator-intake` → version **1**; then the Config tab |
| Expected | Type `text`; version 1; config `{"ewallet": {"prompt": "fraud-coordinator-intake/v2", "sha256": "cbb0c51b…44380"}}`; commit message `fraud-coordinator-intake/v2 sha256 cbb0c51b…`; tags `ewallet`, `git-approved` |
| Terminal | `jq '.langfuse_health, .candidate.resolved, .candidate.proposed_manifest_entry' "$EVID/ab1-local-integration.json"` (the approval lives in a temporary manifest copy, so `resolve` against the committed manifest correctly answers `NOT_APPROVED`) |
| PASS | sha256 in the UI config = `candidate.resolved.sha256` = v1 manifest sha256 `cbb0c51b0edad83bd5640a3d03e542c44e5070018c2b83a5565ee82c17244380`; `langfuse_version` = 1 |
| FAIL | any other version, type `chat`, missing config, or a sha that differs |
| Artifacts | `$EVID/ab1-local-integration.json` (`candidate`), `$EVID/candidate-configmap.yaml` |

### AB1-02 — Coordinator runtime consumption of the pinned prompt

| Item | Value |
|---|---|
| Open | Terminal: `jq '.candidate.coordinator, .distinct.coordinator, .checks' "$EVID/ab1-local-integration.json"` and `yq '.metadata.annotations, .data["prompt.json"]' "$EVID/candidate-configmap.yaml"` |
| Expected | `startup_event` = `nl_prompt.resolved` with `source: langfuse`, `langfuse_name`, `langfuse_version`; `system_message_equals_artifact: true`; for `distinct`, `system_message_equals_builtin: false`; `planner_prompt_sha256` = `system_message_sha256`; `checks.*` all true |
| PASS | every `checks` value true and `verdict` `LOCAL_INTEGRATION_VERIFIED` |
| Scope | The LLM endpoint is a recording transport in this run; GKE runtime consumption (pod log + Tempo span `ewallet.prompt.sha256`) is **not run** and needs the deployment approval |
| Artifacts | same JSON; optional `pytest -v` output of `CoordinatorConsumptionTests` |

### AB1-03 — Fail-closed behaviour and the CI gate

| Item | Value |
|---|---|
| Open | Terminal: `jq '.fail_closed, .gate' "$EVID/ab1-local-integration.json"`; then `pytest -v tests/llm_agent/test_ab1_langfuse_prompt.py -k "FailClosed or fails_closed or Chart"` and `pytest -v tests/ci/test_registry_gate.py` |
| Expected | `fail_closed`: 7 cases, each `FAILED_CLOSED` with status `NOT_PUBLISHED`, `CREDENTIALS_REJECTED`, `TAMPERED`, `MISMATCH`, `NOT_APPROVED`, `UNAVAILABLE`, `ManagedPromptError`. `gate`: `valid langfuse entries` → `verdict PASS` with `langfuse PASS` (not `NOT_APPLICABLE`); `approved version absent` and `sha256 differs from Langfuse` → `FAIL` from `langfuse`; `unsupported provider` → `FAIL` from `git_manifest`. pytest all passed |
| PASS | no `ACCEPTED` or `WRONG_FAILURE` entry; every `gate` case `verdict` = `expected`; no prompt body or key in any output |
| UI (optional) | Langfuse prompt `ewallet-test/ab1-<run id>`: versions 2 and 3 exist (changed content, no config) — the resolver refused both |
| Artifacts | same JSON; pytest output |

## 7. Not covered

GKE deployment of Langfuse, a Jenkins build of `prompt-registry-gate` with Langfuse credentials (the gate's
Langfuse half is run locally against real Langfuse, not in Jenkins), runtime consumption in a real pod,
Langfuse tracing/evaluation datasets (AB-5), and the Agent A/B use of prompt labels.
