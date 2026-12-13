#!/usr/bin/env bash
# Write the Langfuse credentials into Vault once (agent-platform/langfuse-*, property "value"), as the
# secret operator. Each value is generated here and handed to ops.vault.cli on stdin: it never appears
# on a command line, in a file or in the output. A record that already exists is left alone, so the
# script is safe to re-run and never rotates a live credential by accident.
#
#   OP=<operator token file> CA=<vault CA file> scripts/vault/seed_langfuse.sh
#
# Needs the Vault port-forward of docs/runbooks/edai2/VAULT_ESO_RUNBOOK.md (https://127.0.0.1:8200).
# Consumers: infra/kubernetes/external-secrets/langfuse.yaml.
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${OP:?OP must name the secret-operator token file}" "${CA:?CA must name the Vault CA file}"
V=(python3 -m ops.vault.cli --ca-file "${CA}")

generate() {   # <kind>: print one fresh value of that shape
  python3 - "$1" <<'EOF'
import base64, secrets, sys, uuid
kind = sys.argv[1]
if kind == "hex64":
    print(secrets.token_hex(32))                       # LANGFUSE encryption key: 256 bits, 64 hex characters
elif kind == "base64":
    print(base64.b64encode(secrets.token_bytes(32)).decode())
elif kind in ("pk", "sk"):
    print(f"{kind}-lf-{uuid.uuid4()}")                 # Langfuse API key format
else:
    print(secrets.token_hex(24))                       # passwords: hex, safe in URLs and connection strings
EOF
}

for record in postgres-password:password redis-password:password clickhouse-password:password \
              admin-password:password salt:base64 encryption-key:hex64 \
              nextauth-secret:base64 public-key:pk secret-key:sk; do
  name=${record%%:*} kind=${record#*:} path="agent-platform/langfuse-${record%%:*}"
  if "${V[@]}" versions --token-file "${OP}" --path "${path}" >/dev/null 2>&1; then
    echo "SEED_LANGFUSE ${path} EXISTS (kept)"
    continue
  fi
  generate "${kind}" | "${V[@]}" put --token-file "${OP}" --path "${path}" --key value --stdin >/dev/null
  echo "SEED_LANGFUSE ${path} WRITTEN (${name})"
done
