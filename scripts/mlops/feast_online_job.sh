#!/usr/bin/env bash
# Run one Feast Online operator command as a bounded Kubernetes Job.
#
#   FEAST_ONLINE_IMAGE=...@sha256:... ONLINE_REGISTRY_URI=gs://.../registry.db \
#   ONLINE_STORE_ID=canonical-online EXECUTION_POLICY=production \
#   scripts/mlops/feast_online_job.sh <run-id> [--execute] -- <operator args>
#
# Dry-run prints the rendered Job. --execute applies it with the explicit
# cluster context, waits for completion and prints the evidence JSON line.
# Optional: FEAST_WINDOW_ID labels the Job so a retry can find it, and
# FEAST_REDIS_SECRET selects a Secret other than feast-online-redis.
#
# FEAST_SOURCE_KIND=canonical (FS-01) runs ops/mlops/canonical_materialization.py
# in the Feast 0.68 image instead: KSA feast-offline-reader reads the canonical
# Delta tables through a read-only GCS FUSE mount of lakehouse-v2/features in
# DATA_BUCKET. It needs MATERIALIZATION_REQUEST_B64 (and ATTESTED_VERSIONS_B64 for
# materialize/parity) and is refused for anything but a verification store.
source "$(dirname "${BASH_SOURCE[0]}")/lib/common.sh"

RUN_ID="${1:?run id, e.g. feast-mat-261031}"
shift
EXECUTE=0
while (($#)); do
  case "$1" in
    --execute) EXECUTE=1; shift ;;
    --) shift; break ;;
    *) die "unsupported argument: $1" ;;
  esac
done
(($#)) || die "operator arguments are required after --"
[[ "${RUN_ID}" =~ ^[a-z0-9-]{1,50}$ ]] || die "invalid run id: ${RUN_ID}"

require_env FEAST_ONLINE_IMAGE
require_env ONLINE_REGISTRY_URI
require_env FEAST_OFFLINE_DATA_ROOT
require_env ONLINE_STORE_ID
require_env EXECUTION_POLICY
require_env REDIS_CAMPAIGN_ID
require_env DATASET_VERSION
require_env FEATURE_RUN_ID
require_env SNAPSHOT_ID
require_digest_pinned_images FEAST_ONLINE_IMAGE
KUBE_CONTEXT="${KUBE_CONTEXT:-gke_${EXPECTED_PROJECT_ID}_asia-southeast1-b_ewallet-dev}"
GIT_SHA="${FEAST_ONLINE_GIT_SHA:-$(git -C "${REPO_ROOT}" rev-parse HEAD)}"
REDIS_SECRET="${FEAST_REDIS_SECRET:-feast-online-redis}"
[[ "${REDIS_SECRET}" =~ ^[a-z0-9-]{1,63}$ ]] || die "invalid Redis secret name: ${REDIS_SECRET}"
case "${ONLINE_STORE_ID}" in
  canonical-online)
    [[ "${EXECUTION_POLICY}" == production ]] \
      || die "verification execution policy cannot use canonical-online"
    [[ "${REDIS_SECRET}" == feast-online-redis ]] \
      || die "canonical-online must use feast-online-redis"
    ;;
  canonical-verify)
    [[ "${EXECUTION_POLICY}" == verification ]] \
      || die "production execution policy cannot use a verification Online Store"
    [[ "${REDIS_SECRET}" == feast-online-redis-verify ]] \
      || die "canonical-verify must use feast-online-redis-verify"
    ;;
  rehearsal-online)
    [[ "${EXECUTION_POLICY}" == verification ]] \
      || die "production execution policy cannot use a verification Online Store"
    [[ "${REDIS_SECRET}" == feast-online-redis-rehearsal ]] \
      || die "rehearsal-online must use feast-online-redis-rehearsal"
    ;;
  rehearsal-stream)
    [[ "${EXECUTION_POLICY}" == verification ]] \
      || die "production execution policy cannot use a verification Online Store"
    [[ "${REDIS_SECRET}" == feast-online-redis-stream ]] \
      || die "rehearsal-stream must use feast-online-redis-stream"
    ;;
  *) die "unsupported ONLINE_STORE_ID: ${ONLINE_STORE_ID}" ;;
esac
if [[ "${ONLINE_STORE_ID}" != canonical-online ]]; then
  require_env ESTIMATED_REDIS_BYTES
  [[ "${ESTIMATED_REDIS_BYTES}" =~ ^[1-9][0-9]*$ ]] \
    || die "ESTIMATED_REDIS_BYTES must be a positive integer"
fi
SOURCE_KIND="${FEAST_SOURCE_KIND:-snapshot}"
case "${SOURCE_KIND}" in
  snapshot) ;;
  canonical)
    [[ "${EXECUTION_POLICY}" == verification && "${ONLINE_STORE_ID}" != canonical-online ]] \
      || die "canonical materialization runs only against a verification Online Store"
    require_env MATERIALIZATION_REQUEST_B64
    require_env DATA_BUCKET
    [[ "${MATERIALIZATION_REQUEST_B64}" =~ ^[A-Za-z0-9+/]+=*$ ]] || die "invalid MATERIALIZATION_REQUEST_B64"
    [[ -z "${ATTESTED_VERSIONS_B64:-}" || "${ATTESTED_VERSIONS_B64}" =~ ^[A-Za-z0-9+/]+=*$ ]] \
      || die "invalid ATTESTED_VERSIONS_B64"
    [[ "${DATA_BUCKET}" =~ ^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$ ]] || die "invalid DATA_BUCKET"
    ;;
  *) die "unsupported FEAST_SOURCE_KIND: ${SOURCE_KIND}" ;;
esac
WINDOW_LABEL=""
if [[ -n "${FEAST_WINDOW_ID:-}" ]]; then
  [[ "${FEAST_WINDOW_ID}" =~ ^[0-9a-f]{12}$ ]] || die "invalid window id: ${FEAST_WINDOW_ID}"
  WINDOW_LABEL=$'\n'"    ewallet.feast/window-id: \"${FEAST_WINDOW_ID}\""
fi

args_yaml=""
for argument in "$@"; do
  args_yaml+="            - \"${argument}\""$'\n'
done

if [[ "${SOURCE_KIND}" == canonical ]]; then
manifest="$(cat <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: ${RUN_ID}
  namespace: ml-platform
  labels:
    app.kubernetes.io/name: feast-online-operator
    app.kubernetes.io/component: canonical-materialization
    app.kubernetes.io/part-of: ewallet-mlops${WINDOW_LABEL}
spec:
  backoffLimit: 0
  activeDeadlineSeconds: 3600
  ttlSecondsAfterFinished: 86400
  template:
    metadata:
      labels:
        app.kubernetes.io/name: feast-online-operator
        app.kubernetes.io/component: canonical-materialization
      annotations:
        gke-gcsfuse/volumes: "true"
    spec:
      serviceAccountName: feast-offline-reader
      restartPolicy: Never
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: operator
          image: ${FEAST_ONLINE_IMAGE}
          command: ["python", "-m", "ops.mlops.canonical_materialization"]
          args:
${args_yaml}          env:
            - name: EWALLET_MATERIALIZATION_REQUEST_B64
              value: "${MATERIALIZATION_REQUEST_B64}"
            - name: EWALLET_ATTESTED_VERSIONS_B64
              value: "${ATTESTED_VERSIONS_B64:-}"
            - name: EWALLET_CANONICAL_FEATURES_ROOT
              value: /data/features
            - name: EWALLET_REDIS_SECRET_NAME
              value: "${REDIS_SECRET}"
            - name: EWALLET_RUN_ID
              value: "${RUN_ID}"
            - name: EWALLET_GIT_SHA
              value: "${GIT_SHA}"
            - name: HOME
              value: /tmp
            - name: EWALLET_REDIS_CONNECTION_STRING
              valueFrom:
                secretKeyRef:
                  name: ${REDIS_SECRET}
                  key: connection_string
          resources:
            requests:
              cpu: "1"
              memory: 3Gi
            limits:
              cpu: "2"
              memory: 6Gi
          securityContext:
            allowPrivilegeEscalation: false
            capabilities:
              drop: ["ALL"]
          volumeMounts:
            - {name: features, mountPath: /data/features, readOnly: true}
            - {name: tmp, mountPath: /tmp}
      volumes:
        - name: features
          csi:
            driver: gcsfuse.csi.storage.gke.io
            readOnly: true
            volumeAttributes:
              bucketName: ${DATA_BUCKET}
              mountOptions: "implicit-dirs,only-dir=lakehouse-v2/features,enable-sidecar-bucket-access-check=false,enable-hns=false"
              skipCSIBucketAccessCheck: "true"
        - name: tmp
          emptyDir: {sizeLimit: 4Gi}
EOF
)"
else
manifest="$(cat <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: ${RUN_ID}
  namespace: ml-platform
  labels:
    app.kubernetes.io/name: feast-online-operator
    app.kubernetes.io/part-of: ewallet-mlops${WINDOW_LABEL}
spec:
  backoffLimit: 0
  activeDeadlineSeconds: 3600
  ttlSecondsAfterFinished: 86400
  template:
    metadata:
      labels:
        app.kubernetes.io/name: feast-online-operator
    spec:
      serviceAccountName: training
      restartPolicy: Never
      nodeSelector:
        iam.gke.io/gke-metadata-server-enabled: "true"
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: operator
          image: ${FEAST_ONLINE_IMAGE}
          command: ["python", "-m", "ai_platform.features.feast.online_operator"]
          args:
${args_yaml}          env:
            - name: EWALLET_FEAST_REGISTRY
              value: "${ONLINE_REGISTRY_URI}"
            - name: EWALLET_FEAST_OFFLINE_DATA_ROOT
              value: "${FEAST_OFFLINE_DATA_ROOT}"
            - name: EWALLET_GIT_SHA
              value: "${GIT_SHA}"
            - name: EWALLET_ONLINE_STORE_ID
              value: "${ONLINE_STORE_ID:?ONLINE_STORE_ID is required}"
            - name: EWALLET_EXECUTION_POLICY
              value: "${EXECUTION_POLICY}"
            - name: EWALLET_REDIS_CAMPAIGN_ID
              value: "${REDIS_CAMPAIGN_ID}"
            - name: EWALLET_DATASET_VERSION
              value: "${DATASET_VERSION}"
            - name: EWALLET_FEATURE_RUN_ID
              value: "${FEATURE_RUN_ID}"
            - name: EWALLET_SNAPSHOT_ID
              value: "${SNAPSHOT_ID}"
            - name: EWALLET_ESTIMATED_REDIS_BYTES
              value: "${ESTIMATED_REDIS_BYTES:-0}"
            - name: EWALLET_REDIS_SECRET_NAME
              value: "${REDIS_SECRET}"
            - name: HOME
              value: /tmp
            - name: EWALLET_REDIS_CONNECTION_STRING
              valueFrom:
                secretKeyRef:
                  name: ${REDIS_SECRET}
                  key: connection_string
          resources:
            requests:
              cpu: "1"
              memory: 3Gi
            limits:
              cpu: "2"
              memory: 6Gi
          securityContext:
            allowPrivilegeEscalation: false
            capabilities:
              drop: ["ALL"]
EOF
)"
fi

if ((!EXECUTE)); then
  printf '%s\n' "${manifest}"
  exit 0
fi

# kubectl's "job.batch/... created" goes to stderr: stdout carries only the
# operator's JSON evidence line, so `| tee <file>.json` stays valid JSON.
printf '%s\n' "${manifest}" | kubectl --context "${KUBE_CONTEXT}" apply -f - >&2
# Poll succeeded/failed counts: newer Kubernetes reports both
# SuccessCriteriaMet and Complete, which breaks a jsonpath condition wait.
deadline=$((SECONDS + 3700))
while :; do
  # "/" keeps an empty succeeded count in its field; with a space separator,
  # read would shift a failed count of 1 into "succeeded".
  IFS=/ read -r succeeded failed < <(kubectl --context "${KUBE_CONTEXT}" -n ml-platform get "job/${RUN_ID}" \
    -o jsonpath='{.status.succeeded}/{.status.failed}{"\n"}')
  [[ "${succeeded:-0}" -ge 1 ]] && break
  if [[ "${failed:-0}" -ge 1 || ${SECONDS} -ge ${deadline} ]]; then
    kubectl --context "${KUBE_CONTEXT}" -n ml-platform logs "job/${RUN_ID}" --tail=80 >&2 || true
    die "job ${RUN_ID} did not complete"
  fi
  sleep 10
done
kubectl --context "${KUBE_CONTEXT}" -n ml-platform logs "job/${RUN_ID}" | tail -1
