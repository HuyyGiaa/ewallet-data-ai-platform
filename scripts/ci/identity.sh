#!/usr/bin/env bash
# Sourced by the release scripts: ci_identity <ServiceAccount in ewallet-ci> <kubeconfig-out>
# writes a kubeconfig holding a 1 h token of that ServiceAccount (the Jenkins controller's own SA may
# only mint it), so each pipeline deploys with its own narrow RBAC.
ci_identity() {
  local sa="$1" out="$2" token
  token=$(kubectl -n ewallet-ci create token "${sa}" --duration=1h)
  ( umask 077
    export KUBECONFIG="${out}"
    kubectl config set-cluster in-cluster --server="https://${KUBERNETES_SERVICE_HOST}:${KUBERNETES_SERVICE_PORT}" \
      --certificate-authority=/var/run/secrets/kubernetes.io/serviceaccount/ca.crt --embed-certs >/dev/null
    kubectl config set-credentials "${sa}" --token="${token}" >/dev/null
    kubectl config set-context "${sa}" --cluster=in-cluster --user="${sa}" >/dev/null
    kubectl config use-context "${sa}" >/dev/null
    [[ "$(kubectl auth whoami -o jsonpath='{.status.userInfo.username}')" == "system:serviceaccount:ewallet-ci:${sa}" ]] ) \
    || { echo "kubeconfig does not authenticate as ${sa}" >&2; return 1; }
  echo "identity system:serviceaccount:ewallet-ci:${sa}"
}
