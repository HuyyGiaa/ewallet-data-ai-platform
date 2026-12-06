"""The restricted identity Jenkins executes the streaming production release as (D1 exception).

Owner decision P2-A: Jenkins may run the ``release/streaming`` production release itself, after the
production approval, as one restricted ServiceAccount - never as its own identity, and never for an
Agent/LLM release (those keep the operator handoff). On the controller, Jenkins requests a one-hour
token for exactly ``ewallet-ci/ewallet-cicd-streaming-release`` (TokenRequest; RBAC lets Jenkins mint
tokens for that account only, ``jenkins/cd/streaming-release-rbac-matrix.json``) and
writes a private kubeconfig whose only context is ``ewallet-cicd-streaming-release``. The account is a
constant, not a job parameter, so a build cannot select a broader identity; ``deploy_identity`` then
proves with SelfSubjectReview that the context authenticates as exactly this principal, and
``streaming_release`` refuses an identity that can exec into any other Pod.
"""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
from typing import Callable, Mapping

from scripts.ci.k8s_api import SA_DIR, Client, KubeError, service_account_token

NAMESPACE = "ewallet-ci"
SERVICE_ACCOUNT = "ewallet-cicd-streaming-release"
CONTEXT = "ewallet-cicd-streaming-release"
PRINCIPAL = f"system:serviceaccount:{NAMESPACE}:{SERVICE_ACCOUNT}"


class StreamingIdentityError(RuntimeError):
    """The streaming release identity is not available."""


@dataclass(frozen=True)
class StreamingIdentity:
    kubeconfig: Path
    context: str
    principal: str

    def environment(self) -> dict[str, str]:
        return {"KUBECONFIG": str(self.kubeconfig)}


def kubeconfig_text(server: str, ca_file: Path, token: str, context: str = CONTEXT) -> str:
    return (
        "apiVersion: v1\nkind: Config\n"
        f"clusters:\n- name: {context}\n  cluster:\n    server: {server}\n    certificate-authority: {ca_file}\n"
        f"users:\n- name: {context}\n  user:\n    token: {token}\n"
        f"contexts:\n- name: {context}\n  context:\n    cluster: {context}\n    user: {context}\n"
        f"current-context: {context}\n"
    )


def resolve(workdir: Path, environment: Mapping[str, str] | None = None,
            client_factory: Callable[[], Client] | None = None, seconds: int = 3600) -> StreamingIdentity:
    """Mint the release token on the controller and write the private kubeconfig (mode 0600)."""

    env = os.environ if environment is None else environment
    host = env.get("KUBERNETES_SERVICE_HOST", "")
    if not host:
        raise StreamingIdentityError("BLOCKED: the streaming release identity is minted only on the Jenkins controller "
                                     "(in-cluster API)")
    client = client_factory() if client_factory else Client.from_environment(None)
    try:
        token = service_account_token(client, NAMESPACE, SERVICE_ACCOUNT, seconds)
    except KubeError as error:
        raise StreamingIdentityError(f"BLOCKED: cannot obtain a token for {NAMESPACE}/{SERVICE_ACCOUNT}: {error}") from error
    workdir.mkdir(parents=True, exist_ok=True)
    path = workdir / "streaming-release-kubeconfig"
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        handle.write(kubeconfig_text(f"https://{host}:{env.get('KUBERNETES_SERVICE_PORT', '443')}",
                                     SA_DIR / "ca.crt", token))
    return StreamingIdentity(path, CONTEXT, PRINCIPAL)
