"""The streaming release identity: one constant account, minted on the controller, token kept private."""

from __future__ import annotations

import os
import stat

import pytest

from scripts.ci.k8s_api import KubeError
from scripts.ci.streaming_identity import CONTEXT, PRINCIPAL, StreamingIdentityError, resolve


class FakeClient:
    def __init__(self, token: str | None = "tok-123", error: str | None = None) -> None:
        self.token, self.error, self.calls = token, error, []

    def request(self, method, path, body=None, content_type="", raw=False):  # type: ignore[no-untyped-def]
        self.calls.append((method, path, body))
        if self.error:
            raise KubeError(self.error)
        return {"status": {"token": self.token}} if self.token else {"status": {}}


def test_off_the_controller_is_blocked(tmp_path) -> None:
    # A job parameter or environment variable cannot substitute another kubeconfig or account.
    for env in ({}, {"STREAMING_KUBECONFIG": str(tmp_path / "k"), "STREAMING_SERVICE_ACCOUNT": "jenkins"}):
        with pytest.raises(StreamingIdentityError, match="BLOCKED"):
            resolve(tmp_path, env)


def test_the_controller_mints_a_token_for_the_streaming_release_account_only(tmp_path) -> None:
    client = FakeClient()
    identity = resolve(tmp_path, {"STREAMING_SERVICE_ACCOUNT": "jenkins", "KUBERNETES_SERVICE_HOST": "10.0.0.1"},
                       client_factory=lambda: client)
    method, path, body = client.calls[0]
    assert method == "POST"
    assert path == "api/v1/namespaces/ewallet-ci/serviceaccounts/ewallet-cicd-streaming-release/token"
    assert body["spec"]["expirationSeconds"] == 3600
    assert (identity.context, identity.principal) == (CONTEXT, PRINCIPAL)
    assert PRINCIPAL == "system:serviceaccount:ewallet-ci:ewallet-cicd-streaming-release"
    text = identity.kubeconfig.read_text()
    assert "server: https://10.0.0.1:443" in text and "token: tok-123" in text
    assert f"current-context: {CONTEXT}" in text
    assert stat.S_IMODE(os.stat(identity.kubeconfig).st_mode) == 0o600
    assert identity.environment() == {"KUBECONFIG": str(identity.kubeconfig)}


def test_a_refused_token_request_blocks_the_release(tmp_path) -> None:
    for client in (FakeClient(error="HTTP 403: forbidden"), FakeClient(token=None)):
        with pytest.raises(StreamingIdentityError, match="cannot obtain a token"):
            resolve(tmp_path, {"KUBERNETES_SERVICE_HOST": "10.0.0.1"}, client_factory=lambda: client)
