"""AB-5 local stand-in for the Kubernetes API server: one ModelConfig, read-only, over verified TLS.

The REAL resolver (``ai_platform.llm_agent.model_config.resolve_from_env``) of the Coordinator reads the Global
ModelConfig through it exactly as on GKE: ``GET`` of one named object with the pod's bearer token, TLS verified
against the mounted CA. LOCAL_SIMULATED (labelled): the API server and kagent's acceptance of the object (status
``Accepted``, ``observedGeneration``). The object itself is the chart-rendered ModelConfig (``helm template``),
written by ``ops.abtest.agent_local``. Any other path or a wrong token is refused, as RBAC would.
"""

from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import ssl


def handler(objects: dict[str, bytes], token: str) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 (http.server API)
            if self.headers.get("authorization") != f"Bearer {token}":
                return self._send(401, b'{"kind":"Status","code":401}')
            body = objects.get(self.path)
            self._send(200 if body else 404, body or b'{"kind":"Status","code":404}')

        def _send(self, status: int, body: bytes) -> None:
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt: str, *args) -> None:
            print(json.dumps({"path": self.path, "status": args[1] if len(args) > 1 else ""}), flush=True)

    return Handler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", type=Path, required=True, help="modelconfig.json, tls.crt, tls.key, token")
    parser.add_argument("--port", type=int, default=6443)
    args = parser.parse_args(argv)
    document = json.loads((args.dir / "modelconfig.json").read_text())
    meta = document["metadata"]
    path = f"/apis/kagent.dev/v1alpha2/namespaces/{meta['namespace']}/modelconfigs/{meta['name']}"
    server = ThreadingHTTPServer(("0.0.0.0", args.port),
                                 handler({path: json.dumps(document).encode()}, (args.dir / "token").read_text().strip()))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(args.dir / "tls.crt", args.dir / "tls.key")
    server.socket = context.wrap_socket(server.socket, server_side=True)
    server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
