"""AB-4 PROTOCOL SIMULATION of the LLM candidate backend. NOT Qwen3-8B, NOT a model, NOT quality evidence.

An OpenAI-compatible ``/v1/chat/completions`` endpoint that answers every request as served model
``--served-model`` (default ``ab4-protocol-sim``) with a schema-valid ``investigate_transaction`` tool call
built from the labelled identifiers in the prompt (or no tool call when it finds none), so the Coordinator's
real grounding path runs end to end. It exists to wire and test routing, attribution, telemetry and safety
gates locally where the approved candidate (Qwen3-8B on an L4) cannot run. Its tool choices measure nothing.

``/metrics`` exposes vLLM-named histograms (``vllm:time_to_first_token_seconds``, ``vllm:e2e_request_latency_
seconds``) and ``ewallet_llm_backend_oom_total`` — all labelled ``simulation="true"``. Faults are switched at
runtime through the JSON file ``--fault-file`` (``{"mode": ...}``): ``ok``, ``timeout`` (sleep past any client
deadline), ``rate_limited`` (429), ``unavailable`` (503), ``wrong_model`` (answer as another model), ``oom``
(503 and count an OOM event). Standard library only.
"""

from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import threading
import time
import uuid

UUID = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
ROLES = (("counterparty_account_id", r"(?:counterparty(?:[ _]account)?|tài khoản nhận|người nhận)"),
         ("merchant_id", r"(?:merchant|người bán|cửa hàng)"), ("device_id", r"(?:device|thiết bị)"),
         ("account_id", r"(?:account|tài khoản)"), ("user_id", r"(?:user|người dùng|khách hàng)"))
TYPES = ("payment", "transfer", "deposit", "withdraw")
BUCKETS = (0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)


class State:
    def __init__(self, fault_file: Path, served: str, delay: float) -> None:
        self.fault_file, self.served, self.delay = fault_file, served, delay
        self.lock = threading.Lock()
        self.latency = {b: 0 for b in BUCKETS}
        self.count, self.total, self.oom = 0, 0.0, 0

    def mode(self) -> str:
        try:
            return json.loads(self.fault_file.read_text()).get("mode", "ok")
        except (OSError, ValueError):
            return "ok"

    def observe(self, seconds: float) -> None:
        with self.lock:
            self.count += 1
            self.total += seconds
            for bucket in BUCKETS:
                if seconds <= bucket:
                    self.latency[bucket] += 1

    def metrics(self) -> str:
        with self.lock:
            lines = []
            for name in ("vllm:time_to_first_token_seconds", "vllm:e2e_request_latency_seconds"):
                lines.append(f"# TYPE {name} histogram")
                for bucket in BUCKETS:
                    lines.append(f'{name}_bucket{{model_name="{self.served}",simulation="true",le="{bucket}"}} '
                                 f"{self.latency[bucket]}")
                lines.append(f'{name}_bucket{{model_name="{self.served}",simulation="true",le="+Inf"}} {self.count}')
                lines.append(f'{name}_count{{model_name="{self.served}",simulation="true"}} {self.count}')
                lines.append(f'{name}_sum{{model_name="{self.served}",simulation="true"}} {self.total:.6f}')
            lines.append("# TYPE ewallet_llm_backend_oom_total counter")
            lines.append(f'ewallet_llm_backend_oom_total{{model_name="{self.served}",simulation="true"}} {self.oom}')
            return "\n".join(lines) + "\n"


def tool_arguments(text: str) -> dict | None:
    """Labelled identifiers, in the way the Coordinator's grounding will check them (wiring only)."""
    arguments: dict = {}
    for role, label in ROLES:
        match = re.search(label + r"\s*(?:id\s*)?[:=]?\s*(" + UUID + ")", text, re.IGNORECASE)
        if match and match.group(1) not in arguments.values():
            arguments[role] = match.group(1)
    kind = next((t for t in TYPES if re.search(rf"\b{t}\b", text, re.IGNORECASE)), None)
    tx = re.search(rf"\b{kind}\s+({UUID})", text, re.IGNORECASE) if kind else None
    amount = re.search(r"(?:amount|số tiền)\s*([\d.,]+)", text, re.IGNORECASE)
    channel = re.search(r"(?:channel|kênh)\s*(app|web|atm)\b", text, re.IGNORECASE)
    stamp = re.search(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2})?(?:Z|[+-]\d{2}:\d{2})", text)
    if not (kind and tx and amount and channel and stamp and {"user_id", "account_id", "device_id"} <= set(arguments)):
        return None
    arguments.update({"transaction_id": tx.group(1), "transaction_type": kind,
                      "amount_vnd": float(amount.group(1).replace(",", "")), "channel": channel.group(1).lower(),
                      "event_timestamp": stamp.group(0)})
    return arguments


def make_handler(state: State):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def reply(self, status: int, body: dict | str, content_type: str = "application/json") -> None:
            raw = body.encode() if isinstance(body, str) else json.dumps(body).encode()
            self.send_response(status)
            self.send_header("content-type", content_type)
            self.send_header("content-length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path.startswith("/metrics"):
                return self.reply(200, state.metrics(), "text/plain; version=0.0.4")
            if self.path.startswith("/v1/models"):
                return self.reply(200, {"object": "list", "data": [{"id": state.served, "object": "model"}]})
            if self.path in ("/health", "/ping"):
                return self.reply(200, "OK", "text/plain")
            return self.reply(404, {"error": "not found"})

        def do_POST(self):
            started = time.perf_counter()
            body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
            mode = state.mode()
            if mode == "timeout":
                time.sleep(600)
            if mode in ("rate_limited", "unavailable", "oom"):
                if mode == "oom":
                    with state.lock:
                        state.oom += 1
                return self.reply(429 if mode == "rate_limited" else 503, {"error": {"message": mode}})
            text = "\n".join(str(m.get("content", "")) for m in body.get("messages", []) if m.get("role") == "user")
            time.sleep(state.delay)
            arguments = tool_arguments(text)
            message = {"role": "assistant", "content": None if arguments else "Không hỗ trợ yêu cầu này."}
            if arguments:
                message["tool_calls"] = [{"id": f"call_{uuid.uuid4().hex[:12]}", "type": "function",
                                          "function": {"name": "investigate_transaction",
                                                       "arguments": json.dumps(arguments)}}]
            served = "ab4-protocol-sim-wrong-model" if mode == "wrong_model" else state.served
            state.observe(time.perf_counter() - started)
            return self.reply(200, {"id": f"chatcmpl-{uuid.uuid4().hex}", "object": "chat.completion",
                                    "created": int(time.time()), "model": served,
                                    "choices": [{"index": 0, "message": message,
                                                 "finish_reason": "tool_calls" if arguments else "stop"}],
                                    "usage": {"prompt_tokens": len(text) // 4, "completion_tokens": 40,
                                              "total_tokens": len(text) // 4 + 40}})
    return Handler


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--served-model", default="ab4-protocol-sim")
    parser.add_argument("--fault-file", type=Path, default=Path("/tmp/ab4-sim-fault.json"))
    parser.add_argument("--delay", type=float, default=0.3, help="seconds per answer (no model runs)")
    args = parser.parse_args()
    ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(State(args.fault_file, args.served_model,
                                                                   args.delay))).serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
