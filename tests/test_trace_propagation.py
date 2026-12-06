"""T-173: a search joins its caller's trace and carries it on. The knowledge server is called with a
W3C `traceparent` (an agent's tool call); its span is in that trace and the response names it
(`traceresponse`), and its calls to the model gateway carry the same trace. Fails if create_app
loses the tracing middleware or telemetry.setup stops instrumenting httpx."""

from __future__ import annotations

import json
import urllib.error
import urllib.request

from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from knowledge import telemetry

from .conftest import Live

TRACE, PARENT = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
CALLER = f"00-{TRACE}-{PARENT}-01"
SPANS = InMemorySpanExporter()
telemetry.setup("trace-test", exporter=SPANS)
LIST = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}


def post(url: str, headers: dict[str, str]) -> tuple[int, dict[str, str]]:
    """A caller in another process. urllib, because this process's httpx is instrumented and would
    send a trace of its own in place of the caller's."""
    assert url.startswith("http://127.0.0.1:")
    sent = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream", **headers}
    req = urllib.request.Request(url, data=json.dumps(LIST).encode(), method="POST", headers=sent)  # noqa: S310
    try:
        with urllib.request.urlopen(req, timeout=10) as r:  # noqa: S310
            return r.status, {k.lower(): v for k, v in r.headers.items()}
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}


def test_a_tool_call_is_a_span_in_the_callers_trace(live: Live) -> None:
    SPANS.clear()
    status, headers = post(live.url, {"Authorization": "Bearer nurse", "traceparent": CALLER})
    assert status == 200
    _, trace_id, span_id, _ = headers["traceresponse"].split("-")
    assert trace_id == TRACE and span_id != PARENT
    joined = [
        s
        for s in SPANS.get_finished_spans()
        if s.kind.name == "SERVER" and s.parent is not None and f"{s.parent.span_id:016x}" == PARENT
    ]
    assert joined and all(f"{s.context.trace_id:032x}" == TRACE for s in joined)


def test_a_refused_call_is_in_the_callers_trace_too(live: Live) -> None:
    status, headers = post(live.url, {"traceparent": CALLER})
    assert status == 401 and headers["traceresponse"].split("-")[1] == TRACE


def test_without_a_traceparent_the_call_starts_a_trace_of_its_own(live: Live) -> None:
    _, headers = post(live.url, {"Authorization": "Bearer nurse"})
    assert headers["traceresponse"].split("-")[1] not in (TRACE, "0" * 32)


def test_the_gateway_call_carries_the_trace_on() -> None:
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from opentelemetry import trace
    from opentelemetry.propagate import extract

    from knowledge.models import GatewayEmbedder

    seen: list[str] = []

    class Gateway(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            seen.append(self.headers.get("traceparent", ""))
            self.rfile.read(int(self.headers["Content-Length"]))
            body = json.dumps({"data": [{"index": 0, "embedding": [0.1, 0.2]}]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: object) -> None:
            pass

    gateway = ThreadingHTTPServer(("127.0.0.1", 0), Gateway)
    threading.Thread(target=gateway.serve_forever, daemon=True).start()
    try:
        embedder = GatewayEmbedder(
            base_url=f"http://127.0.0.1:{gateway.server_address[1]}",
            api_key="test-key",
            model="embed",
            dimensions=2,
            component="knowledge",
        )
        with trace.get_tracer("test").start_as_current_span(
            "search", context=extract({"traceparent": CALLER})
        ):
            embedder.embed(["a passage"], purpose="query")
    finally:
        gateway.shutdown()
    [sent] = seen
    assert sent.split("-")[1] == TRACE
