# Framework Integrations

`swarmpulse` accepts native payloads from LangGraph, CrewAI, AutoGen, OpenAI Swarm, and OpenTelemetry without custom SDK plugins.

## 1. Transparent HTTP Proxy Mode

Point your inter-agent HTTP client or orchestrator callback URL to `--proxy-listen`:

```bash
swarmpulse monitor \
  --listen ":4318" \
  --proxy-listen ":8080" \
  --proxy-target "http://localhost:9000" \
  --circuit-breaker arbitrate \
  --cockpit
```

When `arbitrate` triggers, `swarmpulse` sets `X-SwarmPulse-Action: arbitrate`, adds `X-SwarmPulse-Arbitration`, and appends a system arbitration message into JSON `messages` arrays (or prepends the directive to `content`). When escalated to `kill`, the proxy returns HTTP `429` before forwarding to upstream.

For standard OpenAI (`/v1/chat/completions`) or Anthropic (`/v1/messages`) wire traffic, pass optional routing headers (`X-Swarm-Agent`, `X-Swarm-Target`, `X-Swarm-Trace-Id`) to attribute multi-agent hops and extract upstream response token `usage` automatically. WebSocket connections (`Upgrade: websocket`) are bridged bidirectionally with inline text-frame inspection and close code `1008` on circuit-breaker trips.

## 2. Zero-Dependency SDKs

- Python: [sdk/python/swarmpulse_client.py](../sdk/python/swarmpulse_client.py) (uses stdlib `urllib.request`, includes `guard_handoff` decorator and `emit_langgraph` / `emit_crewai` helpers).
- TypeScript: [sdk/ts/swarmpulse.ts](../sdk/ts/swarmpulse.ts) (uses native `fetch` with typed verdicts).

## 3. LangGraph

Emit node transitions directly to `POST http://localhost:4318/v1/messages`:

```python
import requests

def emit_langgraph_hop(thread_id: str, node: str, next_node: str, text: str, root_query: str):
    resp = requests.post(
        "http://localhost:4318/v1/messages",
        json={
            "thread_id": thread_id,
            "node": node,
            "next_node": next_node,
            "root_query": root_query,
            "content": text,
            "model": "gpt-4o",
        },
        timeout=1.5,
    )
    if resp.status_code == 429:
        raise RuntimeError(f"SwarmPulse circuit breaker tripped: {resp.json()}")
    return resp.json()
```

## 3. CrewAI

Send coworker delegations and wait states (`WAITING_FOR_PEER`) to detect circular deadlocks early:

```python
requests.post(
    "http://localhost:4318/v1/messages",
    json={
        "crew_id": "release-crew-01",
        "delegated_by": "Analyzer",
        "coworker": "SchemaValidator",
        "task": "Verify Postgres foreign key locks before migration",
        "state": "WAITING_FOR_PEER",
        "waiting_for": "SchemaValidator",
    },
    timeout=1.5,
)
```

## 4. OpenTelemetry (OTLP/HTTP JSON)

Configure your OpenTelemetry HTTP exporter endpoint to `http://localhost:4318/v1/traces` with `swarm.source_agent`, `swarm.target_agent`, and `swarm.message` span attributes.
