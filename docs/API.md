# HTTP, WebSocket, and Prometheus API

All ingestion endpoints run on `--listen` (default `:4318`) and are also exposed on the Cockpit port (`:8585`).

## Ingestion Endpoints

### `POST /v1/traces`
Accepts standard OpenTelemetry OTLP/HTTP JSON trace payloads (`resourceSpans -> scopeSpans -> spans`).

Recognized span attributes:
- `swarm.source_agent` / `gen_ai.agent.name` / `service.name`
- `swarm.target_agent` / `gen_ai.target_agent`
- `swarm.message` / `gen_ai.completion` / `gen_ai.prompt`
- `swarm.task_id`, `swarm.root_query`, `swarm.state`, `swarm.waiting_for`
- `gen_ai.request.model`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`

### `POST /v1/messages` and `POST /api/v1/ingest`
Accepts single objects, JSON arrays, `{"messages": [...]}`, or framework-native payloads (LangGraph, CrewAI, AutoGen, OpenAI Swarm).

Response (`200 OK` when allowed, `429 Too Many Requests` when circuit-broken):
```json
{
  "accepted": 1,
  "blocked": false,
  "verdicts": [
    {
      "message_id": "msg-1-a1b2c3d4",
      "trace_id": "lg-prod-402",
      "allowed": true,
      "action": "allow",
      "novelty_delta": 0.842,
      "chpi": 0.41,
      "depth": 1,
      "vector_clock": {"Coder": 0, "Planner": 1},
      "eval_latency_us": 14
    }
  ]
}
```

## Cockpit Control Endpoints (`:8585`)

- `GET /api/snapshot?trace_id=...`: Returns current DAG nodes, causal edges, Wait-For edges, FinOps metrics, active breaks, incidents, tasks, and breaker mode.
- `POST /api/breaker/mode`: Body `{"mode": "monitor" | "arbitrate" | "kill"}`. Switches breaker policy live.
- `POST /api/breaker/trip`: Body `{"trace_id": "...", "source": "...", "target": "...", "reason": "..."}`. Manually breaks an edge or trace.
- `POST /api/breaker/reset`: Body `{"trace_id": "...", "source": "...", "target": "...", "all": false}`. Resets tripped edges or clears all state when `all: true`.
- `POST /api/scenarios/run`: Body `{"scenario": "pingpong" | "deadlock" | "hallucination" | "healthy", "stream": false, "interval_ms": 320}`. Runs synchronously when `stream` is false, or streams step-by-step over WebSocket (`202 Accepted`) when `stream` is true.
- `GET /api/export/trace?trace_id=...`: Downloads active causal DAG history as JSONL compatible with `swarmpulse audit`.
- `GET /ws`: RFC 6455 WebSocket stream pushing `snapshot`, `message`, `incident`, and `reset` events.
- `GET /metrics`: Prometheus exposition format (`swarmpulse_messages_total`, `swarmpulse_loops_detected_total`, `swarmpulse_deadlocks_detected_total`, `swarmpulse_hallucinations_detected_total`, `swarmpulse_cost_saved_usd_total`, `swarmpulse_memory_rss_bytes`, and related gauges).
- `GET /healthz`: Returns `{"status": "ok"}`.
