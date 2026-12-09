<p align="center">
  <img src="docs/images/logo.png?raw=true" alt="swarmpulse Logo" width="130" style="border-radius: 24px;" />
</p>

<h1 align="center">swarmpulse</h1>

<p align="center">
  <a href="https://github.com/alexandrmotologa/swarmpulse/actions/workflows/ci.yml"><img src="https://github.com/alexandrmotologa/swarmpulse/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <img src="https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white" alt="Go 1.27" />
  <img src="https://img.shields.io/badge/RSS-%3C%2020%20MB-34d399" alt="Memory under 20 MB" />
  <img src="https://img.shields.io/badge/License-MIT-blue" alt="MIT License" />
</p>

<p align="center">
  <a href="https://swarmpulse-gules.vercel.app"><img src="https://img.shields.io/badge/Open%20Live%20Swarm%20Simulator%20%26%20Flight%20Recorder%20(Vercel)-Launch%20Sandbox-10B981?style=for-the-badge&logo=vercel&logoColor=white" alt="Open Live Swarm Simulator and Flight Recorder (Vercel)" /></a>
</p>

<p align="center">
  Step through Lamport vector clocks with the time-travel scrubber, replay pre-recorded LangGraph, CrewAI, and AutoGen failures, inject live loops or Tarjan SCC deadlocks in Go WebAssembly, and switch circuit-breaker modes at <a href="https://swarmpulse-gules.vercel.app">https://swarmpulse-gules.vercel.app</a>.
</p>

Real-time observability daemon, transparent reverse proxy, and circuit breaker for multi-agent AI swarms. Built in Go with a low memory footprint (under 20 MB RSS) and an embedded web cockpit on port 8585.

`swarmpulse` monitors inter-agent communication across LangGraph, CrewAI, AutoGen, OpenAI Swarm, and OpenTelemetry traces. It detects infinite ping-pong loops when semantic novelty drops, catches asynchronous circular wait deadlocks with Tarjan's Strongly Connected Components algorithm, tracks cascading hallucination drift via CHPI, and injects supervisory arbitration prompts or trips a hard circuit breaker before runaway API bills accumulate.

## Live Cockpit Demo

<p align="center">
  <img src="docs/images/swarmpulse_demo.gif?raw=true" alt="swarmpulse Live Cockpit Demo" width="880" />
</p>

## Capabilities

- **Multi-Framework Ingestion and Proxy**: Accepts OTLP/HTTP JSON traces (`/v1/traces`), direct structured messages (`/v1/messages`, `/api/v1/ingest`), native LangGraph, CrewAI, AutoGen, OpenAI Swarm, and OpenAI/Anthropic `/v1/chat/completions` payloads. Runs as a transparent HTTP and WebSocket reverse proxy (`--proxy-listen`) with inline arbitration injection, upstream usage extraction, and HTTP 429 / WS 1008 enforcement.
- **Causal DAG and Lamport Vector Clocks**: Tracks partial-order causality (`happens_before`, `concurrent`) and delegation tree depth across asynchronous agent handoffs using a bounded ring-buffer store (`--max-events`).
- **Ping-Pong and Tool-Call Thrashing Detection**: Projects messages into 256-dimensional L2-normalized semantic vectors (`HashEmbedder`, or optional remote `/v1/embeddings`) to catch 2-agent loops and N-agent circular chatter, and fingerprints `tool_name + normalized_args` to catch single-agent retry loops.
- **Tarjan SCC Deadlock and Orphan Sweeper**: Maintains an in-memory task lifecycle state machine (`SUBMITTED`, `IN_PROGRESS`, `WAITING_FOR_PEER`, `COMPLETED`, `FAILED`, `BROKEN`), runs Tarjan's SCC solver in O(V+E) time, and sweeps stalled tasks in the background (`--orphan-sweep`) even during total traffic silence.
- **CHPI Drift and Per-Agent Policy Gates**: Scores semantic drift from the root task query scaled by delegation depth, and enforces per-agent safety gates (`chpi_gate_agents`), blocked edges (`deny_edges`), and per-agent token budgets (`max_tokens_per_agent`).
- **Flight Recorder, FinOps, Prometheus, and Webhooks**: Supports append-only JSONL flight recording (`--record`), downloads via `/api/export/trace`, tracks USD cost and loop savings at `/metrics`, and dispatches cooldown-deduplicated webhooks.
- **Embedded Web Cockpit (:8585) and Go WASM Simulator**: Serves an interactive force-directed swarm topology canvas, time-travel replay scrubber with Play/Pause, Lamport vector clock waterfall with lexical token diff, novelty and CHPI charts, and live fault injection over HTTP/WebSocket or browser Go WebAssembly (`make build-demo`).
- **Zero-Dependency SDKs and Deployment Stack**: Includes [Python](sdk/python/swarmpulse_client.py) and [TypeScript](sdk/ts/swarmpulse.ts) clients, runnable quickstarts in [examples](examples/quickstart_langgraph.py), plus a distroless [Dockerfile](deploy/Dockerfile), [docker-compose.yml](deploy/docker-compose.yml), and [Grafana dashboard](deploy/grafana-dashboard.json).

## Cockpit Views

| Live Topology & Tarjan Deadlocks | Causal Waterfall & Token Diff |
| :---: | :---: |
| <img src="docs/images/swarmpulse_topology.png?raw=true" alt="Swarm Topology Mesh" width="440" /> | <img src="docs/images/swarmpulse_waterfall.png?raw=true" alt="Causal Waterfall and Lexical Token Diff" width="440" /> |
| **Novelty & CHPI Drift Charts** | **Mobile Responsive View (390px)** |
| <img src="docs/images/swarmpulse_charts.png?raw=true" alt="Novelty and CHPI Charts" width="440" /> | <img src="docs/images/swarmpulse_mobile.png?raw=true" alt="Mobile Responsive Cockpit" width="220" /> |

## Quick Start

### Build from source

```bash
git clone https://github.com/alexandrmotologa/swarmpulse.git
cd swarmpulse
go build -ldflags="-s -w" -o swarmpulse ./cmd/swarmpulse
```

### Launch the Web Cockpit with a sample trace

```bash
./swarmpulse cockpit --port 8585 --trace ./examples/traces/pingpong_coder_reviewer.json
```

Open `http://localhost:8585` to inspect the live topology, causal waterfall, CHPI charts, and inject faults or replay scenarios.

### Export flagship traces and build static WASM demo

```bash
./swarmpulse export-demo --out ./dist-demo/demo_runs
make build-demo
```

### Run live monitoring and transparent proxy

```bash
./swarmpulse monitor \
  --listen ":4318" \
  --proxy-listen ":8080" \
  --proxy-target "http://localhost:9000" \
  --max-loop-depth 4 \
  --novelty-epsilon 0.15 \
  --chpi-threshold 1.45 \
  --circuit-breaker "arbitrate" \
  --cockpit \
  --cockpit-port 8585
```

### Audit a recorded trace file

```bash
./swarmpulse audit \
  --trace ./examples/traces/pingpong_coder_reviewer.json \
  --format terminal \
  --output ./reports/swarm_audit.txt
```

### Run synthetic verification

```bash
./swarmpulse test --agents 6 --messages 10000 --inject-loop --inject-deadlock --inject-hallucination --verify-break
```

## Configuration

Copy `swarmpulse.example.yaml` to `swarmpulse.yaml` and pass `--config swarmpulse.yaml`:

- `circuit_breaker_mode`: `monitor` (alert only), `arbitrate` (inject supervisory prompt, escalate to kill after `arbitration_grace_turns`), or `kill` (block immediately with HTTP 429).
- `max_loop_depth`: Sliding window length `W` for ping-pong novelty evaluation (default `4`).
- `novelty_epsilon`: Minimum mean novelty threshold over window `W` (default `0.15`).
- `chpi_threshold` and `chpi_delta_threshold`: Cumulative and single-step CHPI thresholds (defaults `1.45` and `0.60`).
- `max_events`: Maximum causal edges kept in memory (default `5000`).

## Documentation

- [Architecture Overview](docs/ARCHITECTURE.md)
- [Algorithms and Mathematical Formulation](docs/ALGORITHM.md)
- [HTTP, WebSocket, and Prometheus API](docs/API.md)
- [Framework Integrations](docs/INTEGRATIONS.md)
- [Benchmarks and Memory Verification](docs/BENCHMARKS.md)

## Testing

```bash
go test -race -v ./...
go test -bench=. -benchmem ./test
```

## License

MIT License. See [LICENSE](LICENSE).
