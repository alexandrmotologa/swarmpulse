# swarmpulse

Real-time observability daemon, transparent reverse proxy, and circuit breaker for multi-agent AI swarms. Built in Go with a low memory footprint (under 20 MB RSS) and an embedded web cockpit on port 8585.

`swarmpulse` monitors inter-agent communication across LangGraph, CrewAI, AutoGen, OpenAI Swarm, and OpenTelemetry traces. It detects infinite ping-pong loops when semantic novelty drops, catches asynchronous circular wait deadlocks with Tarjan's Strongly Connected Components algorithm, tracks cascading hallucination drift via CHPI, and injects supervisory arbitration prompts or trips a hard circuit breaker before runaway API bills accumulate.

## Capabilities

- **Multi-Framework Ingestion and Proxy**: Accepts OTLP/HTTP JSON traces (`/v1/traces`), direct structured messages (`/v1/messages`, `/api/v1/ingest`), native LangGraph, CrewAI, AutoGen, and OpenAI Swarm envelopes, and runs as a transparent HTTP proxy (`--proxy-listen`) with inline arbitration injection and HTTP 429 hard-kill enforcement.
- **Causal DAG and Lamport Vector Clocks**: Tracks partial-order causality (`happens_before`, `concurrent`) and delegation tree depth across asynchronous agent handoffs using a bounded ring-buffer store (`--max-events`).
- **Sub-Millisecond Ping-Pong Loop Detection**: Projects messages into 256-dimensional L2-normalized semantic vectors (`HashEmbedder`, or optional remote `/v1/embeddings`) and flags both 2-agent alternating loops and N-agent circular chatter when rolling semantic novelty falls below `novelty_epsilon`.
- **Tarjan SCC Deadlock Detection**: Maintains an in-memory task lifecycle state machine (`SUBMITTED`, `IN_PROGRESS`, `WAITING_FOR_PEER`, `COMPLETED`, `FAILED`, `BROKEN`) and Wait-For Graph, running Tarjan's SCC solver in O(V+E) time alongside an orphaned task TTL monitor.
- **Cascading Hallucination Propagation Index (CHPI)**: Scores semantic drift from the root task query scaled by delegation depth (`(1 - cos(e(m), e(Q))) * log2(2 + depth)`) to identify the corrupting agent node.
- **FinOps, Prometheus, and Webhooks**: Tracks token burn rate, per-agent USD cost, estimated savings from broken loops, OpenMetrics exposition at `/metrics`, and cooldown-deduplicated Slack/PagerDuty/HTTP webhook alerts.
- **Embedded Web Cockpit (:8585)**: Serves an interactive force-directed swarm topology canvas, Lamport vector clock waterfall, novelty and CHPI time-series charts, framework payload tester, and live circuit-breaker controls over HTTP and WebSocket (`/ws`).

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

Open `http://localhost:8585` to inspect the live topology, causal waterfall, CHPI charts, and trigger additional scenarios (`Sim Loop`, `Sim Deadlock`, `Sim CHPI`).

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
go test -bench=BenchmarkSentinelEvaluate -benchmem ./test
```

## License

MIT License. See [LICENSE](LICENSE).
