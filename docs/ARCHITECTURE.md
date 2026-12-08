# Architecture

`swarmpulse` runs as a single Go binary that combines an OTLP/HTTP collector, a transparent HTTP reverse proxy, a causal graph engine, a sub-millisecond sentinel pipeline, and an embedded web cockpit.

## Data flow

1. **Ingestion (`pkg/ingest`)**
   Incoming payloads arrive via `POST /v1/traces` (OTLP/HTTP JSON), `POST /v1/messages`, `POST /api/v1/ingest`, or through the reverse proxy (`--proxy-listen`). `DecodePayload` normalizes native messages, OTLP spans, LangGraph node transitions, CrewAI coworker delegations, AutoGen chat turns, and OpenAI Swarm handoffs into canonical `AgentMessage` structs.

2. **Causal graph and Wait-For state (`pkg/dag`)**
   Each message advances its sender's Lamport vector clock in `VectorClockManager` and records a causal edge in `CausalDAG`. `CausalDAG` stores edges in a fixed-size ring buffer (`--max-events`, default 5000) so memory consumption remains bounded during long-running sessions. `WaitForGraph` tracks active `SUBMITTED`, `IN_PROGRESS`, `WAITING_FOR_PEER`, `COMPLETED`, `FAILED`, and `BROKEN` task states and exposes the live Wait-For adjacency list.

3. **Semantic and structural evaluation (`pkg/sentinel`)**
   `Engine.Evaluate` runs four checks on every message:
   - **Pre-flight breaker check**: Rejects messages on already tripped agent pairs or traces immediately.
   - **Tarjan SCC deadlock check**: Evaluates `WaitForGraph.Adjacency()` in O(V+E) time to find circular waiting cycles and self-waits.
   - **Ping-pong novelty check**: Projects message text into a 256-dimensional L2-normalized vector (`HashEmbedder` or optional remote `/v1/embeddings`), measures information novelty Delta_I against prior turns, and flags alternating or N-agent circular chatter when the sliding window average falls below `novelty_epsilon`.
   - **CHPI hallucination drift check**: Compares each message vector against the root task query vector scaled by delegation depth.

4. **Circuit breaker, FinOps, and alerting (`pkg/metrics`, `pkg/alert`)**
   Violations pass through `CircuitBreaker` (`monitor`, `arbitrate`, or `kill` mode). In `arbitrate` mode, the proxy injects a supervisory convergence prompt into the forwarded headers and JSON body. If the loop continues past `arbitration_grace_turns`, the breaker escalates to `kill` and returns HTTP 429 with diagnostic details. Token spend, burn rate, and prevented loop cost are exported at `/metrics`, while deduplicated alerts dispatch asynchronously to configured webhooks.

5. **Embedded Cockpit (`pkg/cockpit`)**
   `pkg/cockpit` serves the web UI via `go:embed` on port 8585 along with a zero-dependency RFC 6455 WebSocket endpoint (`/ws`) that pushes every evaluated edge, verdict, and incident to connected browsers.
