# swarmpulse: Architecture and Engineering Master Plan

Distributed Multi-Agent Swarm Observability, Deadlock Detection, and Cascading Hallucination Sentinel
Target: Pure Go Daemon and Agent Mesh Proxy (< 20MB RSS) with Embedded Swarm Cockpit

---

## 1. Problem Statement and Scope

### 1.1 Operational Failure Modes in Multi-Agent AI Swarms
Production AI systems increasingly coordinate specialized autonomous agents (Planner, Researcher, Coder, Reviewer, Deployer) across frameworks such as LangGraph, CrewAI, AutoGen, and OpenAI Swarm. When agents communicate asynchronously over message buses, HTTP callbacks, or tool handoffs, four recurring failure modes emerge:

1. **Agent Message Ping-Pong Loops**: Two or more agents enter repetitive, non-convergent exchanges ("Here is the revised patch", "Please clarify line 10", "Clarification provided", "Please confirm"), burning API budgets rapidly without advancing task state.
2. **Cascading Hallucination Propagation**: An upstream agent introduces an invalid schema, fabricated symbol, or off-topic assertion, and downstream agents treat that output as ground truth, amplifying the drift across delegation hops.
3. **Asynchronous Task Handoff Deadlocks**: Circular task dependencies (Agent A awaits Agent B's review while Agent B awaits Agent A's schema confirmation) stall execution indefinitely without triggering transport-level timeouts.
4. **Diagnostic Invisibility**: Generic distributed tracers capture HTTP latency and status codes, yet lack semantic novelty scoring, conversational causality across asynchronous queues, or automated loop termination.

### 1.2 The swarmpulse Solution
`swarmpulse` is an autonomous multi-agent swarm observability daemon and circuit-breaker sentinel written in Go:

- **Zero-Friction Ingestion & Transparent Proxy**: Accepts OpenTelemetry OTLP/HTTP trace spans (`/v1/traces`), direct structured message streams (`/v1/messages`), framework-native envelopes (LangGraph, CrewAI, AutoGen, OpenAI Swarm), and acts as a live HTTP/WebSocket reverse proxy that evaluates messages inline before forwarding.
- **Causal Conversation DAG Reconstruction**: Builds a real-time directed acyclic graph of inter-agent interactions using Lamport vector clocks, causal parent linking, and delegation depth tracking.
- **Sub-Millisecond Ping-Pong Loop Detector**: Computes conversational semantic novelty ($\Delta I$) using a deterministic 256-dimensional n-gram & token feature-hashing embedder (with optional remote `/v1/embeddings` override). Detects both 2-agent alternating ping-pong and N-agent circular chatter.
- **Cascading Hallucination Tracker (CHPI)**: Tracks semantic drift relative to the root task query $Q$ scaled by delegation depth $d(m_t)$, pinpointing the exact agent node where $\Delta \text{CHPI}$ spikes.
- **Asynchronous Task Deadlock Solver**: Maintains a live task state machine (`SUBMITTED`, `IN_PROGRESS`, `WAITING_FOR_PEER`, `COMPLETED`, `FAILED`, `BROKEN`) and Wait-For Graph, running Tarjan's Strongly Connected Components (SCC) algorithm in $O(V+E)$ alongside an Orphaned Task TTL monitor.
- **Automated Circuit Breaker & Arbitration Engine**: Supports `monitor`, `arbitrate` (injects supervisory convergence prompt and escalates if ignored), and `kill` (hard-blocks runaway edges with HTTP 429/409 diagnostic payloads), plus manual cockpit overrides.
- **FinOps Token Burn & Alerting**: Tracks per-agent token consumption, USD cost velocity, dollars saved by terminated loops, Prometheus `/metrics` exposition, and non-blocking Slack/PagerDuty-compatible webhooks.
- **Embedded Web Cockpit (:8585)**: Serves an interactive live control plane with a force-directed swarm topology graph, causal sequence waterfall, CHPI/novelty time-series charts, active breaker controls, and trace replay.

---

## 2. System Architecture

```
+-------------------------------------------------------------------+
|                        Multi-Agent Swarm                          |
|         (LangGraph / CrewAI / AutoGen / OpenAI Swarm)             |
+-------------------------------------------------------------------+
                                  |
            OTLP/HTTP (:4318) | Proxy (:8080) | WS Tap
                                  v
+-------------------------------------------------------------------+
|                        swarmpulse Sentinel                        |
|                                                                   |
|  +-----------------------+      +------------------------------+  |
|  | Ingestion & Adapters  |----->| Lamport Vector Clock &       |  |
|  | (OTel, Proxy, Native) |      | Causal DAG + Wait-For Graph  |  |
|  +-----------------------+      +------------------------------+  |
|                                                |                  |
|                                                v                  |
|  +-------------------------------------------------------------+  |
|  |             Semantic & FinOps Evaluation Core               |  |
|  |  - 256-dim Deterministic Embedder (< 50 us / msg)           |  |
|  |  - Information Novelty Score: Delta_Info(m_t)               |  |
|  |  - Cascading Hallucination Propagation Index (CHPI)         |  |
|  |  - Token Burn Velocity & Cost-Saved Estimator               |  |
|  +-------------------------------------------------------------+  |
|                                                |                  |
|                                                v                  |
|  +-------------------------------------------------------------+  |
|  |               Loop & Deadlock Detection Core                |  |
|  |  1. Ping-Pong & N-Cycle Detector (Entropy < Epsilon)        |  |
|  |  2. Wait-For Graph: Tarjan SCC Cycle Solver                 |  |
|  |  3. Orphaned Task TTL Monitor (Stalled Hand-offs)           |  |
|  +-------------------------------------------------------------+  |
|                                                |                  |
|                        Policy Violation        v                  |
|  +-------------------------------------------------------------+  |
|  |            Circuit Breaker & Alert Dispatcher               |  |
|  |  - Hard Kill (HTTP 429/409 + Diagnostic JSON)               |  |
|  |  - Arbitration Prompt Injection (Converge or Escalate)      |  |
|  |  - Async Webhooks (Slack / PagerDuty / Generic JSON)        |  |
|  +-------------------------------------------------------------+  |
+---------------------------------|---------------------------------+
                                  |
                                  v
+-------------------------------------------------------------------+
|                        Outputs & Cockpit                          |
|  1. Embedded Web Cockpit (:8585) over HTTP + RFC 6455 WebSocket   |
|  2. Prometheus /metrics Exporter & Forensic Audit Reports         |
|  3. Bounded Ring-Buffer Memory Store (< 20MB RSS)                 |
+-------------------------------------------------------------------+
```

---

## 3. Mathematical & Algorithmic Formulation

### 3.1 Causal Message Graph and Lamport Vector Clocks
Each message $m$ exchanged from agent $a_s$ to agent $a_d$ updates the sender's vector clock, merges with causal parent state if present, and records $\mathbf{V}(m) \in \mathbb{N}^K$:

$$m_i \prec m_j \iff \forall k \in [1, K], \; \mathbf{V}(m_i)[k] \le \mathbf{V}(m_j)[k] \quad \text{and} \quad \mathbf{V}(m_i) \neq \mathbf{V}(m_j)$$

If neither $m_i \prec m_j$ nor $m_j \prec m_i$ holds, the two agent messages are causally concurrent ($m_i \parallel m_j$).

### 3.2 Semantic Novelty and Ping-Pong Loop Detection
Let $\mathbf{e}(m) \in \mathbb{R}^{256}$ be the L2-normalized semantic vector of message $m$. For consecutive messages in an alternating pair $\{a_i, a_j\}$ (or an N-agent cycle), Information Novelty $\Delta I(m_t)$ is:

$$\Delta I(m_t) = 1.0 - \frac{\mathbf{e}(m_t) \cdot \mathbf{e}(m_{t-1})}{\|\mathbf{e}(m_t)\|_2 \|\mathbf{e}(m_{t-1})\|_2}$$

A Ping-Pong Loop over window $W$ is flagged when:

$$\frac{1}{W} \sum_{k=0}^{W-1} \Delta I(m_{t-k}) < \epsilon_{\text{novelty}} \quad \text{and} \quad \text{CyclePattern}(m_{t-W:t}) = 1$$

Default $\epsilon_{\text{novelty}} = 0.12$ (configurable via `--novelty-epsilon` or `swarmpulse.yaml`) and $W = 4$ (configurable via `--max-loop-depth`). Detection triggers immediate arbitration or hard circuit breaking.

### 3.3 Cascading Hallucination Propagation Index (CHPI)
Given root task query $Q$ with embedding $\mathbf{e}(Q)$, the drift of message $m_t$ at delegation depth $d(m_t)$ from the root is:

$$\text{CHPI}(m_t) = \left(1.0 - \cos\big(\mathbf{e}(m_t), \mathbf{e}(Q)\big)\right) \cdot \log_2\big(2 + d(m_t)\big)$$

When $\Delta \text{CHPI} = \text{CHPI}(m_t) - \text{CHPI}(m_{\text{parent}}) > 0.40$ or absolute $\text{CHPI}(m_t) > \theta_{\text{chpi}}$ (default `1.25`), the sentinel pinpoints the corrupting agent node and triggers an alert or intervention.

### 3.4 Tarjan SCC Deadlock Detection
Wait-For edges $(a_i \to a_j)$ represent active `WAITING_FOR_PEER` dependencies. Tarjan's algorithm runs in $O(|V| + |E|)$ per dependency update and identifies any strongly connected component with $|C| \ge 2$, or $|C| = 1$ with a self-edge $(a_i \to a_i)$, as a deterministic deadlock cycle.

---

## 4. Component Design and Subsystems

1. **Configuration & Policy (`pkg/config`)**: YAML/JSON config loader with CLI flag precedence, model token pricing catalog, and strict memory cap defaults.
2. **Ingestion & Framework Adapters (`pkg/ingest`)**:
   - OTLP/HTTP JSON Span Collector (`/v1/traces`)
   - Native JSON & Batch Message Collector (`/v1/messages`)
   - Transparent HTTP/WebSocket Reverse Proxy (`proxy.go`) with inline circuit-breaker enforcement and arbitration injection
   - Auto-normalizers for LangGraph, CrewAI, AutoGen, and OpenAI Swarm payloads (`adapters.go`)
3. **Causal DAG & Wait-For State Engine (`pkg/dag`)**:
   - Thread-safe bounded ring-buffer message store (`maxEvents` cap to guarantee `< 20MB` RSS)
   - Lamport Vector Clock manager (`vector_clock.go`)
   - Causal DAG topology & delegation depth tracker (`graph.go`)
   - Task lifecycle state machine & Wait-For Graph (`waitfor.go`)
4. **Semantic Sentinel & Circuit Breaker (`pkg/sentinel`)**:
   - Deterministic 256-dim feature-hashing & IDF semantic embedder (`embedder.go`), plus optional HTTP `/v1/embeddings` client
   - Pairwise & N-agent circular Ping-Pong loop detector (`pingpong.go`)
   - Tarjan SCC deadlock & Orphaned Task TTL solver (`deadlock.go`)
   - CHPI drift & step-spike detector (`hallucination.go`)
   - Automated Circuit Breaker (`monitor`, `arbitrate`, `kill`) with manual override API (`breaker.go`)
5. **FinOps Metrics & Alerting (`pkg/metrics`, `pkg/alert`)**:
   - Token burn rate, per-agent USD spend, and estimated Dollars Saved by circuit-breaker cutoffs
   - Prometheus `/metrics` exporter
   - Async Slack/PagerDuty/Webhook dispatcher with cooldown deduplication
6. **Embedded Web Cockpit (`pkg/cockpit`)**:
   - Embedded HTTP + RFC 6455 WebSocket server (`:8585`) using `go:embed`
   - Live force-directed Swarm Topology Canvas, Causal Sequence Waterfall, CHPI & Novelty Charts, Incident & Breaker Control Drawer, and Live Trace Replay / Scenario Runner

---

## 5. Command-Line Interface (CLI)

```bash
# Monitor a live multi-agent swarm (OTLP HTTP + Direct Ingest + Transparent Proxy + Cockpit)
swarmpulse monitor \
  --listen ":4318" \
  --proxy-listen ":8080" \
  --proxy-target "http://localhost:9000" \
  --max-loop-depth 4 \
  --novelty-epsilon 0.12 \
  --chpi-threshold 1.25 \
  --circuit-breaker "arbitrate" \
  --cockpit \
  --cockpit-port 8585

# Audit a recorded multi-agent trace file for loops, deadlocks, and CHPI drift
swarmpulse audit \
  --trace ./examples/traces/pingpong_coder_reviewer.json \
  --format terminal \
  --output ./reports/swarm_audit.json

# Run a live synthetic multi-agent stress test and verify <1ms latency and <20MB RSS
swarmpulse test \
  --agents 6 \
  --messages 10000 \
  --inject-loop \
  --inject-deadlock \
  --inject-hallucination \
  --verify-break

# Launch the Web Cockpit in replay/inspection mode on a saved trace
swarmpulse cockpit --port 8585 --trace ./examples/traces/deadlock_circular_handoff.json
```

---

## 6. Directory Structure

```
B:\workgit\swarmpulse\
├── .github/workflows/ci.yml
├── cmd/swarmpulse/main.go
├── docs/
│   ├── ALGORITHM.md
│   ├── API.md
│   ├── ARCHITECTURE.md
│   ├── BENCHMARKS.md
│   └── INTEGRATIONS.md
├── examples/traces/
│   ├── pingpong_coder_reviewer.json
│   ├── deadlock_circular_handoff.json
│   ├── hallucination_cascade.json
│   └── healthy_research_swarm.json
├── pkg/
│   ├── alert/webhook.go
│   ├── cockpit/
│   │   ├── server.go
│   │   ├── ws.go
│   │   └── web/
│   │       ├── index.html
│   │       ├── app.js
│   │       └── style.css
│   ├── config/config.go
│   ├── dag/
│   │   ├── graph.go
│   │   ├── vector_clock.go
│   │   └── waitfor.go
│   ├── ingest/
│   │   ├── adapters.go
│   │   ├── otel.go
│   │   ├── proxy.go
│   │   └── types.go
│   ├── metrics/
│   │   ├── finops.go
│   │   └── prometheus.go
│   └── sentinel/
│       ├── breaker.go
│       ├── deadlock.go
│       ├── embedder.go
│       ├── engine.go
│       ├── hallucination.go
│       └── pingpong.go
├── test/
│   ├── e2e_proxy_test.go
│   ├── mock_swarm.go
│   └── sentinel_test.go
├── .gitignore
├── go.mod
├── LICENSE
├── Makefile
├── MASTER_PLAN.md
├── README.md
└── swarmpulse.example.yaml
```
