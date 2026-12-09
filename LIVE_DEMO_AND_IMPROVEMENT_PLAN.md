# Live Demo & Product Improvement Plan: `swarmpulse`

> **Execution Goal for Coding Agents:** Turn `swarmpulse`'s local `:8585` observability cockpit (`pkg/cockpit/web/`) into an **interactive Multi-Agent Flight-Recorder & Deadlock Simulator hosted live on Vercel Free Tier**, enabling engineering leaders to step through Lamport vector clocks, watch Tarjan's Strongly Connected Components catch real async deadlocks, inspect CHPI drift, and trip circuit breakers straight in their browser.

---

## 1. Current Verified Baseline (Do Not Break)
- **Go Core (`go 1.27.0`, stdlib architecture, <20 MB RSS):**
  - `cmd/swarmpulse/main.go`
  - `pkg/sentinel/{engine,deadlock,breaker,embedder,hallucination}.go` — Tarjan O(V+E) SCC deadlock solver, 256-dim HashEmbedder ping-pong detector, tool-call thrashing fingerprinter, CHPI semantic drift gate, hard circuit breaker.
  - `pkg/dag/{graph,vector_clock,waitfor}.go` — Causal DAG + Lamport vector clocks (`happens_before`, `concurrent`).
  - `pkg/ingest/{adapters,otel,proxy,types,ws_frame}.go` — OTLP/HTTP, LangGraph, CrewAI, AutoGen, OpenAI Swarm ingestion & HTTP/WS proxy.
  - `pkg/metrics/{finops,prometheus}.go` — USD savings, loop cost attribution, Prometheus `/metrics`.
  - `pkg/cockpit/server.go` + `pkg/cockpit/ws.go` (`//go:embed web/*`) serving `pkg/cockpit/web/{index.html,app.js,style.css}` on `:8585` via `/api/snapshot`, `/api/breaker/mode`, `/api/export/trace`, and `/ws`.

---

## 2. Workstream A: Vercel Free-Tier Flight-Recorder & Fault Simulator

Recruiters and AI engineers looking at `swarmpulse` want to experience the **Tarjan deadlock catch** and **circuit breaker trip** immediately without configuring LangGraph/CrewAI locally first. Build a single-source-of-truth web adapter over `pkg/cockpit/web/` deployable cleanly to Vercel.

### A.1 Compiled Go Engine Snapshot + WebAssembly / Replay Bridge
1. **Generate Authentic Pre-Recorded Traces Using the Real Go Sentinel Engine:**
   - Add an example trace generator / CLI export command (`swarmpulse export-demo`) using real `pkg/sentinel.Engine` + `pkg/ingest` adapters to produce JSONL + snapshot timelines for **3 flagship multi-agent failure modes**:
     1. **`langgraph-ping-pong.json`**: Planner & Coder agents looping 9 turns with falling semantic novelty (`< 0.12` cosine delta), triggering inline supervisory arbitration first and tripping HTTP 429 breaker on repeat, displaying `$14.80` saved vs uncapped retry loop.
     2. **`crewai-tarjan-deadlock.json`**: 3-agent circular `WAITING_FOR_PEER` cycle (`Researcher -> Reviewer -> FactChecker -> Researcher`) resolved in <1ms by `pkg/sentinel/deadlock.go` Tarjan SCC solver, highlighting the red cycle edges in the force-directed topology mesh.
     3. **`autogen-chpi-drift.json`**: Cascading delegation chain (depth 4) drifting away from root prompt intent until `chpi_gate_agents` blocks unsafe downstream tool execution.
2. **Interactive Browser Playback & Live Controls (`pkg/cockpit/web/app.js`):**
   - Detect static/Vercel hosting (when `/healthz` is unavailable or `window.__SWARMPULSE_DEMO__ === true`) and attach a **Demo Playback Transport** mimicking `/api/snapshot`, `/ws` frame pushes, and `/api/breaker/mode`.
   - **Time-Travel Replay Scrubber & Play/Pause:** Let visitors scrub event-by-event (`t=0` to `t=N`), watching Lamport clocks increment, edges light up, novelty & CHPI curves plot, and the Tarjan SCC cycle highlight the exact millisecond deadlock forms!
   - **Interactive Fault Injection Bar (Sandbox Controls):** Add three live action buttons directly on the demo banner:
     - **"Inject Ping-Pong Loop"** -> appends synthetic repetitive turns live and watches HashEmbedder threshold fire.
     - **"Trigger Circular Wait Deadlock"** -> adds closing dependency edge and watches Tarjan SCC flag the broken cycle.
     - **"Toggle Breaker Mode (`observe` / `arbitrate` / `hard_trip`)"** -> shows what payload passes vs gets blocked with HTTP 429 / WS 1008!
   - Compile `pkg/sentinel/deadlock.go` + `pkg/dag/vector_clock.go` to tiny Go WASM (`swarmpulse.wasm` via `GOOS=js GOARCH=wasm`) OR mirror exact deterministic state updates in a clean JS/TS sandbox driver if binary size needs keeping `< 500KB` gzipped.

### A.2 Exportable Observability Artifacts
- Keep `/api/export/trace` working in demo mode as a client-side JSONL Blob download so visitors can inspect raw structured traces, plus a **"Copy Docker Compose + OTLP Snippet"** button linking back to `deploy/docker-compose.yml` and SDKs (`sdk/python`, `sdk/ts`).

---

## 3. Workstream B: Go Backend & Documentation Upgrades

1. **Deterministic Benchmark Suite (`docs/BENCHMARKS.md`):**
   - Expand `go test -bench=. ./pkg/sentinel/... ./pkg/dag/...` results showing events/sec ingestion throughput, Tarjan SCC latency at 100 / 1,000 / 10,000 active tasks, and RSS memory under sustained load (`< 20 MB`).
2. **SDK Quickstart Alignment (`sdk/python`, `sdk/ts`):**
   - Ensure both Python and TypeScript SDKs include runnable 10-line LangGraph / OpenAI Agents quickstart examples matching `examples/`.
3. **Zero-Break Dual Build (`vercel.json` + Makefile):**
   - Add `make build-demo` assembling `dist-demo/` from `pkg/cockpit/web/` + generated traces so both `go build` embedded mode and Vercel static hosting share 100% identical cockpit UI code.

---

## 4. Visual, CI, and Documentation Deliverables

1. **CI Pipeline (`.github/workflows/ci.yml`):**
   - Continue running `go test -race ./...` and Go build.
   - Add `make build-demo` + link/asset integrity check for `dist-demo/`.
2. **Pre-Capture UI Audit:**
   - Enforce `white-space: nowrap; flex-shrink: 0;` across all cockpit tabs, breaker-mode pills, and simulation triggers; verify topology canvas and Lamport waterfall render cleanly at `390px` and `1440px`.
3. **Top-of-README CTA (`README.md`):**
   - Place a live **"Open Live Swarm Simulator & Flight Recorder (Vercel)"** badge/link directly at the top of `README.md` above the GIF.

---

## 5. Verification Checklist (Definition of Done)
- [ ] `go test ./...` passes with race detector enabled (`-race`).
- [ ] `make build-demo` produces valid static `dist-demo/` sharing `pkg/cockpit/web/*` without duplicating CSS/HTML.
- [ ] Hosted Vercel demo cleanly plays all 3 scenarios (Ping-Pong, Tarjan Deadlock, CHPI Drift), responds to "Inject Loop / Trigger Deadlock / Switch Breaker Mode", and works on mobile `390x844` and desktop `1440x900`.
- [ ] `README.md` highlights the hosted Vercel link at the very top alongside `docs/BENCHMARKS.md`.
