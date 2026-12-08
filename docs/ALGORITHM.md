# Algorithms and Mathematical Formulation

## 1. Lamport Vector Clocks

Every `trace_id` maintains a vector clock `V` over active agents. When agent `a_s` emits a message to `a_d` carrying an optional incoming clock `V_in`:

1. For every agent `k` in `V_in`, `V[k] = max(V[k], V_in[k])`.
2. `V[a_s]` increments by 1.
3. The resulting snapshot `V(m)` is attached to the causal edge.

Causality between two messages `m_i` and `m_j` is defined by partial order:

```
m_i -> m_j  iff  for all k: V(m_i)[k] <= V(m_j)[k]  and  V(m_i) != V(m_j)
```

If neither precedes the other, the messages are concurrent.

## 2. Deterministic Semantic Projection (256-dim)

To evaluate semantic similarity in microseconds without shipping large ML runtimes or making blocking external API calls on the hot path, `HashEmbedder` projects text into a 256-dimensional `float32` vector using dual FNV-1a feature hashing:

- Non-stopword unigrams carry weight `1.5`.
- Conversational glue words carry dampened weight `0.15` to `0.20` so superficial phrasing changes ("please clarify" vs "clarification provided") do not mask repetitive content.
- Content-word character trigrams carry weight `0.65` to capture morphological stems.
- Content-word bigrams carry weight `0.55` to preserve phrase ordering.
- Each feature hashes to bucket `h1 & 255` with sign `+1` or `-1` from `h2 & 1`, followed by L2 normalization.

Cosine similarity is then a 256-element dot product. When `--embedding-endpoint` is set, `HybridEmbedder` queries that OpenAI-compatible `/v1/embeddings` endpoint with a bounded 512-entry cache and falls back to `HashEmbedder` on timeout or error.

## 3. Ping-Pong Loop Detection

For each unordered agent pair `{a_i, a_j}` within a trace, `PingPongDetector` keeps a sliding window of length `W` (`--max-loop-depth`, default 4). For message `m_t`, information novelty is:

```
Delta_I(m_t) = 1.0 - max(cos(e(m_t), e(m_{t-1})), cos(e(m_t), e(m_prev_same_sender)))
```

A loop is flagged when both conditions hold over the window:
1. Both directions (`a_i -> a_j` and `a_j -> a_i`) appear in the window.
2. Mean novelty across the window is strictly below `novelty_epsilon` (default `0.15`).

A secondary trace-level ring window checks for N-agent circular chatter (`A -> B -> C -> A`) across three or more participating agents.

## 4. Tarjan Strongly Connected Components (Deadlocks)

Agents waiting on asynchronous peer responses emit `state = "WAITING_FOR_PEER"` (or set `waiting_for`). `WaitForGraph` records directed edge `source -> target`. When the target agent responds with an active or completed message, the wait edge clears.

`DetectDeadlocks` runs Tarjan's SCC algorithm in `O(|V| + |E|)` over sorted vertices. Any component with `|SCC| >= 2`, or `|SCC| == 1` with a self-edge `v -> v`, is reported as a deadlock cycle.

## 5. Cascading Hallucination Propagation Index (CHPI)

Given root task query `Q` and message `m_t` at delegation depth `d(m_t)`:

```
CHPI(m_t) = (1.0 - cos(e(m_t), e(Q))) * log2(2 + d(m_t))
```

`CHPITracker` flags a hallucination cascade when `d(m_t) >= 1` and `CHPI(m_t) > chpi_threshold` (default `1.45`), or when `d(m_t) >= 2` and the single-step jump `CHPI(m_t) - CHPI(parent) > chpi_delta_threshold` (default `0.60`).
