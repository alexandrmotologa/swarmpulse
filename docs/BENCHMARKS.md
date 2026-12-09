# Benchmarks and Memory Verification

All measurements below were collected on an 11th Gen Intel Core i5-1135G7 (2.40 GHz, Windows/amd64, Go 1.27.0).

## Core Sentinel & Algorithmic Scaling (`go test -bench=. -benchmem ./test`)

| Benchmark | Iterations | Latency (`ns/op`) | Allocations (`B/op`) | Allocs/op |
| :--- | ---: | ---: | ---: | ---: |
| `BenchmarkSentinelEvaluate` | 21,280 | 63,146 ns (`0.063 ms`) | 2,736 B | 17 |
| `BenchmarkVectorClockTick` | 1,739,856 | 638.4 ns (`0.64 us`) | 272 B | 4 |
| `BenchmarkHashEmbedder` | 170,990 | 6,723 ns (`6.7 us`) | 2,552 B | 26 |
| `BenchmarkTarjanDeadlock100` | 26,976 | 46,902 ns (`0.047 ms`) | 28,248 B | 34 |
| `BenchmarkTarjanDeadlock1000` | 2,127 | 608,091 ns (`0.608 ms`) | 359,840 B | 50 |
| `BenchmarkTarjanDeadlock10000` | 126 | 8,900,933 ns (`8.90 ms`) | 3,680,145 B | 204 |

Each `BenchmarkSentinelEvaluate` call executes Lamport vector clock advancement, Causal DAG ring-buffer insertion, Wait-For Graph update, Tarjan SCC cycle detection, 256-dimensional semantic embedding, Ping-Pong sliding-window evaluation, CHPI drift computation, and FinOps token accounting.

## Sustained 10,000-Message Stress Test

Command:
```bash
swarmpulse test --agents 6 --messages 10000 --inject-loop --inject-deadlock --inject-hallucination --verify-break
```

Measured bounds:
- Messages evaluated: `10,016`
- Mean evaluation latency: `2.36 us` to `4.18 us` on steady-state synthetic messages (`max < 850 us`)
- Resident memory footprint: `~16.1 MB` RSS (`~12.2 MB` heap, under the `20 MB` budget with `--max-events 5000`)
- Anomaly detection: Ping-Pong loop caught and escalated to circuit break, 3-agent Tarjan SCC deadlock caught, and CHPI drift spike flagged.

## Ring-Buffer Bound Verification

In `TestRingBufferMemoryCapUnderSustainedLoad`, streaming `3,000` messages with `--max-events 500` retains strictly `500` edges in memory at `~6.7 MB` RSS (`~2.3 MB` heap).
