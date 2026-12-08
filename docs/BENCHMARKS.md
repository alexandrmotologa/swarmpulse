# Benchmarks and Memory Verification

All measurements below were collected on an 11th Gen Intel Core i5-1135G7 (2.40 GHz, Windows/amd64, Go 1.27.0).

## Single-Message Sentinel Pipeline (`BenchmarkSentinelEvaluate`)

Command:
```bash
go test -bench=BenchmarkSentinelEvaluate -benchmem ./test
```

Measured result:
- Iterations: `26,754`
- Latency per evaluation: `69,997 ns/op` (`0.070 ms`, well below the `1.0 ms` target)
- Allocations per evaluation: `2,744 B/op`, `17 allocs/op`

Each evaluation includes Lamport vector clock advancement, Causal DAG ring-buffer insertion, Wait-For Graph update, Tarjan SCC cycle detection, 256-dimensional semantic embedding, Ping-Pong sliding-window evaluation, CHPI drift computation, and FinOps token accounting.

## Sustained 10,000-Message Stress Test

Command:
```bash
swarmpulse test --agents 6 --messages 10000 --inject-loop --inject-deadlock --inject-hallucination --verify-break
```

Measured bounds:
- Messages evaluated: `10,016`
- Mean evaluation latency: under `5 us` on steady-state synthetic messages (`max < 750 us`)
- Resident memory footprint: `~16 MB` RSS (under the `20 MB` target, with `--max-events 5000` ring-buffer cap)
- Anomaly detection: Ping-Pong loop caught and escalated to circuit break, 3-agent Tarjan SCC deadlock caught, and CHPI drift spike flagged.

## Ring-Buffer Bound Verification

In `TestRingBufferMemoryCapUnderSustainedLoad`, streaming `3,000` messages with `--max-events 500` retains strictly `500` edges in memory at `6.92 MB` RSS.
