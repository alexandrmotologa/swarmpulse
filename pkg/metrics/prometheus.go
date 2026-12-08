package metrics

import (
	"fmt"
	"net/http"
)

// PrometheusHandler serves OpenMetrics/Prometheus text exposition on /metrics.
func PrometheusHandler(tracker *Tracker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s := tracker.Snapshot()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = fmt.Fprintf(w,
			"# HELP swarmpulse_messages_total Total inter-agent messages evaluated.\n"+
				"# TYPE swarmpulse_messages_total counter\n"+
				"swarmpulse_messages_total %d\n"+
				"# HELP swarmpulse_messages_blocked_total Total messages blocked by the circuit breaker.\n"+
				"# TYPE swarmpulse_messages_blocked_total counter\n"+
				"swarmpulse_messages_blocked_total %d\n"+
				"# HELP swarmpulse_loops_detected_total Total ping-pong or circular chatter loops detected.\n"+
				"# TYPE swarmpulse_loops_detected_total counter\n"+
				"swarmpulse_loops_detected_total %d\n"+
				"# HELP swarmpulse_deadlocks_detected_total Total Tarjan SCC wait-for deadlocks detected.\n"+
				"# TYPE swarmpulse_deadlocks_detected_total counter\n"+
				"swarmpulse_deadlocks_detected_total %d\n"+
				"# HELP swarmpulse_hallucinations_detected_total Total CHPI drift spikes detected.\n"+
				"# TYPE swarmpulse_hallucinations_detected_total counter\n"+
				"swarmpulse_hallucinations_detected_total %d\n"+
				"# HELP swarmpulse_orphans_detected_total Total orphaned stalled task handoffs detected.\n"+
				"# TYPE swarmpulse_orphans_detected_total counter\n"+
				"swarmpulse_orphans_detected_total %d\n"+
				"# HELP swarmpulse_arbitrations_injected_total Total supervisory arbitration prompts injected.\n"+
				"# TYPE swarmpulse_arbitrations_injected_total counter\n"+
				"swarmpulse_arbitrations_injected_total %d\n"+
				"# HELP swarmpulse_circuit_breaks_total Total hard circuit-breaker trips.\n"+
				"# TYPE swarmpulse_circuit_breaks_total counter\n"+
				"swarmpulse_circuit_breaks_total %d\n"+
				"# HELP swarmpulse_tokens_burned_total Total tokens processed across active swarms.\n"+
				"# TYPE swarmpulse_tokens_burned_total counter\n"+
				"swarmpulse_tokens_burned_total %d\n"+
				"# HELP swarmpulse_cost_usd_total Total estimated USD spent by observed agents.\n"+
				"# TYPE swarmpulse_cost_usd_total counter\n"+
				"swarmpulse_cost_usd_total %.6f\n"+
				"# HELP swarmpulse_cost_saved_usd_total Estimated USD saved by terminating runaway loops.\n"+
				"# TYPE swarmpulse_cost_saved_usd_total counter\n"+
				"swarmpulse_cost_saved_usd_total %.6f\n"+
				"# HELP swarmpulse_burn_tokens_per_second Rolling 10s token burn rate.\n"+
				"# TYPE swarmpulse_burn_tokens_per_second gauge\n"+
				"swarmpulse_burn_tokens_per_second %.2f\n"+
				"# HELP swarmpulse_eval_latency_microseconds_avg Mean sentinel evaluation latency in microseconds.\n"+
				"# TYPE swarmpulse_eval_latency_microseconds_avg gauge\n"+
				"swarmpulse_eval_latency_microseconds_avg %.2f\n"+
				"# HELP swarmpulse_novelty_delta_latest Latest semantic information novelty score.\n"+
				"# TYPE swarmpulse_novelty_delta_latest gauge\n"+
				"swarmpulse_novelty_delta_latest %.4f\n"+
				"# HELP swarmpulse_chpi_latest Latest Cascading Hallucination Propagation Index.\n"+
				"# TYPE swarmpulse_chpi_latest gauge\n"+
				"swarmpulse_chpi_latest %.4f\n"+
				"# HELP swarmpulse_memory_rss_bytes Resident memory footprint in bytes.\n"+
				"# TYPE swarmpulse_memory_rss_bytes gauge\n"+
				"swarmpulse_memory_rss_bytes %d\n",
			s.TotalMessages,
			s.BlockedMessages,
			s.LoopsDetected,
			s.DeadlocksDetected,
			s.HallucinationsDetected,
			s.OrphansDetected,
			s.ArbitrationsInjected,
			s.CircuitBreaksTotal,
			s.TotalTokens,
			s.TotalCostUSD,
			s.TotalSavedUSD,
			s.BurnTokensPerSec,
			s.AvgEvalLatencyUS,
			s.LatestNoveltyDelta,
			s.LatestCHPI,
			s.MemoryRSSBytes,
		)
	}
}
