package metrics

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type modelPrice struct {
	inputPer1M  float64
	outputPer1M float64
}

var modelPricing = map[string]modelPrice{
	"gpt-4o":            {2.50, 10.00},
	"gpt-4o-mini":       {0.15, 0.60},
	"gpt-4.1":           {2.00, 8.00},
	"o1":                {15.00, 60.00},
	"o3-mini":           {1.10, 4.40},
	"claude-3-5-sonnet": {3.00, 15.00},
	"claude-3-7-sonnet": {3.00, 15.00},
	"claude-sonnet-4":   {3.00, 15.00},
	"claude-opus-4":     {15.00, 75.00},
	"gemini-2.5-pro":    {1.25, 10.00},
	"gemini-2.5-flash":  {0.15, 0.60},
	"deepseek-r1":       {0.55, 2.19},
	"llama-3.3-70b":     {0.59, 0.79},
}

// FinOpsSnapshot captures live throughput, cost, and safety counters.
type FinOpsSnapshot struct {
	TotalMessages          uint64  `json:"total_messages"`
	AllowedMessages        uint64  `json:"allowed_messages"`
	BlockedMessages        uint64  `json:"blocked_messages"`
	LoopsDetected          uint64  `json:"loops_detected"`
	DeadlocksDetected      uint64  `json:"deadlocks_detected"`
	HallucinationsDetected uint64  `json:"hallucinations_detected"`
	OrphansDetected        uint64  `json:"orphans_detected"`
	ArbitrationsInjected   uint64  `json:"arbitrations_injected"`
	CircuitBreaksTotal     uint64  `json:"circuit_breaks_total"`
	TotalTokens            int64   `json:"total_tokens"`
	TotalCostUSD           float64 `json:"total_cost_usd"`
	TotalSavedUSD          float64 `json:"total_saved_usd"`
	BurnTokensPerSec       float64 `json:"burn_tokens_per_sec"`
	LastEvalLatencyUS      int64   `json:"last_eval_latency_us"`
	MaxEvalLatencyUS       int64   `json:"max_eval_latency_us"`
	AvgEvalLatencyUS       float64 `json:"avg_eval_latency_us"`
	LatestNoveltyDelta     float64 `json:"latest_novelty_delta"`
	LatestCHPI             float64 `json:"latest_chpi"`
	MemoryRSSBytes         uint64  `json:"memory_rss_bytes"`
	MemoryHeapAllocBytes   uint64  `json:"memory_heap_alloc_bytes"`
}

type tokenSample struct {
	ts     time.Time
	tokens int64
}

// Tracker aggregates real-time token spend, savings, latency, and anomaly metrics.
type Tracker struct {
	totalMessages          atomic.Uint64
	allowedMessages        atomic.Uint64
	blockedMessages        atomic.Uint64
	loopsDetected          atomic.Uint64
	deadlocksDetected      atomic.Uint64
	hallucinationsDetected atomic.Uint64
	orphansDetected        atomic.Uint64
	arbitrationsInjected   atomic.Uint64
	circuitBreaksTotal     atomic.Uint64
	totalTokens            atomic.Int64
	lastEvalUS             atomic.Int64
	maxEvalUS              atomic.Int64
	sumEvalUS              atomic.Int64

	mu          sync.Mutex
	totalCost   float64
	totalSaved  float64
	lastNovelty float64
	lastCHPI    float64
	traceTokens map[string]int64
	agentTokens map[string]int64
	recentBurn  []tokenSample
}

// NewTracker creates a FinOps and telemetry Tracker.
func NewTracker() *Tracker {
	return &Tracker{
		traceTokens: make(map[string]int64),
		agentTokens: make(map[string]int64),
		recentBurn:  make([]tokenSample, 0, 128),
	}
}

// EstimateCost computes USD cost for a model and token pair, falling back to content byte estimate
// only when explicit token counts are omitted.
func EstimateCost(model string, inputTokens, outputTokens int, content string) (int64, float64) {
	inTok := inputTokens
	outTok := outputTokens
	if inTok == 0 && outTok == 0 && len(content) > 0 {
		outTok = max(1, len(content)/4)
	}
	price := modelPrice{2.50, 10.00}
	low := strings.ToLower(model)
	for k, p := range modelPricing {
		if strings.Contains(low, k) {
			price = p
			break
		}
	}
	cost := (float64(inTok)/1e6)*price.inputPer1M + (float64(outTok)/1e6)*price.outputPer1M
	return int64(inTok + outTok), cost
}

// RecordMessage updates counters and rolling burn rate for one evaluated message,
// returning the cumulative tokens for the trace and for sourceAgent.
func (t *Tracker) RecordMessage(traceID, sourceAgent string, tokens int64, costUSD, savedUSD, novelty, chpi float64, evalUS int64, allowed bool, action string, loop, deadlock, hallucination bool) (int64, int64) {
	t.totalMessages.Add(1)
	if allowed {
		t.allowedMessages.Add(1)
	} else {
		t.blockedMessages.Add(1)
	}
	if loop {
		t.loopsDetected.Add(1)
	}
	if deadlock {
		t.deadlocksDetected.Add(1)
	}
	if hallucination {
		t.hallucinationsDetected.Add(1)
	}
	if action == "arbitrate" {
		t.arbitrationsInjected.Add(1)
	}
	if action == "kill" {
		t.circuitBreaksTotal.Add(1)
	}

	t.totalTokens.Add(tokens)
	t.lastEvalUS.Store(evalUS)
	t.sumEvalUS.Add(evalUS)
	for {
		cur := t.maxEvalUS.Load()
		if evalUS <= cur || t.maxEvalUS.CompareAndSwap(cur, evalUS) {
			break
		}
	}

	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.totalCost += costUSD
	t.totalSaved += savedUSD
	t.lastNovelty = novelty
	t.lastCHPI = chpi
	if len(t.traceTokens) > 1000 {
		t.traceTokens = make(map[string]int64)
	}
	if len(t.agentTokens) > 1000 {
		t.agentTokens = make(map[string]int64)
	}
	t.traceTokens[traceID] += tokens
	traceTotal := t.traceTokens[traceID]
	t.agentTokens[sourceAgent] += tokens
	agentTotal := t.agentTokens[sourceAgent]

	t.recentBurn = append(t.recentBurn, tokenSample{ts: now, tokens: tokens})
	cutoff := now.Add(-10 * time.Second)
	trim := 0
	for trim < len(t.recentBurn) && t.recentBurn[trim].ts.Before(cutoff) {
		trim++
	}
	if trim > 0 {
		t.recentBurn = append(t.recentBurn[:0], t.recentBurn[trim:]...)
	}
	return traceTotal, agentTotal
}

// RecordOrphans increments the orphan detection counter.
func (t *Tracker) RecordOrphans(count int) {
	if count > 0 {
		t.orphansDetected.Add(uint64(count))
	}
}

// Snapshot returns a thread-safe FinOps and memory summary.
func (t *Tracker) Snapshot() FinOpsSnapshot {
	t.mu.Lock()
	totalCost := t.totalCost
	totalSaved := t.totalSaved
	lastNov := t.lastNovelty
	lastCHPI := t.lastCHPI

	now := time.Now()
	cutoff := now.Add(-10 * time.Second)
	var windowTok int64
	for _, s := range t.recentBurn {
		if !s.ts.Before(cutoff) {
			windowTok += s.tokens
		}
	}
	t.mu.Unlock()

	totalMsgs := t.totalMessages.Load()
	var avgUS float64
	if totalMsgs > 0 {
		avgUS = float64(t.sumEvalUS.Load()) / float64(totalMsgs)
	}

	rss, heapAlloc := ReadMemoryFootprint()

	return FinOpsSnapshot{
		TotalMessages:          totalMsgs,
		AllowedMessages:        t.allowedMessages.Load(),
		BlockedMessages:        t.blockedMessages.Load(),
		LoopsDetected:          t.loopsDetected.Load(),
		DeadlocksDetected:      t.deadlocksDetected.Load(),
		HallucinationsDetected: t.hallucinationsDetected.Load(),
		OrphansDetected:        t.orphansDetected.Load(),
		ArbitrationsInjected:   t.arbitrationsInjected.Load(),
		CircuitBreaksTotal:     t.circuitBreaksTotal.Load(),
		TotalTokens:            t.totalTokens.Load(),
		TotalCostUSD:           totalCost,
		TotalSavedUSD:          totalSaved,
		BurnTokensPerSec:       float64(windowTok) / 10.0,
		LastEvalLatencyUS:      t.lastEvalUS.Load(),
		MaxEvalLatencyUS:       t.maxEvalUS.Load(),
		AvgEvalLatencyUS:       avgUS,
		LatestNoveltyDelta:     lastNov,
		LatestCHPI:             lastCHPI,
		MemoryRSSBytes:         rss,
		MemoryHeapAllocBytes:   heapAlloc,
	}
}

// Reset zeroes all counters.
func (t *Tracker) Reset() {
	t.totalMessages.Store(0)
	t.allowedMessages.Store(0)
	t.blockedMessages.Store(0)
	t.loopsDetected.Store(0)
	t.deadlocksDetected.Store(0)
	t.hallucinationsDetected.Store(0)
	t.orphansDetected.Store(0)
	t.arbitrationsInjected.Store(0)
	t.circuitBreaksTotal.Store(0)
	t.totalTokens.Store(0)
	t.lastEvalUS.Store(0)
	t.maxEvalUS.Store(0)
	t.sumEvalUS.Store(0)

	t.mu.Lock()
	defer t.mu.Unlock()
	t.totalCost = 0
	t.totalSaved = 0
	t.lastNovelty = 0
	t.lastCHPI = 0
	t.traceTokens = make(map[string]int64)
	t.agentTokens = make(map[string]int64)
	t.recentBurn = t.recentBurn[:0]
}

// ReadMemoryFootprint returns process RSS bytes (via /proc/self/statm on Linux, or Go HeapSys/Sys
// footprint cross-platform) and active HeapAlloc bytes.
func ReadMemoryFootprint() (rssBytes uint64, heapAlloc uint64) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	heapAlloc = ms.HeapAlloc

	// On Linux, /proc/self/statm field 2 is resident pages.
	if data, err := os.ReadFile("/proc/self/statm"); err == nil {
		fields := strings.Fields(string(data))
		if len(fields) >= 2 {
			if pages, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				return pages * uint64(os.Getpagesize()), heapAlloc
			}
		}
	}
	return ms.HeapInuse + ms.StackInuse + ms.MSpanInuse + ms.MCacheInuse + ms.GCSys, heapAlloc
}
