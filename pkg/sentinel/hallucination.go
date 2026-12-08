package sentinel

import (
	"context"
	"math"
	"sync"
)

// CHPIResult captures the Cascading Hallucination Propagation Index for a single message.
type CHPIResult struct {
	CHPI              float64
	CHPIDelta         float64
	HallucinationFlag bool
	Reason            string
}

// CHPITracker measures semantic drift from the root task query Q scaled by delegation depth:
// CHPI(m_t) = (1 - cos(e(m_t), e(Q))) * log2(2 + d(m_t)).
type CHPITracker struct {
	mu             sync.Mutex
	threshold      float64
	deltaThreshold float64
	embedder       Embedder

	rootVecs    map[string][]float32 // traceID -> e(Q)
	traceOrder  []string
	msgCHPI     map[string]float64 // messageID -> CHPI
	lastByTrace map[string]float64 // traceID -> latest CHPI
}

// NewCHPITracker initializes a bounded CHPI tracker.
func NewCHPITracker(embedder Embedder, threshold, deltaThreshold float64) *CHPITracker {
	if threshold <= 0 {
		threshold = 1.25
	}
	if deltaThreshold <= 0 {
		deltaThreshold = 0.40
	}
	return &CHPITracker{
		threshold:      threshold,
		deltaThreshold: deltaThreshold,
		embedder:       embedder,
		rootVecs:       make(map[string][]float32),
		msgCHPI:        make(map[string]float64),
		lastByTrace:    make(map[string]float64),
	}
}

// Evaluate computes CHPI(m_t) and Delta_CHPI against the causal parent or trace baseline.
func (t *CHPITracker) Evaluate(ctx context.Context, traceID, msgID, parentID, rootQuery string, depth int, msgVec []float32) CHPIResult {
	if rootQuery == "" {
		return CHPIResult{}
	}

	t.mu.Lock()
	rootVec, exists := t.rootVecs[traceID]
	t.mu.Unlock()

	if !exists {
		rootVec = t.embedder.Embed(ctx, rootQuery)
		t.mu.Lock()
		if len(t.traceOrder) >= 500 {
			oldest := t.traceOrder[0]
			t.traceOrder = t.traceOrder[1:]
			delete(t.rootVecs, oldest)
			delete(t.lastByTrace, oldest)
		}
		if _, ok := t.rootVecs[traceID]; !ok {
			t.rootVecs[traceID] = rootVec
			t.traceOrder = append(t.traceOrder, traceID)
		} else {
			rootVec = t.rootVecs[traceID]
		}
		t.mu.Unlock()
	}

	sim := CosineSimilarity(msgVec, rootVec)
	if sim < 0 {
		sim = 0
	}
	chpi := (1.0 - sim) * math.Log2(2.0+float64(depth))

	t.mu.Lock()
	defer t.mu.Unlock()

	prevCHPI := t.lastByTrace[traceID]
	if parentID != "" {
		if pVal, ok := t.msgCHPI[parentID]; ok {
			prevCHPI = pVal
		}
	}

	delta := 0.0
	if depth > 0 || prevCHPI > 0 {
		delta = chpi - prevCHPI
	}

	if len(t.msgCHPI) > 10000 {
		t.msgCHPI = make(map[string]float64)
	}
	t.msgCHPI[msgID] = chpi
	t.lastByTrace[traceID] = chpi

	flagged := false
	var reason string
	if depth >= 1 && chpi > t.threshold {
		flagged = true
		reason = "cumulative CHPI drift exceeded threshold"
	} else if depth >= 2 && delta > t.deltaThreshold {
		flagged = true
		reason = "sharp CHPI drift spike across delegation step"
	}

	return CHPIResult{
		CHPI:              chpi,
		CHPIDelta:         delta,
		HallucinationFlag: flagged,
		Reason:            reason,
	}
}

// Reset clears CHPI state for a trace or all traces.
func (t *CHPITracker) Reset(traceID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if traceID == "" {
		t.rootVecs = make(map[string][]float32)
		t.traceOrder = nil
		t.msgCHPI = make(map[string]float64)
		t.lastByTrace = make(map[string]float64)
		return
	}
	delete(t.rootVecs, traceID)
	delete(t.lastByTrace, traceID)
}
