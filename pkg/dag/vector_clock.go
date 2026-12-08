package dag

import "sync"

// CausalRelation expresses the partial-order relationship between two Lamport vector clocks.
type CausalRelation int

const (
	RelationEqual CausalRelation = iota
	RelationBefore
	RelationAfter
	RelationConcurrent
)

func (r CausalRelation) String() string {
	switch r {
	case RelationEqual:
		return "equal"
	case RelationBefore:
		return "happens_before"
	case RelationAfter:
		return "happens_after"
	case RelationConcurrent:
		return "concurrent"
	default:
		return "unknown"
	}
}

// VectorClockManager maintains Lamport vector clocks per trace/session.
type VectorClockManager struct {
	mu     sync.Mutex
	clocks map[string]map[string]uint64 // traceID -> agentID -> counter
}

// NewVectorClockManager initializes a thread-safe Lamport vector clock manager.
func NewVectorClockManager() *VectorClockManager {
	return &VectorClockManager{
		clocks: make(map[string]map[string]uint64),
	}
}

// Tick advances the Lamport vector clock for sourceAgent within traceID,
// merges any incoming causal clock entries, and returns an immutable snapshot.
func (v *VectorClockManager) Tick(traceID, sourceAgent, targetAgent string, incoming map[string]uint64) map[string]uint64 {
	v.mu.Lock()
	defer v.mu.Unlock()

	vc, ok := v.clocks[traceID]
	if !ok {
		vc = make(map[string]uint64)
		v.clocks[traceID] = vc
	}

	for agent, val := range incoming {
		if val > vc[agent] {
			vc[agent] = val
		}
	}

	vc[sourceAgent]++
	if targetAgent != "" {
		if _, exists := vc[targetAgent]; !exists {
			vc[targetAgent] = 0
		}
	}

	snap := make(map[string]uint64, len(vc))
	for k, val := range vc {
		snap[k] = val
	}
	return snap
}

// Reset clears vector clock state for a specific trace or all traces when traceID is empty.
func (v *VectorClockManager) Reset(traceID string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if traceID == "" {
		v.clocks = make(map[string]map[string]uint64)
		return
	}
	delete(v.clocks, traceID)
}

// Compare determines the Lamport happens-before relation between vector clocks a and b.
func Compare(a, b map[string]uint64) CausalRelation {
	aLeB := true
	bLeA := true

	for k, va := range a {
		vb := b[k]
		if va > vb {
			aLeB = false
		}
		if vb > va {
			bLeA = false
		}
	}
	for k, vb := range b {
		va := a[k]
		if va > vb {
			aLeB = false
		}
		if vb > va {
			bLeA = false
		}
	}

	switch {
	case aLeB && bLeA:
		return RelationEqual
	case aLeB:
		return RelationBefore
	case bLeA:
		return RelationAfter
	default:
		return RelationConcurrent
	}
}
