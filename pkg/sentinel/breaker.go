package sentinel

import (
	"fmt"
	"sync"
	"time"

	"github.com/alexandrmotologa/swarmpulse/pkg/config"
)

// IncidentType classifies detected multi-agent failures.
type IncidentType string

const (
	IncidentPingPong      IncidentType = "PING_PONG_LOOP"
	IncidentToolThrash    IncidentType = "TOOL_CALL_THRASH"
	IncidentDeadlock      IncidentType = "DEADLOCK_SCC"
	IncidentHallucination IncidentType = "HALLUCINATION_CASCADE"
	IncidentSafetyGate    IncidentType = "CHPI_SAFETY_GATE"
	IncidentPolicyDeny    IncidentType = "POLICY_DENIED"
	IncidentOrphanTask    IncidentType = "ORPHAN_TASK"
	IncidentBudgetCap     IncidentType = "TOKEN_BUDGET_EXCEEDED"
)

// Incident records an actionable anomaly and circuit-breaker response.
type Incident struct {
	ID                string       `json:"id"`
	TraceID           string       `json:"trace_id"`
	Type              IncidentType `json:"type"`
	Severity          string       `json:"severity"` // WARN | CRITICAL
	Agents            []string     `json:"agents"`
	Summary           string       `json:"summary"`
	ActionTaken       string       `json:"action_taken"`
	NoveltyDelta      float64      `json:"novelty_delta,omitempty"`
	CHPI              float64      `json:"chpi,omitempty"`
	EstimatedSavedUSD float64      `json:"estimated_saved_usd,omitempty"`
	Active            bool         `json:"active"`
	Timestamp         time.Time    `json:"timestamp"`
}

// BreakerDecision describes the circuit breaker's ruling for the current message.
type BreakerDecision struct {
	Allowed           bool
	Action            string
	Reason            string
	InjectedPrompt    string
	EstimatedSavedUSD float64
}

// CircuitBreaker manages open/arbitrating/closed states per agent pair or trace
// and retains a bounded history of incidents.
type CircuitBreaker struct {
	mu                sync.RWMutex
	mode              config.BreakerMode
	arbitrationPrompt string
	graceTurns        int
	maxIncidents      int
	incidentSeq       uint64

	trippedKeys map[string]string // traceID|pairOrTrace -> reason
	strikes     map[string]int    // traceID|pairOrTrace -> arbitration count
	incidents   []Incident
}

// NewCircuitBreaker initializes a CircuitBreaker from SentinelConfig.
func NewCircuitBreaker(cfg config.SentinelConfig) *CircuitBreaker {
	grace := cfg.ArbitrationGraceTurns
	if grace <= 0 {
		grace = 2
	}
	return &CircuitBreaker{
		mode:              cfg.CircuitBreakerMode,
		arbitrationPrompt: cfg.ArbitrationPrompt,
		graceTurns:        grace,
		maxIncidents:      200,
		trippedKeys:       make(map[string]string),
		strikes:           make(map[string]int),
		incidents:         make([]Incident, 0, 32),
	}
}

// Mode returns the current breaker mode.
func (b *CircuitBreaker) Mode() config.BreakerMode {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.mode
}

// SetMode updates the breaker mode dynamically at runtime.
func (b *CircuitBreaker) SetMode(mode config.BreakerMode) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.mode = mode
}

// IsTripped checks whether an edge or trace is currently hard-broken.
func (b *CircuitBreaker) IsTripped(traceID, source, target string) (string, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if r, ok := b.trippedKeys[traceID+"|"+unorderedPairKey(source, target)]; ok {
		return r, true
	}
	if r, ok := b.trippedKeys[traceID+"|*"]; ok {
		return r, true
	}
	return "", false
}

// HandleAnomaly applies the configured breaker policy (monitor, arbitrate, kill)
// and logs an incident.
func (b *CircuitBreaker) HandleAnomaly(traceID, source, target string, incType IncidentType, agents []string, summary string, novelty, chpi, avgTurnCostUSD float64) (BreakerDecision, Incident) {
	b.mu.Lock()
	defer b.mu.Unlock()

	key := traceID + "|" + unorderedPairKey(source, target)
	if incType == IncidentDeadlock || incType == IncidentBudgetCap {
		key = traceID + "|*"
	}

	// Estimate prevented runaway cost (assuming ~12 wasted turns prevented on average).
	savedUSD := avgTurnCostUSD * 12.0
	if savedUSD < 0.02 {
		savedUSD = 0.02
	}

	var decision BreakerDecision
	switch b.mode {
	case config.ModeMonitor:
		decision = BreakerDecision{
			Allowed: true,
			Action:  "monitor_alert",
			Reason:  summary,
		}
	case config.ModeKill:
		b.trippedKeys[key] = summary
		decision = BreakerDecision{
			Allowed:           false,
			Action:            "kill",
			Reason:            summary,
			EstimatedSavedUSD: savedUSD,
		}
	case config.ModeArbitrate:
		strikeKey := key + "|" + string(incType)
		b.strikes[strikeKey]++
		if b.strikes[strikeKey] > b.graceTurns {
			b.trippedKeys[key] = summary + " (escalated after ignored arbitration)"
			decision = BreakerDecision{
				Allowed:           false,
				Action:            "kill",
				Reason:            b.trippedKeys[key],
				EstimatedSavedUSD: savedUSD,
			}
		} else {
			decision = BreakerDecision{
				Allowed:        true,
				Action:         "arbitrate",
				Reason:         summary,
				InjectedPrompt: b.arbitrationPrompt,
			}
		}
	}

	sev := "WARN"
	if !decision.Allowed || incType == IncidentDeadlock || incType == IncidentPingPong {
		sev = "CRITICAL"
	}

	b.incidentSeq++
	inc := Incident{
		ID:                fmt.Sprintf("inc-%04d", b.incidentSeq),
		TraceID:           traceID,
		Type:              incType,
		Severity:          sev,
		Agents:            agents,
		Summary:           summary,
		ActionTaken:       decision.Action,
		NoveltyDelta:      novelty,
		CHPI:              chpi,
		EstimatedSavedUSD: decision.EstimatedSavedUSD,
		Active:            true,
		Timestamp:         time.Now().UTC(),
	}
	if len(b.incidents) >= b.maxIncidents {
		b.incidents = append(b.incidents[1:], inc)
	} else {
		b.incidents = append(b.incidents, inc)
	}
	return decision, inc
}

// RecordDirectIncident appends an asynchronous background incident (such as an orphan sweep)
// without altering synchronous request-path breaker strikes.
func (b *CircuitBreaker) RecordDirectIncident(traceID string, incType IncidentType, severity string, agents []string, summary, actionTaken string) Incident {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.incidentSeq++
	inc := Incident{
		ID:          fmt.Sprintf("inc-%04d", b.incidentSeq),
		TraceID:     traceID,
		Type:        incType,
		Severity:    severity,
		Agents:      agents,
		Summary:     summary,
		ActionTaken: actionTaken,
		Active:      true,
		Timestamp:   time.Now().UTC(),
	}
	if len(b.incidents) >= b.maxIncidents {
		b.incidents = append(b.incidents[1:], inc)
	} else {
		b.incidents = append(b.incidents, inc)
	}
	return inc
}

// ForceTrip manually breaks a trace or agent pair from the Cockpit or API.
func (b *CircuitBreaker) ForceTrip(traceID, source, target, reason string) Incident {
	b.mu.Lock()
	defer b.mu.Unlock()
	if reason == "" {
		reason = "manually tripped via operator control"
	}
	key := traceID + "|*"
	agents := []string{traceID}
	if source != "" && target != "" {
		key = traceID + "|" + unorderedPairKey(source, target)
		agents = []string{source, target}
	}
	b.trippedKeys[key] = reason

	b.incidentSeq++
	inc := Incident{
		ID:          fmt.Sprintf("inc-%04d", b.incidentSeq),
		TraceID:     traceID,
		Type:        IncidentPingPong,
		Severity:    "CRITICAL",
		Agents:      agents,
		Summary:     reason,
		ActionTaken: "kill",
		Active:      true,
		Timestamp:   time.Now().UTC(),
	}
	if len(b.incidents) >= b.maxIncidents {
		b.incidents = append(b.incidents[1:], inc)
	} else {
		b.incidents = append(b.incidents, inc)
	}
	return inc
}

// Reset clears tripped breaker keys and marks matching incidents resolved.
func (b *CircuitBreaker) Reset(traceID, source, target string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if traceID == "" {
		b.trippedKeys = make(map[string]string)
		b.strikes = make(map[string]int)
		for i := range b.incidents {
			b.incidents[i].Active = false
		}
		return
	}

	if source != "" && target != "" {
		key := traceID + "|" + unorderedPairKey(source, target)
		delete(b.trippedKeys, key)
		delete(b.strikes, key)
	} else {
		for k := range b.trippedKeys {
			if len(k) > len(traceID) && k[:len(traceID)+1] == traceID+"|" {
				delete(b.trippedKeys, k)
				delete(b.strikes, k)
			}
		}
	}
	for i := range b.incidents {
		if b.incidents[i].TraceID == traceID {
			b.incidents[i].Active = false
		}
	}
}

// Incidents returns a copy of recent incidents, newest first.
func (b *CircuitBreaker) Incidents() []Incident {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]Incident, 0, len(b.incidents))
	for i := len(b.incidents) - 1; i >= 0; i-- {
		out = append(out, b.incidents[i])
	}
	return out
}

// ActiveBreaks returns currently tripped breaker keys and reasons.
func (b *CircuitBreaker) ActiveBreaks() map[string]string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make(map[string]string, len(b.trippedKeys))
	for k, v := range b.trippedKeys {
		out[k] = v
	}
	return out
}
