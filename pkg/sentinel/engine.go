package sentinel

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/alexandrmotologa/swarmpulse/pkg/alert"
	"github.com/alexandrmotologa/swarmpulse/pkg/config"
	"github.com/alexandrmotologa/swarmpulse/pkg/dag"
	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
	"github.com/alexandrmotologa/swarmpulse/pkg/metrics"
)

// LiveEvent is broadcast to Cockpit WebSocket subscribers whenever a message is evaluated.
type LiveEvent struct {
	Type     string                 `json:"type"` // message | incident | reset
	Edge     *dag.DAGEdge           `json:"edge,omitempty"`
	Verdict  *ingest.Verdict        `json:"verdict,omitempty"`
	Incident *Incident              `json:"incident,omitempty"`
	Metrics  metrics.FinOpsSnapshot `json:"metrics"`
}

// Engine orchestrates causal DAG tracking, semantic ping-pong detection, Tarjan deadlock
// analysis, CHPI hallucination tracking, policy safety gates, FinOps accounting,
// background orphan sweeping, and circuit-breaker action.
type Engine struct {
	cfg      config.Config
	clocks   *dag.VectorClockManager
	dag      *dag.CausalDAG
	waitFor  *dag.WaitForGraph
	embedder Embedder
	pingpong *PingPongDetector
	chpi     *CHPITracker
	breaker  *CircuitBreaker
	metrics  *metrics.Tracker
	alerts   *alert.Dispatcher
	recorder *FlightRecorder

	policyMu           sync.RWMutex
	chpiBreachedTraces map[string]float64
	denyEdges          map[string]struct{}
	chpiGateAgents     map[string]struct{}
	reportedOrphans    map[string]struct{}

	subMu       sync.RWMutex
	subscribers map[chan LiveEvent]struct{}

	stopCtx context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewEngine constructs a fully wired SwarmPulse Sentinel Engine and starts its background
// orphan-task sweeper when configured.
func NewEngine(cfg config.Config) *Engine {
	embedder := NewHybridEmbedder(cfg.Sentinel.EmbeddingEndpoint, cfg.Sentinel.EmbeddingModel)
	rec, _ := NewFlightRecorder(cfg.RecordPath)

	denySet := make(map[string]struct{}, len(cfg.Policy.DenyEdges))
	for _, e := range cfg.Policy.DenyEdges {
		denySet[strings.TrimSpace(e)] = struct{}{}
	}
	gateSet := make(map[string]struct{}, len(cfg.Policy.CHPIGateAgents))
	for _, a := range cfg.Policy.CHPIGateAgents {
		gateSet[strings.TrimSpace(a)] = struct{}{}
	}

	stopCtx, cancel := context.WithCancel(context.Background())

	e := &Engine{
		cfg:                cfg,
		clocks:             dag.NewVectorClockManager(),
		dag:                dag.NewCausalDAG(cfg.MaxEvents),
		waitFor:            dag.NewWaitForGraph(),
		embedder:           embedder,
		pingpong:           NewPingPongDetector(cfg.Sentinel.MaxLoopDepth, cfg.Sentinel.NoveltyEpsilon),
		chpi:               NewCHPITracker(embedder, cfg.Sentinel.CHPIThreshold, cfg.Sentinel.CHPIDeltaThreshold),
		breaker:            NewCircuitBreaker(cfg.Sentinel),
		metrics:            metrics.NewTracker(),
		alerts:             alert.NewDispatcher(cfg.Alerts.WebhookURLs, cfg.Alerts.CooldownSeconds),
		recorder:           rec,
		chpiBreachedTraces: make(map[string]float64),
		denyEdges:          denySet,
		chpiGateAgents:     gateSet,
		reportedOrphans:    make(map[string]struct{}),
		subscribers:        make(map[chan LiveEvent]struct{}),
		stopCtx:            stopCtx,
		cancel:             cancel,
	}

	if cfg.Sentinel.OrphanTTLSeconds > 0 && cfg.Sentinel.OrphanSweepIntervalSec > 0 {
		e.wg.Add(1)
		go e.runOrphanSweeper(time.Duration(cfg.Sentinel.OrphanSweepIntervalSec) * time.Second)
	}

	return e
}

// Close stops background sweepers, flushes flight recorder logs, and shuts down webhook alerts.
func (e *Engine) Close() {
	if e.cancel != nil {
		e.cancel()
	}
	e.wg.Wait()
	if e.recorder != nil {
		_ = e.recorder.Close()
	}
	e.alerts.Close()
}

func (e *Engine) runOrphanSweeper(interval time.Duration) {
	defer e.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-e.stopCtx.Done():
			return
		case now := <-ticker.C:
			e.SweepOrphans(now.UTC())
		}
	}
}

// SweepOrphans scans the Wait-For Graph for stalled WAITING_FOR_PEER tasks exceeding OrphanTTLSeconds
// even when no new traffic is entering the daemon.
func (e *Engine) SweepOrphans(now time.Time) []dag.TaskRecord {
	ttl := time.Duration(e.cfg.Sentinel.OrphanTTLSeconds) * time.Second
	if ttl <= 0 {
		return nil
	}
	orphans := e.waitFor.FindOrphans(now, ttl)
	if len(orphans) == 0 {
		return nil
	}

	var fresh []dag.TaskRecord
	e.policyMu.Lock()
	for _, o := range orphans {
		if _, seen := e.reportedOrphans[o.TaskID]; !seen {
			e.reportedOrphans[o.TaskID] = struct{}{}
			fresh = append(fresh, o)
		}
	}
	e.policyMu.Unlock()

	if len(fresh) == 0 {
		return nil
	}

	e.metrics.RecordOrphans(len(fresh))
	for _, o := range fresh {
		agents := []string{o.Owner}
		if o.WaitingFor != "" {
			agents = append(agents, o.WaitingFor)
		}
		summary := fmt.Sprintf("orphaned task %s stalled waiting for %s beyond %ds TTL", o.TaskID, o.WaitingFor, e.cfg.Sentinel.OrphanTTLSeconds)
		inc := e.breaker.RecordDirectIncident(o.TraceID, IncidentOrphanTask, "CRITICAL", agents, summary, "orphan_alert")
		e.dag.SetNodeStatus(o.Owner, dag.NodeDeadlocked)
		e.broadcast(LiveEvent{Type: "incident", Incident: &inc, Metrics: e.metrics.Snapshot()})
		e.alerts.Emit(alert.Event{
			ID:          inc.ID,
			TraceID:     inc.TraceID,
			Type:        string(inc.Type),
			Severity:    inc.Severity,
			Agents:      inc.Agents,
			Summary:     inc.Summary,
			ActionTaken: inc.ActionTaken,
			Timestamp:   inc.Timestamp,
		})
	}
	return fresh
}

// Subscribe registers a non-blocking live event stream channel for the Cockpit WebSocket server.
func (e *Engine) Subscribe() chan LiveEvent {
	ch := make(chan LiveEvent, 128)
	e.subMu.Lock()
	e.subscribers[ch] = struct{}{}
	e.subMu.Unlock()
	return ch
}

// Unsubscribe removes a Cockpit subscriber channel.
func (e *Engine) Unsubscribe(ch chan LiveEvent) {
	e.subMu.Lock()
	if _, ok := e.subscribers[ch]; ok {
		delete(e.subscribers, ch)
		close(ch)
	}
	e.subMu.Unlock()
}

func (e *Engine) broadcast(ev LiveEvent) {
	e.subMu.RLock()
	defer e.subMu.RUnlock()
	for ch := range e.subscribers {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (e *Engine) isEdgeDenied(src, dst string) bool {
	e.policyMu.RLock()
	defer e.policyMu.RUnlock()
	if len(e.denyEdges) == 0 {
		return false
	}
	if _, ok := e.denyEdges[src+"->"+dst]; ok {
		return true
	}
	if _, ok := e.denyEdges[src+"->*"]; ok {
		return true
	}
	if _, ok := e.denyEdges["*->"+dst]; ok {
		return true
	}
	return false
}

func (e *Engine) checkCHPISafetyGate(traceID, src, dst string) (float64, bool) {
	e.policyMu.RLock()
	defer e.policyMu.RUnlock()
	breachCHPI, breached := e.chpiBreachedTraces[traceID]
	if !breached || len(e.chpiGateAgents) == 0 {
		return 0, false
	}
	if _, ok := e.chpiGateAgents[dst]; ok {
		return breachCHPI, true
	}
	if _, ok := e.chpiGateAgents[src]; ok {
		return breachCHPI, true
	}
	return 0, false
}

// Evaluate processes one normalized AgentMessage through the entire sentinel pipeline in <1ms.
func (e *Engine) Evaluate(ctx context.Context, msg ingest.AgentMessage) (ingest.Verdict, error) {
	start := time.Now()
	msg.Normalize()
	if e.recorder != nil {
		e.recorder.Record(msg)
	}

	// 1. Check if this edge or trace is already hard-broken.
	if reason, tripped := e.breaker.IsTripped(msg.TraceID, msg.SourceAgent, msg.TargetAgent); tripped {
		tokens, costUSD := metrics.EstimateCost(msg.Model, msg.InputTokens, msg.OutputTokens, msg.Content)
		savedUSD := costUSD
		if savedUSD < 0.02 {
			savedUSD = 0.02
		}
		vc := e.clocks.Tick(msg.TraceID, msg.SourceAgent, msg.TargetAgent, msg.VectorClock)
		depth, _, parentID := e.dag.PrepareCausalContext(msg)
		evalUS := time.Since(start).Microseconds()
		verdict := ingest.Verdict{
			MessageID:        msg.ID,
			TraceID:          msg.TraceID,
			Allowed:          false,
			Action:           "kill",
			Reason:           "circuit breaker active: " + reason,
			Depth:            depth,
			VectorClock:      vc,
			TokensBurned:     tokens,
			EstimatedCostUSD: costUSD,
			EvalLatencyUS:    evalUS,
		}
		e.metrics.RecordMessage(msg.TraceID, msg.SourceAgent, tokens, 0, savedUSD, 0, 0, evalUS, false, "kill", false, false, false)
		edge := e.dag.RecordEdge(msg, verdict, parentID)
		e.broadcast(LiveEvent{Type: "message", Edge: &edge, Verdict: &verdict, Metrics: e.metrics.Snapshot()})
		return verdict, nil
	}

	// 2. Advance Lamport vector clock and prepare causal DAG context.
	vc := e.clocks.Tick(msg.TraceID, msg.SourceAgent, msg.TargetAgent, msg.VectorClock)
	depth, rootQuery, parentID := e.dag.PrepareCausalContext(msg)

	// 3. Enforce static edge authorization & CHPI safety gate before execution.
	tokens, costUSD := metrics.EstimateCost(msg.Model, msg.InputTokens, msg.OutputTokens, msg.Content)
	if e.isEdgeDenied(msg.SourceAgent, msg.TargetAgent) {
		evalUS := time.Since(start).Microseconds()
		reason := fmt.Sprintf("policy denied edge %s -> %s", msg.SourceAgent, msg.TargetAgent)
		inc := e.breaker.RecordDirectIncident(msg.TraceID, IncidentPolicyDeny, "CRITICAL", []string{msg.SourceAgent, msg.TargetAgent}, reason, "kill")
		verdict := ingest.Verdict{
			MessageID:        msg.ID,
			TraceID:          msg.TraceID,
			Allowed:          false,
			Action:           "kill",
			Reason:           reason,
			Depth:            depth,
			VectorClock:      vc,
			TokensBurned:     tokens,
			EstimatedCostUSD: costUSD,
			EvalLatencyUS:    evalUS,
		}
		e.metrics.RecordMessage(msg.TraceID, msg.SourceAgent, tokens, costUSD, 0.02, 0, 0, evalUS, false, "kill", false, false, false)
		edge := e.dag.RecordEdge(msg, verdict, parentID)
		e.broadcast(LiveEvent{Type: "message", Edge: &edge, Verdict: &verdict, Incident: &inc, Metrics: e.metrics.Snapshot()})
		return verdict, nil
	}

	if priorCHPI, gated := e.checkCHPISafetyGate(msg.TraceID, msg.SourceAgent, msg.TargetAgent); gated {
		evalUS := time.Since(start).Microseconds()
		reason := fmt.Sprintf("CHPI safety gate blocked execution for protected agent (%s -> %s, prior trace CHPI=%.2f)", msg.SourceAgent, msg.TargetAgent, priorCHPI)
		inc := e.breaker.RecordDirectIncident(msg.TraceID, IncidentSafetyGate, "CRITICAL", []string{msg.SourceAgent, msg.TargetAgent}, reason, "kill")
		verdict := ingest.Verdict{
			MessageID:         msg.ID,
			TraceID:           msg.TraceID,
			Allowed:           false,
			Action:            "kill",
			Reason:            reason,
			CHPI:              priorCHPI,
			Depth:             depth,
			VectorClock:       vc,
			HallucinationFlag: true,
			TokensBurned:      tokens,
			EstimatedCostUSD:  costUSD,
			EvalLatencyUS:     evalUS,
		}
		e.metrics.RecordMessage(msg.TraceID, msg.SourceAgent, tokens, costUSD, 0.05, 0, priorCHPI, evalUS, false, "kill", false, false, true)
		edge := e.dag.RecordEdge(msg, verdict, parentID)
		e.broadcast(LiveEvent{Type: "message", Edge: &edge, Verdict: &verdict, Incident: &inc, Metrics: e.metrics.Snapshot()})
		return verdict, nil
	}

	// 4. Update asynchronous Wait-For Graph and run Tarjan SCC deadlock detection.
	e.waitFor.Update(msg)
	if msg.State != ingest.StateWaitingForPeer {
		e.policyMu.Lock()
		delete(e.reportedOrphans, msg.TaskID)
		e.policyMu.Unlock()
	}
	cycles := DetectDeadlocks(e.waitFor.Adjacency(msg.TraceID))
	deadlockDetected := len(cycles) > 0
	var deadlockCycle []string
	if deadlockDetected {
		deadlockCycle = cycles[0]
		e.dag.MarkNodesDeadlocked(cycles)
	}

	// 5. Compute 256-dim semantic embedding, Ping-Pong / Tool-Thrash Novelty Delta, and CHPI drift.
	vec := e.embedder.Embed(ctx, msg.Content)
	pp := e.pingpong.Evaluate(msg.TraceID, msg.SourceAgent, msg.TargetAgent, vec, msg.ToolName, msg.ToolArgs)
	var chpiRes CHPIResult
	if msg.State != ingest.StateWaitingForPeer {
		chpiRes = e.chpi.Evaluate(ctx, msg.TraceID, msg.ID, parentID, rootQuery, depth, vec)
		if chpiRes.HallucinationFlag {
			e.policyMu.Lock()
			if chpiRes.CHPI > e.chpiBreachedTraces[msg.TraceID] {
				e.chpiBreachedTraces[msg.TraceID] = chpiRes.CHPI
			}
			e.policyMu.Unlock()
		}
	}

	// 6. Decide circuit breaker response if any failure invariant triggered.
	action := "allow"
	allowed := true
	var reasons []string
	var injectedPrompt string
	var savedUSD float64
	var newIncident *Incident

	if deadlockDetected {
		reason := fmt.Sprintf("Tarjan SCC deadlock cycle detected: %s", strings.Join(deadlockCycle, " -> "))
		reasons = append(reasons, reason)
		dec, inc := e.breaker.HandleAnomaly(msg.TraceID, msg.SourceAgent, msg.TargetAgent, IncidentDeadlock, deadlockCycle, reason, pp.NoveltyDelta, chpiRes.CHPI, costUSD)
		action = dec.Action
		allowed = dec.Allowed
		injectedPrompt = dec.InjectedPrompt
		savedUSD += dec.EstimatedSavedUSD
		newIncident = &inc
		if !allowed {
			for _, ag := range deadlockCycle {
				e.waitFor.ClearAgent(ag)
			}
		}
	}

	if pp.LoopDetected {
		reasons = append(reasons, pp.Reason)
		incType := IncidentPingPong
		if pp.ToolThrash {
			incType = IncidentToolThrash
		}
		dec, inc := e.breaker.HandleAnomaly(msg.TraceID, msg.SourceAgent, msg.TargetAgent, incType, pp.LoopAgents, pp.Reason, pp.NoveltyDelta, chpiRes.CHPI, costUSD)
		if !dec.Allowed || action == "allow" || action == "monitor_alert" {
			action = dec.Action
			allowed = dec.Allowed
			if dec.InjectedPrompt != "" {
				injectedPrompt = dec.InjectedPrompt
			}
		}
		savedUSD += dec.EstimatedSavedUSD
		newIncident = &inc
	}

	if chpiRes.HallucinationFlag {
		reason := fmt.Sprintf("%s on agent %s (CHPI=%.2f, delta=%.2f)", chpiRes.Reason, msg.SourceAgent, chpiRes.CHPI, chpiRes.CHPIDelta)
		reasons = append(reasons, reason)
		dec, inc := e.breaker.HandleAnomaly(msg.TraceID, msg.SourceAgent, msg.TargetAgent, IncidentHallucination, []string{msg.SourceAgent, msg.TargetAgent}, reason, pp.NoveltyDelta, chpiRes.CHPI, costUSD)
		if action == "allow" {
			action = dec.Action
			allowed = dec.Allowed
			if dec.InjectedPrompt != "" {
				injectedPrompt = dec.InjectedPrompt
			}
		}
		savedUSD += dec.EstimatedSavedUSD
		if newIncident == nil {
			newIncident = &inc
		}
	}

	evalUS := time.Since(start).Microseconds()
	traceTokens, agentTokens := e.metrics.RecordMessage(
		msg.TraceID,
		msg.SourceAgent,
		tokens,
		costUSD,
		savedUSD,
		pp.NoveltyDelta,
		chpiRes.CHPI,
		evalUS,
		allowed,
		action,
		pp.LoopDetected,
		deadlockDetected,
		chpiRes.HallucinationFlag,
	)

	if e.cfg.Sentinel.MaxSessionTokens > 0 && traceTokens > e.cfg.Sentinel.MaxSessionTokens {
		reason := fmt.Sprintf("session token budget exceeded (%d > %d)", traceTokens, e.cfg.Sentinel.MaxSessionTokens)
		reasons = append(reasons, reason)
		dec, inc := e.breaker.HandleAnomaly(msg.TraceID, msg.SourceAgent, msg.TargetAgent, IncidentBudgetCap, []string{msg.SourceAgent}, reason, pp.NoveltyDelta, chpiRes.CHPI, costUSD)
		if !dec.Allowed || action == "allow" {
			action = dec.Action
			allowed = dec.Allowed
			if dec.InjectedPrompt != "" {
				injectedPrompt = dec.InjectedPrompt
			}
		}
		newIncident = &inc
	}

	if agentCap, hasCap := e.cfg.Policy.MaxTokensPerAgent[msg.SourceAgent]; hasCap && agentCap > 0 && agentTokens > agentCap {
		reason := fmt.Sprintf("agent %s token quota exceeded (%d > %d)", msg.SourceAgent, agentTokens, agentCap)
		reasons = append(reasons, reason)
		dec, inc := e.breaker.HandleAnomaly(msg.TraceID, msg.SourceAgent, msg.TargetAgent, IncidentBudgetCap, []string{msg.SourceAgent}, reason, pp.NoveltyDelta, chpiRes.CHPI, costUSD)
		if !dec.Allowed || action == "allow" {
			action = dec.Action
			allowed = dec.Allowed
			if dec.InjectedPrompt != "" {
				injectedPrompt = dec.InjectedPrompt
			}
		}
		newIncident = &inc
	}

	verdict := ingest.Verdict{
		MessageID:         msg.ID,
		TraceID:           msg.TraceID,
		Allowed:           allowed,
		Action:            action,
		Reason:            strings.Join(reasons, "; "),
		InjectedPrompt:    injectedPrompt,
		NoveltyDelta:      pp.NoveltyDelta,
		CHPI:              chpiRes.CHPI,
		CHPIDelta:         chpiRes.CHPIDelta,
		Depth:             depth,
		VectorClock:       vc,
		LoopDetected:      pp.LoopDetected,
		LoopAgents:        pp.LoopAgents,
		DeadlockDetected:  deadlockDetected,
		DeadlockCycle:     deadlockCycle,
		HallucinationFlag: chpiRes.HallucinationFlag,
		TokensBurned:      tokens,
		EstimatedCostUSD:  costUSD,
		EvalLatencyUS:     evalUS,
	}

	edge := e.dag.RecordEdge(msg, verdict, parentID)
	snapMetrics := e.metrics.Snapshot()
	e.broadcast(LiveEvent{
		Type:     "message",
		Edge:     &edge,
		Verdict:  &verdict,
		Incident: newIncident,
		Metrics:  snapMetrics,
	})

	if newIncident != nil {
		e.alerts.Emit(alert.Event{
			ID:          newIncident.ID,
			TraceID:     newIncident.TraceID,
			Type:        string(newIncident.Type),
			Severity:    newIncident.Severity,
			Agents:      newIncident.Agents,
			Summary:     newIncident.Summary,
			ActionTaken: newIncident.ActionTaken,
			Timestamp:   newIncident.Timestamp,
		})
	}

	return verdict, nil
}

// ExportTraceJSONL writes causal DAG history for traceID (or all traces if empty) as JSONL.
func (e *Engine) ExportTraceJSONL(w io.Writer, traceID string) error {
	snap := e.Snapshot(traceID)
	return WriteEdgesJSONL(w, snap.Edges, snap.RootQuery)
}

// Snapshot returns the current DAG snapshot for traceID (or all traces if empty).
func (e *Engine) Snapshot(traceID string) dag.Snapshot {
	return e.dag.Snapshot(traceID, e.waitFor.Edges())
}

// MetricsSnapshot returns live FinOps and memory telemetry.
func (e *Engine) MetricsSnapshot() metrics.FinOpsSnapshot {
	return e.metrics.Snapshot()
}

// MetricsTracker returns the underlying metrics.Tracker for Prometheus exposition.
func (e *Engine) MetricsTracker() *metrics.Tracker {
	return e.metrics
}

// Incidents returns recent circuit-breaker incidents.
func (e *Engine) Incidents() []Incident {
	return e.breaker.Incidents()
}

// ActiveBreaks returns currently tripped edge/trace breaker keys.
func (e *Engine) ActiveBreaks() map[string]string {
	return e.breaker.ActiveBreaks()
}

// Traces returns distinct active trace IDs.
func (e *Engine) Traces() []string {
	return e.dag.Traces()
}

// Tasks returns active and historical task lifecycle states.
func (e *Engine) Tasks() []dag.TaskRecord {
	return e.waitFor.Tasks()
}

// BreakerMode returns the active breaker mode.
func (e *Engine) BreakerMode() config.BreakerMode {
	return e.breaker.Mode()
}

// SetBreakerMode switches the breaker mode dynamically (monitor | arbitrate | kill).
func (e *Engine) SetBreakerMode(mode config.BreakerMode) {
	e.breaker.SetMode(mode)
}

// ForceTrip manually breaks a trace or agent pair.
func (e *Engine) ForceTrip(traceID, source, target, reason string) Incident {
	inc := e.breaker.ForceTrip(traceID, source, target, reason)
	if source != "" {
		e.dag.SetNodeStatus(source, dag.NodeHalted)
	}
	if target != "" {
		e.dag.SetNodeStatus(target, dag.NodeHalted)
	}
	e.broadcast(LiveEvent{Type: "incident", Incident: &inc, Metrics: e.metrics.Snapshot()})
	return inc
}

// ResetBreaker clears breaker state and resets sliding loop windows for the pair/trace.
func (e *Engine) ResetBreaker(traceID, source, target string) {
	e.breaker.Reset(traceID, source, target)
	e.pingpong.Clear(traceID, source, target)
	e.policyMu.Lock()
	delete(e.chpiBreachedTraces, traceID)
	e.policyMu.Unlock()
	if source != "" {
		e.dag.SetNodeStatus(source, dag.NodeActive)
		e.waitFor.ClearAgent(source)
	}
	if target != "" {
		e.dag.SetNodeStatus(target, dag.NodeActive)
		e.waitFor.ClearAgent(target)
	}
	e.broadcast(LiveEvent{Type: "reset", Metrics: e.metrics.Snapshot()})
}

// ResetAll clears all in-memory graph, vector clock, sentinel, and metric state.
func (e *Engine) ResetAll() {
	e.clocks.Reset("")
	e.dag.Reset()
	e.waitFor.Reset()
	e.pingpong.Clear("", "", "")
	e.chpi.Reset("")
	e.breaker.Reset("", "", "")
	e.metrics.Reset()
	e.policyMu.Lock()
	e.chpiBreachedTraces = make(map[string]float64)
	e.reportedOrphans = make(map[string]struct{})
	e.policyMu.Unlock()
	e.broadcast(LiveEvent{Type: "reset", Metrics: e.metrics.Snapshot()})
}
