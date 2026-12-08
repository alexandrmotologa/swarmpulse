package dag

import (
	"sort"
	"sync"
	"time"

	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
)

// WaitEdge represents a directed dependency (From agent is blocked waiting for To agent).
type WaitEdge struct {
	From      string    `json:"from"`
	To        string    `json:"to"`
	TaskID    string    `json:"task_id"`
	TraceID   string    `json:"trace_id"`
	UpdatedAt time.Time `json:"updated_at"`
}

// TaskRecord tracks the lifecycle state of an asynchronous agent task handoff.
type TaskRecord struct {
	TaskID     string           `json:"task_id"`
	TraceID    string           `json:"trace_id"`
	Owner      string           `json:"owner"`
	WaitingFor string           `json:"waiting_for,omitempty"`
	State      ingest.TaskState `json:"state"`
	CreatedAt  time.Time        `json:"created_at"`
	UpdatedAt  time.Time        `json:"updated_at"`
}

// WaitForGraph maintains active task state machines and directed Wait-For dependencies.
type WaitForGraph struct {
	mu    sync.RWMutex
	tasks map[string]*TaskRecord       // taskID -> record
	edges map[string]map[string]string // fromAgent -> toAgent -> taskID
	times map[string]time.Time         // fromAgent|toAgent -> updatedAt
	trace map[string]string            // fromAgent|toAgent -> traceID
}

// NewWaitForGraph initializes an empty WaitForGraph.
func NewWaitForGraph() *WaitForGraph {
	return &WaitForGraph{
		tasks: make(map[string]*TaskRecord),
		edges: make(map[string]map[string]string),
		times: make(map[string]time.Time),
		trace: make(map[string]string),
	}
}

// Update processes an AgentMessage's task state and updates Wait-For dependencies.
func (w *WaitForGraph) Update(msg ingest.AgentMessage) {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := msg.Timestamp
	if now.IsZero() {
		now = time.Now().UTC()
	}

	rec, exists := w.tasks[msg.TaskID]
	if !exists {
		if len(w.tasks) >= 5000 {
			w.pruneFinishedLocked()
		}
		rec = &TaskRecord{
			TaskID:    msg.TaskID,
			TraceID:   msg.TraceID,
			Owner:     msg.SourceAgent,
			CreatedAt: now,
		}
		w.tasks[msg.TaskID] = rec
	}
	rec.State = msg.State
	rec.UpdatedAt = now

	// If TargetAgent is responding back to SourceAgent's wait, or if msg.State clears waiting:
	if msg.State == ingest.StateCompleted || msg.State == ingest.StateFailed || msg.State == ingest.StateBroken {
		w.removeEdgesForTaskLocked(msg.TaskID)
		rec.WaitingFor = ""
		return
	}

	// If SourceAgent previously waited on TargetAgent, wait—no, if SourceAgent sends a non-waiting
	// completion/response back to TargetAgent, clear any edge TargetAgent -> SourceAgent.
	if msg.State != ingest.StateWaitingForPeer && msg.WaitingFor == "" {
		w.removeEdgeLocked(msg.TargetAgent, msg.SourceAgent)
		// Also clear any outbound wait from SourceAgent if it resumed active execution.
		if peers, ok := w.edges[msg.SourceAgent]; ok {
			for peer := range peers {
				w.removeEdgeLocked(msg.SourceAgent, peer)
			}
		}
		rec.WaitingFor = ""
		return
	}

	waitTarget := msg.WaitingFor
	if waitTarget == "" {
		waitTarget = msg.TargetAgent
	}
	rec.WaitingFor = waitTarget
	w.addEdgeLocked(msg.SourceAgent, waitTarget, msg.TaskID, msg.TraceID, now)
}

// ClearAgent removes all Wait-For edges involving the specified agent (e.g., after circuit break).
func (w *WaitForGraph) ClearAgent(agent string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if peers, ok := w.edges[agent]; ok {
		for peer := range peers {
			delete(w.times, agent+"|"+peer)
			delete(w.trace, agent+"|"+peer)
		}
		delete(w.edges, agent)
	}
	for from, peers := range w.edges {
		if _, ok := peers[agent]; ok {
			w.removeEdgeLocked(from, agent)
		}
	}
}

// Adjacency returns a snapshot adjacency map (from -> []to) scoped to traceID
// (or all traces when traceID is empty) suitable for Tarjan's SCC solver.
func (w *WaitForGraph) Adjacency(traceID string) map[string][]string {
	w.mu.RLock()
	defer w.mu.RUnlock()

	adj := make(map[string][]string, len(w.edges))
	for from, peers := range w.edges {
		if len(peers) == 0 {
			continue
		}
		list := make([]string, 0, len(peers))
		for to := range peers {
			if traceID != "" && w.trace[from+"|"+to] != traceID {
				continue
			}
			list = append(list, to)
		}
		if len(list) == 0 {
			continue
		}
		sort.Strings(list)
		adj[from] = list
	}
	return adj
}

// Edges returns all active Wait-For edges sorted deterministically.
func (w *WaitForGraph) Edges() []WaitEdge {
	w.mu.RLock()
	defer w.mu.RUnlock()

	out := make([]WaitEdge, 0, len(w.times))
	for from, peers := range w.edges {
		for to, taskID := range peers {
			key := from + "|" + to
			out = append(out, WaitEdge{
				From:      from,
				To:        to,
				TaskID:    taskID,
				TraceID:   w.trace[key],
				UpdatedAt: w.times[key],
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].From == out[j].From {
			return out[i].To < out[j].To
		}
		return out[i].From < out[j].From
	})
	return out
}

// FindOrphans returns tasks stuck in WAITING_FOR_PEER or IN_PROGRESS longer than ttl.
func (w *WaitForGraph) FindOrphans(now time.Time, ttl time.Duration) []TaskRecord {
	if ttl <= 0 {
		return nil
	}
	w.mu.RLock()
	defer w.mu.RUnlock()

	var orphans []TaskRecord
	for _, rec := range w.tasks {
		if rec.State == ingest.StateWaitingForPeer && now.Sub(rec.UpdatedAt) > ttl {
			orphans = append(orphans, *rec)
		}
	}
	sort.Slice(orphans, func(i, j int) bool {
		return orphans[i].UpdatedAt.Before(orphans[j].UpdatedAt)
	})
	return orphans
}

// Tasks returns a snapshot of tracked task records.
func (w *WaitForGraph) Tasks() []TaskRecord {
	w.mu.RLock()
	defer w.mu.RUnlock()
	out := make([]TaskRecord, 0, len(w.tasks))
	for _, r := range w.tasks {
		out = append(out, *r)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].UpdatedAt.After(out[j].UpdatedAt)
	})
	return out
}

// Reset clears all Wait-For edges and task records.
func (w *WaitForGraph) Reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.tasks = make(map[string]*TaskRecord)
	w.edges = make(map[string]map[string]string)
	w.times = make(map[string]time.Time)
	w.trace = make(map[string]string)
}

func (w *WaitForGraph) addEdgeLocked(from, to, taskID, traceID string, now time.Time) {
	if from == "" || to == "" {
		return
	}
	if w.edges[from] == nil {
		w.edges[from] = make(map[string]string)
	}
	w.edges[from][to] = taskID
	key := from + "|" + to
	w.times[key] = now
	w.trace[key] = traceID
}

func (w *WaitForGraph) removeEdgeLocked(from, to string) {
	peers, ok := w.edges[from]
	if !ok {
		return
	}
	delete(peers, to)
	delete(w.times, from+"|"+to)
	delete(w.trace, from+"|"+to)
	if len(peers) == 0 {
		delete(w.edges, from)
	}
}

func (w *WaitForGraph) removeEdgesForTaskLocked(taskID string) {
	for from, peers := range w.edges {
		for to, tid := range peers {
			if tid == taskID {
				w.removeEdgeLocked(from, to)
			}
		}
	}
}

func (w *WaitForGraph) pruneFinishedLocked() {
	for id, rec := range w.tasks {
		if rec.State == ingest.StateCompleted || rec.State == ingest.StateFailed || rec.State == ingest.StateBroken {
			delete(w.tasks, id)
		}
	}
}
