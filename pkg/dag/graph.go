package dag

import (
	"sort"
	"sync"
	"time"

	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
)

// NodeStatus represents an agent's current health in the swarm topology.
type NodeStatus string

const (
	NodeActive      NodeStatus = "ACTIVE"
	NodeWaiting     NodeStatus = "WAITING"
	NodeDeadlocked  NodeStatus = "DEADLOCKED"
	NodeLooping     NodeStatus = "LOOPING"
	NodeHallucinate NodeStatus = "HALLUCINATING"
	NodeHalted      NodeStatus = "HALTED"
)

// DAGNode summarizes an autonomous agent observed in the causal graph.
type DAGNode struct {
	ID               string     `json:"id"`
	Status           NodeStatus `json:"status"`
	MessagesSent     int        `json:"messages_sent"`
	MessagesReceived int        `json:"messages_received"`
	TokensUsed       int64      `json:"tokens_used"`
	EstimatedCostUSD float64    `json:"estimated_cost_usd"`
	AvgNovelty       float64    `json:"avg_novelty"`
	MaxCHPI          float64    `json:"max_chpi"`
	WaitingFor       string     `json:"waiting_for,omitempty"`
	LastSeen         time.Time  `json:"last_seen"`
}

// DAGEdge records one causal inter-agent message transition.
type DAGEdge struct {
	Seq            uint64            `json:"seq"`
	MessageID      string            `json:"message_id"`
	TraceID        string            `json:"trace_id"`
	ParentID       string            `json:"parent_id,omitempty"`
	TaskID         string            `json:"task_id"`
	Source         string            `json:"source"`
	Target         string            `json:"target"`
	ContentPreview string            `json:"content_preview"`
	FullContent    string            `json:"full_content"`
	Framework      ingest.Framework  `json:"framework"`
	Model          string            `json:"model,omitempty"`
	Depth          int               `json:"depth"`
	NoveltyDelta   float64           `json:"novelty_delta"`
	CHPI           float64           `json:"chpi"`
	CHPIDelta      float64           `json:"chpi_delta"`
	Tokens         int64             `json:"tokens"`
	CostUSD        float64           `json:"cost_usd"`
	VectorClock    map[string]uint64 `json:"vector_clock"`
	State          ingest.TaskState  `json:"state"`
	Action         string            `json:"action"`
	Reason         string            `json:"reason,omitempty"`
	Timestamp      time.Time         `json:"timestamp"`
}

// Snapshot is a point-in-time read-only view of the swarm topology and message waterfall.
type Snapshot struct {
	TraceID     string            `json:"trace_id"`
	RootQuery   string            `json:"root_query"`
	TotalEvents uint64            `json:"total_events"`
	Nodes       []DAGNode         `json:"nodes"`
	Edges       []DAGEdge         `json:"edges"`
	WaitEdges   []WaitEdge        `json:"wait_edges"`
	Clocks      map[string]uint64 `json:"clocks,omitempty"`
}

// CausalDAG maintains bounded in-memory causal edges and agent node metrics.
type CausalDAG struct {
	mu        sync.RWMutex
	maxEvents int
	seq       uint64

	edges       []DAGEdge
	nodes       map[string]*DAGNode
	rootQueries map[string]string
	msgDepth    map[string]int
	msgParentID map[string]string
	agentDepth  map[string]int // traceID|agent -> latest depth
	lastByPair  map[string]string
}

// NewCausalDAG creates a CausalDAG capped at maxEvents to keep memory strictly bounded.
func NewCausalDAG(maxEvents int) *CausalDAG {
	if maxEvents < 100 {
		maxEvents = 5000
	}
	return &CausalDAG{
		maxEvents:   maxEvents,
		edges:       make([]DAGEdge, 0, min(maxEvents, 512)),
		nodes:       make(map[string]*DAGNode),
		rootQueries: make(map[string]string),
		msgDepth:    make(map[string]int),
		msgParentID: make(map[string]string),
		agentDepth:  make(map[string]int),
		lastByPair:  make(map[string]string),
	}
}

// PrepareCausalContext determines the delegation depth, root query, and causal parent ID
// for an incoming message before sentinel evaluation.
func (g *CausalDAG) PrepareCausalContext(msg ingest.AgentMessage) (depth int, rootQuery string, parentID string) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if msg.RootQuery != "" {
		if _, exists := g.rootQueries[msg.TraceID]; !exists {
			g.rootQueries[msg.TraceID] = msg.RootQuery
		}
	} else if _, exists := g.rootQueries[msg.TraceID]; !exists && msg.Content != "" {
		g.rootQueries[msg.TraceID] = msg.Content
	}
	rootQuery = g.rootQueries[msg.TraceID]

	parentID = msg.ParentID
	if parentID == "" {
		parentID = g.lastByPair[msg.TraceID+"|"+msg.SourceAgent]
	}

	if parentID != "" {
		if pDepth, ok := g.msgDepth[parentID]; ok {
			depth = pDepth + 1
		}
	}
	if srcDepth, ok := g.agentDepth[msg.TraceID+"|"+msg.SourceAgent]; ok {
		if depth == 0 || srcDepth < depth {
			depth = srcDepth
		}
	} else {
		g.agentDepth[msg.TraceID+"|"+msg.SourceAgent] = depth
	}

	g.msgDepth[msg.ID] = depth
	if parentID != "" {
		g.msgParentID[msg.ID] = parentID
	}
	dstKey := msg.TraceID + "|" + msg.TargetAgent
	if _, exists := g.agentDepth[dstKey]; !exists {
		g.agentDepth[dstKey] = depth + 1
	}
	g.lastByPair[msg.TraceID+"|"+msg.TargetAgent] = msg.ID

	return depth, rootQuery, parentID
}

// RecordEdge commits an evaluated message into the bounded CausalDAG ring buffer.
func (g *CausalDAG) RecordEdge(msg ingest.AgentMessage, v ingest.Verdict, parentID string) DAGEdge {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.seq++
	preview := msg.Content
	if len(preview) > 140 {
		preview = preview[:137] + "..."
	}

	edge := DAGEdge{
		Seq:            g.seq,
		MessageID:      msg.ID,
		TraceID:        msg.TraceID,
		ParentID:       parentID,
		TaskID:         msg.TaskID,
		Source:         msg.SourceAgent,
		Target:         msg.TargetAgent,
		ContentPreview: preview,
		FullContent:    msg.Content,
		Framework:      msg.Framework,
		Model:          msg.Model,
		Depth:          v.Depth,
		NoveltyDelta:   v.NoveltyDelta,
		CHPI:           v.CHPI,
		CHPIDelta:      v.CHPIDelta,
		Tokens:         v.TokensBurned,
		CostUSD:        v.EstimatedCostUSD,
		VectorClock:    v.VectorClock,
		State:          msg.State,
		Action:         v.Action,
		Reason:         v.Reason,
		Timestamp:      msg.Timestamp,
	}

	if len(g.edges) >= g.maxEvents {
		evicted := g.edges[0]
		g.edges = append(g.edges[1:], edge)
		delete(g.msgDepth, evicted.MessageID)
		delete(g.msgParentID, evicted.MessageID)
	} else {
		g.edges = append(g.edges, edge)
	}

	srcNode := g.ensureNodeLocked(msg.SourceAgent, msg.Timestamp)
	srcNode.MessagesSent++
	srcNode.TokensUsed += v.TokensBurned
	srcNode.EstimatedCostUSD += v.EstimatedCostUSD
	srcNode.LastSeen = msg.Timestamp
	// Running average of novelty emitted by this agent.
	n := float64(srcNode.MessagesSent)
	srcNode.AvgNovelty = ((srcNode.AvgNovelty * (n - 1)) + v.NoveltyDelta) / n
	if v.CHPI > srcNode.MaxCHPI {
		srcNode.MaxCHPI = v.CHPI
	}
	if msg.State == ingest.StateWaitingForPeer {
		srcNode.Status = NodeWaiting
		if msg.WaitingFor != "" {
			srcNode.WaitingFor = msg.WaitingFor
		} else {
			srcNode.WaitingFor = msg.TargetAgent
		}
	} else {
		srcNode.WaitingFor = ""
		if v.Action == "kill" {
			srcNode.Status = NodeHalted
		} else if v.DeadlockDetected {
			srcNode.Status = NodeDeadlocked
		} else if v.LoopDetected {
			srcNode.Status = NodeLooping
		} else if v.HallucinationFlag {
			srcNode.Status = NodeHallucinate
		} else {
			srcNode.Status = NodeActive
		}
	}

	dstNode := g.ensureNodeLocked(msg.TargetAgent, msg.Timestamp)
	dstNode.MessagesReceived++
	dstNode.LastSeen = msg.Timestamp
	if v.DeadlockDetected && containsString(v.DeadlockCycle, msg.TargetAgent) {
		dstNode.Status = NodeDeadlocked
	}

	return edge
}

// MarkNodesDeadlocked updates status on all agents belonging to detected SCC deadlock cycles.
func (g *CausalDAG) MarkNodesDeadlocked(cycles [][]string) {
	if len(cycles) == 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, cycle := range cycles {
		for _, agent := range cycle {
			if n, ok := g.nodes[agent]; ok {
				n.Status = NodeDeadlocked
			}
		}
	}
}

// SetNodeStatus overrides an agent node status (e.g., when a breaker is reset or tripped).
func (g *CausalDAG) SetNodeStatus(agent string, status NodeStatus) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if n, ok := g.nodes[agent]; ok {
		n.Status = status
		if status == NodeActive {
			n.WaitingFor = ""
		}
	}
}

// Snapshot returns a deterministic topology and message snapshot filtered by traceID (or all traces if empty).
func (g *CausalDAG) Snapshot(traceID string, waitEdges []WaitEdge) Snapshot {
	g.mu.RLock()
	defer g.mu.RUnlock()

	edges := make([]DAGEdge, 0, len(g.edges))
	activeNodes := make(map[string]bool)
	for _, e := range g.edges {
		if traceID != "" && e.TraceID != traceID {
			continue
		}
		edges = append(edges, e)
		activeNodes[e.Source] = true
		activeNodes[e.Target] = true
	}

	nodes := make([]DAGNode, 0, len(g.nodes))
	for _, n := range g.nodes {
		if traceID != "" && !activeNodes[n.ID] {
			continue
		}
		nodes = append(nodes, *n)
	}
	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i].ID < nodes[j].ID
	})

	rootQ := ""
	if traceID != "" {
		rootQ = g.rootQueries[traceID]
	} else {
		for _, q := range g.rootQueries {
			rootQ = q
			break
		}
	}

	return Snapshot{
		TraceID:     traceID,
		RootQuery:   rootQ,
		TotalEvents: g.seq,
		Nodes:       nodes,
		Edges:       edges,
		WaitEdges:   waitEdges,
	}
}

// Traces returns all distinct trace IDs currently in the ring buffer.
func (g *CausalDAG) Traces() []string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	seen := make(map[string]struct{})
	out := make([]string, 0)
	for _, e := range g.edges {
		if _, ok := seen[e.TraceID]; !ok {
			seen[e.TraceID] = struct{}{}
			out = append(out, e.TraceID)
		}
	}
	return out
}

// Reset clears all stored graph history.
func (g *CausalDAG) Reset() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.seq = 0
	g.edges = g.edges[:0]
	g.nodes = make(map[string]*DAGNode)
	g.rootQueries = make(map[string]string)
	g.msgDepth = make(map[string]int)
	g.msgParentID = make(map[string]string)
	g.agentDepth = make(map[string]int)
	g.lastByPair = make(map[string]string)
}

func (g *CausalDAG) ensureNodeLocked(id string, ts time.Time) *DAGNode {
	if n, ok := g.nodes[id]; ok {
		return n
	}
	n := &DAGNode{
		ID:       id,
		Status:   NodeActive,
		LastSeen: ts,
	}
	g.nodes[id] = n
	return n
}

func containsString(list []string, target string) bool {
	for _, item := range list {
		if item == target {
			return true
		}
	}
	return false
}
