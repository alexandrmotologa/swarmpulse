package ingest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"time"
)

// TaskState models the lifecycle state of an asynchronous agent task handoff.
type TaskState string

const (
	StateSubmitted      TaskState = "SUBMITTED"
	StateInProgress     TaskState = "IN_PROGRESS"
	StateWaitingForPeer TaskState = "WAITING_FOR_PEER"
	StateCompleted      TaskState = "COMPLETED"
	StateFailed         TaskState = "FAILED"
	StateBroken         TaskState = "BROKEN"
)

// Framework identifies the originating multi-agent orchestration framework.
type Framework string

const (
	FrameworkGeneric     Framework = "generic"
	FrameworkOTel        Framework = "otel"
	FrameworkLangGraph   Framework = "langgraph"
	FrameworkCrewAI      Framework = "crewai"
	FrameworkAutoGen     Framework = "autogen"
	FrameworkOpenAISwarm Framework = "openai-swarm"
	FrameworkLLMProxy    Framework = "llm-gateway"
)

// AgentMessage is the canonical normalized event representing one inter-agent communication step.
type AgentMessage struct {
	ID           string            `json:"id"`
	TraceID      string            `json:"trace_id"`
	ParentID     string            `json:"parent_id,omitempty"`
	TaskID       string            `json:"task_id,omitempty"`
	SourceAgent  string            `json:"source_agent"`
	TargetAgent  string            `json:"target_agent"`
	Content      string            `json:"content"`
	ToolName     string            `json:"tool_name,omitempty"`
	ToolArgs     string            `json:"tool_args,omitempty"`
	RootQuery    string            `json:"root_query,omitempty"`
	State        TaskState         `json:"state,omitempty"`
	WaitingFor   string            `json:"waiting_for,omitempty"`
	Framework    Framework         `json:"framework,omitempty"`
	Model        string            `json:"model,omitempty"`
	InputTokens  int               `json:"input_tokens,omitempty"`
	OutputTokens int               `json:"output_tokens,omitempty"`
	LatencyMS    float64           `json:"latency_ms,omitempty"`
	VectorClock  map[string]uint64 `json:"vector_clock,omitempty"`
	Timestamp    time.Time         `json:"timestamp"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

// Verdict represents the real-time sentinel evaluation outcome for an ingested message.
type Verdict struct {
	MessageID         string            `json:"message_id"`
	TraceID           string            `json:"trace_id"`
	Allowed           bool              `json:"allowed"`
	Action            string            `json:"action"` // allow | monitor_alert | arbitrate | kill
	Reason            string            `json:"reason,omitempty"`
	InjectedPrompt    string            `json:"injected_prompt,omitempty"`
	NoveltyDelta      float64           `json:"novelty_delta"`
	CHPI              float64           `json:"chpi"`
	CHPIDelta         float64           `json:"chpi_delta"`
	Depth             int               `json:"depth"`
	VectorClock       map[string]uint64 `json:"vector_clock"`
	LoopDetected      bool              `json:"loop_detected"`
	LoopAgents        []string          `json:"loop_agents,omitempty"`
	DeadlockDetected  bool              `json:"deadlock_detected"`
	DeadlockCycle     []string          `json:"deadlock_cycle,omitempty"`
	HallucinationFlag bool              `json:"hallucination_flag"`
	TokensBurned      int64             `json:"tokens_burned"`
	EstimatedCostUSD  float64           `json:"estimated_cost_usd"`
	EvalLatencyUS     int64             `json:"eval_latency_us"`
}

// MessageEvaluator evaluates normalized AgentMessages through the DAG and Sentinel pipeline.
type MessageEvaluator interface {
	Evaluate(ctx context.Context, msg AgentMessage) (Verdict, error)
}

var idSeq uint64

// NextID generates a compact unique message identifier.
func NextID(prefix string) string {
	seq := atomic.AddUint64(&idSeq, 1)
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", prefix, seq, hex.EncodeToString(b[:]))
}

// Normalize fills sensible defaults on a parsed AgentMessage.
func (m *AgentMessage) Normalize() {
	if m.ID == "" {
		m.ID = NextID("msg")
	}
	if m.TraceID == "" {
		m.TraceID = "default-swarm"
	}
	if m.TaskID == "" {
		m.TaskID = m.TraceID
	}
	if m.SourceAgent == "" {
		m.SourceAgent = "unknown-source"
	}
	if m.TargetAgent == "" {
		m.TargetAgent = "unknown-target"
	}
	if m.State == "" {
		if m.WaitingFor != "" {
			m.State = StateWaitingForPeer
		} else {
			m.State = StateInProgress
		}
	}
	if m.Framework == "" {
		m.Framework = FrameworkGeneric
	}
	if m.Timestamp.IsZero() {
		m.Timestamp = time.Now().UTC()
	}
}
