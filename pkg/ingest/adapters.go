package ingest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// DecodePayload auto-detects and normalizes OTLP traces, native AgentMessage envelopes,
// LangGraph, CrewAI, AutoGen, and OpenAI Swarm payloads into canonical AgentMessages.
func DecodePayload(raw []byte) ([]AgentMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("empty payload")
	}

	if trimmed[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return nil, fmt.Errorf("decode message array: %w", err)
		}
		var out []AgentMessage
		for _, item := range items {
			msgs, err := DecodePayload(item)
			if err != nil {
				return nil, err
			}
			out = append(out, msgs...)
		}
		return out, nil
	}

	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &rawMap); err != nil {
		return nil, fmt.Errorf("decode json object: %w", err)
	}

	// 1. OTLP JSON format
	if _, ok := rawMap["resourceSpans"]; ok {
		return ParseOTLPTraces(trimmed)
	}

	// 2. OpenAI / Anthropic LLM Gateway wire request (model + messages)
	if hasAnyKey(rawMap, "model") && hasAnyKey(rawMap, "messages") {
		if msg, ok := parseLLMChatRequest(trimmed); ok {
			return []AgentMessage{msg}, nil
		}
	}

	// 3. Batch envelope { "messages": [...] } without single-message LangGraph/AutoGen/LLM keys
	if msgRaw, hasMsgs := rawMap["messages"]; hasMsgs {
		if _, isLG := rawMap["thread_id"]; !isLG {
			if _, isGraph := rawMap["graph_id"]; !isGraph {
				if _, isSender := rawMap["sender"]; !isSender {
					return DecodePayload(msgRaw)
				}
			}
		}
	}

	// 4. LangGraph state transition / node handoff
	if hasAnyKey(rawMap, "graph_id", "thread_id", "next_node", "langgraph_node") {
		if msg, ok := parseLangGraph(trimmed); ok {
			return []AgentMessage{msg}, nil
		}
	}

	// 5. CrewAI task delegation
	if hasAnyKey(rawMap, "crew_id", "coworker", "crew_task", "delegated_by") {
		if msg, ok := parseCrewAI(trimmed); ok {
			return []AgentMessage{msg}, nil
		}
	}

	// 6. OpenAI Swarm tool-call handoff
	if hasAnyKey(rawMap, "target_agent", "transfer_to", "tool_calls") && hasAnyKey(rawMap, "sender", "agent") {
		if msg, ok := parseOpenAISwarm(trimmed); ok {
			return []AgentMessage{msg}, nil
		}
	}

	// 7. AutoGen GroupChat / ConversableAgent message
	if hasAnyKey(rawMap, "sender", "recipient", "chat_id") {
		if msg, ok := parseAutoGen(trimmed); ok {
			return []AgentMessage{msg}, nil
		}
	}

	// 8. Canonical AgentMessage fallback
	var msg AgentMessage
	if err := json.Unmarshal(trimmed, &msg); err != nil {
		return nil, fmt.Errorf("decode canonical agent message: %w", err)
	}
	if msg.SourceAgent == "" && msg.TargetAgent == "" && msg.Content == "" {
		return nil, fmt.Errorf("unrecognized payload: missing source_agent, target_agent, or content")
	}
	msg.Normalize()
	return []AgentMessage{msg}, nil
}

func hasAnyKey(m map[string]json.RawMessage, keys ...string) bool {
	for _, k := range keys {
		if _, ok := m[k]; ok {
			return true
		}
	}
	return false
}

type langGraphPayload struct {
	ID            string            `json:"id"`
	ThreadID      string            `json:"thread_id"`
	GraphID       string            `json:"graph_id"`
	ParentID      string            `json:"parent_id"`
	TaskID        string            `json:"task_id"`
	Node          string            `json:"node"`
	LangGraphNode string            `json:"langgraph_node"`
	Next          string            `json:"next"`
	NextNode      string            `json:"next_node"`
	Content       string            `json:"content"`
	RootQuery     string            `json:"root_query"`
	State         string            `json:"state"`
	WaitingFor    string            `json:"waiting_for"`
	Model         string            `json:"model"`
	InputTokens   int               `json:"input_tokens"`
	OutputTokens  int               `json:"output_tokens"`
	LatencyMS     float64           `json:"latency_ms"`
	Timestamp     time.Time         `json:"timestamp"`
	Metadata      map[string]string `json:"metadata"`
	Messages      []struct {
		Role    string `json:"role"`
		Name    string `json:"name"`
		Content string `json:"content"`
	} `json:"messages"`
}

func parseLangGraph(raw []byte) (AgentMessage, bool) {
	var p langGraphPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return AgentMessage{}, false
	}
	src := firstNonEmpty(p.Node, p.LangGraphNode, "langgraph-node")
	dst := firstNonEmpty(p.NextNode, p.Next, "supervisor")
	content := p.Content
	if content == "" && len(p.Messages) > 0 {
		last := p.Messages[len(p.Messages)-1]
		content = last.Content
		if src == "langgraph-node" && last.Name != "" {
			src = last.Name
		}
	}
	msg := AgentMessage{
		ID:           p.ID,
		TraceID:      firstNonEmpty(p.ThreadID, p.GraphID),
		ParentID:     p.ParentID,
		TaskID:       p.TaskID,
		SourceAgent:  src,
		TargetAgent:  dst,
		Content:      content,
		RootQuery:    p.RootQuery,
		State:        TaskState(strings.ToUpper(p.State)),
		WaitingFor:   p.WaitingFor,
		Framework:    FrameworkLangGraph,
		Model:        p.Model,
		InputTokens:  p.InputTokens,
		OutputTokens: p.OutputTokens,
		LatencyMS:    p.LatencyMS,
		Timestamp:    p.Timestamp,
		Metadata:     p.Metadata,
	}
	msg.Normalize()
	return msg, true
}

type crewAIPayload struct {
	ID           string            `json:"id"`
	CrewID       string            `json:"crew_id"`
	TraceID      string            `json:"trace_id"`
	ParentID     string            `json:"parent_id"`
	TaskID       string            `json:"task_id"`
	Agent        string            `json:"agent"`
	DelegatedBy  string            `json:"delegated_by"`
	Coworker     string            `json:"coworker"`
	Task         string            `json:"task"`
	CrewTask     string            `json:"crew_task"`
	Result       string            `json:"result"`
	Context      string            `json:"context"`
	RootQuery    string            `json:"root_query"`
	State        string            `json:"state"`
	WaitingFor   string            `json:"waiting_for"`
	Model        string            `json:"model"`
	InputTokens  int               `json:"input_tokens"`
	OutputTokens int               `json:"output_tokens"`
	LatencyMS    float64           `json:"latency_ms"`
	Timestamp    time.Time         `json:"timestamp"`
	Metadata     map[string]string `json:"metadata"`
}

func parseCrewAI(raw []byte) (AgentMessage, bool) {
	var p crewAIPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return AgentMessage{}, false
	}
	src := firstNonEmpty(p.DelegatedBy, p.Agent, "crew-agent")
	dst := firstNonEmpty(p.Coworker, p.Agent, "crew-coworker")
	content := firstNonEmpty(p.Result, p.Task, p.CrewTask, p.Context)
	msg := AgentMessage{
		ID:           p.ID,
		TraceID:      firstNonEmpty(p.TraceID, p.CrewID),
		ParentID:     p.ParentID,
		TaskID:       p.TaskID,
		SourceAgent:  src,
		TargetAgent:  dst,
		Content:      content,
		RootQuery:    p.RootQuery,
		State:        TaskState(strings.ToUpper(p.State)),
		WaitingFor:   p.WaitingFor,
		Framework:    FrameworkCrewAI,
		Model:        p.Model,
		InputTokens:  p.InputTokens,
		OutputTokens: p.OutputTokens,
		LatencyMS:    p.LatencyMS,
		Timestamp:    p.Timestamp,
		Metadata:     p.Metadata,
	}
	msg.Normalize()
	return msg, true
}

type autoGenPayload struct {
	ID           string            `json:"id"`
	ChatID       string            `json:"chat_id"`
	TraceID      string            `json:"trace_id"`
	ParentID     string            `json:"parent_id"`
	TaskID       string            `json:"task_id"`
	Sender       string            `json:"sender"`
	Recipient    string            `json:"recipient"`
	Content      string            `json:"content"`
	RootQuery    string            `json:"root_query"`
	State        string            `json:"state"`
	WaitingFor   string            `json:"waiting_for"`
	Model        string            `json:"model"`
	InputTokens  int               `json:"input_tokens"`
	OutputTokens int               `json:"output_tokens"`
	LatencyMS    float64           `json:"latency_ms"`
	Timestamp    time.Time         `json:"timestamp"`
	Metadata     map[string]string `json:"metadata"`
}

func parseAutoGen(raw []byte) (AgentMessage, bool) {
	var p autoGenPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return AgentMessage{}, false
	}
	msg := AgentMessage{
		ID:           p.ID,
		TraceID:      firstNonEmpty(p.TraceID, p.ChatID),
		ParentID:     p.ParentID,
		TaskID:       p.TaskID,
		SourceAgent:  p.Sender,
		TargetAgent:  p.Recipient,
		Content:      p.Content,
		RootQuery:    p.RootQuery,
		State:        TaskState(strings.ToUpper(p.State)),
		WaitingFor:   p.WaitingFor,
		Framework:    FrameworkAutoGen,
		Model:        p.Model,
		InputTokens:  p.InputTokens,
		OutputTokens: p.OutputTokens,
		LatencyMS:    p.LatencyMS,
		Timestamp:    p.Timestamp,
		Metadata:     p.Metadata,
	}
	msg.Normalize()
	return msg, true
}

type openAISwarmPayload struct {
	ID           string            `json:"id"`
	TraceID      string            `json:"trace_id"`
	ParentID     string            `json:"parent_id"`
	TaskID       string            `json:"task_id"`
	Sender       string            `json:"sender"`
	Agent        string            `json:"agent"`
	TargetAgent  string            `json:"target_agent"`
	TransferTo   string            `json:"transfer_to"`
	Content      string            `json:"content"`
	RootQuery    string            `json:"root_query"`
	State        string            `json:"state"`
	WaitingFor   string            `json:"waiting_for"`
	Model        string            `json:"model"`
	InputTokens  int               `json:"input_tokens"`
	OutputTokens int               `json:"output_tokens"`
	LatencyMS    float64           `json:"latency_ms"`
	Timestamp    time.Time         `json:"timestamp"`
	Metadata     map[string]string `json:"metadata"`
	ToolCalls    []struct {
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	} `json:"tool_calls"`
}

func parseOpenAISwarm(raw []byte) (AgentMessage, bool) {
	var p openAISwarmPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return AgentMessage{}, false
	}
	src := firstNonEmpty(p.Sender, p.Agent)
	dst := firstNonEmpty(p.TargetAgent, p.TransferTo)
	content := p.Content
	var toolName, toolArgs string
	for _, tc := range p.ToolCalls {
		if strings.HasPrefix(tc.Function.Name, "transfer_to_") && dst == "" {
			dst = strings.TrimPrefix(tc.Function.Name, "transfer_to_")
		}
		if toolName == "" && tc.Function.Name != "" {
			toolName = tc.Function.Name
			toolArgs = tc.Function.Arguments
		}
		if content == "" && tc.Function.Arguments != "" {
			content = tc.Function.Arguments
		}
	}
	msg := AgentMessage{
		ID:           p.ID,
		TraceID:      p.TraceID,
		ParentID:     p.ParentID,
		TaskID:       p.TaskID,
		SourceAgent:  src,
		TargetAgent:  dst,
		Content:      content,
		ToolName:     toolName,
		ToolArgs:     toolArgs,
		RootQuery:    p.RootQuery,
		State:        TaskState(strings.ToUpper(p.State)),
		WaitingFor:   p.WaitingFor,
		Framework:    FrameworkOpenAISwarm,
		Model:        p.Model,
		InputTokens:  p.InputTokens,
		OutputTokens: p.OutputTokens,
		LatencyMS:    p.LatencyMS,
		Timestamp:    p.Timestamp,
		Metadata:     p.Metadata,
	}
	msg.Normalize()
	return msg, true
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

type llmChatMessage struct {
	Role      string `json:"role"`
	Name      string `json:"name"`
	Content   any    `json:"content"`
	ToolCalls []struct {
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	} `json:"tool_calls"`
}

type llmChatRequest struct {
	Model    string           `json:"model"`
	System   string           `json:"system"`
	Messages []llmChatMessage `json:"messages"`
	Metadata map[string]any   `json:"metadata"`
}

func parseLLMChatRequest(raw []byte) (AgentMessage, bool) {
	var req llmChatRequest
	if err := json.Unmarshal(raw, &req); err != nil || len(req.Messages) == 0 {
		return AgentMessage{}, false
	}
	var rootQuery string
	for _, m := range req.Messages {
		if m.Role == "user" {
			rootQuery = extractContentString(m.Content)
			if rootQuery != "" {
				break
			}
		}
	}
	last := req.Messages[len(req.Messages)-1]
	content := extractContentString(last.Content)
	src := firstNonEmpty(last.Name, last.Role, "llm-agent")
	dst := req.Model
	var toolName, toolArgs string
	for _, tc := range last.ToolCalls {
		if tc.Function.Name != "" {
			toolName = tc.Function.Name
			toolArgs = tc.Function.Arguments
			if strings.HasPrefix(toolName, "transfer_to_") {
				dst = strings.TrimPrefix(toolName, "transfer_to_")
			}
			if content == "" {
				content = toolName + "(" + toolArgs + ")"
			}
			break
		}
	}
	msg := AgentMessage{
		SourceAgent: src,
		TargetAgent: dst,
		Content:     content,
		ToolName:    toolName,
		ToolArgs:    toolArgs,
		RootQuery:   rootQuery,
		Framework:   FrameworkLLMProxy,
		Model:       req.Model,
	}
	msg.Normalize()
	return msg, true
}

func extractContentString(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case []any:
		var parts []string
		for _, item := range val {
			if m, ok := item.(map[string]any); ok {
				if txt, ok := m["text"].(string); ok && txt != "" {
					parts = append(parts, txt)
				}
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}
