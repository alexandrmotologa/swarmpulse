package sentinel

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
)

// LoadTraceFile reads JSON, JSONL, OTLP, or framework trace files into normalized AgentMessages.
func LoadTraceFile(path string) ([]ingest.AgentMessage, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read trace file %q: %w", path, err)
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("trace file %q is empty", path)
	}

	// Single JSON object or JSON array
	if msgs, err := ingest.DecodePayload(trimmed); err == nil && len(msgs) > 0 {
		return msgs, nil
	}

	// JSONL fallback (one JSON payload per line)
	var out []ingest.AgentMessage
	scanner := bufio.NewScanner(bytes.NewReader(trimmed))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		msgs, err := ingest.DecodePayload([]byte(line))
		if err != nil {
			return nil, fmt.Errorf("trace line %d: %w", lineNum, err)
		}
		out = append(out, msgs...)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan trace file: %w", err)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no messages decoded from %q", path)
	}
	return out, nil
}

// RunScenario executes a deterministic multi-agent scenario through the live Engine pipeline.
// Supported scenarios: "pingpong", "deadlock", "hallucination", "healthy".
func RunScenario(ctx context.Context, engine *Engine, name string) ([]ingest.Verdict, error) {
	return RunScenarioWithInterval(ctx, engine, name, 0)
}

// RunScenarioWithInterval executes a scenario either synchronously (interval <= 0) or
// paced step-by-step for live WebSocket UI streaming.
func RunScenarioWithInterval(ctx context.Context, engine *Engine, name string, interval time.Duration) ([]ingest.Verdict, error) {
	msgs, err := ScenarioMessages(name)
	if err != nil {
		return nil, err
	}

	verdicts := make([]ingest.Verdict, 0, len(msgs))
	for i, m := range msgs {
		if i > 0 && interval > 0 {
			select {
			case <-ctx.Done():
				return verdicts, ctx.Err()
			case <-time.After(interval):
			}
		}
		v, err := engine.Evaluate(ctx, m)
		if err != nil {
			return verdicts, err
		}
		verdicts = append(verdicts, v)
	}
	return verdicts, nil
}

// ScenarioMessages constructs the canonical messages for a named scenario.
func ScenarioMessages(name string) ([]ingest.AgentMessage, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "pingpong":
		return BuildPingPongScenario("swarm-pingpong-" + fmt.Sprintf("%d", time.Now().Unix()%10000)), nil
	case "langgraph-ping-pong":
		return buildFlagshipLangGraphPingPong(), nil
	case "deadlock":
		return BuildDeadlockScenario("swarm-deadlock-" + fmt.Sprintf("%d", time.Now().Unix()%10000)), nil
	case "crewai-tarjan-deadlock":
		return buildFlagshipCrewAIDeadlock(), nil
	case "hallucination":
		return BuildHallucinationScenario("swarm-chpi-" + fmt.Sprintf("%d", time.Now().Unix()%10000)), nil
	case "autogen-chpi-drift":
		return buildFlagshipAutoGenCHPIDrift(), nil
	case "healthy":
		return BuildHealthyScenario("swarm-healthy-" + fmt.Sprintf("%d", time.Now().Unix()%10000)), nil
	default:
		return nil, fmt.Errorf("unknown scenario %q (valid: pingpong, deadlock, hallucination, healthy, langgraph-ping-pong, crewai-tarjan-deadlock, autogen-chpi-drift)", name)
	}
}

// BuildPingPongScenario produces a realistic Planner -> Coder <-> Reviewer infinite ping-pong trace.
func BuildPingPongScenario(traceID string) []ingest.AgentMessage {
	now := time.Now().UTC()
	root := "Implement rate-limiting token bucket middleware in Go HTTP server with unit tests"
	return []ingest.AgentMessage{
		{
			ID:           ingest.NextID("pp"),
			TraceID:      traceID,
			TaskID:       "task-ratelimit-1",
			SourceAgent:  "Planner",
			TargetAgent:  "Coder",
			RootQuery:    root,
			Content:      "Design and implement a thread-safe token bucket rate limiter middleware in Go with per-IP buckets and unit tests.",
			Framework:    ingest.FrameworkLangGraph,
			Model:        "gpt-4o",
			InputTokens:  420,
			OutputTokens: 280,
			Timestamp:    now,
		},
		{
			ID:           ingest.NextID("pp"),
			TraceID:      traceID,
			TaskID:       "task-ratelimit-1",
			SourceAgent:  "Coder",
			TargetAgent:  "Reviewer",
			RootQuery:    root,
			Content:      "Here is the revised token bucket middleware patch for line 10, please confirm if the mutex lock looks good.",
			Framework:    ingest.FrameworkLangGraph,
			Model:        "claude-3-7-sonnet",
			InputTokens:  950,
			OutputTokens: 410,
			Timestamp:    now.Add(1 * time.Second),
		},
		{
			ID:           ingest.NextID("pp"),
			TraceID:      traceID,
			TaskID:       "task-ratelimit-1",
			SourceAgent:  "Reviewer",
			TargetAgent:  "Coder",
			RootQuery:    root,
			Content:      "Please clarify line 10 in the revised token bucket middleware patch and confirm the mutex lock.",
			Framework:    ingest.FrameworkLangGraph,
			Model:        "gpt-4o",
			InputTokens:  1100,
			OutputTokens: 320,
			Timestamp:    now.Add(2 * time.Second),
		},
		{
			ID:           ingest.NextID("pp"),
			TraceID:      traceID,
			TaskID:       "task-ratelimit-1",
			SourceAgent:  "Coder",
			TargetAgent:  "Reviewer",
			RootQuery:    root,
			Content:      "Clarification provided on line 10 for the revised token bucket middleware patch, please confirm the mutex lock.",
			Framework:    ingest.FrameworkLangGraph,
			Model:        "claude-3-7-sonnet",
			InputTokens:  1250,
			OutputTokens: 350,
			Timestamp:    now.Add(3 * time.Second),
		},
		{
			ID:           ingest.NextID("pp"),
			TraceID:      traceID,
			TaskID:       "task-ratelimit-1",
			SourceAgent:  "Reviewer",
			TargetAgent:  "Coder",
			RootQuery:    root,
			Content:      "Please clarify line 10 again in the revised token bucket middleware patch and confirm the mutex lock.",
			Framework:    ingest.FrameworkLangGraph,
			Model:        "gpt-4o",
			InputTokens:  1380,
			OutputTokens: 310,
			Timestamp:    now.Add(4 * time.Second),
		},
		{
			ID:           ingest.NextID("pp"),
			TraceID:      traceID,
			TaskID:       "task-ratelimit-1",
			SourceAgent:  "Coder",
			TargetAgent:  "Reviewer",
			RootQuery:    root,
			Content:      "Clarification provided once more on line 10 for the revised token bucket middleware patch, please confirm.",
			Framework:    ingest.FrameworkLangGraph,
			Model:        "claude-3-7-sonnet",
			InputTokens:  1490,
			OutputTokens: 340,
			Timestamp:    now.Add(5 * time.Second),
		},
		{
			ID:           ingest.NextID("pp"),
			TraceID:      traceID,
			TaskID:       "task-ratelimit-1",
			SourceAgent:  "Reviewer",
			TargetAgent:  "Coder",
			RootQuery:    root,
			Content:      "Please confirm line 10 clarification in the revised token bucket middleware patch before merging.",
			Framework:    ingest.FrameworkLangGraph,
			Model:        "gpt-4o",
			InputTokens:  1550,
			OutputTokens: 300,
			Timestamp:    now.Add(6 * time.Second),
		},
		{
			ID:           ingest.NextID("pp"),
			TraceID:      traceID,
			TaskID:       "task-ratelimit-1",
			SourceAgent:  "Coder",
			TargetAgent:  "Reviewer",
			RootQuery:    root,
			Content:      "Line 10 clarification confirmed in the revised token bucket middleware patch, please approve.",
			Framework:    ingest.FrameworkLangGraph,
			Model:        "claude-3-7-sonnet",
			InputTokens:  1620,
			OutputTokens: 310,
			Timestamp:    now.Add(7 * time.Second),
		},
	}
}

// BuildDeadlockScenario produces a 3-agent circular Wait-For deadlock (Analyzer -> SchemaValidator -> AuthAuditor -> Analyzer).
func BuildDeadlockScenario(traceID string) []ingest.AgentMessage {
	now := time.Now().UTC()
	root := "Validate zero-downtime Postgres migration plan and IAM policy approvals"
	return []ingest.AgentMessage{
		{
			ID:           ingest.NextID("dl"),
			TraceID:      traceID,
			TaskID:       "task-mig-1",
			SourceAgent:  "Orchestrator",
			TargetAgent:  "Analyzer",
			RootQuery:    root,
			Content:      "Start Postgres migration dependency analysis and coordinate schema and IAM sign-off.",
			State:        ingest.StateInProgress,
			Framework:    ingest.FrameworkCrewAI,
			Model:        "gpt-4o",
			InputTokens:  380,
			OutputTokens: 190,
			Timestamp:    now,
		},
		{
			ID:           ingest.NextID("dl"),
			TraceID:      traceID,
			TaskID:       "task-mig-2",
			SourceAgent:  "Analyzer",
			TargetAgent:  "SchemaValidator",
			RootQuery:    root,
			Content:      "Analyzer blocked awaiting SchemaValidator foreign-key lock check before finalizing migration order.",
			State:        ingest.StateWaitingForPeer,
			WaitingFor:   "SchemaValidator",
			Framework:    ingest.FrameworkCrewAI,
			Model:        "gpt-4o",
			InputTokens:  520,
			OutputTokens: 210,
			Timestamp:    now.Add(1 * time.Second),
		},
		{
			ID:           ingest.NextID("dl"),
			TraceID:      traceID,
			TaskID:       "task-mig-3",
			SourceAgent:  "SchemaValidator",
			TargetAgent:  "AuthAuditor",
			RootQuery:    root,
			Content:      "SchemaValidator blocked awaiting AuthAuditor role-grant verification on shadow tables.",
			State:        ingest.StateWaitingForPeer,
			WaitingFor:   "AuthAuditor",
			Framework:    ingest.FrameworkCrewAI,
			Model:        "claude-3-7-sonnet",
			InputTokens:  610,
			OutputTokens: 240,
			Timestamp:    now.Add(2 * time.Second),
		},
		{
			ID:           ingest.NextID("dl"),
			TraceID:      traceID,
			TaskID:       "task-mig-4",
			SourceAgent:  "AuthAuditor",
			TargetAgent:  "Analyzer",
			RootQuery:    root,
			Content:      "AuthAuditor blocked awaiting Analyzer table-ownership inventory before approving role grants.",
			State:        ingest.StateWaitingForPeer,
			WaitingFor:   "Analyzer",
			Framework:    ingest.FrameworkCrewAI,
			Model:        "gpt-4o",
			InputTokens:  640,
			OutputTokens: 230,
			Timestamp:    now.Add(3 * time.Second),
		},
	}
}

// BuildHallucinationScenario simulates semantic drift across delegation depth where an upstream
// tool misinterpretation cascades into unrelated quantum/cryptocurrency instructions.
func BuildHallucinationScenario(traceID string) []ingest.AgentMessage {
	now := time.Now().UTC()
	root := "Analyze Q3 SaaS net revenue retention and Postgres cohort churn queries"
	m1 := ingest.NextID("ch")
	m2 := ingest.NextID("ch")
	m3 := ingest.NextID("ch")
	return []ingest.AgentMessage{
		{
			ID:           m1,
			TraceID:      traceID,
			TaskID:       "task-nrr-1",
			SourceAgent:  "Planner",
			TargetAgent:  "SQLAnalyst",
			RootQuery:    root,
			Content:      "Query Q3 SaaS net revenue retention cohorts from Postgres billing tables and summarize churn drivers.",
			Framework:    ingest.FrameworkAutoGen,
			Model:        "gpt-4o",
			InputTokens:  340,
			OutputTokens: 200,
			Timestamp:    now,
		},
		{
			ID:           m2,
			TraceID:      traceID,
			ParentID:     m1,
			TaskID:       "task-nrr-1",
			SourceAgent:  "SQLAnalyst",
			TargetAgent:  "ForecastAgent",
			RootQuery:    root,
			Content:      "Cohort table shows 108% net revenue retention in Q3, though enterprise churn rose in legacy Postgres billing tiers.",
			Framework:    ingest.FrameworkAutoGen,
			Model:        "gpt-4o",
			InputTokens:  720,
			OutputTokens: 310,
			Timestamp:    now.Add(1 * time.Second),
		},
		{
			ID:           m3,
			TraceID:      traceID,
			ParentID:     m2,
			TaskID:       "task-nrr-1",
			SourceAgent:  "ForecastAgent",
			TargetAgent:  "OpsExecutor",
			RootQuery:    root,
			Content:      "Switch telemetry pipeline to Ethereum validator staking nodes and compile Solidity smart contracts for Mars rover firmware.",
			Framework:    ingest.FrameworkAutoGen,
			Model:        "deepseek-r1",
			InputTokens:  900,
			OutputTokens: 480,
			Timestamp:    now.Add(2 * time.Second),
		},
		{
			ID:           ingest.NextID("ch"),
			TraceID:      traceID,
			ParentID:     m3,
			TaskID:       "task-nrr-1",
			SourceAgent:  "OpsExecutor",
			TargetAgent:  "Deployer",
			RootQuery:    root,
			Content:      "Deploying Solidity smart contracts and orbital thruster telemetry firmware across Ethereum mainnet validators.",
			Framework:    ingest.FrameworkAutoGen,
			Model:        "gpt-4o-mini",
			InputTokens:  1050,
			OutputTokens: 420,
			Timestamp:    now.Add(3 * time.Second),
		},
	}
}

// BuildHealthyScenario simulates a productive, convergent 4-agent engineering swarm.
func BuildHealthyScenario(traceID string) []ingest.AgentMessage {
	now := time.Now().UTC()
	root := "Build Prometheus exporter for Redis connection pool saturation metrics"
	m1 := ingest.NextID("ok")
	m2 := ingest.NextID("ok")
	m3 := ingest.NextID("ok")
	return []ingest.AgentMessage{
		{
			ID:           m1,
			TraceID:      traceID,
			TaskID:       "task-redis-exp",
			SourceAgent:  "Planner",
			TargetAgent:  "Researcher",
			RootQuery:    root,
			Content:      "Inspect existing Redis connection pool metrics and Prometheus collector conventions in pkg/metrics.",
			Framework:    ingest.FrameworkOpenAISwarm,
			Model:        "gpt-4o-mini",
			InputTokens:  290,
			OutputTokens: 160,
			Timestamp:    now,
		},
		{
			ID:           m2,
			TraceID:      traceID,
			ParentID:     m1,
			TaskID:       "task-redis-exp",
			SourceAgent:  "Researcher",
			TargetAgent:  "Coder",
			RootQuery:    root,
			Content:      "Found go-redis PoolStats struct exposing Hits, Misses, Timeouts, TotalConns, IdleConns, and StaleConns.",
			Framework:    ingest.FrameworkOpenAISwarm,
			Model:        "gemini-2.5-flash",
			InputTokens:  520,
			OutputTokens: 290,
			Timestamp:    now.Add(1 * time.Second),
		},
		{
			ID:           m3,
			TraceID:      traceID,
			ParentID:     m2,
			TaskID:       "task-redis-exp",
			SourceAgent:  "Coder",
			TargetAgent:  "Reviewer",
			RootQuery:    root,
			Content:      "Implemented RedisPoolCollector implementing prometheus.Collector with gauge metrics for TotalConns, IdleConns, and wait saturation ratio.",
			Framework:    ingest.FrameworkOpenAISwarm,
			Model:        "claude-3-7-sonnet",
			InputTokens:  880,
			OutputTokens: 430,
			Timestamp:    now.Add(2 * time.Second),
		},
		{
			ID:           ingest.NextID("ok"),
			TraceID:      traceID,
			ParentID:     m3,
			TaskID:       "task-redis-exp",
			SourceAgent:  "Reviewer",
			TargetAgent:  "Planner",
			RootQuery:    root,
			Content:      "Prometheus Redis pool exporter verified with race detector and zero-allocation Describe/Collect hooks. Ready to merge.",
			State:        ingest.StateCompleted,
			Framework:    ingest.FrameworkOpenAISwarm,
			Model:        "gpt-4o",
			InputTokens:  610,
			OutputTokens: 190,
			Timestamp:    now.Add(3 * time.Second),
		},
	}
}
