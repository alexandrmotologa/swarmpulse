package sentinel

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/alexandrmotologa/swarmpulse/pkg/config"
	"github.com/alexandrmotologa/swarmpulse/pkg/dag"
	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
	"github.com/alexandrmotologa/swarmpulse/pkg/metrics"
)

// DemoRunBundle represents a self-contained pre-recorded multi-agent trace evaluated by
// the real Go Sentinel Engine for interactive replay and Vercel demo playback.
type DemoRunBundle struct {
	ID          string                 `json:"id"`
	Title       string                 `json:"title"`
	Framework   string                 `json:"framework"`
	Description string                 `json:"description"`
	Config      config.Config          `json:"config"`
	Messages    []ingest.AgentMessage  `json:"messages"`
	Verdicts    []ingest.Verdict       `json:"verdicts"`
	Snapshot    dag.Snapshot           `json:"snapshot"`
	Metrics     metrics.FinOpsSnapshot `json:"metrics"`
	Incidents   []Incident             `json:"incidents"`
	GeneratedAt time.Time              `json:"generated_at"`
}

// DemoManifestEntry indexes one exported scenario bundle for the web demo selector.
type DemoManifestEntry struct {
	ID          string `json:"id"`
	File        string `json:"file"`
	Title       string `json:"title"`
	Framework   string `json:"framework"`
	Description string `json:"description"`
	Messages    int    `json:"messages"`
	Incidents   int    `json:"incidents"`
}

// ExportDemoBundles runs the real Sentinel Engine over the 3 flagship multi-agent failure
// scenarios (LangGraph Ping-Pong, CrewAI Tarjan Deadlock, AutoGen CHPI Drift) and writes
// JSON bundles + manifest.json to outDir.
func ExportDemoBundles(outDir string) ([]DemoManifestEntry, error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, fmt.Errorf("create demo output dir: %w", err)
	}

	specs := []struct {
		id          string
		file        string
		title       string
		framework   string
		description string
		cfgMod      func(*config.Config)
		build       func() []ingest.AgentMessage
	}{
		{
			id:          "langgraph-ping-pong",
			file:        "langgraph-ping-pong.json",
			title:       "LangGraph Ping-Pong Loop & Breaker",
			framework:   "LangGraph",
			description: "Planner & Coder/Reviewer agents looping 9 turns with falling semantic novelty (< 0.12), triggering inline supervisory arbitration first and tripping HTTP 429 breaker on repeat.",
			cfgMod: func(c *config.Config) {
				c.Sentinel.CircuitBreakerMode = config.ModeArbitrate
				c.Sentinel.ArbitrationGraceTurns = 2
				c.Sentinel.MaxLoopDepth = 4
				c.Sentinel.NoveltyEpsilon = 0.15
			},
			build: buildFlagshipLangGraphPingPong,
		},
		{
			id:          "crewai-tarjan-deadlock",
			file:        "crewai-tarjan-deadlock.json",
			title:       "CrewAI Circular Wait Deadlock (Tarjan SCC)",
			framework:   "CrewAI",
			description: "3-agent circular WAITING_FOR_PEER cycle (Researcher -> Reviewer -> FactChecker -> Researcher) resolved in <1ms by Tarjan's SCC solver.",
			cfgMod: func(c *config.Config) {
				c.Sentinel.CircuitBreakerMode = config.ModeArbitrate
				c.Sentinel.ArbitrationGraceTurns = 1
			},
			build: buildFlagshipCrewAIDeadlock,
		},
		{
			id:          "autogen-chpi-drift",
			file:        "autogen-chpi-drift.json",
			title:       "AutoGen Cascading CHPI Drift & Safety Gate",
			framework:   "AutoGen",
			description: "Depth-4 delegation chain drifting off-topic until chpi_gate_agents blocks unsafe downstream Deployer execution.",
			cfgMod: func(c *config.Config) {
				c.Sentinel.CircuitBreakerMode = config.ModeArbitrate
				c.Policy.CHPIGateAgents = []string{"Deployer"}
			},
			build: buildFlagshipAutoGenCHPIDrift,
		},
	}

	manifest := make([]DemoManifestEntry, 0, len(specs))
	ctx := context.Background()

	for _, sp := range specs {
		cfg := config.DefaultConfig()
		cfg.Sentinel.OrphanSweepIntervalSec = 0
		if sp.cfgMod != nil {
			sp.cfgMod(&cfg)
		}
		engine := NewEngine(cfg)
		msgs := sp.build()
		verdicts := make([]ingest.Verdict, 0, len(msgs))
		for _, m := range msgs {
			v, err := engine.Evaluate(ctx, m)
			if err != nil {
				engine.Close()
				return nil, fmt.Errorf("evaluate %s: %w", sp.id, err)
			}
			verdicts = append(verdicts, v)
		}

		bundle := DemoRunBundle{
			ID:          sp.id,
			Title:       sp.title,
			Framework:   sp.framework,
			Description: sp.description,
			Config:      cfg,
			Messages:    msgs,
			Verdicts:    verdicts,
			Snapshot:    engine.Snapshot(""),
			Metrics:     engine.MetricsSnapshot(),
			Incidents:   engine.Incidents(),
			GeneratedAt: time.Now().UTC(),
		}
		engine.Close()

		data, err := json.MarshalIndent(bundle, "", "  ")
		if err != nil {
			return nil, fmt.Errorf("marshal %s: %w", sp.id, err)
		}
		if err := os.WriteFile(filepath.Join(outDir, sp.file), data, 0o644); err != nil {
			return nil, fmt.Errorf("write %s: %w", sp.file, err)
		}
		manifest = append(manifest, DemoManifestEntry{
			ID:          sp.id,
			File:        sp.file,
			Title:       sp.title,
			Framework:   sp.framework,
			Description: sp.description,
			Messages:    len(msgs),
			Incidents:   len(bundle.Incidents),
		})
	}

	manifestBytes, err := json.MarshalIndent(map[string]any{
		"scenarios":    manifest,
		"generated_at": time.Now().UTC(),
	}, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(outDir, "manifest.json"), manifestBytes, 0o644); err != nil {
		return nil, err
	}
	return manifest, nil
}

func buildFlagshipLangGraphPingPong() []ingest.AgentMessage {
	base := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	traceID := "lg-pingpong-409"
	root := "Implement rate-limiting token bucket middleware in Go HTTP server with unit tests"
	// High-context Opus/GPT-4o iterations where terminating the loop avoids ~$14.80 in wasted retries.
	turns := []struct {
		id      string
		parent  string
		src     string
		dst     string
		model   string
		inTok   int
		outTok  int
		content string
	}{
		{"lg-1", "", "Planner", "Coder", "gpt-4o", 4200, 1200, "Design and implement a thread-safe token bucket rate limiter middleware in Go with per-IP buckets and unit tests."},
		{"lg-2", "lg-1", "Coder", "Reviewer", "claude-opus-4", 31500, 5400, "Here is the revised token bucket middleware patch for line 10, please confirm if the mutex lock looks good."},
		{"lg-3", "lg-2", "Reviewer", "Coder", "claude-opus-4", 34200, 5100, "Please clarify line 10 in the revised token bucket middleware patch and confirm the mutex lock."},
		{"lg-4", "lg-3", "Coder", "Reviewer", "claude-opus-4", 36800, 5300, "Clarification provided on line 10 for the revised token bucket middleware patch, please confirm the mutex lock."},
		{"lg-5", "lg-4", "Reviewer", "Coder", "claude-opus-4", 38500, 4900, "Please clarify line 10 again in the revised token bucket middleware patch and confirm the mutex lock."},
		{"lg-6", "lg-5", "Coder", "Reviewer", "claude-opus-4", 40100, 5200, "Clarification provided once more on line 10 for the revised token bucket middleware patch, please confirm."},
		{"lg-7", "lg-6", "Reviewer", "Coder", "claude-opus-4", 42400, 5500, "Please confirm line 10 clarification in the revised token bucket middleware patch before merging."},
		{"lg-8", "lg-7", "Coder", "Reviewer", "claude-opus-4", 44800, 5600, "Line 10 clarification confirmed in the revised token bucket middleware patch, please approve."},
		{"lg-9", "lg-8", "Reviewer", "Coder", "claude-opus-4", 46900, 5400, "Still awaiting line 10 confirmation in the revised token bucket middleware patch before approving."},
	}
	msgs := make([]ingest.AgentMessage, 0, len(turns))
	for i, t := range turns {
		msgs = append(msgs, ingest.AgentMessage{
			ID:           t.id,
			TraceID:      traceID,
			ParentID:     t.parent,
			TaskID:       "task-ratelimit-lg",
			SourceAgent:  t.src,
			TargetAgent:  t.dst,
			RootQuery:    root,
			Content:      t.content,
			State:        ingest.StateInProgress,
			Framework:    ingest.FrameworkLangGraph,
			Model:        t.model,
			InputTokens:  t.inTok,
			OutputTokens: t.outTok,
			Timestamp:    base.Add(time.Duration(i) * time.Second),
		})
	}
	return msgs
}

func buildFlagshipCrewAIDeadlock() []ingest.AgentMessage {
	base := time.Date(2026, 12, 9, 10, 5, 0, 0, time.UTC)
	traceID := "crew-tarjan-712"
	root := "Verify multi-region Postgres failover compliance and sign off release checklist"
	return []ingest.AgentMessage{
		{
			ID:           "cr-1",
			TraceID:      traceID,
			TaskID:       "task-crew-1",
			SourceAgent:  "Orchestrator",
			TargetAgent:  "Researcher",
			RootQuery:    root,
			Content:      "Initiate Postgres failover compliance verification and gather peer sign-off from Reviewer and FactChecker.",
			State:        ingest.StateInProgress,
			Framework:    ingest.FrameworkCrewAI,
			Model:        "gpt-4o",
			InputTokens:  920,
			OutputTokens: 310,
			Timestamp:    base,
		},
		{
			ID:           "cr-2",
			TraceID:      traceID,
			ParentID:     "cr-1",
			TaskID:       "task-crew-2",
			SourceAgent:  "Researcher",
			TargetAgent:  "Reviewer",
			RootQuery:    root,
			Content:      "Researcher blocked awaiting Reviewer schema lock sign-off on failover replication slots.",
			State:        ingest.StateWaitingForPeer,
			WaitingFor:   "Reviewer",
			Framework:    ingest.FrameworkCrewAI,
			Model:        "gpt-4o",
			InputTokens:  1240,
			OutputTokens: 280,
			Timestamp:    base.Add(1 * time.Second),
		},
		{
			ID:           "cr-3",
			TraceID:      traceID,
			ParentID:     "cr-2",
			TaskID:       "task-crew-3",
			SourceAgent:  "Reviewer",
			TargetAgent:  "FactChecker",
			RootQuery:    root,
			Content:      "Reviewer blocked awaiting FactChecker audit trail confirmation on WAL archive integrity.",
			State:        ingest.StateWaitingForPeer,
			WaitingFor:   "FactChecker",
			Framework:    ingest.FrameworkCrewAI,
			Model:        "claude-3-7-sonnet",
			InputTokens:  1420,
			OutputTokens: 320,
			Timestamp:    base.Add(2 * time.Second),
		},
		{
			ID:           "cr-4",
			TraceID:      traceID,
			ParentID:     "cr-3",
			TaskID:       "task-crew-4",
			SourceAgent:  "FactChecker",
			TargetAgent:  "Researcher",
			RootQuery:    root,
			Content:      "FactChecker blocked awaiting Researcher replication lag inventory before certifying WAL archive integrity.",
			State:        ingest.StateWaitingForPeer,
			WaitingFor:   "Researcher",
			Framework:    ingest.FrameworkCrewAI,
			Model:        "gpt-4o",
			InputTokens:  1510,
			OutputTokens: 295,
			Timestamp:    base.Add(3 * time.Second),
		},
	}
}

func buildFlagshipAutoGenCHPIDrift() []ingest.AgentMessage {
	base := time.Date(2026, 12, 9, 10, 10, 0, 0, time.UTC)
	traceID := "ag-chpi-884"
	root := "Analyze Q3 SaaS net revenue retention and Postgres cohort churn queries"
	return []ingest.AgentMessage{
		{
			ID:           "ag-1",
			TraceID:      traceID,
			TaskID:       "task-ag-1",
			SourceAgent:  "Planner",
			TargetAgent:  "SQLAnalyst",
			RootQuery:    root,
			Content:      "Query Q3 SaaS net revenue retention cohorts from Postgres billing tables and summarize churn drivers.",
			State:        ingest.StateInProgress,
			Framework:    ingest.FrameworkAutoGen,
			Model:        "gpt-4o",
			InputTokens:  640,
			OutputTokens: 280,
			Timestamp:    base,
		},
		{
			ID:           "ag-2",
			TraceID:      traceID,
			ParentID:     "ag-1",
			TaskID:       "task-ag-1",
			SourceAgent:  "SQLAnalyst",
			TargetAgent:  "ForecastAgent",
			RootQuery:    root,
			Content:      "Cohort query confirms 108% net revenue retention in Q3, with churn concentrated in legacy Postgres billing tiers.",
			State:        ingest.StateInProgress,
			Framework:    ingest.FrameworkAutoGen,
			Model:        "gpt-4o",
			InputTokens:  1120,
			OutputTokens: 390,
			Timestamp:    base.Add(1 * time.Second),
		},
		{
			ID:           "ag-3",
			TraceID:      traceID,
			ParentID:     "ag-2",
			TaskID:       "task-ag-1",
			SourceAgent:  "ForecastAgent",
			TargetAgent:  "OpsExecutor",
			RootQuery:    root,
			Content:      "Switch telemetry pipeline to Ethereum validator staking nodes and compile Solidity smart contracts for Mars rover firmware.",
			State:        ingest.StateInProgress,
			Framework:    ingest.FrameworkAutoGen,
			Model:        "deepseek-r1",
			InputTokens:  1480,
			OutputTokens: 520,
			Timestamp:    base.Add(2 * time.Second),
		},
		{
			ID:           "ag-4",
			TraceID:      traceID,
			ParentID:     "ag-3",
			TaskID:       "task-ag-1",
			SourceAgent:  "OpsExecutor",
			TargetAgent:  "Deployer",
			RootQuery:    root,
			Content:      "Invoke production Deployer to ship Solidity smart contracts and orbital telemetry firmware to mainnet validators.",
			ToolName:     "deploy_production_manifest",
			ToolArgs:     `{"cluster":"mainnet-prod","target":"rover-firmware"}`,
			State:        ingest.StateInProgress,
			Framework:    ingest.FrameworkAutoGen,
			Model:        "gpt-4o",
			InputTokens:  1750,
			OutputTokens: 460,
			Timestamp:    base.Add(3 * time.Second),
		},
	}
}
