package test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alexandrmotologa/swarmpulse/pkg/config"
	"github.com/alexandrmotologa/swarmpulse/pkg/dag"
	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
	"github.com/alexandrmotologa/swarmpulse/pkg/sentinel"
)

func TestVectorClockCausality(t *testing.T) {
	vc := dag.NewVectorClockManager()
	c1 := vc.Tick("t1", "Planner", "Coder", nil)
	c2 := vc.Tick("t1", "Coder", "Reviewer", c1)

	if rel := dag.Compare(c1, c2); rel != dag.RelationBefore {
		t.Fatalf("expected c1 happens-before c2, got %s (%v vs %v)", rel, c1, c2)
	}

	// Independent concurrent events on separate branches
	vc2 := dag.NewVectorClockManager()
	a := vc2.Tick("t2", "AgentA", "Target", nil)
	b := vc2.Tick("t3", "AgentB", "Target", nil)
	if rel := dag.Compare(a, b); rel != dag.RelationConcurrent {
		t.Fatalf("expected concurrent relation, got %s", rel)
	}
}

func TestTarjanDeadlockDetection(t *testing.T) {
	// 3-agent circular Wait-For cycle + 1 non-cyclic edge
	adj := map[string][]string{
		"Analyzer":        {"SchemaValidator"},
		"SchemaValidator": {"AuthAuditor"},
		"AuthAuditor":     {"Analyzer"},
		"Orchestrator":    {"Analyzer"},
	}
	cycles := sentinel.DetectDeadlocks(adj)
	if len(cycles) != 1 {
		t.Fatalf("expected 1 SCC deadlock cycle, got %d (%v)", len(cycles), cycles)
	}
	expected := []string{"Analyzer", "AuthAuditor", "SchemaValidator"}
	for i, name := range expected {
		if cycles[0][i] != name {
			t.Fatalf("expected cycle %v, got %v", expected, cycles[0])
		}
	}

	// Acyclic graph must return zero cycles
	acyclic := map[string][]string{
		"Planner": {"Coder"},
		"Coder":   {"Reviewer"},
	}
	if got := sentinel.DetectDeadlocks(acyclic); len(got) != 0 {
		t.Fatalf("expected 0 cycles on DAG, got %v", got)
	}
}

func TestPingPongLoopDetectionAndArbitrationBreak(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Sentinel.CircuitBreakerMode = config.ModeArbitrate
	cfg.Sentinel.ArbitrationGraceTurns = 1
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	verdicts, err := sentinel.RunScenario(context.Background(), engine, "pingpong")
	if err != nil {
		t.Fatalf("RunScenario failed: %v", err)
	}

	var loopDetected, arbitrated, killed bool
	for i, v := range verdicts {
		t.Logf("turn %d: action=%s allowed=%v novelty=%.4f chpi=%.3f loop=%v chpiFlag=%v",
			i, v.Action, v.Allowed, v.NoveltyDelta, v.CHPI, v.LoopDetected, v.HallucinationFlag)
		if v.LoopDetected {
			loopDetected = true
		}
		if v.Action == "arbitrate" && v.InjectedPrompt != "" {
			arbitrated = true
		}
		if v.Action == "kill" && !v.Allowed {
			killed = true
		}
	}

	if !loopDetected {
		t.Fatal("expected ping-pong loop to be detected")
	}
	if !arbitrated {
		t.Fatal("expected supervisory arbitration prompt to be injected")
	}
	if !killed {
		t.Fatal("expected escalation to hard-kill after ignored arbitration")
	}
}

func TestDeadlockScenarioDetection(t *testing.T) {
	cfg := config.DefaultConfig()
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	verdicts, err := sentinel.RunScenario(context.Background(), engine, "deadlock")
	if err != nil {
		t.Fatalf("RunScenario deadlock failed: %v", err)
	}

	last := verdicts[len(verdicts)-1]
	if !last.DeadlockDetected {
		t.Fatalf("expected deadlock detected on final circular wait, got %+v", last)
	}
	if len(last.DeadlockCycle) != 3 {
		t.Fatalf("expected 3-agent cycle, got %v", last.DeadlockCycle)
	}
}

func TestHallucinationCascadeCHPI(t *testing.T) {
	cfg := config.DefaultConfig()
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	verdicts, err := sentinel.RunScenario(context.Background(), engine, "hallucination")
	if err != nil {
		t.Fatalf("RunScenario hallucination failed: %v", err)
	}

	var flagged bool
	for i, v := range verdicts {
		t.Logf("chpi step %d: chpi=%.3f delta=%.3f flag=%v", i, v.CHPI, v.CHPIDelta, v.HallucinationFlag)
		if v.HallucinationFlag {
			flagged = true
		}
	}
	if !flagged {
		t.Fatal("expected CHPI hallucination drift to be flagged")
	}
}

func TestHealthySwarmDoesNotFalsePositive(t *testing.T) {
	cfg := config.DefaultConfig()
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	verdicts, err := sentinel.RunScenario(context.Background(), engine, "healthy")
	if err != nil {
		t.Fatalf("RunScenario healthy failed: %v", err)
	}

	for i, v := range verdicts {
		t.Logf("healthy step %d: action=%s novelty=%.4f chpi=%.3f loop=%v deadlock=%v chpiFlag=%v",
			i, v.Action, v.NoveltyDelta, v.CHPI, v.LoopDetected, v.DeadlockDetected, v.HallucinationFlag)
		if !v.Allowed || v.LoopDetected || v.DeadlockDetected || v.HallucinationFlag {
			t.Fatalf("unexpected anomaly on healthy step %d: %+v", i, v)
		}
	}
}

func TestNWayCircularPingPongDetection(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Sentinel.MaxLoopDepth = 4
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	hops := [][2]string{
		{"AgentA", "AgentB"},
		{"AgentB", "AgentC"},
		{"AgentC", "AgentA"},
		{"AgentA", "AgentB"},
		{"AgentB", "AgentC"},
		{"AgentC", "AgentA"},
	}
	var detected bool
	for i, h := range hops {
		v, err := engine.Evaluate(context.Background(), ingest.AgentMessage{
			ID:          fmt.Sprintf("ncyc-%d", i),
			TraceID:     "ncyc-trace",
			SourceAgent: h[0],
			TargetAgent: h[1],
			RootQuery:   "Approve release manifest checksum",
			Content:     "Pending release manifest checksum sign-off from peer agent before deployment.",
			Timestamp:   time.Now().UTC(),
		})
		if err != nil {
			t.Fatalf("evaluate error: %v", err)
		}
		if v.LoopDetected {
			detected = true
		}
	}
	if !detected {
		t.Fatal("expected 3-agent circular ping-pong loop to be detected")
	}
}

func TestRingBufferMemoryCapUnderSustainedLoad(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.MaxEvents = 500
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()
	ctx := context.Background()

	for i := 0; i < 3000; i++ {
		_, err := engine.Evaluate(ctx, ingest.AgentMessage{
			ID:          fmt.Sprintf("ring-%d", i),
			TraceID:     "ring-trace",
			TaskID:      fmt.Sprintf("task-%d", i%50),
			SourceAgent: fmt.Sprintf("A%d", i%5),
			TargetAgent: fmt.Sprintf("A%d", (i+1)%5),
			RootQuery:   "Sustained ring buffer memory cap verification",
			Content:     fmt.Sprintf("Completed shard %d step %d verification.", i, i*17),
			State:       ingest.StateCompleted,
			Timestamp:   time.Now().UTC(),
		})
		if err != nil {
			t.Fatalf("evaluate failed at %d: %v", i, err)
		}
	}

	snap := engine.Snapshot("")
	if len(snap.Edges) > 500 {
		t.Fatalf("expected ring buffer capped at 500 edges, got %d", len(snap.Edges))
	}
	m := engine.MetricsSnapshot()
	rssMB := float64(m.MemoryRSSBytes) / (1024 * 1024)
	heapMB := float64(m.MemoryHeapAllocBytes) / (1024 * 1024)
	t.Logf("3000 msgs evaluated, retained=%d edges, heap=%.2f MB, RSS=%.2f MB (race=%v)", len(snap.Edges), heapMB, rssMB, raceDetectorEnabled)
	if heapMB >= 10.0 {
		t.Fatalf("expected heap < 10 MB, got %.2f MB", heapMB)
	}
	if !raceDetectorEnabled && rssMB >= 20.0 {
		t.Fatalf("expected RSS < 20 MB, got %.2f MB", rssMB)
	}
}

func TestExampleTraceFilesAudit(t *testing.T) {
	cases := []struct {
		file         string
		wantLoop     bool
		wantDeadlock bool
		wantCHPI     bool
	}{
		{"../examples/traces/pingpong_coder_reviewer.json", true, false, false},
		{"../examples/traces/deadlock_circular_handoff.json", false, true, false},
		{"../examples/traces/hallucination_cascade.json", false, false, true},
		{"../examples/traces/healthy_research_swarm.json", false, false, false},
	}

	for _, tc := range cases {
		msgs, err := sentinel.LoadTraceFile(tc.file)
		if err != nil {
			t.Fatalf("LoadTraceFile(%s) failed: %v", tc.file, err)
		}
		cfg := config.DefaultConfig()
		engine := sentinel.NewEngine(cfg)
		for _, m := range msgs {
			if _, err := engine.Evaluate(context.Background(), m); err != nil {
				t.Fatalf("evaluate %s failed: %v", tc.file, err)
			}
		}
		ms := engine.MetricsSnapshot()
		if (ms.LoopsDetected > 0) != tc.wantLoop {
			t.Fatalf("%s: loop mismatch got %d want %v", tc.file, ms.LoopsDetected, tc.wantLoop)
		}
		if (ms.DeadlocksDetected > 0) != tc.wantDeadlock {
			t.Fatalf("%s: deadlock mismatch got %d want %v", tc.file, ms.DeadlocksDetected, tc.wantDeadlock)
		}
		if (ms.HallucinationsDetected > 0) != tc.wantCHPI {
			t.Fatalf("%s: chpi mismatch got %d want %v", tc.file, ms.HallucinationsDetected, tc.wantCHPI)
		}
		engine.Close()
	}
}

func BenchmarkSentinelEvaluate(b *testing.B) {
	cfg := config.DefaultConfig()
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := ingest.AgentMessage{
			ID:           fmt.Sprintf("bench-%d", i),
			TraceID:      "bench-trace",
			TaskID:       fmt.Sprintf("task-%d", i%8),
			SourceAgent:  fmt.Sprintf("agent-%d", i%4),
			TargetAgent:  fmt.Sprintf("agent-%d", (i+1)%4),
			RootQuery:    "Benchmark Go multi-agent sentinel latency under sustained load",
			Content:      fmt.Sprintf("Processed shard %d with checksum %x and latency target met.", i, i*31337),
			InputTokens:  200,
			OutputTokens: 100,
			Timestamp:    time.Now().UTC(),
		}
		if _, err := engine.Evaluate(ctx, msg); err != nil {
			b.Fatal(err)
		}
	}
}
