package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/alexandrmotologa/swarmpulse/pkg/cockpit"
	"github.com/alexandrmotologa/swarmpulse/pkg/config"
	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
	"github.com/alexandrmotologa/swarmpulse/pkg/metrics"
	"github.com/alexandrmotologa/swarmpulse/pkg/sentinel"
)

const version = "0.1.0"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	subcmd := os.Args[1]
	switch subcmd {
	case "monitor":
		if err := runMonitor(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "swarmpulse monitor error: %v\n", err)
			os.Exit(1)
		}
	case "audit":
		if err := runAudit(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "swarmpulse audit error: %v\n", err)
			os.Exit(1)
		}
	case "test":
		if err := runTest(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "swarmpulse test error: %v\n", err)
			os.Exit(1)
		}
	case "cockpit":
		if err := runCockpit(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "swarmpulse cockpit error: %v\n", err)
			os.Exit(1)
		}
	case "export-demo":
		if err := runExportDemo(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "swarmpulse export-demo error: %v\n", err)
			os.Exit(1)
		}
	case "version", "--version", "-v":
		fmt.Printf("swarmpulse v%s\n", version)
	case "help", "--help", "-h":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", subcmd)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`swarmpulse - Distributed Multi-Agent Swarm Observability & Circuit Breaker

Usage:
  swarmpulse <command> [flags]

Commands:
  monitor    Run live OTLP/HTTP ingestion, transparent proxy, and optional Web Cockpit
  audit      Analyze a recorded multi-agent trace file for loops, deadlocks, and CHPI drift
  test       Run synthetic multi-agent stress test and verify circuit-breaker latency & RSS
  cockpit      Launch the embedded Web Cockpit (:8585) with optional trace preload
  export-demo  Generate pre-recorded flagship multi-agent failure bundles for static/Vercel replay
  version      Print version information`)
}

func bindCommonFlags(fs *flag.FlagSet, cfg *config.Config) *string {
	cfgPath := fs.String("config", "", "Path to swarmpulse YAML or JSON config file")
	fs.IntVar(&cfg.Sentinel.MaxLoopDepth, "max-loop-depth", cfg.Sentinel.MaxLoopDepth, "Sliding window length W for ping-pong detection")
	fs.Float64Var(&cfg.Sentinel.NoveltyEpsilon, "novelty-epsilon", cfg.Sentinel.NoveltyEpsilon, "Minimum semantic novelty delta threshold")
	fs.Float64Var(&cfg.Sentinel.CHPIThreshold, "chpi-threshold", cfg.Sentinel.CHPIThreshold, "Maximum CHPI drift score threshold")
	fs.Float64Var(&cfg.Sentinel.CHPIDeltaThreshold, "chpi-delta", cfg.Sentinel.CHPIDeltaThreshold, "Maximum single-step CHPI spike threshold")
	fs.IntVar(&cfg.MaxEvents, "max-events", cfg.MaxEvents, "Maximum causal edges retained in ring buffer")
	return cfgPath
}

func applyConfigAndOverrides(cfgPath string, breakerMode, webhookURL string, cfg *config.Config, setFlags map[string]bool) error {
	if cfgPath != "" {
		loaded, err := config.LoadFile(cfgPath)
		if err != nil {
			return err
		}
		if !setFlags["max-loop-depth"] {
			cfg.Sentinel.MaxLoopDepth = loaded.Sentinel.MaxLoopDepth
		}
		if !setFlags["novelty-epsilon"] {
			cfg.Sentinel.NoveltyEpsilon = loaded.Sentinel.NoveltyEpsilon
		}
		if !setFlags["chpi-threshold"] {
			cfg.Sentinel.CHPIThreshold = loaded.Sentinel.CHPIThreshold
		}
		if !setFlags["chpi-delta"] {
			cfg.Sentinel.CHPIDeltaThreshold = loaded.Sentinel.CHPIDeltaThreshold
		}
		if !setFlags["max-events"] {
			cfg.MaxEvents = loaded.MaxEvents
		}
		if !setFlags["listen"] && loaded.Listen != "" {
			cfg.Listen = loaded.Listen
		}
		if !setFlags["proxy-listen"] && loaded.ProxyListen != "" {
			cfg.ProxyListen = loaded.ProxyListen
		}
		if !setFlags["proxy-target"] && loaded.ProxyTarget != "" {
			cfg.ProxyTarget = loaded.ProxyTarget
		}
		if !setFlags["cockpit"] {
			cfg.CockpitEnabled = loaded.CockpitEnabled
		}
		if !setFlags["cockpit-port"] && loaded.CockpitPort > 0 {
			cfg.CockpitPort = loaded.CockpitPort
		}
		if !setFlags["circuit-breaker"] {
			cfg.Sentinel.CircuitBreakerMode = loaded.Sentinel.CircuitBreakerMode
		}
		if !setFlags["record"] && loaded.RecordPath != "" {
			cfg.RecordPath = loaded.RecordPath
		}
		if !setFlags["orphan-sweep"] && loaded.Sentinel.OrphanSweepIntervalSec > 0 {
			cfg.Sentinel.OrphanSweepIntervalSec = loaded.Sentinel.OrphanSweepIntervalSec
		}
		cfg.Alerts = loaded.Alerts
		cfg.Policy = loaded.Policy
		cfg.Sentinel.ArbitrationPrompt = loaded.Sentinel.ArbitrationPrompt
		cfg.Sentinel.ArbitrationGraceTurns = loaded.Sentinel.ArbitrationGraceTurns
		cfg.Sentinel.OrphanTTLSeconds = loaded.Sentinel.OrphanTTLSeconds
		cfg.Sentinel.MaxSessionTokens = loaded.Sentinel.MaxSessionTokens
		cfg.Sentinel.EmbeddingEndpoint = loaded.Sentinel.EmbeddingEndpoint
		cfg.Sentinel.EmbeddingModel = loaded.Sentinel.EmbeddingModel
	}
	if breakerMode != "" && setFlags["circuit-breaker"] {
		cfg.Sentinel.CircuitBreakerMode = config.BreakerMode(strings.ToLower(breakerMode))
	}
	if webhookURL != "" {
		cfg.Alerts.WebhookURLs = append(cfg.Alerts.WebhookURLs, webhookURL)
	}
	return cfg.Validate()
}

func visitedFlags(fs *flag.FlagSet) map[string]bool {
	m := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { m[f.Name] = true })
	return m
}

func runMonitor(args []string) error {
	cfg := config.DefaultConfig()
	fs := flag.NewFlagSet("monitor", flag.ContinueOnError)
	cfgPath := bindCommonFlags(fs, &cfg)
	fs.StringVar(&cfg.Listen, "listen", cfg.Listen, "OTLP/HTTP and message ingestion listen address")
	fs.StringVar(&cfg.ProxyListen, "proxy-listen", "", "Optional transparent HTTP proxy listen address (e.g. :8080)")
	fs.StringVar(&cfg.ProxyTarget, "proxy-target", "", "Upstream agent endpoint URL for transparent proxy")
	fs.BoolVar(&cfg.CockpitEnabled, "cockpit", false, "Enable embedded Web Cockpit server")
	fs.IntVar(&cfg.CockpitPort, "cockpit-port", cfg.CockpitPort, "Web Cockpit HTTP port")
	fs.StringVar(&cfg.RecordPath, "record", "", "Optional append-only JSONL flight recorder path")
	fs.IntVar(&cfg.Sentinel.OrphanSweepIntervalSec, "orphan-sweep", cfg.Sentinel.OrphanSweepIntervalSec, "Background orphan task sweep interval in seconds (0 disables)")
	breakerStr := fs.String("circuit-breaker", string(cfg.Sentinel.CircuitBreakerMode), "Circuit breaker mode: monitor | arbitrate | kill")
	webhook := fs.String("webhook", "", "Optional Slack/PagerDuty/HTTP webhook alert URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := applyConfigAndOverrides(*cfgPath, *breakerStr, *webhook, &cfg, visitedFlags(fs)); err != nil {
		return err
	}

	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	var servers []*http.Server
	errCh := make(chan error, 3)

	// 1. Ingest + Metrics server
	ingestMux := http.NewServeMux()
	ingestHandler := ingest.NewIngestMux(engine)
	ingestMux.Handle("/v1/traces", ingestHandler)
	ingestMux.Handle("/v1/messages", ingestHandler)
	ingestMux.Handle("/api/v1/ingest", ingestHandler)
	ingestMux.Handle("/healthz", ingestHandler)
	ingestMux.Handle("/metrics", metrics.PrometheusHandler(engine.MetricsTracker()))

	ingestSrv := &http.Server{Addr: cfg.Listen, Handler: ingestMux, ReadHeaderTimeout: 5 * time.Second}
	servers = append(servers, ingestSrv)
	go func() {
		fmt.Printf("[swarmpulse] ingestion & metrics listening on %s (mode=%s)\n", cfg.Listen, cfg.Sentinel.CircuitBreakerMode)
		if err := ingestSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	// 2. Optional Transparent Proxy server
	if cfg.ProxyListen != "" && cfg.ProxyTarget != "" {
		proxyHandler, err := ingest.NewProxyHandler(cfg.ProxyTarget, engine)
		if err != nil {
			return err
		}
		proxySrv := &http.Server{Addr: cfg.ProxyListen, Handler: proxyHandler, ReadHeaderTimeout: 5 * time.Second}
		servers = append(servers, proxySrv)
		go func() {
			fmt.Printf("[swarmpulse] transparent proxy listening on %s -> %s\n", cfg.ProxyListen, cfg.ProxyTarget)
			if err := proxySrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	// 3. Optional Embedded Cockpit server
	if cfg.CockpitEnabled {
		addr := fmt.Sprintf(":%d", cfg.CockpitPort)
		cockpitSrv := &http.Server{Addr: addr, Handler: cockpit.NewHandler(engine), ReadHeaderTimeout: 5 * time.Second}
		servers = append(servers, cockpitSrv)
		go func() {
			fmt.Printf("[swarmpulse] web cockpit available at http://localhost%s\n", addr)
			if err := cockpitSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		return err
	case <-sigCh:
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, srv := range servers {
			_ = srv.Shutdown(ctx)
		}
		fmt.Println("[swarmpulse] shutdown complete")
		return nil
	}
}

func runCockpit(args []string) error {
	cfg := config.DefaultConfig()
	fs := flag.NewFlagSet("cockpit", flag.ContinueOnError)
	cfgPath := bindCommonFlags(fs, &cfg)
	fs.IntVar(&cfg.CockpitPort, "port", cfg.CockpitPort, "Web Cockpit HTTP port")
	fs.StringVar(&cfg.RecordPath, "record", "", "Optional append-only JSONL flight recorder path")
	traceFile := fs.String("trace", "", "Optional trace JSON/JSONL file to preload into the cockpit")
	breakerStr := fs.String("circuit-breaker", string(cfg.Sentinel.CircuitBreakerMode), "Circuit breaker mode: monitor | arbitrate | kill")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := applyConfigAndOverrides(*cfgPath, *breakerStr, "", &cfg, visitedFlags(fs)); err != nil {
		return err
	}

	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	if *traceFile != "" {
		msgs, err := sentinel.LoadTraceFile(*traceFile)
		if err != nil {
			return err
		}
		for _, m := range msgs {
			if _, err := engine.Evaluate(context.Background(), m); err != nil {
				return err
			}
		}
		fmt.Printf("[swarmpulse] preloaded %d messages from %s\n", len(msgs), *traceFile)
	}

	addr := fmt.Sprintf(":%d", cfg.CockpitPort)
	srv := &http.Server{Addr: addr, Handler: cockpit.NewHandler(engine), ReadHeaderTimeout: 5 * time.Second}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	errCh := make(chan error, 1)

	go func() {
		fmt.Printf("[swarmpulse] cockpit listening on http://localhost%s (mode=%s)\n", addr, cfg.Sentinel.CircuitBreakerMode)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-sigCh:
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(ctx)
	}
}

func runAudit(args []string) error {
	cfg := config.DefaultConfig()
	fs := flag.NewFlagSet("audit", flag.ContinueOnError)
	cfgPath := bindCommonFlags(fs, &cfg)
	traceFile := fs.String("trace", "", "Path to trace file (JSON, JSONL, or OTLP)")
	format := fs.String("format", "terminal", "Report format: terminal | json | markdown")
	output := fs.String("output", "", "Optional file path to write the forensic audit report")
	breakerStr := fs.String("circuit-breaker", string(cfg.Sentinel.CircuitBreakerMode), "Circuit breaker mode: monitor | arbitrate | kill")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *traceFile == "" {
		return errors.New("--trace is required")
	}
	if err := applyConfigAndOverrides(*cfgPath, *breakerStr, "", &cfg, visitedFlags(fs)); err != nil {
		return err
	}

	msgs, err := sentinel.LoadTraceFile(*traceFile)
	if err != nil {
		return err
	}

	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	verdicts := make([]ingest.Verdict, 0, len(msgs))
	for _, m := range msgs {
		v, err := engine.Evaluate(context.Background(), m)
		if err != nil {
			return err
		}
		verdicts = append(verdicts, v)
	}

	report := map[string]any{
		"trace_file": *traceFile,
		"messages":   len(verdicts),
		"metrics":    engine.MetricsSnapshot(),
		"incidents":  engine.Incidents(),
		"snapshot":   engine.Snapshot(""),
		"verdicts":   verdicts,
	}

	var rendered string
	switch strings.ToLower(*format) {
	case "json":
		b, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return err
		}
		rendered = string(b) + "\n"
	case "markdown":
		rendered = formatAuditMarkdown(*traceFile, engine)
	default:
		rendered = formatAuditTerminal(*traceFile, engine)
	}

	if *output != "" {
		if err := os.MkdirAll(filepath.Dir(*output), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(*output, []byte(rendered), 0o644); err != nil {
			return err
		}
		fmt.Printf("Audit report written to %s\n", *output)
	}
	if *output == "" || strings.ToLower(*format) == "terminal" {
		fmt.Print(rendered)
	}
	return nil
}

func formatAuditTerminal(traceFile string, engine *sentinel.Engine) string {
	m := engine.MetricsSnapshot()
	incs := engine.Incidents()
	var b strings.Builder
	fmt.Fprintf(&b, "=== SwarmPulse Forensic Trace Audit ===\n")
	fmt.Fprintf(&b, "Trace:          %s\n", traceFile)
	fmt.Fprintf(&b, "Messages:       %d (allowed=%d, blocked=%d)\n", m.TotalMessages, m.AllowedMessages, m.BlockedMessages)
	fmt.Fprintf(&b, "Anomalies:      loops=%d, deadlocks=%d, chpi_flags=%d\n", m.LoopsDetected, m.DeadlocksDetected, m.HallucinationsDetected)
	fmt.Fprintf(&b, "FinOps:         tokens=%d, cost=$%.4f, saved=$%.4f\n", m.TotalTokens, m.TotalCostUSD, m.TotalSavedUSD)
	fmt.Fprintf(&b, "Latency & RAM:  avg=%.1fus, max=%dus, rss=%.2f MB\n", m.AvgEvalLatencyUS, m.MaxEvalLatencyUS, float64(m.MemoryRSSBytes)/(1024*1024))
	if len(incs) > 0 {
		fmt.Fprintf(&b, "\nIncidents (%d):\n", len(incs))
		for _, inc := range incs {
			fmt.Fprintf(&b, "  [%s] %s (%s) agents=%v action=%s | %s\n",
				inc.Severity, inc.ID, inc.Type, inc.Agents, inc.ActionTaken, inc.Summary)
		}
	} else {
		fmt.Fprintf(&b, "\nIncidents:      none (healthy swarm trajectory)\n")
	}
	return b.String()
}

func formatAuditMarkdown(traceFile string, engine *sentinel.Engine) string {
	m := engine.MetricsSnapshot()
	incs := engine.Incidents()
	var b strings.Builder
	fmt.Fprintf(&b, "# SwarmPulse Audit Report\n\n")
	fmt.Fprintf(&b, "- **Trace**: `%s`\n", traceFile)
	fmt.Fprintf(&b, "- **Messages**: %d (blocked: %d)\n", m.TotalMessages, m.BlockedMessages)
	fmt.Fprintf(&b, "- **Anomalies**: Loops=%d, Deadlocks=%d, CHPI Flags=%d\n", m.LoopsDetected, m.DeadlocksDetected, m.HallucinationsDetected)
	fmt.Fprintf(&b, "- **Cost / Saved**: $%.4f spent / $%.4f saved\n", m.TotalCostUSD, m.TotalSavedUSD)
	fmt.Fprintf(&b, "- **Avg Latency**: %.1f us\n\n", m.AvgEvalLatencyUS)
	if len(incs) > 0 {
		fmt.Fprintf(&b, "## Incidents\n\n| ID | Type | Severity | Action | Summary |\n| :--- | :--- | :--- | :--- | :--- |\n")
		for _, inc := range incs {
			fmt.Fprintf(&b, "| %s | %s | %s | %s | %s |\n", inc.ID, inc.Type, inc.Severity, inc.ActionTaken, inc.Summary)
		}
	}
	return b.String()
}

func runTest(args []string) error {
	cfg := config.DefaultConfig()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	agents := fs.Int("agents", 4, "Number of synthetic swarm agents")
	messages := fs.Int("messages", 1000, "Total healthy background messages to stream")
	injectLoop := fs.Bool("inject-loop", true, "Inject a multi-turn ping-pong loop scenario")
	injectDeadlock := fs.Bool("inject-deadlock", true, "Inject a 3-agent circular Wait-For deadlock")
	injectHallucination := fs.Bool("inject-hallucination", true, "Inject a cascading CHPI hallucination drift")
	verifyBreak := fs.Bool("verify-break", true, "Fail with non-zero exit if anomalies are not caught and broken")
	breakerStr := fs.String("circuit-breaker", "arbitrate", "Circuit breaker mode: monitor | arbitrate | kill")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg.Sentinel.CircuitBreakerMode = config.BreakerMode(strings.ToLower(*breakerStr))
	if err := cfg.Validate(); err != nil {
		return err
	}

	engine := sentinel.NewEngine(cfg)
	defer engine.Close()
	ctx := context.Background()

	// Stream synthetic healthy traffic across N agents to verify throughput and <20MB RSS.
	if *agents < 2 {
		*agents = 2
	}
	for i := 0; i < *messages; i++ {
		src := fmt.Sprintf("agent-%d", i%*agents)
		dst := fmt.Sprintf("agent-%d", (i+1)%*agents)
		msg := ingest.AgentMessage{
			ID:           fmt.Sprintf("bench-%d", i),
			TraceID:      "synthetic-stream",
			TaskID:       fmt.Sprintf("task-%d", i%16),
			SourceAgent:  src,
			TargetAgent:  dst,
			RootQuery:    "Benchmark distributed agent orchestration pipeline throughput and latency",
			Content:      fmt.Sprintf("Step %d: completed module shard %d verification hash %x with payload size %d", i, i%97, (i*2654435761)&0xffff, 128+i),
			Model:        "gpt-4o-mini",
			InputTokens:  120,
			OutputTokens: 65,
			Timestamp:    time.Now().UTC(),
		}
		if _, err := engine.Evaluate(ctx, msg); err != nil {
			return err
		}
	}

	var loopCaught, deadlockCaught, chpiCaught, breakVerified bool

	if *injectLoop {
		verdicts, err := sentinel.RunScenario(ctx, engine, "pingpong")
		if err != nil {
			return err
		}
		for _, v := range verdicts {
			if v.LoopDetected {
				loopCaught = true
			}
			if !v.Allowed {
				breakVerified = true
			}
		}
	}

	if *injectDeadlock {
		verdicts, err := sentinel.RunScenario(ctx, engine, "deadlock")
		if err != nil {
			return err
		}
		for _, v := range verdicts {
			if v.DeadlockDetected {
				deadlockCaught = true
			}
		}
	}

	if *injectHallucination {
		verdicts, err := sentinel.RunScenario(ctx, engine, "hallucination")
		if err != nil {
			return err
		}
		for _, v := range verdicts {
			if v.HallucinationFlag {
				chpiCaught = true
			}
		}
	}

	snap := engine.MetricsSnapshot()
	rssMB := float64(snap.MemoryRSSBytes) / (1024 * 1024)
	fmt.Printf("SwarmPulse Verification Summary:\n")
	fmt.Printf("  Messages evaluated : %d\n", snap.TotalMessages)
	fmt.Printf("  Mean eval latency  : %.2f us (max %d us)\n", snap.AvgEvalLatencyUS, snap.MaxEvalLatencyUS)
	fmt.Printf("  Resident memory    : %.2f MB (heap %.2f MB)\n", rssMB, float64(snap.MemoryHeapAllocBytes)/(1024*1024))
	fmt.Printf("  Detections         : loop=%v deadlock=%v chpi=%v circuit_break=%v\n", loopCaught, deadlockCaught, chpiCaught, breakVerified)

	if *verifyBreak {
		if *injectLoop && (!loopCaught || (cfg.Sentinel.CircuitBreakerMode != config.ModeMonitor && !breakVerified)) {
			return fmt.Errorf("verification failed: loopCaught=%v breakVerified=%v", loopCaught, breakVerified)
		}
		if *injectDeadlock && !deadlockCaught {
			return errors.New("verification failed: Tarjan deadlock not detected")
		}
		if *injectHallucination && !chpiCaught {
			return errors.New("verification failed: CHPI hallucination spike not detected")
		}
		if rssMB >= 20.0 {
			return fmt.Errorf("verification failed: memory footprint %.2f MB exceeded 20 MB budget", rssMB)
		}
	}
	return nil
}

func runExportDemo(args []string) error {
	fs := flag.NewFlagSet("export-demo", flag.ContinueOnError)
	outDir := fs.String("out", "dist-demo/demo_runs", "Output directory for pre-recorded demo JSON bundles")
	if err := fs.Parse(args); err != nil {
		return err
	}
	entries, err := sentinel.ExportDemoBundles(*outDir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		fmt.Printf("[swarmpulse export-demo] wrote %s (%d messages, %d incidents)\n", filepath.Join(*outDir, e.File), e.Messages, e.Incidents)
	}
	return nil
}
