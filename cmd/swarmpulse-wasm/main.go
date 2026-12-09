//go:build js && wasm

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"syscall/js"

	"github.com/alexandrmotologa/swarmpulse/pkg/config"
	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
	"github.com/alexandrmotologa/swarmpulse/pkg/sentinel"
)

var engine *sentinel.Engine

func buildStatePayload(traceID string, extra map[string]any) string {
	out := map[string]any{
		"snapshot":      engine.Snapshot(traceID),
		"metrics":       engine.MetricsSnapshot(),
		"incidents":     engine.Incidents(),
		"active_breaks": engine.ActiveBreaks(),
		"traces":        engine.Traces(),
		"tasks":         engine.Tasks(),
		"breaker_mode":  engine.BreakerMode(),
	}
	for k, v := range extra {
		out[k] = v
	}
	b, _ := json.Marshal(out)
	return string(b)
}

func newDefaultWasmEngine(mode config.BreakerMode) *sentinel.Engine {
	cfg := config.DefaultConfig()
	cfg.Sentinel.OrphanSweepIntervalSec = 0
	cfg.Policy.CHPIGateAgents = []string{"Deployer", "TerraformAgent"}
	if mode != "" {
		cfg.Sentinel.CircuitBreakerMode = mode
	}
	return sentinel.NewEngine(cfg)
}

func main() {
	engine = newDefaultWasmEngine(config.ModeArbitrate)

	api := map[string]any{
		"init": js.FuncOf(func(_ js.Value, args []js.Value) any {
			cfg := config.DefaultConfig()
			cfg.Sentinel.OrphanSweepIntervalSec = 0
			cfg.Policy.CHPIGateAgents = []string{"Deployer", "TerraformAgent"}
			if len(args) > 0 && args[0].Type() == js.TypeString && strings.TrimSpace(args[0].String()) != "" {
				_ = json.Unmarshal([]byte(args[0].String()), &cfg)
				cfg.Sentinel.OrphanSweepIntervalSec = 0
			}
			if engine != nil {
				engine.Close()
			}
			engine = sentinel.NewEngine(cfg)
			return buildStatePayload("", nil)
		}),
		"evaluate": js.FuncOf(func(_ js.Value, args []js.Value) any {
			if len(args) == 0 || args[0].Type() != js.TypeString {
				return `{"error":"payload JSON string required"}`
			}
			msgs, err := ingest.DecodePayload([]byte(args[0].String()))
			if err != nil {
				b, _ := json.Marshal(map[string]string{"error": err.Error()})
				return string(b)
			}
			verdicts := make([]ingest.Verdict, 0, len(msgs))
			blocked := false
			var blockVerdict ingest.Verdict
			for _, m := range msgs {
				v, evalErr := engine.Evaluate(context.Background(), m)
				if evalErr != nil {
					b, _ := json.Marshal(map[string]string{"error": evalErr.Error()})
					return string(b)
				}
				verdicts = append(verdicts, v)
				if !v.Allowed && !blocked {
					blocked = true
					blockVerdict = v
				}
			}
			return buildStatePayload("", map[string]any{
				"accepted": len(verdicts),
				"blocked":  blocked,
				"verdict":  blockVerdict,
				"verdicts": verdicts,
			})
		}),
		"setMode": js.FuncOf(func(_ js.Value, args []js.Value) any {
			if len(args) > 0 && args[0].Type() == js.TypeString {
				m := config.BreakerMode(strings.ToLower(strings.TrimSpace(args[0].String())))
				switch m {
				case config.ModeMonitor, config.ModeArbitrate, config.ModeKill:
					engine.SetBreakerMode(m)
				}
			}
			b, _ := json.Marshal(map[string]any{"breaker_mode": engine.BreakerMode()})
			return string(b)
		}),
		"trip": js.FuncOf(func(_ js.Value, args []js.Value) any {
			var traceID, src, dst, reason string
			if len(args) > 0 {
				traceID = args[0].String()
			}
			if len(args) > 1 {
				src = args[1].String()
			}
			if len(args) > 2 {
				dst = args[2].String()
			}
			if len(args) > 3 {
				reason = args[3].String()
			}
			if traceID == "" {
				traces := engine.Traces()
				if len(traces) > 0 {
					traceID = traces[len(traces)-1]
				} else {
					traceID = "default-swarm"
				}
			}
			inc := engine.ForceTrip(traceID, src, dst, reason)
			return buildStatePayload("", map[string]any{"incident": inc})
		}),
		"reset": js.FuncOf(func(_ js.Value, args []js.Value) any {
			var traceID, src, dst string
			all := false
			if len(args) > 0 {
				traceID = args[0].String()
			}
			if len(args) > 1 {
				src = args[1].String()
			}
			if len(args) > 2 {
				dst = args[2].String()
			}
			if len(args) > 3 {
				all = args[3].Bool()
			}
			if all {
				engine.ResetAll()
			} else {
				engine.ResetBreaker(traceID, src, dst)
			}
			return buildStatePayload("", nil)
		}),
		"snapshot": js.FuncOf(func(_ js.Value, args []js.Value) any {
			traceID := ""
			if len(args) > 0 && args[0].Type() == js.TypeString {
				traceID = args[0].String()
			}
			return buildStatePayload(traceID, nil)
		}),
		"exportTrace": js.FuncOf(func(_ js.Value, args []js.Value) any {
			traceID := ""
			if len(args) > 0 && args[0].Type() == js.TypeString {
				traceID = args[0].String()
			}
			var buf bytes.Buffer
			_ = engine.ExportTraceJSONL(&buf, traceID)
			return buf.String()
		}),
		"runScenario": js.FuncOf(func(_ js.Value, args []js.Value) any {
			name := "pingpong"
			if len(args) > 0 && args[0].Type() == js.TypeString {
				name = args[0].String()
			}
			verdicts, err := sentinel.RunScenario(context.Background(), engine, name)
			if err != nil {
				b, _ := json.Marshal(map[string]string{"error": err.Error()})
				return string(b)
			}
			return buildStatePayload("", map[string]any{"verdicts": verdicts})
		}),
	}

	js.Global().Set("SwarmPulseWasm", js.ValueOf(api))
	select {}
}
