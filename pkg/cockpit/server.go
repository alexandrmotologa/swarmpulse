package cockpit

import (
	"context"
	"embed"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"strings"
	"time"

	"github.com/alexandrmotologa/swarmpulse/pkg/config"
	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
	"github.com/alexandrmotologa/swarmpulse/pkg/metrics"
	"github.com/alexandrmotologa/swarmpulse/pkg/sentinel"
)

//go:embed web/*
var webFS embed.FS

// NewHandler creates the HTTP and WebSocket mux for the SwarmPulse Cockpit (:8585).
func NewHandler(engine *sentinel.Engine) http.Handler {
	mux := http.NewServeMux()

	sub, err := fs.Sub(webFS, "web")
	if err != nil {
		panic(err)
	}
	fileServer := http.FileServer(http.FS(sub))

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("/env.json", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"mode": "server"})
	})

	mux.HandleFunc("/metrics", metrics.PrometheusHandler(engine.MetricsTracker()))

	// Expose ingestion endpoints directly on the cockpit port as well for single-port ergonomics.
	ingestMux := ingest.NewIngestMux(engine)
	mux.Handle("/v1/traces", ingestMux)
	mux.Handle("/v1/messages", ingestMux)
	mux.Handle("/api/v1/ingest", ingestMux)

	mux.HandleFunc("/api/snapshot", func(w http.ResponseWriter, r *http.Request) {
		traceID := strings.TrimSpace(r.URL.Query().Get("trace_id"))
		snap := engine.Snapshot(traceID)
		writeJSON(w, http.StatusOK, map[string]any{
			"snapshot":      snap,
			"metrics":       engine.MetricsSnapshot(),
			"incidents":     engine.Incidents(),
			"active_breaks": engine.ActiveBreaks(),
			"traces":        engine.Traces(),
			"tasks":         engine.Tasks(),
			"breaker_mode":  engine.BreakerMode(),
		})
	})

	mux.HandleFunc("/api/breaker/mode", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
			return
		}
		var body struct {
			Mode string `json:"mode"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		m := config.BreakerMode(strings.ToLower(strings.TrimSpace(body.Mode)))
		switch m {
		case config.ModeMonitor, config.ModeArbitrate, config.ModeKill:
			engine.SetBreakerMode(m)
			writeJSON(w, http.StatusOK, map[string]any{"breaker_mode": m})
		default:
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "mode must be monitor, arbitrate, or kill"})
		}
	})

	mux.HandleFunc("/api/breaker/trip", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
			return
		}
		var body struct {
			TraceID string `json:"trace_id"`
			Source  string `json:"source"`
			Target  string `json:"target"`
			Reason  string `json:"reason"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 8192)).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		if body.TraceID == "" {
			traces := engine.Traces()
			if len(traces) > 0 {
				body.TraceID = traces[len(traces)-1]
			} else {
				body.TraceID = "default-swarm"
			}
		}
		inc := engine.ForceTrip(body.TraceID, body.Source, body.Target, body.Reason)
		writeJSON(w, http.StatusOK, map[string]any{"incident": inc})
	})

	mux.HandleFunc("/api/breaker/reset", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
			return
		}
		var body struct {
			TraceID string `json:"trace_id"`
			Source  string `json:"source"`
			Target  string `json:"target"`
			All     bool   `json:"all"`
		}
		_ = json.NewDecoder(io.LimitReader(r.Body, 8192)).Decode(&body)
		if body.All {
			engine.ResetAll()
		} else {
			engine.ResetBreaker(body.TraceID, body.Source, body.Target)
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
	})

	mux.HandleFunc("/api/scenarios/run", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
			return
		}
		var body struct {
			Scenario   string `json:"scenario"`
			Stream     bool   `json:"stream"`
			IntervalMS int    `json:"interval_ms"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		if body.Stream {
			if _, err := sentinel.ScenarioMessages(body.Scenario); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			interval := time.Duration(body.IntervalMS) * time.Millisecond
			if interval <= 0 {
				interval = 320 * time.Millisecond
			}
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				_, _ = sentinel.RunScenarioWithInterval(ctx, engine, body.Scenario, interval)
			}()
			writeJSON(w, http.StatusAccepted, map[string]any{
				"scenario": body.Scenario,
				"streamed": true,
			})
			return
		}
		verdicts, err := sentinel.RunScenario(r.Context(), engine, body.Scenario)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"scenario": body.Scenario,
			"count":    len(verdicts),
			"verdicts": verdicts,
		})
	})

	mux.HandleFunc("/api/export/trace", func(w http.ResponseWriter, r *http.Request) {
		traceID := strings.TrimSpace(r.URL.Query().Get("trace_id"))
		filename := "swarmpulse_trace.jsonl"
		if traceID != "" {
			filename = traceID + ".jsonl"
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Content-Disposition", "attachment; filename=\""+filename+"\"")
		if err := engine.ExportTraceJSONL(w, traceID); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})

	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgradeWebSocket(w, r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		defer func() { _ = conn.Close() }()

		ch := engine.Subscribe()
		defer engine.Unsubscribe(ch)

		// Send immediate full snapshot frame on connect.
		initPayload, _ := json.Marshal(map[string]any{
			"type":          "snapshot",
			"snapshot":      engine.Snapshot(""),
			"metrics":       engine.MetricsSnapshot(),
			"incidents":     engine.Incidents(),
			"active_breaks": engine.ActiveBreaks(),
			"traces":        engine.Traces(),
			"tasks":         engine.Tasks(),
			"breaker_mode":  engine.BreakerMode(),
		})
		if err := conn.WriteText(initPayload); err != nil {
			return
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			conn.ReadLoop()
		}()

		for {
			select {
			case <-done:
				return
			case ev, ok := <-ch:
				if !ok {
					return
				}
				data, err := json.Marshal(ev)
				if err != nil {
					continue
				}
				if err := conn.WriteText(data); err != nil {
					return
				}
			}
		}
	})

	mux.Handle("/", fileServer)
	return mux
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
