//go:build !(js && wasm)

package ingest

import (
	"encoding/json"
	"io"
	"net/http"
)

// NewIngestMux creates the HTTP handler for OTLP traces (/v1/traces), native messages (/v1/messages),
// and health checks (/healthz).
func NewIngestMux(eval MessageEvaluator) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	handleIngest := func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read body"})
			return
		}
		msgs, err := DecodePayload(body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		verdicts := make([]Verdict, 0, len(msgs))
		blocked := false
		var blockVerdict Verdict
		for _, m := range msgs {
			v, err := eval.Evaluate(r.Context(), m)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
				return
			}
			verdicts = append(verdicts, v)
			if !v.Allowed && !blocked {
				blocked = true
				blockVerdict = v
			}
		}
		status := http.StatusOK
		if blocked {
			status = http.StatusTooManyRequests
		}
		writeJSON(w, status, map[string]any{
			"accepted": len(verdicts),
			"blocked":  blocked,
			"verdict":  blockVerdict,
			"verdicts": verdicts,
		})
	}

	mux.HandleFunc("/v1/traces", handleIngest)
	mux.HandleFunc("/v1/messages", handleIngest)
	mux.HandleFunc("/api/v1/ingest", handleIngest)
	return mux
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
