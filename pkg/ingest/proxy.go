package ingest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
)

// NewProxyHandler creates a transparent reverse proxy that intercepts inter-agent HTTP
// requests, evaluates them via MessageEvaluator, injects arbitration prompts when needed,
// and blocks runaway loops or deadlocks with HTTP 429 diagnostic payloads.
func NewProxyHandler(targetRaw string, eval MessageEvaluator) (http.Handler, error) {
	targetURL, err := url.Parse(targetRaw)
	if err != nil {
		return nil, fmt.Errorf("parse proxy target %q: %w", targetRaw, err)
	}
	if targetURL.Scheme == "" || targetURL.Host == "" {
		return nil, fmt.Errorf("proxy target %q must include scheme and host", targetRaw)
	}

	rp := httputil.NewSingleHostReverseProxy(targetURL)
	origDirector := rp.Director
	rp.Director = func(req *http.Request) {
		origDirector(req)
		req.Host = targetURL.Host
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body == nil || r.Method == http.MethodGet || r.Method == http.MethodHead {
			rp.ServeHTTP(w, r)
			return
		}

		ct := strings.ToLower(r.Header.Get("Content-Type"))
		if !strings.Contains(ct, "application/json") && !strings.Contains(ct, "text/plain") {
			rp.ServeHTTP(w, r)
			return
		}

		body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unable to read request body"})
			return
		}
		_ = r.Body.Close()

		msgs, decodeErr := DecodePayload(body)
		if decodeErr != nil || len(msgs) == 0 {
			// Non-agent JSON passes straight through without friction.
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))
			rp.ServeHTTP(w, r)
			return
		}

		var finalAction = "allow"
		var arbitrationPrompt string
		for _, m := range msgs {
			v, evalErr := eval.Evaluate(r.Context(), m)
			if evalErr != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": evalErr.Error()})
				return
			}
			if !v.Allowed {
				w.Header().Set("X-SwarmPulse-Action", v.Action)
				w.Header().Set("X-SwarmPulse-Reason", v.Reason)
				writeJSON(w, http.StatusTooManyRequests, map[string]any{
					"error":   "swarmpulse circuit breaker tripped",
					"verdict": v,
				})
				return
			}
			if v.Action == "arbitrate" && v.InjectedPrompt != "" {
				finalAction = "arbitrate"
				arbitrationPrompt = v.InjectedPrompt
			}
		}

		forwarded := body
		if finalAction == "arbitrate" && arbitrationPrompt != "" {
			r.Header.Set("X-SwarmPulse-Action", "arbitrate")
			r.Header.Set("X-SwarmPulse-Arbitration", arbitrationPrompt)
			forwarded = injectArbitrationJSON(body, arbitrationPrompt)
		} else {
			r.Header.Set("X-SwarmPulse-Action", "allow")
		}

		r.Body = io.NopCloser(bytes.NewReader(forwarded))
		r.ContentLength = int64(len(forwarded))
		r.Header.Set("Content-Length", fmt.Sprintf("%d", len(forwarded)))
		rp.ServeHTTP(w, r)
	}), nil
}

// injectArbitrationJSON injects the supervisor convergence directive into the proxied JSON
// payload so downstream agents receive it directly in their context.
func injectArbitrationJSON(raw []byte, prompt string) []byte {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return raw
	}
	obj["swarmpulse_arbitration"] = prompt
	if content, ok := obj["content"].(string); ok {
		obj["content"] = fmt.Sprintf("[SUPERVISOR ARBITRATION: %s]\n\n%s", prompt, content)
	}
	if msgs, ok := obj["messages"].([]any); ok {
		obj["messages"] = append(msgs, map[string]any{
			"role":    "system",
			"name":    "swarmpulse-supervisor",
			"content": prompt,
		})
	}
	encoded, err := json.Marshal(obj)
	if err != nil {
		return raw
	}
	return encoded
}
