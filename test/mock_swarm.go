package test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
)

// MockSwarmUpstream simulates an upstream agent orchestration server behind swarmpulse's
// transparent HTTP proxy, recording forwarded requests and any injected arbitration headers.
type MockSwarmUpstream struct {
	Server           *httptest.Server
	ForwardedCount   atomic.Int64
	ArbitratedCount  atomic.Int64
	LastArbitration  string
	LastForwardedRaw []byte
}

// NewMockSwarmUpstream starts an in-memory HTTP test server acting as an agent swarm endpoint.
func NewMockSwarmUpstream() *MockSwarmUpstream {
	m := &MockSwarmUpstream{}
	m.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.ForwardedCount.Add(1)
		if arb := r.Header.Get("X-SwarmPulse-Arbitration"); arb != "" {
			m.ArbitratedCount.Add(1)
			m.LastArbitration = arb
		}
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		m.LastForwardedRaw = buf.Bytes()

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":      "ok",
			"arbitrated":  r.Header.Get("X-SwarmPulse-Action") == "arbitrate",
			"bytes_recvd": buf.Len(),
		})
	}))
	return m
}

func (m *MockSwarmUpstream) Close() {
	m.Server.Close()
}
