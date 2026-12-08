package test

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alexandrmotologa/swarmpulse/pkg/cockpit"
	"github.com/alexandrmotologa/swarmpulse/pkg/config"
	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
	"github.com/alexandrmotologa/swarmpulse/pkg/sentinel"
)

func TestFrameworkAdaptersAndOTLPIngestion(t *testing.T) {
	cfg := config.DefaultConfig()
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	srv := httptest.NewServer(ingest.NewIngestMux(engine))
	defer srv.Close()

	payloads := []struct {
		path string
		body string
	}{
		{
			path: "/v1/messages",
			body: `{"thread_id":"lg-1","node":"Planner","next_node":"Coder","root_query":"Build HTTP router","content":"Implement radix router"}`,
		},
		{
			path: "/v1/messages",
			body: `{"crew_id":"crew-1","delegated_by":"Coder","coworker":"Reviewer","task":"Review radix router implementation"}`,
		},
		{
			path: "/v1/messages",
			body: `{"chat_id":"ag-1","sender":"Reviewer","recipient":"Coder","content":"Approved radix router PR"}`,
		},
		{
			path: "/v1/traces",
			body: `{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"Researcher"}}]},"scopeSpans":[{"spans":[{"traceId":"otel-1","spanId":"sp-1","name":"handoff","attributes":[{"key":"swarm.target_agent","value":{"stringValue":"Planner"}},{"key":"swarm.message","value":{"stringValue":"Benchmarks collected"}},{"key":"gen_ai.usage.input_tokens","value":{"intValue":"120"}},{"key":"gen_ai.usage.output_tokens","value":{"intValue":"80"}}]}]}]}]}`,
		},
	}

	for _, p := range payloads {
		resp, err := http.Post(srv.URL+p.path, "application/json", bytes.NewBufferString(p.body))
		if err != nil {
			t.Fatalf("POST %s failed: %v", p.path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST %s returned status %d", p.path, resp.StatusCode)
		}
	}

	snap := engine.MetricsSnapshot()
	if snap.TotalMessages != 4 {
		t.Fatalf("expected 4 ingested messages, got %d", snap.TotalMessages)
	}
}

func TestTransparentProxyArbitrationAndHardKill(t *testing.T) {
	upstream := NewMockSwarmUpstream()
	defer upstream.Close()

	cfg := config.DefaultConfig()
	cfg.Sentinel.CircuitBreakerMode = config.ModeArbitrate
	cfg.Sentinel.ArbitrationGraceTurns = 1
	cfg.Sentinel.MaxLoopDepth = 4

	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	proxyHandler, err := ingest.NewProxyHandler(upstream.Server.URL, engine)
	if err != nil {
		t.Fatalf("NewProxyHandler failed: %v", err)
	}
	proxySrv := httptest.NewServer(proxyHandler)
	defer proxySrv.Close()

	turns := []struct {
		src string
		dst string
		msg string
	}{
		{"Coder", "Reviewer", "Here is the revised mutex patch for line 10, please confirm."},
		{"Reviewer", "Coder", "Please clarify line 10 in the revised mutex patch and confirm."},
		{"Coder", "Reviewer", "Clarification provided on line 10 in the revised mutex patch, please confirm."},
		{"Reviewer", "Coder", "Please clarify line 10 again in the revised mutex patch and confirm."},
		{"Coder", "Reviewer", "Clarification provided once more on line 10 in the revised mutex patch, please confirm."},
	}

	var got429 bool
	for _, turn := range turns {
		body, _ := json.Marshal(map[string]any{
			"trace_id":     "proxy-loop",
			"source_agent": turn.src,
			"target_agent": turn.dst,
			"root_query":   "Implement mutex patch line 10 with confirmation",
			"content":      turn.msg,
		})
		resp, err := http.Post(proxySrv.URL+"/agent/turn", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("proxy POST failed: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			got429 = true
		}
	}

	if upstream.ArbitratedCount.Load() == 0 {
		t.Fatal("expected proxy to inject X-SwarmPulse-Arbitration before hard kill")
	}
	if !got429 {
		t.Fatal("expected proxy to return HTTP 429 once circuit breaker escalated to kill")
	}
}

func TestCockpitAPIAndMetrics(t *testing.T) {
	cfg := config.DefaultConfig()
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	srv := httptest.NewServer(cockpit.NewHandler(engine))
	defer srv.Close()

	// Run scenario via Cockpit HTTP endpoint
	resp, err := http.Post(srv.URL+"/api/scenarios/run", "application/json", bytes.NewBufferString(`{"scenario":"deadlock"}`))
	if err != nil {
		t.Fatalf("scenario POST failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}

	// Verify /metrics Prometheus endpoint
	mResp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	defer func() { _ = mResp.Body.Close() }()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(mResp.Body)
	if !bytes.Contains(buf.Bytes(), []byte("swarmpulse_deadlocks_detected_total 1")) {
		t.Fatalf("expected swarmpulse_deadlocks_detected_total 1 in /metrics, got:\n%s", buf.String())
	}
}

func TestCockpitWebSocketHandshakeAndSnapshotFrame(t *testing.T) {
	cfg := config.DefaultConfig()
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	srv := httptest.NewServer(cockpit.NewHandler(engine))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial cockpit failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	var keyBytes [16]byte
	_, _ = rand.Read(keyBytes[:])
	wsKey := base64.StdEncoding.EncodeToString(keyBytes[:])

	req := "GET /ws HTTP/1.1\r\n" +
		"Host: " + addr + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + wsKey + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write handshake failed: %v", err)
	}

	br := bufio.NewReader(conn)
	var headerBuf strings.Builder
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read handshake response failed: %v", err)
		}
		headerBuf.WriteString(line)
		if line == "\r\n" {
			break
		}
	}
	if !strings.Contains(headerBuf.String(), "101 Switching Protocols") {
		t.Fatalf("expected 101 Switching Protocols, got:\n%s", headerBuf.String())
	}

	// Read first WebSocket text frame (initial snapshot)
	var hdr [2]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		t.Fatalf("read ws frame header failed: %v", err)
	}
	if hdr[0]&0x0F != 0x1 {
		t.Fatalf("expected text opcode 0x1, got 0x%x", hdr[0]&0x0F)
	}
	length := int(hdr[1] & 0x7F)
	if length == 126 {
		var ext [2]byte
		_, _ = io.ReadFull(br, ext[:])
		length = int(ext[0])<<8 | int(ext[1])
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(br, payload); err != nil {
		t.Fatalf("read ws frame payload failed: %v", err)
	}
	if !bytes.Contains(payload, []byte(`"type":"snapshot"`)) {
		t.Fatalf("expected snapshot frame, got %s", string(payload))
	}
}
