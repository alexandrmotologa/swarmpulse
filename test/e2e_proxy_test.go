package test

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/sha1"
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

func TestOpenAIWireProxyAndTraceExport(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    "chatcmpl-1",
			"model": "gpt-4o",
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"role":    "assistant",
						"content": "Calling transfer_to_Reviewer for validation.",
					},
				},
			},
			"usage": map[string]any{
				"prompt_tokens":     150,
				"completion_tokens": 45,
			},
		})
	}))
	defer upstream.Close()

	cfg := config.DefaultConfig()
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	proxyHandler, err := ingest.NewProxyHandler(upstream.URL, engine)
	if err != nil {
		t.Fatalf("NewProxyHandler failed: %v", err)
	}
	proxySrv := httptest.NewServer(proxyHandler)
	defer proxySrv.Close()

	reqBody := `{"model":"gpt-4o","messages":[{"role":"user","content":"Review auth middleware"},{"role":"assistant","name":"Coder","content":"Prepared JWT middleware patch"}]}`
	req, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/chat/completions", bytes.NewBufferString(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Swarm-Agent", "Coder")
	req.Header.Set("X-Swarm-Target", "Reviewer")
	req.Header.Set("X-Swarm-Trace-Id", "openai-wire-1")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxy request failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}

	// Expect 2 evaluated events: outbound request + upstream LLM response usage telemetry
	if ms := engine.MetricsSnapshot(); ms.TotalMessages != 2 || ms.TotalTokens < 195 {
		t.Fatalf("expected 2 messages and >=195 tokens from upstream usage, got %+v", ms)
	}

	// Verify /api/export/trace returns downloadable JSONL and /api/scenarios/run stream mode returns 202
	cockpitSrv := httptest.NewServer(cockpit.NewHandler(engine))
	defer cockpitSrv.Close()

	expResp, err := http.Get(cockpitSrv.URL + "/api/export/trace?trace_id=openai-wire-1")
	if err != nil {
		t.Fatalf("export trace failed: %v", err)
	}
	var expBuf bytes.Buffer
	_, _ = expBuf.ReadFrom(expResp.Body)
	_ = expResp.Body.Close()
	lines := strings.Split(strings.TrimSpace(expBuf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 JSONL lines exported, got %d (%s)", len(lines), expBuf.String())
	}

	streamResp, err := http.Post(cockpitSrv.URL+"/api/scenarios/run", "application/json", bytes.NewBufferString(`{"scenario":"healthy","stream":true,"interval_ms":5}`))
	if err != nil {
		t.Fatalf("stream scenario failed: %v", err)
	}
	_ = streamResp.Body.Close()
	if streamResp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted for stream mode, got %d", streamResp.StatusCode)
	}
}

func TestWebSocketProxyTapAndCircuitBreak(t *testing.T) {
	// Minimal upstream WebSocket echo server
	wsUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		conn, brw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		key := r.Header.Get("Sec-WebSocket-Key")
		h := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
		accept := base64.StdEncoding.EncodeToString(h[:])
		_, _ = brw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n")
		_ = brw.Flush()
		for {
			op, p, err := ingest.ReadWSFrame(brw.Reader)
			if err != nil || op == 0x8 {
				return
			}
			_ = ingest.WriteWSFrame(conn, op, p, false)
		}
	}))
	defer wsUpstream.Close()

	cfg := config.DefaultConfig()
	cfg.Sentinel.CircuitBreakerMode = config.ModeKill
	cfg.Sentinel.MaxLoopDepth = 4
	engine := sentinel.NewEngine(cfg)
	defer engine.Close()

	proxyHandler, err := ingest.NewProxyHandler(wsUpstream.URL, engine)
	if err != nil {
		t.Fatalf("NewProxyHandler failed: %v", err)
	}
	proxySrv := httptest.NewServer(proxyHandler)
	defer proxySrv.Close()

	addr := strings.TrimPrefix(proxySrv.URL, "http://")
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial ws proxy failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	var keyBytes [16]byte
	_, _ = rand.Read(keyBytes[:])
	wsKey := base64.StdEncoding.EncodeToString(keyBytes[:])

	req := "GET /ws-bus HTTP/1.1\r\nHost: " + addr + "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: " + wsKey + "\r\nSec-WebSocket-Version: 13\r\n\r\n"
	_, _ = conn.Write([]byte(req))
	br := bufio.NewReader(conn)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read ws proxy upgrade failed: %v", err)
		}
		if line == "\r\n" {
			break
		}
	}

	turns := [][3]string{
		{"Coder", "Reviewer", "Here is the revised mutex patch for line 10, please confirm."},
		{"Reviewer", "Coder", "Please clarify line 10 in the revised mutex patch and confirm."},
		{"Coder", "Reviewer", "Clarification provided on line 10 in the revised mutex patch, please confirm."},
		{"Reviewer", "Coder", "Please clarify line 10 again in the revised mutex patch and confirm."},
	}
	var gotClose1008 bool
	for _, turn := range turns {
		msg, _ := json.Marshal(map[string]any{
			"trace_id":     "ws-loop-1",
			"source_agent": turn[0],
			"target_agent": turn[1],
			"root_query":   "Implement mutex patch line 10",
			"content":      turn[2],
		})
		_ = ingest.WriteWSFrame(conn, 0x1, msg, true)
		_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
		op, payload, err := ingest.ReadWSFrame(br)
		if err != nil {
			break
		}
		if op == 0x8 && len(payload) >= 2 {
			code := int(payload[0])<<8 | int(payload[1])
			if code == 1008 {
				gotClose1008 = true
			}
			break
		}
	}
	if !gotClose1008 {
		t.Fatal("expected WebSocket proxy tap to close with 1008 when ping-pong loop tripped")
	}
}
