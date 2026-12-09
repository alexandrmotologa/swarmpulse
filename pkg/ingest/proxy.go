//go:build !(js && wasm)

package ingest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"
)

// NewProxyHandler creates a transparent HTTP and WebSocket reverse proxy that intercepts
// inter-agent requests and OpenAI/Anthropic LLM gateway traffic, evaluates them via
// MessageEvaluator, injects arbitration prompts, and blocks runaway loops with HTTP 429
// or WebSocket close 1008.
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

	// Capture upstream OpenAI/Anthropic assistant tool-call / token usage telemetry on JSON responses.
	rp.ModifyResponse = func(resp *http.Response) error {
		ct := strings.ToLower(resp.Header.Get("Content-Type"))
		if !strings.Contains(ct, "application/json") || resp.Body == nil {
			return nil
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		if err != nil {
			return nil
		}
		_ = resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))

		if msg, ok := extractUpstreamLLMResponse(body, resp.Request); ok {
			_, _ = eval.Evaluate(resp.Request.Context(), msg)
		}
		return nil
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			handleWebSocketProxy(w, r, targetURL, eval)
			return
		}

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
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))
			rp.ServeHTTP(w, r)
			return
		}

		finalAction := "allow"
		var arbitrationPrompt string
		for i := range msgs {
			applySwarmHeaders(&msgs[i], r.Header)
			v, evalErr := eval.Evaluate(r.Context(), msgs[i])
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

func applySwarmHeaders(msg *AgentMessage, h http.Header) {
	if v := strings.TrimSpace(h.Get("X-Swarm-Agent")); v != "" {
		msg.SourceAgent = v
	}
	if v := strings.TrimSpace(h.Get("X-Swarm-Target")); v != "" {
		msg.TargetAgent = v
	}
	if v := strings.TrimSpace(h.Get("X-Swarm-Trace-Id")); v != "" {
		msg.TraceID = v
	}
	if v := strings.TrimSpace(h.Get("X-Swarm-Root-Query")); v != "" {
		msg.RootQuery = v
	}
	if v := strings.TrimSpace(h.Get("X-Swarm-Task-Id")); v != "" {
		msg.TaskID = v
	}
}

func extractUpstreamLLMResponse(body []byte, req *http.Request) (AgentMessage, bool) {
	var parsed struct {
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Role      string `json:"role"`
				Content   string `json:"content"`
				ToolCalls []struct {
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			InputTokens      int `json:"input_tokens"`
			OutputTokens     int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return AgentMessage{}, false
	}
	if len(parsed.Choices) == 0 {
		return AgentMessage{}, false
	}
	c := parsed.Choices[0].Message
	inTok := parsed.Usage.PromptTokens
	if inTok == 0 {
		inTok = parsed.Usage.InputTokens
	}
	outTok := parsed.Usage.CompletionTokens
	if outTok == 0 {
		outTok = parsed.Usage.OutputTokens
	}
	var toolName, toolArgs string
	dst := "caller"
	if req != nil {
		if a := strings.TrimSpace(req.Header.Get("X-Swarm-Agent")); a != "" {
			dst = a
		}
	}
	src := firstNonEmpty(parsed.Model, "llm-upstream")
	if req != nil {
		if t := strings.TrimSpace(req.Header.Get("X-Swarm-Target")); t != "" {
			src = t
		}
	}
	content := c.Content
	for _, tc := range c.ToolCalls {
		if tc.Function.Name != "" {
			toolName = tc.Function.Name
			toolArgs = tc.Function.Arguments
			if strings.HasPrefix(toolName, "transfer_to_") {
				dst = strings.TrimPrefix(toolName, "transfer_to_")
			}
			if content == "" {
				content = toolName + "(" + toolArgs + ")"
			}
			break
		}
	}
	if content == "" && toolName == "" {
		return AgentMessage{}, false
	}
	var traceID string
	if req != nil {
		traceID = strings.TrimSpace(req.Header.Get("X-Swarm-Trace-Id"))
	}
	msg := AgentMessage{
		TraceID:      traceID,
		SourceAgent:  src,
		TargetAgent:  dst,
		Content:      content,
		ToolName:     toolName,
		ToolArgs:     toolArgs,
		Framework:    FrameworkLLMProxy,
		Model:        parsed.Model,
		InputTokens:  inTok,
		OutputTokens: outTok,
	}
	msg.Normalize()
	return msg, true
}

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

// handleWebSocketProxy upgrades and bridges client <-> upstream WebSocket connections while
// inspecting text frames inline via MessageEvaluator.
func handleWebSocketProxy(w http.ResponseWriter, r *http.Request, targetURL *url.URL, eval MessageEvaluator) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "websocket hijack unsupported", http.StatusInternalServerError)
		return
	}

	hostPort := targetURL.Host
	if !strings.Contains(hostPort, ":") {
		if targetURL.Scheme == "https" || targetURL.Scheme == "wss" {
			hostPort += ":443"
		} else {
			hostPort += ":80"
		}
	}

	var upConn net.Conn
	var err error
	if targetURL.Scheme == "https" || targetURL.Scheme == "wss" {
		upConn, err = tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", hostPort, nil)
	} else {
		upConn, err = net.DialTimeout("tcp", hostPort, 5*time.Second)
	}
	if err != nil {
		http.Error(w, "upstream websocket dial failed: "+err.Error(), http.StatusBadGateway)
		return
	}

	clientConn, clientBRW, err := hj.Hijack()
	if err != nil {
		_ = upConn.Close()
		return
	}

	// Forward exact upgrade request to upstream
	upReq := r.Clone(r.Context())
	upReq.Host = targetURL.Host
	upReq.URL.Scheme = targetURL.Scheme
	upReq.URL.Host = targetURL.Host
	if err := upReq.Write(upConn); err != nil {
		_ = upConn.Close()
		_ = clientConn.Close()
		return
	}

	upReader := bufio.NewReader(upConn)
	upResp, err := http.ReadResponse(upReader, upReq)
	if err != nil {
		_ = upConn.Close()
		_ = clientConn.Close()
		return
	}
	if err := upResp.Write(clientConn); err != nil {
		_ = upConn.Close()
		_ = clientConn.Close()
		return
	}
	if upResp.StatusCode != http.StatusSwitchingProtocols {
		_ = upConn.Close()
		_ = clientConn.Close()
		return
	}

	var closeOnce sync.Once
	closeBoth := func() {
		closeOnce.Do(func() {
			_ = clientConn.Close()
			_ = upConn.Close()
		})
	}
	defer closeBoth()

	var wg sync.WaitGroup
	wg.Add(2)

	// Client -> Upstream (masked frames from client, re-masked toward upstream)
	go func() {
		defer wg.Done()
		defer closeBoth()
		for {
			opcode, payload, err := ReadWSFrame(clientBRW.Reader)
			if err != nil {
				return
			}
			if opcode == 0x8 { // Close
				_ = WriteWSFrame(upConn, 0x8, payload, true)
				return
			}
			if opcode == 0x1 && len(payload) > 0 {
				if msgs, decErr := DecodePayload(payload); decErr == nil {
					for i := range msgs {
						applySwarmHeaders(&msgs[i], r.Header)
						v, evalErr := eval.Evaluate(context.Background(), msgs[i])
						if evalErr == nil && !v.Allowed {
							closePayload := make([]byte, 2+len(v.Reason))
							binary.BigEndian.PutUint16(closePayload[:2], 1008)
							copy(closePayload[2:], v.Reason)
							if len(closePayload) > 125 {
								closePayload = closePayload[:125]
							}
							_ = WriteWSFrame(clientConn, 0x8, closePayload, false)
							return
						}
						if evalErr == nil && v.Action == "arbitrate" && v.InjectedPrompt != "" {
							payload = injectArbitrationJSON(payload, v.InjectedPrompt)
						}
					}
				}
			}
			if err := WriteWSFrame(upConn, opcode, payload, true); err != nil {
				return
			}
		}
	}()

	// Upstream -> Client (unmasked frames from upstream)
	go func() {
		defer wg.Done()
		defer closeBoth()
		for {
			opcode, payload, err := ReadWSFrame(upReader)
			if err != nil {
				return
			}
			if opcode == 0x8 {
				_ = WriteWSFrame(clientConn, 0x8, payload, false)
				return
			}
			if err := WriteWSFrame(clientConn, opcode, payload, false); err != nil {
				return
			}
		}
	}()

	wg.Wait()
}
