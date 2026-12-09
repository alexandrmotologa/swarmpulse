package ingest

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// OTLP JSON schema structures (subset covering resourceSpans -> scopeSpans -> spans).
type otlpExportTraceRequest struct {
	ResourceSpans []struct {
		Resource struct {
			Attributes []otlpAttribute `json:"attributes"`
		} `json:"resource"`
		ScopeSpans []struct {
			Spans []otlpSpan `json:"spans"`
		} `json:"scopeSpans"`
	} `json:"resourceSpans"`
}

type otlpSpan struct {
	TraceID           string          `json:"traceId"`
	SpanID            string          `json:"spanId"`
	ParentSpanID      string          `json:"parentSpanId"`
	Name              string          `json:"name"`
	StartTimeUnixNano string          `json:"startTimeUnixNano"`
	EndTimeUnixNano   string          `json:"endTimeUnixNano"`
	Attributes        []otlpAttribute `json:"attributes"`
}

type otlpAttribute struct {
	Key   string `json:"key"`
	Value struct {
		StringValue *string  `json:"stringValue,omitempty"`
		IntValue    *string  `json:"intValue,omitempty"`
		DoubleValue *float64 `json:"doubleValue,omitempty"`
		BoolValue   *bool    `json:"boolValue,omitempty"`
	} `json:"value"`
}

// ParseOTLPTraces decodes an OTLP/HTTP JSON trace payload into normalized AgentMessages.
func ParseOTLPTraces(body []byte) ([]AgentMessage, error) {
	var req otlpExportTraceRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("parse OTLP trace JSON: %w", err)
	}
	var messages []AgentMessage
	for _, rs := range req.ResourceSpans {
		resAttrs := attrMap(rs.Resource.Attributes)
		serviceName := resAttrs["service.name"]
		for _, ss := range rs.ScopeSpans {
			for _, sp := range ss.Spans {
				attrs := attrMap(sp.Attributes)
				src := firstNonEmpty(
					attrs["swarm.source_agent"],
					attrs["gen_ai.agent.name"],
					attrs["agent.source"],
					serviceName,
					sp.Name,
				)
				dst := firstNonEmpty(
					attrs["swarm.target_agent"],
					attrs["gen_ai.target_agent"],
					attrs["agent.target"],
					"orchestrator",
				)
				content := firstNonEmpty(
					attrs["swarm.message"],
					attrs["gen_ai.completion"],
					attrs["gen_ai.prompt"],
					attrs["input.value"],
					attrs["output.value"],
					sp.Name,
				)
				startTS, latencyMS := parseOTLPTimestamps(sp.StartTimeUnixNano, sp.EndTimeUnixNano)
				inTok, _ := strconv.Atoi(firstNonEmpty(attrs["gen_ai.usage.input_tokens"], attrs["llm.token_count.prompt"], "0"))
				outTok, _ := strconv.Atoi(firstNonEmpty(attrs["gen_ai.usage.output_tokens"], attrs["llm.token_count.completion"], "0"))

				msg := AgentMessage{
					ID:           firstNonEmpty(sp.SpanID, NextID("otel")),
					TraceID:      firstNonEmpty(sp.TraceID, "otel-trace"),
					ParentID:     sp.ParentSpanID,
					TaskID:       firstNonEmpty(attrs["swarm.task_id"], sp.TraceID),
					SourceAgent:  src,
					TargetAgent:  dst,
					Content:      content,
					RootQuery:    attrs["swarm.root_query"],
					State:        TaskState(strings.ToUpper(attrs["swarm.state"])),
					WaitingFor:   attrs["swarm.waiting_for"],
					Framework:    FrameworkOTel,
					Model:        firstNonEmpty(attrs["gen_ai.request.model"], attrs["llm.model_name"]),
					InputTokens:  inTok,
					OutputTokens: outTok,
					LatencyMS:    latencyMS,
					Timestamp:    startTS,
					Metadata:     attrs,
				}
				msg.Normalize()
				messages = append(messages, msg)
			}
		}
	}
	if len(messages) == 0 {
		return nil, fmt.Errorf("OTLP payload contained zero spans")
	}
	return messages, nil
}

func attrMap(attrs []otlpAttribute) map[string]string {
	out := make(map[string]string, len(attrs))
	for _, a := range attrs {
		switch {
		case a.Value.StringValue != nil:
			out[a.Key] = *a.Value.StringValue
		case a.Value.IntValue != nil:
			out[a.Key] = *a.Value.IntValue
		case a.Value.DoubleValue != nil:
			out[a.Key] = strconv.FormatFloat(*a.Value.DoubleValue, 'f', -1, 64)
		case a.Value.BoolValue != nil:
			out[a.Key] = strconv.FormatBool(*a.Value.BoolValue)
		}
	}
	return out
}

func parseOTLPTimestamps(startNanoStr, endNanoStr string) (time.Time, float64) {
	startNS, err1 := strconv.ParseInt(startNanoStr, 10, 64)
	if err1 != nil || startNS <= 0 {
		return time.Now().UTC(), 0
	}
	ts := time.Unix(0, startNS).UTC()
	endNS, err2 := strconv.ParseInt(endNanoStr, 10, 64)
	if err2 != nil || endNS <= startNS {
		return ts, 0
	}
	return ts, float64(endNS-startNS) / 1e6
}
