package sentinel

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/alexandrmotologa/swarmpulse/pkg/dag"
	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
)

// FlightRecorder appends evaluated AgentMessages to a JSONL file on disk without
// retaining payloads in memory, enabling zero-RAM-overhead forensic replay.
type FlightRecorder struct {
	mu     sync.Mutex
	file   *os.File
	writer *bufio.Writer
}

// NewFlightRecorder opens or creates a JSONL recording file at path.
func NewFlightRecorder(path string) (*FlightRecorder, error) {
	if path == "" {
		return nil, nil
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create record dir: %w", err)
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open record file %q: %w", path, err)
	}
	return &FlightRecorder{
		file:   f,
		writer: bufio.NewWriterSize(f, 16*1024),
	}, nil
}

// Record writes a single AgentMessage line and flushes it safely.
func (r *FlightRecorder) Record(msg ingest.AgentMessage) {
	if r == nil {
		return
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.writer == nil {
		return
	}
	_, _ = r.writer.Write(data)
	_ = r.writer.WriteByte('\n')
	_ = r.writer.Flush()
}

// Close flushes buffered data and closes the underlying file.
func (r *FlightRecorder) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.writer != nil {
		_ = r.writer.Flush()
		r.writer = nil
	}
	if r.file != nil {
		err := r.file.Close()
		r.file = nil
		return err
	}
	return nil
}

// WriteEdgesJSONL exports causal DAG edges as canonical AgentMessage JSONL lines
// compatible with LoadTraceFile and `swarmpulse audit`.
func WriteEdgesJSONL(w io.Writer, edges []dag.DAGEdge, rootQuery string) error {
	bw := bufio.NewWriter(w)
	for _, e := range edges {
		msg := ingest.AgentMessage{
			ID:          e.MessageID,
			TraceID:     e.TraceID,
			ParentID:    e.ParentID,
			TaskID:      e.TaskID,
			SourceAgent: e.Source,
			TargetAgent: e.Target,
			Content:     e.FullContent,
			RootQuery:   rootQuery,
			State:       e.State,
			Framework:   e.Framework,
			Model:       e.Model,
			VectorClock: e.VectorClock,
			Timestamp:   e.Timestamp,
		}
		line, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		if _, err := bw.Write(line); err != nil {
			return err
		}
		if err := bw.WriteByte('\n'); err != nil {
			return err
		}
	}
	return bw.Flush()
}
