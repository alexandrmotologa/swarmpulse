//go:build !(js && wasm)

package alert

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// Event represents an alert payload sent to external SRE webhooks (Slack/PagerDuty/HTTP).
type Event struct {
	ID          string    `json:"id"`
	TraceID     string    `json:"trace_id"`
	Type        string    `json:"type"`
	Severity    string    `json:"severity"`
	Agents      []string  `json:"agents"`
	Summary     string    `json:"summary"`
	ActionTaken string    `json:"action_taken"`
	Timestamp   time.Time `json:"timestamp"`
}

// Dispatcher asynchronously delivers alert webhooks with per-signature cooldown deduplication.
type Dispatcher struct {
	urls     []string
	cooldown time.Duration
	client   *http.Client
	queue    chan Event

	mu       sync.Mutex
	lastSent map[string]time.Time
	stopOnce sync.Once
	done     chan struct{}
}

// NewDispatcher starts a background alert dispatcher when webhook URLs are configured.
func NewDispatcher(urls []string, cooldownSeconds int) *Dispatcher {
	if cooldownSeconds <= 0 {
		cooldownSeconds = 15
	}
	d := &Dispatcher{
		urls:     urls,
		cooldown: time.Duration(cooldownSeconds) * time.Second,
		client:   &http.Client{Timeout: 3 * time.Second},
		queue:    make(chan Event, 64),
		lastSent: make(map[string]time.Time),
		done:     make(chan struct{}),
	}
	if len(urls) > 0 {
		go d.worker()
	} else {
		close(d.done)
	}
	return d
}

// Emit enqueues an alert if any webhook URL is configured and cooldown has elapsed.
func (d *Dispatcher) Emit(ev Event) {
	if d == nil || len(d.urls) == 0 {
		return
	}
	sig := ev.TraceID + "|" + ev.Type
	now := time.Now()
	d.mu.Lock()
	if prev, ok := d.lastSent[sig]; ok && now.Sub(prev) < d.cooldown {
		d.mu.Unlock()
		return
	}
	d.lastSent[sig] = now
	d.mu.Unlock()

	select {
	case d.queue <- ev:
	default:
		// Drop rather than blocking the hot sentinel evaluation path.
	}
}

// Close flushes remaining queued alerts gracefully.
func (d *Dispatcher) Close() {
	if d == nil {
		return
	}
	d.stopOnce.Do(func() {
		close(d.queue)
		<-d.done
	})
}

func (d *Dispatcher) worker() {
	defer close(d.done)
	for ev := range d.queue {
		body, _ := json.Marshal(map[string]any{
			"text": fmt.Sprintf("[swarmpulse %s] %s (%s): %s | action=%s",
				ev.Severity, ev.Type, ev.TraceID, ev.Summary, ev.ActionTaken),
			"event": ev,
		})
		for _, target := range d.urls {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
			if err == nil {
				req.Header.Set("Content-Type", "application/json")
				resp, err := d.client.Do(req)
				if err == nil {
					_ = resp.Body.Close()
				}
			}
			cancel()
		}
	}
}
