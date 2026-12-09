//go:build js && wasm

package alert

import "time"

// Event represents an alert payload sent to external SRE webhooks.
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

// Dispatcher is a no-op stub in browser WebAssembly builds where outbound webhooks are inactive.
type Dispatcher struct{}

func NewDispatcher(_ []string, _ int) *Dispatcher { return &Dispatcher{} }
func (d *Dispatcher) Emit(_ Event)                {}
func (d *Dispatcher) Close()                      {}
