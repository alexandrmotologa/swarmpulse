//go:build js && wasm

package sentinel

import "context"

// HybridEmbedder delegates directly to the local deterministic 256-dim HashEmbedder in browser WASM.
type HybridEmbedder struct {
	fallback HashEmbedder
}

func NewHybridEmbedder(_, _ string) *HybridEmbedder {
	return &HybridEmbedder{}
}

func (h *HybridEmbedder) Embed(ctx context.Context, text string) []float32 {
	return h.fallback.Embed(ctx, text)
}
