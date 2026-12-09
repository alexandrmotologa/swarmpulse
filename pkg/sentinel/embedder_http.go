//go:build !(js && wasm)

package sentinel

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"
)

// HybridEmbedder uses an external OpenAI-compatible /v1/embeddings endpoint when configured,
// with a bounded LRU cache and automatic fallback to HashEmbedder.
type HybridEmbedder struct {
	endpoint string
	model    string
	client   *http.Client
	fallback HashEmbedder

	mu    sync.Mutex
	cache map[string][]float32
	order []string
}

// NewHybridEmbedder creates an Embedder that uses remote embeddings if endpoint != "",
// otherwise using the ultra-fast local HashEmbedder.
func NewHybridEmbedder(endpoint, model string) *HybridEmbedder {
	if model == "" {
		model = "text-embedding-3-small"
	}
	return &HybridEmbedder{
		endpoint: strings.TrimSpace(endpoint),
		model:    model,
		client:   &http.Client{Timeout: 800 * time.Millisecond},
		cache:    make(map[string][]float32, 256),
	}
}

// Embed returns a dense embedding vector, using remote endpoint when configured and available.
func (h *HybridEmbedder) Embed(ctx context.Context, text string) []float32 {
	if h.endpoint == "" {
		return h.fallback.Embed(ctx, text)
	}

	h.mu.Lock()
	if vec, ok := h.cache[text]; ok {
		h.mu.Unlock()
		return vec
	}
	h.mu.Unlock()

	if vec, ok := h.fetchRemote(ctx, text); ok {
		h.putCache(text, vec)
		return vec
	}
	return h.fallback.Embed(ctx, text)
}

func (h *HybridEmbedder) putCache(key string, vec []float32) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.cache[key]; ok {
		return
	}
	if len(h.order) >= 512 {
		oldest := h.order[0]
		h.order = h.order[1:]
		delete(h.cache, oldest)
	}
	h.cache[key] = vec
	h.order = append(h.order, key)
}

func (h *HybridEmbedder) fetchRemote(ctx context.Context, text string) ([]float32, bool) {
	payload, _ := json.Marshal(map[string]any{
		"input": text,
		"model": h.model,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, false
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.client.Do(req)
	if err != nil {
		return nil, false
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, false
	}

	var parsed struct {
		Data []struct {
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil || len(parsed.Data) == 0 || len(parsed.Data[0].Embedding) == 0 {
		return nil, false
	}
	return parsed.Data[0].Embedding, true
}
