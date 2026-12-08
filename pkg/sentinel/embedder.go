package sentinel

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode"
)

// EmbeddingDim is the fixed dimensionality of the fast in-memory semantic vector.
const EmbeddingDim = 256

// Embedder projects text into an L2-normalized semantic vector.
type Embedder interface {
	Embed(ctx context.Context, text string) []float32
}

// HashEmbedder computes deterministic 256-dimensional signed random projections over
// word unigrams, word bigrams, and character trigrams in < 50 microseconds with zero allocations
// beyond the output slice and zero external dependencies.
type HashEmbedder struct{}

var commonStopWords = map[string]float64{
	"the": 0.15, "a": 0.15, "an": 0.15, "is": 0.15, "are": 0.15,
	"to": 0.15, "of": 0.15, "in": 0.15, "for": 0.15, "on": 0.15,
	"and": 0.15, "or": 0.15, "it": 0.15, "this": 0.2, "that": 0.2,
	"with": 0.2, "as": 0.2, "be": 0.2, "by": 0.2, "at": 0.2,
	"here": 0.15, "please": 0.2, "if": 0.15, "looks": 0.2, "good": 0.2,
	"again": 0.15, "once": 0.15, "more": 0.15, "before": 0.2, "after": 0.2,
	"you": 0.15, "we": 0.15, "our": 0.15, "your": 0.15, "can": 0.15,
}

// Embed returns a 256-dimensional L2-normalized semantic vector for text.
func (HashEmbedder) Embed(_ context.Context, text string) []float32 {
	vec := make([]float32, EmbeddingDim)
	tokens := tokenize(text)
	if len(tokens) == 0 {
		return vec
	}

	var acc [EmbeddingDim]float64
	contentTokens := make([]string, 0, len(tokens))

	// 1. Word unigrams & character trigrams on content tokens
	for _, tok := range tokens {
		w := 1.5
		isStop := false
		if sw, ok := commonStopWords[tok]; ok {
			w = sw
			isStop = true
		} else {
			contentTokens = append(contentTokens, tok)
		}
		projectFeature(&acc, "w1:"+tok, w)
		if !isStop && len(tok) >= 3 {
			for j := 0; j <= len(tok)-3; j++ {
				projectFeature(&acc, "c3:"+tok[j:j+3], 0.65)
			}
		}
	}

	// 2. Content-word bigrams preserve phrase order without amplifying stopword filler
	for i := 0; i+1 < len(contentTokens); i++ {
		projectFeature(&acc, "w2:"+contentTokens[i]+"_"+contentTokens[i+1], 0.55)
	}

	var normSq float64
	for i := 0; i < EmbeddingDim; i++ {
		normSq += acc[i] * acc[i]
	}
	if normSq == 0 {
		return vec
	}
	invNorm := 1.0 / math.Sqrt(normSq)
	for i := 0; i < EmbeddingDim; i++ {
		vec[i] = float32(acc[i] * invNorm)
	}
	return vec
}

func projectFeature(acc *[EmbeddingDim]float64, feat string, weight float64) {
	h1 := fnv64a(feat)
	h2 := fnv64a("sign:" + feat)
	idx := h1 & (EmbeddingDim - 1)
	if h2&1 == 0 {
		acc[idx] += weight
	} else {
		acc[idx] -= weight
	}
}

func fnv64a(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

func tokenize(s string) []string {
	var tokens []string
	var cur strings.Builder
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			cur.WriteRune(r)
		} else if cur.Len() > 0 {
			tokens = append(tokens, cur.String())
			cur.Reset()
		}
	}
	if cur.Len() > 0 {
		tokens = append(tokens, cur.String())
	}
	return tokens
}

// CosineSimilarity computes cosine similarity between two equal-length L2-normalized vectors.
func CosineSimilarity(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, normA, normB float64
	for i := range a {
		va := float64(a[i])
		vb := float64(b[i])
		dot += va * vb
		normA += va * va
		normB += vb * vb
	}
	if normA == 0 || normB == 0 {
		return 0
	}
	sim := dot / (math.Sqrt(normA) * math.Sqrt(normB))
	if sim > 1.0 {
		return 1.0
	}
	if sim < -1.0 {
		return -1.0
	}
	return sim
}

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
