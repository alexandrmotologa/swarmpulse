package sentinel

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
)

type pairTurn struct {
	source string
	target string
	vec    []float32
}

// PingPongResult describes the novelty evaluation and whether a loop or tool thrash was detected.
type PingPongResult struct {
	NoveltyDelta float64
	AvgNovelty   float64
	LoopDetected bool
	ToolThrash   bool
	LoopAgents   []string
	Reason       string
}

// PingPongDetector tracks sliding semantic novelty windows per agent pair, N-agent ring
// windows per trace, and normalized tool-call argument hashes (for tool thrashing / self-loops).
type PingPongDetector struct {
	mu          sync.Mutex
	windowSize  int
	epsilon     float64
	pairWindows map[string][]pairTurn // traceID|sortedPair -> turns
	ringWindows map[string][]pairTurn // traceID -> recent turns for N-cycle detection
	toolHistory map[string][]string   // traceID|agent -> recent tool signature hashes
}

// NewPingPongDetector creates a detector with sliding window W and novelty threshold epsilon.
func NewPingPongDetector(windowSize int, epsilon float64) *PingPongDetector {
	if windowSize < 2 {
		windowSize = 4
	}
	if epsilon <= 0 {
		epsilon = 0.15
	}
	return &PingPongDetector{
		windowSize:  windowSize,
		epsilon:     epsilon,
		pairWindows: make(map[string][]pairTurn),
		ringWindows: make(map[string][]pairTurn),
		toolHistory: make(map[string][]string),
	}
}

// Evaluate measures Information Novelty Delta_I(m_t) against recent turns, checks for
// alternating ping-pong or multi-agent circular loops, and checks repeated tool-call thrashing.
func (d *PingPongDetector) Evaluate(traceID, source, target string, vec []float32, toolName, toolArgs string) PingPongResult {
	d.mu.Lock()
	defer d.mu.Unlock()

	// 1. Check tool-call thrashing (identical tool_name + normalized args repeated W times by same agent)
	if strings.TrimSpace(toolName) != "" {
		tKey := traceID + "|" + source
		sig := hashToolCall(toolName, toolArgs)
		hist := append(d.toolHistory[tKey], sig)
		if len(hist) > d.windowSize+2 {
			hist = hist[len(hist)-(d.windowSize+2):]
		}
		d.toolHistory[tKey] = hist
		if len(hist) >= d.windowSize {
			win := hist[len(hist)-d.windowSize:]
			allSame := true
			for _, h := range win[1:] {
				if h != win[0] {
					allSame = false
					break
				}
			}
			if allSame {
				return PingPongResult{
					NoveltyDelta: 0.0,
					AvgNovelty:   0.0,
					LoopDetected: true,
					ToolThrash:   true,
					LoopAgents:   []string{source},
					Reason:       fmt.Sprintf("tool-call thrashing loop on %s repeating %s with identical arguments (%d turns)", source, toolName, d.windowSize),
				}
			}
		}
	}

	pKey := traceID + "|" + unorderedPairKey(source, target)
	turns := d.pairWindows[pKey]

	novelty := 1.0
	if len(turns) > 0 {
		prev := turns[len(turns)-1]
		simPrev := CosineSimilarity(vec, prev.vec)
		if simPrev < 0 {
			simPrev = 0
		}
		novelty = 1.0 - simPrev

		for i := len(turns) - 1; i >= 0; i-- {
			if turns[i].source == source {
				simSelf := CosineSimilarity(vec, turns[i].vec)
				if simSelf < 0 {
					simSelf = 0
				}
				selfNovelty := 1.0 - simSelf
				if selfNovelty < novelty {
					novelty = selfNovelty
				}
				break
			}
		}
	}

	turns = append(turns, pairTurn{source: source, target: target, vec: vec})
	if len(turns) > d.windowSize+2 {
		turns = turns[len(turns)-(d.windowSize+2):]
	}
	d.pairWindows[pKey] = turns

	// Check 2-agent ping-pong across the last W turns
	if len(turns) >= d.windowSize {
		win := turns[len(turns)-d.windowSize:]
		avgNov, flipped := windowNoveltyAndFlip(win)
		if flipped && avgNov < d.epsilon {
			agents := []string{source, target}
			sort.Strings(agents)
			return PingPongResult{
				NoveltyDelta: novelty,
				AvgNovelty:   avgNov,
				LoopDetected: true,
				LoopAgents:   agents,
				Reason:       fmt.Sprintf("ping-pong loop between %s and %s (avg novelty %.4f < %.4f over %d turns)", agents[0], agents[1], avgNov, d.epsilon, d.windowSize),
			}
		}
	}

	// Check N-agent circular chatter over trace-level sliding window
	rTurns := d.ringWindows[traceID]
	rTurns = append(rTurns, pairTurn{source: source, target: target, vec: vec})
	maxRing := d.windowSize * 2
	if len(rTurns) > maxRing {
		rTurns = rTurns[len(rTurns)-maxRing:]
	}
	d.ringWindows[traceID] = rTurns

	if len(rTurns) >= d.windowSize {
		win := rTurns[len(rTurns)-d.windowSize:]
		if cycleAgents, avgNov, ok := detectNCycleLoop(win, d.epsilon); ok {
			return PingPongResult{
				NoveltyDelta: novelty,
				AvgNovelty:   avgNov,
				LoopDetected: true,
				LoopAgents:   cycleAgents,
				Reason:       fmt.Sprintf("multi-agent circular loop across %v (avg novelty %.4f < %.4f)", cycleAgents, avgNov, d.epsilon),
			}
		}
	}

	return PingPongResult{
		NoveltyDelta: novelty,
		AvgNovelty:   novelty,
		LoopDetected: false,
	}
}

// Clear resets sliding windows for a trace or pair when a circuit breaker resets.
func (d *PingPongDetector) Clear(traceID, source, target string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if traceID == "" {
		d.pairWindows = make(map[string][]pairTurn)
		d.ringWindows = make(map[string][]pairTurn)
		d.toolHistory = make(map[string][]string)
		return
	}
	if source != "" && target != "" {
		delete(d.pairWindows, traceID+"|"+unorderedPairKey(source, target))
	}
	if source != "" {
		delete(d.toolHistory, traceID+"|"+source)
	}
	if target != "" {
		delete(d.toolHistory, traceID+"|"+target)
	}
	delete(d.ringWindows, traceID)
}

func hashToolCall(toolName, args string) string {
	normArgs := strings.Join(strings.Fields(strings.ToLower(args)), " ")
	sum := sha256.Sum256([]byte(strings.ToLower(strings.TrimSpace(toolName)) + "|" + normArgs))
	return hex.EncodeToString(sum[:8])
}

func unorderedPairKey(a, b string) string {
	if a <= b {
		return a + "<->" + b
	}
	return b + "<->" + a
}

func windowNoveltyAndFlip(win []pairTurn) (float64, bool) {
	if len(win) < 2 {
		return 1.0, false
	}
	var sum float64
	var count int
	hasForward := false
	hasReverse := false
	firstSrc := win[0].source
	firstDst := win[0].target

	for i := 0; i < len(win); i++ {
		if win[i].source == firstSrc && win[i].target == firstDst {
			hasForward = true
		} else if win[i].source == firstDst && win[i].target == firstSrc {
			hasReverse = true
		}
		if i > 0 {
			bestSim := CosineSimilarity(win[i].vec, win[i-1].vec)
			for j := i - 1; j >= 0; j-- {
				if win[j].source == win[i].source {
					s := CosineSimilarity(win[i].vec, win[j].vec)
					if s > bestSim {
						bestSim = s
					}
					break
				}
			}
			if bestSim < 0 {
				bestSim = 0
			}
			sum += 1.0 - bestSim
			count++
		}
	}
	if count == 0 {
		return 1.0, false
	}
	return sum / float64(count), hasForward && hasReverse
}

func detectNCycleLoop(win []pairTurn, epsilon float64) ([]string, float64, bool) {
	if len(win) < 3 {
		return nil, 1.0, false
	}
	sent := make(map[string]int)
	recv := make(map[string]int)
	var sum float64
	var comparisons int

	for i, t := range win {
		sent[t.source]++
		recv[t.target]++
		for j := i - 1; j >= 0; j-- {
			if win[j].source == t.source {
				sim := CosineSimilarity(t.vec, win[j].vec)
				if sim < 0 {
					sim = 0
				}
				sum += 1.0 - sim
				comparisons++
				break
			}
		}
	}

	if len(sent) < 3 || comparisons == 0 {
		return nil, 1.0, false
	}
	agents := make([]string, 0, len(sent))
	for a := range sent {
		if recv[a] == 0 {
			return nil, 1.0, false
		}
		agents = append(agents, a)
	}
	avg := sum / float64(comparisons)
	if avg >= epsilon {
		return nil, avg, false
	}
	sort.Strings(agents)
	return agents, avg, true
}
