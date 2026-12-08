package config

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// BreakerMode controls how the sentinel reacts to loops, deadlocks, or CHPI spikes.
type BreakerMode string

const (
	ModeMonitor   BreakerMode = "monitor"
	ModeArbitrate BreakerMode = "arbitrate"
	ModeKill      BreakerMode = "kill"
)

// Config holds runtime configuration for the swarmpulse daemon and sentinel.
type Config struct {
	Listen         string         `json:"listen"`
	ProxyListen    string         `json:"proxy_listen"`
	ProxyTarget    string         `json:"proxy_target"`
	CockpitEnabled bool           `json:"cockpit_enabled"`
	CockpitPort    int            `json:"cockpit_port"`
	MaxEvents      int            `json:"max_events"`
	RecordPath     string         `json:"record_path"`
	Sentinel       SentinelConfig `json:"sentinel"`
	Policy         PolicyConfig   `json:"policy"`
	Alerts         AlertConfig    `json:"alerts"`
}

// SentinelConfig configures thresholds for loop, deadlock, and hallucination detection.
type SentinelConfig struct {
	CircuitBreakerMode     BreakerMode `json:"circuit_breaker_mode"`
	MaxLoopDepth           int         `json:"max_loop_depth"`
	NoveltyEpsilon         float64     `json:"novelty_epsilon"`
	CHPIThreshold          float64     `json:"chpi_threshold"`
	CHPIDeltaThreshold     float64     `json:"chpi_delta_threshold"`
	OrphanTTLSeconds       int         `json:"orphan_ttl_seconds"`
	OrphanSweepIntervalSec int         `json:"orphan_sweep_interval_seconds"`
	ArbitrationGraceTurns  int         `json:"arbitration_grace_turns"`
	MaxSessionTokens       int64       `json:"max_session_tokens"`
	ArbitrationPrompt      string      `json:"arbitration_prompt"`
	EmbeddingEndpoint      string      `json:"embedding_endpoint"`
	EmbeddingModel         string      `json:"embedding_model"`
}

// PolicyConfig enforces per-agent safety gates, edge authorization, and token budgets.
type PolicyConfig struct {
	CHPIGateAgents    []string         `json:"chpi_gate_agents"`
	DenyEdges         []string         `json:"deny_edges"`
	MaxTokensPerAgent map[string]int64 `json:"max_tokens_per_agent"`
}

// AlertConfig configures webhook dispatch and cooldown behavior.
type AlertConfig struct {
	WebhookURLs     []string `json:"webhook_urls"`
	CooldownSeconds int      `json:"cooldown_seconds"`
}

// DefaultConfig returns production-safe defaults targeting <20MB RSS and sub-1ms checks.
func DefaultConfig() Config {
	return Config{
		Listen:         ":4318",
		ProxyListen:    "",
		ProxyTarget:    "",
		CockpitEnabled: false,
		CockpitPort:    8585,
		MaxEvents:      5000,
		Sentinel: SentinelConfig{
			CircuitBreakerMode:     ModeArbitrate,
			MaxLoopDepth:           4,
			NoveltyEpsilon:         0.15,
			CHPIThreshold:          1.45,
			CHPIDeltaThreshold:     0.60,
			OrphanTTLSeconds:       30,
			OrphanSweepIntervalSec: 2,
			ArbitrationGraceTurns:  2,
			MaxSessionTokens:       250000,
			ArbitrationPrompt:      "Supervisor: You are in a repetitive loop. Summarize existing findings, resolve open contradictions, and produce the final output immediately.",
		},
		Policy: PolicyConfig{
			MaxTokensPerAgent: make(map[string]int64),
		},
		Alerts: AlertConfig{
			WebhookURLs:     nil,
			CooldownSeconds: 15,
		},
	}
}

// Validate checks configuration invariants and returns a descriptive error if invalid.
func (c Config) Validate() error {
	switch c.Sentinel.CircuitBreakerMode {
	case ModeMonitor, ModeArbitrate, ModeKill:
	default:
		return fmt.Errorf("invalid circuit_breaker_mode %q: must be monitor, arbitrate, or kill", c.Sentinel.CircuitBreakerMode)
	}
	if c.Sentinel.MaxLoopDepth < 2 {
		return fmt.Errorf("max_loop_depth must be >= 2, got %d", c.Sentinel.MaxLoopDepth)
	}
	if c.Sentinel.NoveltyEpsilon <= 0 || c.Sentinel.NoveltyEpsilon >= 1 {
		return fmt.Errorf("novelty_epsilon must be in (0, 1), got %f", c.Sentinel.NoveltyEpsilon)
	}
	if c.Sentinel.CHPIThreshold <= 0 {
		return fmt.Errorf("chpi_threshold must be > 0, got %f", c.Sentinel.CHPIThreshold)
	}
	if c.MaxEvents < 100 {
		return fmt.Errorf("max_events must be >= 100, got %d", c.MaxEvents)
	}
	if c.CockpitPort < 1 || c.CockpitPort > 65535 {
		return fmt.Errorf("cockpit_port must be in 1..65535, got %d", c.CockpitPort)
	}
	for _, edge := range c.Policy.DenyEdges {
		if !strings.Contains(edge, "->") {
			return fmt.Errorf("invalid deny_edges entry %q: expected 'Source->Target' format", edge)
		}
	}
	return nil
}

// LoadFile loads configuration from a JSON or YAML file on top of DefaultConfig.
func LoadFile(path string) (Config, error) {
	cfg := DefaultConfig()
	if strings.TrimSpace(path) == "" {
		return cfg, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read config %q: %w", path, err)
	}

	trimmed := strings.TrimSpace(string(data))
	if strings.HasPrefix(trimmed, "{") {
		if err := json.Unmarshal(data, &cfg); err != nil {
			return cfg, fmt.Errorf("parse json config: %w", err)
		}
		if cfg.Policy.MaxTokensPerAgent == nil {
			cfg.Policy.MaxTokensPerAgent = make(map[string]int64)
		}
		return cfg, cfg.Validate()
	}

	if err := parseSimpleYAML(trimmed, &cfg); err != nil {
		return cfg, fmt.Errorf("parse yaml config: %w", err)
	}
	return cfg, cfg.Validate()
}

// parseSimpleYAML parses the flat/nested key-value YAML schema used by swarmpulse.yaml
// without requiring external third-party YAML dependencies.
func parseSimpleYAML(content string, cfg *Config) error {
	scanner := bufio.NewScanner(strings.NewReader(content))
	section := ""
	subSection := ""

	for scanner.Scan() {
		raw := scanner.Text()
		line := stripYAMLComment(raw)
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}

		indent := len(line) - len(strings.TrimLeft(line, " \t"))
		if indent == 0 {
			subSection = ""
		}

		if strings.HasPrefix(trimmed, "- ") {
			item := unquoteYAML(strings.TrimSpace(strings.TrimPrefix(trimmed, "- ")))
			if item == "" {
				continue
			}
			switch {
			case section == "alerts" && subSection == "webhook_urls":
				cfg.Alerts.WebhookURLs = append(cfg.Alerts.WebhookURLs, item)
			case section == "policy" && subSection == "chpi_gate_agents":
				cfg.Policy.CHPIGateAgents = append(cfg.Policy.CHPIGateAgents, item)
			case section == "policy" && subSection == "deny_edges":
				cfg.Policy.DenyEdges = append(cfg.Policy.DenyEdges, item)
			}
			continue
		}

		colonIdx := strings.IndexByte(trimmed, ':')
		if colonIdx < 0 {
			continue
		}

		key := strings.TrimSpace(trimmed[:colonIdx])
		val := strings.TrimSpace(trimmed[colonIdx+1:])

		if val == "" {
			if indent == 0 {
				section = key
				subSection = ""
			} else {
				subSection = key
			}
			continue
		}

		if val == "[]" || val == "{}" {
			continue
		}

		val = unquoteYAML(val)
		if indent == 0 {
			section = ""
		}

		switch section {
		case "":
			switch key {
			case "listen":
				cfg.Listen = val
			case "proxy_listen":
				cfg.ProxyListen = val
			case "proxy_target":
				cfg.ProxyTarget = val
			case "cockpit_enabled":
				cfg.CockpitEnabled = parseBool(val, cfg.CockpitEnabled)
			case "cockpit_port":
				cfg.CockpitPort = parseInt(val, cfg.CockpitPort)
			case "max_events":
				cfg.MaxEvents = parseInt(val, cfg.MaxEvents)
			case "record_path":
				cfg.RecordPath = val
			}
		case "sentinel":
			switch key {
			case "circuit_breaker_mode":
				cfg.Sentinel.CircuitBreakerMode = BreakerMode(strings.ToLower(val))
			case "max_loop_depth":
				cfg.Sentinel.MaxLoopDepth = parseInt(val, cfg.Sentinel.MaxLoopDepth)
			case "novelty_epsilon":
				cfg.Sentinel.NoveltyEpsilon = parseFloat(val, cfg.Sentinel.NoveltyEpsilon)
			case "chpi_threshold":
				cfg.Sentinel.CHPIThreshold = parseFloat(val, cfg.Sentinel.CHPIThreshold)
			case "chpi_delta_threshold":
				cfg.Sentinel.CHPIDeltaThreshold = parseFloat(val, cfg.Sentinel.CHPIDeltaThreshold)
			case "orphan_ttl_seconds":
				cfg.Sentinel.OrphanTTLSeconds = parseInt(val, cfg.Sentinel.OrphanTTLSeconds)
			case "orphan_sweep_interval_seconds":
				cfg.Sentinel.OrphanSweepIntervalSec = parseInt(val, cfg.Sentinel.OrphanSweepIntervalSec)
			case "arbitration_grace_turns":
				cfg.Sentinel.ArbitrationGraceTurns = parseInt(val, cfg.Sentinel.ArbitrationGraceTurns)
			case "max_session_tokens":
				cfg.Sentinel.MaxSessionTokens = int64(parseInt(val, int(cfg.Sentinel.MaxSessionTokens)))
			case "arbitration_prompt":
				cfg.Sentinel.ArbitrationPrompt = val
			case "embedding_endpoint":
				cfg.Sentinel.EmbeddingEndpoint = val
			case "embedding_model":
				cfg.Sentinel.EmbeddingModel = val
			}
		case "policy":
			if subSection == "max_tokens_per_agent" {
				if cfg.Policy.MaxTokensPerAgent == nil {
					cfg.Policy.MaxTokensPerAgent = make(map[string]int64)
				}
				cfg.Policy.MaxTokensPerAgent[key] = int64(parseInt(val, 0))
			}
		case "alerts":
			switch key {
			case "cooldown_seconds":
				cfg.Alerts.CooldownSeconds = parseInt(val, cfg.Alerts.CooldownSeconds)
			}
		}
	}
	return scanner.Err()
}

func stripYAMLComment(s string) string {
	inSingle := false
	inDouble := false
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\'':
			if !inDouble {
				inSingle = !inSingle
			}
		case '"':
			if !inSingle {
				inDouble = !inDouble
			}
		case '#':
			if !inSingle && !inDouble {
				return s[:i]
			}
		}
	}
	return s
}

func unquoteYAML(s string) string {
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			return s[1 : len(s)-1]
		}
	}
	return s
}

func parseBool(s string, fallback bool) bool {
	v, err := strconv.ParseBool(s)
	if err != nil {
		return fallback
	}
	return v
}

func parseInt(s string, fallback int) int {
	v, err := strconv.Atoi(s)
	if err != nil {
		return fallback
	}
	return v
}

func parseFloat(s string, fallback float64) float64 {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return fallback
	}
	return v
}
