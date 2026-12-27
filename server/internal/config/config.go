package config

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
)

// Config defines runtime settings for the AUProxy WSS->UDP relay server.
type Config struct {
	ListenAddr                 string            `json:"listen_addr"`
	WsPath                     string            `json:"ws_path"`
	HealthPath                 string            `json:"health_path"`
	RelayToken                 string            `json:"relay_token"`
	DefaultNode                string            `json:"default_node"`
	Nodes                      map[string]string `json:"nodes"`
	TrustProxyHeaders          bool              `json:"trust_proxy_headers"`
	MaxSessions                int               `json:"max_sessions"`
	MaxSessionsPerIP           int               `json:"max_sessions_per_ip"`
	ResumeGraceSeconds         int               `json:"resume_grace_seconds"`
	IdleKeepaliveSeconds       int               `json:"idle_keepalive_seconds"`
	ReadTimeoutSeconds         int               `json:"read_timeout_seconds"`
	WriteTimeoutSeconds        int               `json:"write_timeout_seconds"`
	ReplayMaxFrames            int               `json:"replay_max_frames"`
	ReplayMaxBytes             int               `json:"replay_max_bytes"`
	UnreliableQueueSize        int               `json:"unreliable_queue_size"`
	DropUnreliableOnCongestion bool              `json:"drop_unreliable_on_congestion"`
	LogPackets                 bool              `json:"log_packets"`
}

// Default returns safe production defaults for a single local Impostor instance.
func Default() *Config {
	return &Config{
		ListenAddr:                 "127.0.0.1:22024",
		WsPath:                     "/ws-tunnel",
		HealthPath:                 "/healthz",
		RelayToken:                 "",
		DefaultNode:                "default",
		Nodes:                      map[string]string{"default": "127.0.0.1:22023"},
		TrustProxyHeaders:          true,
		MaxSessions:                200,
		MaxSessionsPerIP:           8,
		ResumeGraceSeconds:         30,
		IdleKeepaliveSeconds:       5,
		ReadTimeoutSeconds:         20,
		WriteTimeoutSeconds:        10,
		ReplayMaxFrames:            512,
		ReplayMaxBytes:             512 * 1024,
		UnreliableQueueSize:        16,
		DropUnreliableOnCongestion: true,
		LogPackets:                 false,
	}
}

// Load reads defaults, overlays JSON config file (if path is non-empty), applies
// environment variable overrides, and validates the resulting configuration.
func Load(path string) (*Config, error) {
	cfg := Default()

	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read config %q: %w", path, err)
		}
		if err := json.Unmarshal(raw, cfg); err != nil {
			return nil, fmt.Errorf("parse config %q: %w", path, err)
		}
	}

	if err := applyEnv(cfg); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func applyEnv(cfg *Config) error {
	if v := strings.TrimSpace(os.Getenv("AUPROXY_LISTEN")); v != "" {
		cfg.ListenAddr = v
	}
	if v, ok := os.LookupEnv("AUPROXY_TOKEN"); ok {
		cfg.RelayToken = strings.TrimSpace(v)
	}
	if v := strings.TrimSpace(os.Getenv("AUPROXY_DEFAULT_UDP")); v != "" {
		if cfg.Nodes == nil {
			cfg.Nodes = make(map[string]string)
		}
		def := cfg.DefaultNode
		if def == "" {
			def = "default"
			cfg.DefaultNode = def
		}
		cfg.Nodes[def] = v
	}
	if v := strings.TrimSpace(os.Getenv("AUPROXY_NODES")); v != "" {
		nodes := make(map[string]string)
		for _, pair := range strings.Split(v, ",") {
			pair = strings.TrimSpace(pair)
			if pair == "" {
				continue
			}
			parts := strings.SplitN(pair, "=", 2)
			if len(parts) != 2 {
				return fmt.Errorf("invalid AUPROXY_NODES entry %q (expected name=host:port)", pair)
			}
			name := strings.TrimSpace(parts[0])
			addr := strings.TrimSpace(parts[1])
			if name == "" || addr == "" {
				return fmt.Errorf("invalid AUPROXY_NODES entry %q", pair)
			}
			nodes[name] = addr
		}
		if len(nodes) > 0 {
			cfg.Nodes = nodes
			if _, ok := cfg.Nodes[cfg.DefaultNode]; !ok {
				for k := range cfg.Nodes {
					cfg.DefaultNode = k
					break
				}
			}
		}
	}
	if v := strings.TrimSpace(os.Getenv("AUPROXY_TRUST_PROXY_HEADERS")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid AUPROXY_TRUST_PROXY_HEADERS value %q: %w", v, err)
		}
		cfg.TrustProxyHeaders = b
	}
	return nil
}

// Validate checks all configuration invariants and resolves node addresses.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.ListenAddr) == "" {
		return fmt.Errorf("listen_addr must not be empty")
	}
	if !strings.HasPrefix(c.WsPath, "/") {
		return fmt.Errorf("ws_path must start with '/'")
	}
	if !strings.HasPrefix(c.HealthPath, "/") {
		return fmt.Errorf("health_path must start with '/'")
	}
	if len(c.Nodes) == 0 {
		return fmt.Errorf("at least one node must be configured in nodes")
	}
	if c.DefaultNode == "" {
		return fmt.Errorf("default_node must not be empty")
	}
	if _, ok := c.Nodes[c.DefaultNode]; !ok {
		return fmt.Errorf("default_node %q does not exist in nodes", c.DefaultNode)
	}
	for name, addr := range c.Nodes {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("node name must not be empty")
		}
		if _, err := net.ResolveUDPAddr("udp", addr); err != nil {
			return fmt.Errorf("invalid UDP address for node %q (%q): %w", name, addr, err)
		}
	}
	if c.MaxSessions <= 0 {
		return fmt.Errorf("max_sessions must be > 0")
	}
	if c.MaxSessionsPerIP <= 0 {
		return fmt.Errorf("max_sessions_per_ip must be > 0")
	}
	if c.ResumeGraceSeconds <= 0 {
		return fmt.Errorf("resume_grace_seconds must be > 0")
	}
	if c.IdleKeepaliveSeconds <= 0 {
		return fmt.Errorf("idle_keepalive_seconds must be > 0")
	}
	if c.ReadTimeoutSeconds <= 0 {
		return fmt.Errorf("read_timeout_seconds must be > 0")
	}
	if c.WriteTimeoutSeconds <= 0 {
		return fmt.Errorf("write_timeout_seconds must be > 0")
	}
	if c.ReplayMaxFrames <= 0 {
		return fmt.Errorf("replay_max_frames must be > 0")
	}
	if c.ReplayMaxBytes <= 0 {
		return fmt.Errorf("replay_max_bytes must be > 0")
	}
	if c.UnreliableQueueSize <= 0 {
		return fmt.Errorf("unreliable_queue_size must be > 0")
	}
	return nil
}

// ResolveNode maps a requested node alias to a whitelisted UDP target address.
// Empty node resolves to DefaultNode. Raw IP:port injection is never allowed.
func (c *Config) ResolveNode(requested string) (canonical string, udpAddr string, ok bool) {
	key := strings.TrimSpace(requested)
	if key == "" {
		key = c.DefaultNode
	}
	addr, exists := c.Nodes[key]
	if !exists {
		return "", "", false
	}
	return key, addr, true
}
