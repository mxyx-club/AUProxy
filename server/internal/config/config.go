package config

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path"
	"strconv"
	"strings"
	"time"
)

const (
	nodeResolveTimeout        = 3 * time.Second
	ClientIdleWatchdogSeconds = 6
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
	TrustedProxyCIDRs          []string          `json:"trusted_proxy_cidrs,omitempty"`
	MaxSessions                int               `json:"max_sessions"`
	MaxSessionsPerIP           int               `json:"max_sessions_per_ip"`
	ResumeGraceSeconds         int               `json:"resume_grace_seconds"`
	IdleKeepaliveSeconds       int               `json:"idle_keepalive_seconds"`
	ReadTimeoutSeconds         int               `json:"read_timeout_seconds"`
	WriteTimeoutSeconds        int               `json:"write_timeout_seconds"`
	ReplayMaxFrames            int               `json:"replay_max_frames"`
	ReplayMaxBytes             int               `json:"replay_max_bytes"`
	UnreliableQueueSize        int               `json:"unreliable_queue_size"`
	UnreliableTTLMs            int               `json:"unreliable_ttl_ms"`
	DropUnreliableOnCongestion bool              `json:"drop_unreliable_on_congestion"`
	ShutdownDrainSeconds       int               `json:"shutdown_drain_seconds"`
	LogPackets                 bool              `json:"log_packets"`

	trustedNets []*net.IPNet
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
		MaxSessionsPerIP:           32,
		ResumeGraceSeconds:         45,
		IdleKeepaliveSeconds:       2,
		ReadTimeoutSeconds:         10,
		WriteTimeoutSeconds:        10,
		ReplayMaxFrames:            1024,
		ReplayMaxBytes:             524288,
		UnreliableQueueSize:        16,
		UnreliableTTLMs:            200,
		DropUnreliableOnCongestion: true,
		ShutdownDrainSeconds:       0,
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
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(cfg); err != nil {
			return nil, fmt.Errorf("parse config %q: %w", path, err)
		}
		if err := dec.Decode(&struct{}{}); err != io.EOF {
			return nil, fmt.Errorf("parse config %q: unexpected trailing data", path)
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
		firstNode := ""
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
			if firstNode == "" {
				firstNode = name
			}
			nodes[name] = addr
		}
		if len(nodes) > 0 {
			cfg.Nodes = nodes
			if _, ok := cfg.Nodes[cfg.DefaultNode]; !ok {
				cfg.DefaultNode = firstNode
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
	if v := strings.TrimSpace(os.Getenv("AUPROXY_SHUTDOWN_DRAIN_SECONDS")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid AUPROXY_SHUTDOWN_DRAIN_SECONDS value %q", v)
		}
		cfg.ShutdownDrainSeconds = n
	}
	return nil
}

// Validate checks all configuration invariants, parses trusted proxy CIDRs,
// and resolves node addresses with a bounded timeout.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.ListenAddr) == "" {
		return fmt.Errorf("listen_addr must not be empty")
	}
	if err := validateEndpointPath("ws_path", c.WsPath); err != nil {
		return err
	}
	if err := validateEndpointPath("health_path", c.HealthPath); err != nil {
		return err
	}
	if c.WsPath == c.HealthPath {
		return fmt.Errorf("ws_path and health_path must not be identical")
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
		if _, err := ResolveUDPAddrWithTimeout(addr, nodeResolveTimeout); err != nil {
			return fmt.Errorf("invalid UDP address for node %q (%q): %w", name, addr, err)
		}
	}

	nets, err := parseCIDRs(c.TrustedProxyCIDRs)
	if err != nil {
		return err
	}
	c.trustedNets = nets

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
	if c.IdleKeepaliveSeconds >= c.ReadTimeoutSeconds {
		return fmt.Errorf("idle_keepalive_seconds must be less than read_timeout_seconds")
	}
	if c.IdleKeepaliveSeconds >= ClientIdleWatchdogSeconds {
		return fmt.Errorf("idle_keepalive_seconds (%d) must be less than client idle watchdog (%d)", c.IdleKeepaliveSeconds, ClientIdleWatchdogSeconds)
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
	if c.UnreliableTTLMs < 0 {
		return fmt.Errorf("unreliable_ttl_ms must be >= 0")
	}
	if c.ShutdownDrainSeconds < 0 {
		return fmt.Errorf("shutdown_drain_seconds must be >= 0")
	}
	return nil
}

// IsTrustedProxyIP reports whether forwarding headers from ip should be trusted.
// When trusted_proxy_cidrs is empty, only loopback proxies are trusted by default.
func (c *Config) IsTrustedProxyIP(ip net.IP) bool {
	if !c.TrustProxyHeaders || ip == nil {
		return false
	}

	if len(c.trustedNets) > 0 {
		for _, n := range c.trustedNets {
			if n.Contains(ip) {
				return true
			}
		}
		return false
	}

	if len(c.TrustedProxyCIDRs) > 0 {
		nets, err := parseCIDRs(c.TrustedProxyCIDRs)
		if err != nil {
			return false
		}
		for _, n := range nets {
			if n.Contains(ip) {
				return true
			}
		}
		return false
	}

	return ip.IsLoopback()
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

// ResolveUDPAddrWithTimeout resolves host:port using a fast path for numeric IPs
// and a context-bounded lookup for DNS hostnames.
func ResolveUDPAddrWithTimeout(addr string, timeout time.Duration) (*net.UDPAddr, error) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return nil, fmt.Errorf("invalid UDP port %q", portStr)
	}

	if parsed, parseErr := netip.ParseAddr(host); parseErr == nil {
		return &net.UDPAddr{
			IP:   net.IP(parsed.AsSlice()),
			Port: port,
			Zone: parsed.Zone(),
		}, nil
	}

	if timeout <= 0 {
		timeout = nodeResolveTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("no IP addresses found for %q", host)
	}
	// Prefer IPv4 because Impostor commonly binds IPv4 only (avoiding localhost -> ::1).
	chosen := ips[0]
	for _, ip := range ips {
		if ip.IP != nil && ip.IP.To4() != nil {
			chosen = ip
			break
		}
	}
	return &net.UDPAddr{
		IP:   chosen.IP,
		Port: port,
		Zone: chosen.Zone,
	}, nil
}

func validateEndpointPath(fieldName, p string) error {
	if p == "" || !strings.HasPrefix(p, "/") {
		return fmt.Errorf("%s must start with '/'", fieldName)
	}
	if p == "/" {
		return fmt.Errorf("%s must not be '/'", fieldName)
	}
	for i := 0; i < len(p); i++ {
		ch := p[i]
		if ch < 0x20 || ch == 0x7f || strings.ContainsRune(" \t\r\n?#{}*\\", rune(ch)) {
			return fmt.Errorf("%s contains invalid character %q", fieldName, ch)
		}
	}
	if path.Clean(p) != p {
		return fmt.Errorf("%s must be a clean static path without trailing slash, '//', or dot segments: %q", fieldName, p)
	}
	return nil
}

func parseCIDRs(rawList []string) ([]*net.IPNet, error) {
	if len(rawList) == 0 {
		return nil, nil
	}
	nets := make([]*net.IPNet, 0, len(rawList))
	for _, raw := range rawList {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		_, ipNet, err := net.ParseCIDR(trimmed)
		if err != nil {
			return nil, fmt.Errorf("invalid trusted_proxy_cidrs entry %q: %w", raw, err)
		}
		nets = append(nets, ipNet)
	}
	return nets, nil
}
