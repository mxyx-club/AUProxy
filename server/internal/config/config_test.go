package config

import (
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestLoadRejectsUnknownFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(`{"relay_tokne":"oops"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("expected error for unknown JSON field")
	}
}

func TestValidateChecksPathsAndKeepalive(t *testing.T) {
	cfg := Default()
	cfg.WsPath = "/same"
	cfg.HealthPath = "/same"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when ws_path == health_path")
	}

	cfg = Default()
	cfg.IdleKeepaliveSeconds = 20
	cfg.ReadTimeoutSeconds = 20
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when idle_keepalive_seconds >= read_timeout_seconds")
	}

	cfg = Default()
	cfg.IdleKeepaliveSeconds = ClientIdleWatchdogSeconds
	cfg.ReadTimeoutSeconds = 30
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when idle_keepalive_seconds >= client idle watchdog")
	}

	cfg = Default()
	cfg.IdleKeepaliveSeconds = 20
	cfg.ReadTimeoutSeconds = 30
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when idle_keepalive_seconds=20 exceeds client idle watchdog")
	}

	invalidPaths := []string{
		"/",
		"/ws-tunnel/",
		"/ws/{id}",
		"/ws tunnel",
		"/ws//tunnel",
		"/ws/../a",
		"/ws?a=1",
		"/ws#frag",
		"/ws*",
		"ws-tunnel",
	}
	for _, p := range invalidPaths {
		cfg = Default()
		cfg.WsPath = p
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected error for invalid ws_path %q", p)
		}
		cfg = Default()
		cfg.HealthPath = p
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected error for invalid health_path %q", p)
		}
	}

	cfg = Default()
	cfg.WsPath = "/api/v1/ws-tunnel"
	cfg.HealthPath = "/api/v1/healthz"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected nested valid static paths to pass, got %v", err)
	}

	// Verify updated production defaults and bounds.
	def := Default()
	if def.IdleKeepaliveSeconds != 2 || def.ReadTimeoutSeconds != 10 || def.MaxSessionsPerIP != 32 ||
		def.ReplayMaxFrames != 1024 || def.UnreliableTTLMs != 200 || def.ShutdownDrainSeconds != 0 {
		t.Fatalf("unexpected defaults: %+v", def)
	}

	cfg = Default()
	cfg.UnreliableTTLMs = -1
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for negative unreliable_ttl_ms")
	}

	cfg = Default()
	cfg.ShutdownDrainSeconds = -1
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for negative shutdown_drain_seconds")
	}
}

func TestResolveUDPAddrWithTimeoutPrefersIPv4ForLocalhost(t *testing.T) {
	addr, err := ResolveUDPAddrWithTimeout("localhost:22023", 0)
	if err != nil {
		t.Fatalf("resolve localhost: %v", err)
	}
	if addr.Port != 22023 {
		t.Fatalf("expected port 22023, got %d", addr.Port)
	}
	if addr.IP.To4() == nil {
		t.Fatalf("expected IPv4 preference for localhost, got %v", addr.IP)
	}
}

func TestTrustedProxyCIDRsAndDefaultLoopbackOnly(t *testing.T) {
	cfg := Default()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config validate: %v", err)
	}

	if !cfg.IsTrustedProxyIP(net.ParseIP("127.0.0.1")) {
		t.Fatal("expected loopback IP to be trusted by default")
	}
	if cfg.IsTrustedProxyIP(net.ParseIP("10.0.0.5")) {
		t.Fatal("expected arbitrary private LAN IP NOT to be trusted when trusted_proxy_cidrs is empty")
	}

	cfg.TrustedProxyCIDRs = []string{"10.0.0.0/24"}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate with valid CIDR: %v", err)
	}
	if !cfg.IsTrustedProxyIP(net.ParseIP("10.0.0.5")) {
		t.Fatal("expected IP inside trusted_proxy_cidrs to be trusted")
	}
	if cfg.IsTrustedProxyIP(net.ParseIP("127.0.0.1")) {
		t.Fatal("expected IP outside explicit trusted_proxy_cidrs not to be trusted")
	}

	cfg.TrustedProxyCIDRs = []string{"not-a-cidr"}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for malformed trusted_proxy_cidrs")
	}
}

func TestApplyEnvNodesSelectsFirstNodeDeterministically(t *testing.T) {
	t.Setenv("AUPROXY_NODES", "hk=127.0.0.1:22025,sg=127.0.0.1:22026")
	cfg := Default()
	cfg.DefaultNode = "missing"
	if err := applyEnv(cfg); err != nil {
		t.Fatalf("applyEnv: %v", err)
	}
	if cfg.DefaultNode != "hk" {
		t.Fatalf("expected deterministic first node 'hk', got %q", cfg.DefaultNode)
	}
}
