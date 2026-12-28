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
