package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/auproxy/server/internal/config"
	"github.com/auproxy/server/internal/relay"
)

func main() {
	configPath := flag.String("config", "", "path to JSON config file (optional; defaults and env overrides apply)")
	flag.Parse()

	logger := log.New(os.Stdout, "[auproxy-relay] ", log.LstdFlags|log.Lmsgprefix)

	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Fatalf("failed to load config: %v", err)
	}
	if cfg.ResumeGraceSeconds <= 30 {
		logger.Printf("warning: resume_grace_seconds=%d is <= default client ResumeTimeoutSeconds (30s); consider >= 45s in production", cfg.ResumeGraceSeconds)
	}

	relayServer := relay.NewServer(cfg, logger)
	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           relayServer,
		ReadHeaderTimeout: 10 * time.Second,
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	shutdownDone := make(chan struct{})

	go func() {
		defer close(shutdownDone)
		sig := <-sigCh
		logger.Printf("received signal %s, draining and shutting down...", sig)
		relayServer.CloseAll()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(ctx); err != nil {
			logger.Printf("http shutdown error: %v", err)
		}
	}()

	logger.Printf("listening on %s (ws=%s health=%s default_node=%s nodes=%v)",
		cfg.ListenAddr, cfg.WsPath, cfg.HealthPath, cfg.DefaultNode, cfg.Nodes)

	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Fatalf("server failed: %v", err)
	}
	<-shutdownDone
	logger.Printf("shutdown complete")
}
