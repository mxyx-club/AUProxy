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

	relayServer := relay.NewServer(cfg, logger)
	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           relayServer,
		ReadHeaderTimeout: 10 * time.Second,
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		sig := <-sigCh
		logger.Printf("received signal %s, shutting down...", sig)
		relayServer.CloseAll()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(ctx)
	}()

	logger.Printf("listening on %s (ws=%s health=%s default_node=%s nodes=%v)",
		cfg.ListenAddr, cfg.WsPath, cfg.HealthPath, cfg.DefaultNode, cfg.Nodes)

	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Fatalf("server failed: %v", err)
	}
	logger.Printf("shutdown complete")
}
