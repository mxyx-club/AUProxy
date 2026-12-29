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

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	shutdownDone := make(chan struct{})

	go func() {
		defer close(shutdownDone)
		sig := <-sigCh
		if cfg.ShutdownDrainSeconds > 0 {
			logger.Printf("received signal %s, entering graceful drain (max %ds; send second signal to force close)...", sig, cfg.ShutdownDrainSeconds)
			relayServer.StartDraining()
			drainCtx, drainCancel := context.WithTimeout(context.Background(), time.Duration(cfg.ShutdownDrainSeconds)*time.Second)
			drainedCh := make(chan bool, 1)
			go func() {
				drainedCh <- relayServer.WaitDrained(drainCtx)
			}()
			select {
			case drained := <-drainedCh:
				if drained {
					logger.Printf("all active sessions drained cleanly")
				} else {
					logger.Printf("graceful drain timeout (%ds) reached; closing remaining sessions", cfg.ShutdownDrainSeconds)
				}
			case sig2 := <-sigCh:
				logger.Printf("received second signal %s during drain; forcing immediate shutdown", sig2)
			}
			drainCancel()
		} else {
			logger.Printf("received signal %s, draining and shutting down...", sig)
		}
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
