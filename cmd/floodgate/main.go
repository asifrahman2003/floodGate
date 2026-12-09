// File: cmd/floodgate/main.go
// Author: Asifur Rahman
// Purpose: Entry point: load the config, start the gateway, and shut down cleanly on SIGTERM.

// Command floodgate is a rate-limiting reverse proxy.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/redis/go-redis/v9"

	"github.com/asifrahman2003/floodGate/internal/clock"
	"github.com/asifrahman2003/floodGate/internal/config"
	"github.com/asifrahman2003/floodGate/internal/gateway"
	"github.com/asifrahman2003/floodGate/internal/metrics"
)

// version is overwritten at build time with -ldflags "-X main.version=...",
// so a running binary can say exactly which commit it came from.
var version = "dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "floodgate:", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String("config", "config/example.yaml", "path to the YAML config")
	listen := flag.String("listen", "", "address to listen on, overriding the config (such as :8080)")
	check := flag.Bool("check", false, "validate the config and exit")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("floodGate", version)
		return nil
	}

	cfg, err := config.Load(*configPath, config.Overrides{Listen: *listen})
	if err != nil {
		return err
	}
	if *check {
		fmt.Printf("%s: OK (%d rules, upstream %s)\n", *configPath, len(cfg.Rules), cfg.Upstream)
		return nil
	}

	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	redis.SetLogger(gateway.RedisLogger(log))

	gw, err := gateway.New(cfg, clock.Real{}, metrics.New(), log)
	if err != nil {
		return err
	}
	defer func() { _ = gw.Close() }()

	// SIGTERM is how Render (and Docker) ask a process to stop.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go gw.RunCleanup(ctx)

	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	log.Info("floodGate started", "version", version, "listen", ln.Addr().String(),
		"upstream", cfg.Upstream, "rules", len(cfg.Rules), "store", cfg.Store)

	err = gateway.Serve(ctx, gateway.NewServer(gw, cfg.Timeouts), ln, cfg.Timeouts.Shutdown)
	if errors.Is(err, context.DeadlineExceeded) {
		log.Warn("shutdown grace period ran out; remaining connections were closed")
		return nil
	}
	if err == nil {
		log.Info("floodGate stopped")
	}
	return err
}
