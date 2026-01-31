package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/kelseyhightower/envconfig"
	"github.com/flatheadmill/vaporwave"
)

type configuration struct {
	Namespace string `envconfig:"namespace" default:"neon"`
	Port      int    `default:"3000"`
}

type logging struct {
	LogLevel  string `envconfig:"log_level"`
	LogFormat string `envconfig:"log_format"`
}

func run() error {
	var conf configuration
	err := envconfig.Process("vaporwave", &conf)
	if err != nil {
		return fmt.Errorf("unable to read environment: %w", err)
	}

	// Create compute hook
	h, err := vaporwave.NewComputeHook(conf.Namespace)
	if err != nil {
		return fmt.Errorf("failed to create compute hook: %w", err)
	}

	// Create HTTP server
	srv := vaporwave.NewServer(h)

	// Handle shutdown gracefully
	ctx, cancel := context.WithCancel(context.Background())
	idleConnsClosed := make(chan error)

	go func() {
		defer close(idleConnsClosed)
		sigint := make(chan os.Signal, 1)
		signal.Notify(sigint, os.Interrupt, syscall.SIGINT, syscall.SIGTERM)
		<-sigint

		slog.Info("shutting down vaporwave")
		cancel()

		// Stop the hook
		h.Stop()

		// Shutdown the server
		if err := srv.Shutdown(ctx); err != nil {
			idleConnsClosed <- fmt.Errorf("HTTP server shutdown: %w", err)
		} else {
			idleConnsClosed <- nil
		}
	}()

	// Start HTTP server (blocks until shutdown)
	slog.Info("starting vaporwave", "namespace", conf.Namespace, "port", conf.Port)
	if err := srv.Start(fmt.Sprintf(":%d", conf.Port)); err != nil {
		return fmt.Errorf("server failed: %w", err)
	}

	// Wait for clean shutdown
	err = <-idleConnsClosed
	if err != nil {
		return err
	}

	return nil
}

func main() {
	// Bootstrap logging configuration before main run
	err := func() error {
		var err error
		var conf logging
		_ = envconfig.Process("vaporwave", &conf)

		var level slog.Level
		switch conf.LogLevel {
		case "debug":
			level = slog.LevelDebug
		case "info":
			level = slog.LevelInfo
		case "":
			fallthrough
		case "warn":
			level = slog.LevelWarn
		case "error":
			level = slog.LevelError
		default:
			err = fmt.Errorf(`invalid logging level "%s", valid levels are debug, info, warn or error`,
				conf.LogLevel)
			level = slog.LevelWarn
		}

		switch conf.LogFormat {
		case "":
			fallthrough
		case "text":
			slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level})))
		case "json":
			slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})))
		default:
			err = fmt.Errorf(`invalid logging format "%s", valid formats are text or json`, conf.LogFormat)
			slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})))
		}
		return err
	}()

	if err != nil {
		slog.Error("cannot configure logging", "error", err.Error())
		os.Exit(1)
	}

	err = run()
	if err != nil {
		slog.Error("program exited abnormally", "error", err.Error())
		os.Exit(1)
	}
}
