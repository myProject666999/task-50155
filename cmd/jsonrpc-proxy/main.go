// Command jsonrpc-proxy is the multiplexing proxy between the agent platform
// (JSON-RPC over stdin/stdout) and community tool child processes.
//
// Usage:
//
//	jsonrpc-proxy -config tools.json [-journal ./proxy.journal] [-log-level info]
//
// Config file schema:
//
//	{
//	  "default_timeout_ms": 30000,
//	  "platform_framing": "line",
//	  "tools": [
//	    {"name": "calc", "command": "/usr/bin/python3",
//	     "args": ["calc.py"], "framing": "line", "timeout_ms": 5000}
//	  ]
//	}
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"jsonrpcproxy/internal/framing"
	"jsonrpcproxy/internal/journal"
	"jsonrpcproxy/internal/proxy"
)

type toolSpec struct {
	Name      string   `json:"name"`
	Command   string   `json:"command"`
	Args      []string `json:"args"`
	Framing   string   `json:"framing"`
	TimeoutMS int64    `json:"timeout_ms"`
}

type fileConfig struct {
	DefaultTimeoutMS int64      `json:"default_timeout_ms"`
	PlatformFraming  string     `json:"platform_framing"`
	Tools            []toolSpec `json:"tools"`
}

func main() {
	cfgPath := flag.String("config", "", "path to tool config JSON")
	journalPath := flag.String("journal", "proxy.journal", "crash-recovery journal path (empty disables)")
	logLevel := flag.String("log-level", "info", "debug|info|warn|error")
	flag.Parse()

	log := newLogger(*logLevel)

	if *cfgPath == "" {
		fmt.Fprintln(os.Stderr, "missing -config")
		os.Exit(2)
	}
	cfgBytes, err := os.ReadFile(*cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read config: %v\n", err)
		os.Exit(2)
	}
	var fc fileConfig
	if err := json.Unmarshal(cfgBytes, &fc); err != nil {
		fmt.Fprintf(os.Stderr, "parse config: %v\n", err)
		os.Exit(2)
	}

	// Replay the crash-recovery journal before serving any traffic.
	var jrnl *journal.Journal
	if *journalPath != "" {
		if err := os.MkdirAll(filepath.Dir(*journalPath), 0o755); err != nil && !os.IsNotExist(err) {
			fmt.Fprintf(os.Stderr, "journal dir: %v\n", err)
			os.Exit(1)
		}
		entries, jerr := openJournal(*journalPath, log)
		if jerr != nil {
			fmt.Fprintf(os.Stderr, "journal: %v\n", jerr)
			os.Exit(1)
		}
		jrnl = entries.j
		reportRecovered(entries.entries, log)
	}

	opts := proxy.Options{
		PlatformIn:   os.Stdin,
		PlatformOut:  os.Stdout,
		PlatformMode: parseMode(fc.PlatformFraming),
		Journal:      jrnl,
		Log:          log,
		Stderr:       os.Stderr,
	}
	if fc.DefaultTimeoutMS > 0 {
		opts.DefaultTTL = time.Duration(fc.DefaultTimeoutMS) * time.Millisecond
	}
	p := proxy.New(opts)
	for _, ts := range fc.Tools {
		cfg := proxy.Config{
			Name:          ts.Name,
			Command:       ts.Command,
			Args:          ts.Args,
			OutputFraming: parseMode(ts.Framing),
		}
		if ts.TimeoutMS > 0 {
			cfg.Timeout = time.Duration(ts.TimeoutMS) * time.Millisecond
		}
		if err := p.AddTool(cfg); err != nil {
			log.Error("failed to launch tool", "name", ts.Name, "err", err)
			fmt.Fprintf(os.Stderr, "launch tool %s: %v\n", ts.Name, err)
			os.Exit(1)
		}
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	runErr := p.Run(ctx)
	p.Stop()
	if jrnl != nil {
		_ = jrnl.Close()
	}
	if runErr != nil {
		log.Error("proxy stopped with error", "err", runErr)
		os.Exit(1)
	}
}

type openedJournal struct {
	j       *journal.Journal
	entries []journal.Entry
}

func openJournal(path string, log *slog.Logger) (openedJournal, error) {
	j, entries, err := journal.Open(path)
	if err != nil {
		return openedJournal{}, err
	}
	return openedJournal{j: j, entries: entries}, nil
}

func reportRecovered(entries []journal.Entry, log *slog.Logger) {
	if len(entries) == 0 {
		log.Info("journal replayed: no outstanding requests")
		return
	}
	log.Warn("journal replayed: requests left unanswered at previous stop", "count", len(entries))
	for _, e := range entries {
		log.Warn("unanswered request", "tool", e.Tool, "id", string(e.ID))
	}
}

func parseMode(s string) framing.Mode {
	switch s {
	case "content-length", "cl", "lsp":
		return framing.ModeContentLength
	default:
		return framing.ModeLine
	}
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))
}
