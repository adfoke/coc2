package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.uber.org/zap"

	"coc2/internal/agent"
	"coc2/internal/common"
	"coc2/internal/logging"
)

func main() {
	cfg := agent.Config{}
	var tags string
	var logOpts logging.Options
	var memLimitMB int
	var showVersion bool

	defaultToken := os.Getenv("COC2_TOKEN")
	if defaultToken == "" {
		defaultToken = "coc2-dev-token"
	}

	flag.StringVar(&cfg.ServerURL, "server", "ws://127.0.0.1:8080/ws/agent", "server websocket url")
	flag.StringVar(&cfg.Token, "token", defaultToken, "shared agent token (defaults to COC2_TOKEN env)")
	flag.StringVar(&cfg.AgentID, "agent-id", "", "agent id")
	flag.StringVar(&tags, "tags", "", "comma separated tags")
	flag.DurationVar(&cfg.HeartbeatInterval, "heartbeat", 30*time.Second, "heartbeat interval")
	flag.DurationVar(&cfg.MaxBackoff, "max-backoff", 30*time.Second, "max reconnect backoff")
	flag.StringVar(&cfg.ServerName, "server-name", "", "tls server name")
	flag.StringVar(&cfg.CACertFile, "ca-cert", "", "ca cert file")
	flag.StringVar(&cfg.ClientCertFile, "client-cert", "", "client cert file")
	flag.StringVar(&cfg.ClientKeyFile, "client-key", "", "client key file")
	flag.StringVar(&logOpts.File, "log-file", "", "log to this file with size rotation (default: stderr)")
	flag.StringVar(&logOpts.Level, "log-level", "info", "debug|info|warn|error")
	flag.IntVar(&logOpts.MaxSizeMB, "log-max-size-mb", logging.DefaultMaxSizeMB, "rotate the log file above this size (MB)")
	flag.IntVar(&logOpts.MaxBackups, "log-max-backups", logging.DefaultMaxBackups, "rotated log files to keep")
	flag.IntVar(&logOpts.MaxAgeDays, "log-max-age-days", logging.DefaultMaxAgeDays, "days to keep rotated log files")
	flag.BoolVar(&logOpts.Compress, "log-compress", false, "gzip rotated log files")
	flag.IntVar(&memLimitMB, "mem-limit-mb", agent.DefaultMemoryLimitMB, "soft Go runtime memory limit in MiB (0 disables; overridden by GOMEMLIMIT unless explicitly set)")
	flag.BoolVar(&showVersion, "version", false, "print version and exit")
	flag.Parse()

	if showVersion {
		fmt.Println(common.Version)
		return
	}

	memLimitExplicit := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "mem-limit-mb" {
			memLimitExplicit = true
		}
	})
	rtTuning, err := agent.ConfigureRuntimeMemory(memLimitMB, memLimitExplicit)
	if err != nil {
		fmt.Fprintf(os.Stderr, "init runtime memory: %v\n", err)
		os.Exit(1)
	}

	cfg.Tags = parseTags(tags)

	logger, closeLogs, err := logging.New(logOpts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "init logging: %v\n", err)
		os.Exit(1)
	}
	// Flush before the file closes (defers run LIFO, so Sync must be
	// registered after CloseLogs to run before it).
	defer closeLogs()
	defer logger.Sync()

	logger.Debug("runtime memory configured",
		zap.Int("gomaxprocs", rtTuning.MaxProcs),
		zap.Bool("gc_percent_set", rtTuning.GCPercentChanged),
		zap.Int("gc_percent", rtTuning.GCPercent),
		zap.Bool("mem_limit_set", rtTuning.MemoryLimitChanged),
		zap.Int64("mem_limit_bytes", rtTuning.MemoryLimitBytes))

	client, err := agent.New(cfg, logger)
	if err != nil {
		logger.Error("create agent", zap.Error(err))
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := client.Run(ctx); err != nil && ctx.Err() == nil {
		logger.Error("run agent", zap.Error(err))
		os.Exit(1)
	}
}

func parseTags(raw string) []string {
	if raw == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
