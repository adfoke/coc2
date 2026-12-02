package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"coc2/internal/common"
	"coc2/internal/logging"
	"coc2/internal/server"
)

func main() {
	cfg, showVersion, err := loadServerConfigWithMeta(os.Args[1:], os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		fmt.Fprintf(os.Stderr, "server config error: %v\n", err)
		os.Exit(1)
	}
	if showVersion {
		fmt.Println(common.Version)
		return
	}
	if err := validateServerConfig(cfg, cfg.AllowDevToken); err != nil {
		fmt.Fprintf(os.Stderr, "server startup refused: %v\n", err)
		os.Exit(1)
	}

	logger, closeLogs, err := logging.New(logging.Options{
		File:       cfg.LogFile,
		Level:      cfg.LogLevel,
		MaxSizeMB:  cfg.LogMaxSizeMB,
		MaxBackups: cfg.LogMaxBackups,
		MaxAgeDays: cfg.LogMaxAgeDays,
		Compress:   cfg.LogCompress,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "init logging: %v\n", err)
		os.Exit(1)
	}
	// Flush before the file closes (defers run LIFO).
	defer closeLogs()
	defer logger.Sync()

	svc, err := server.New(cfg, logger)
	if err != nil {
		logger.Error("create server", zap.Error(err))
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		errCh <- svc.Run()
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := svc.Shutdown(shutdownCtx); err != nil {
			logger.Error("shutdown server", zap.Error(err))
		}
	case err := <-errCh:
		if err != nil {
			logger.Error("run server", zap.Error(err))
			os.Exit(1)
		}
	}
}
