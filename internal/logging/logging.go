// Package logging 初始化结构化日志（slog JSON，输出到 stdout，便于 Docker/Loki 采集）。
package logging

import (
	"log/slog"
	"os"
	"strings"
)

// Setup 返回带 service / instance 字段的 Logger。
func Setup(level, service, instance string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})
	logger := slog.New(h).With("service", service, "instance", instance)
	slog.SetDefault(logger)
	return logger
}
