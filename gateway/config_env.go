package main

import (
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

// configEnv collects parse failures so operators can fix all malformed settings
// in one restart. Empty variables retain the defaults used by Compose. Error
// messages name the setting, but never echo its value or secret file contents.
type configEnv struct {
	errs []error
}

func (e *configEnv) invalid(key, requirement string) {
	e.errs = append(e.errs, fmt.Errorf("%s: %s", key, requirement))
}

func (e *configEnv) integer(key string, def int) int {
	if value := os.Getenv(key); value != "" {
		n, err := strconv.Atoi(value)
		if err == nil {
			return n
		}
		e.invalid(key, "must be an integer within the platform range")
	}
	return def
}

func (e *configEnv) number(key string, def float64) float64 {
	if value := os.Getenv(key); value != "" {
		n, err := strconv.ParseFloat(value, 64)
		if err == nil && !math.IsNaN(n) && !math.IsInf(n, 0) {
			return n
		}
		e.invalid(key, "must be a finite number")
	}
	return def
}

func (e *configEnv) duration(key string, def time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		n, err := time.ParseDuration(value)
		if err == nil {
			return n
		}
		e.invalid(key, "must be a duration such as 500ms, 1s or 720h")
	}
	return def
}

func (e *configEnv) level() slog.Level {
	switch strings.ToLower(strings.TrimSpace(envOr("LOG_LEVEL", "info"))) {
	case "debug":
		return slog.LevelDebug
	case "info":
		return slog.LevelInfo
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		e.invalid("LOG_LEVEL", "must be debug, info, warn, warning or error")
		return slog.LevelInfo
	}
}

func (e *configEnv) secret(key string) string {
	if path := os.Getenv(key + "_FILE"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			e.invalid(key+"_FILE", "cannot read configured secret file")
			return ""
		}
		value := strings.TrimSpace(string(data))
		if value == "" {
			e.invalid(key+"_FILE", "configured secret file is empty")
		}
		return value
	}
	return os.Getenv(key)
}
