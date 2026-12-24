package main

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadConfigRejectsMalformedSettings(t *testing.T) {
	for _, key := range []string{
		"BUFFER_SIZE", "BUFFER_MAX_BYTES", "BATCH_SIZE", "MAX_RETRIES",
		"SPOOL_MAX_FILES", "SPOOL_MAX_BYTES", "MAX_BODY_BYTES",
		"MAX_INFLIGHT_BODY_BYTES", "MAX_MESSAGE_BYTES", "MAX_CONTEXT_BYTES",
		"MAX_BATCH_EVENTS", "FLUSH_INTERVAL", "REPLAY_INTERVAL", "RETENTION",
		"RATE_LIMIT_RPS", "RATE_BURST", "LOG_LEVEL",
	} {
		t.Run(key, func(t *testing.T) {
			t.Setenv("LOG_TOKEN", "test-token")
			t.Setenv("LOG_TOKEN_FILE", "")
			t.Setenv(key, "malformed-sensitive-value")
			_, err := loadConfig()
			if err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("expected error naming %s, got %v", key, err)
			}
			if strings.Contains(err.Error(), "malformed-sensitive-value") {
				t.Fatal("error must not echo environment values")
			}
		})
	}
}

func TestLoadConfigReportsAllParseErrors(t *testing.T) {
	t.Setenv("LOG_TOKEN", "test-token")
	t.Setenv("LOG_TOKEN_FILE", "")
	t.Setenv("BATCH_SIZE", "999999999999999999999999999999")
	t.Setenv("FLUSH_INTERVAL", "100000000000000000000h")
	t.Setenv("RATE_LIMIT_RPS", "NaN")
	_, err := loadConfig()
	for _, key := range []string{"BATCH_SIZE", "FLUSH_INTERVAL", "RATE_LIMIT_RPS"} {
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("missing %s in aggregated error: %v", key, err)
		}
	}
}

func TestLoadConfigEmptySettingsKeepDefaults(t *testing.T) {
	t.Setenv("LOG_TOKEN", "test-token")
	for _, key := range []string{
		"LOG_TOKEN_FILE", "CLICKHOUSE_PASSWORD_FILE", "METRICS_TOKEN_FILE",
		"BATCH_SIZE", "FLUSH_INTERVAL", "RATE_LIMIT_RPS", "RATE_BURST", "LOG_LEVEL",
	} {
		t.Setenv(key, "")
	}
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.batchSize != 500 || cfg.flushInterval.String() != "1s" || cfg.rateLimit != 0 || cfg.rateBurst != 0 || cfg.logLevel.String() != "INFO" {
		t.Fatal("empty settings must preserve shipped defaults")
	}
}

func TestLoadConfigRateBounds(t *testing.T) {
	for _, key := range []string{"RATE_LIMIT_RPS", "RATE_BURST"} {
		for _, value := range []string{"NaN", "+Inf", "-Inf", "1e999", "-1"} {
			t.Run(key+"/"+value, func(t *testing.T) {
				t.Setenv("LOG_TOKEN", "test-token")
				t.Setenv("LOG_TOKEN_FILE", "")
				t.Setenv(key, value)
				if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), key) {
					t.Fatalf("invalid rate must fail startup: %v", err)
				}
			})
		}
	}
}

func TestConfiguredSecretFileMustBeUsable(t *testing.T) {
	for _, key := range []string{"LOG_TOKEN", "CLICKHOUSE_PASSWORD", "METRICS_TOKEN"} {
		for _, state := range []string{"missing", "directory", "empty", "valid"} {
			t.Run(key+"/"+state, func(t *testing.T) {
				t.Setenv("LOG_TOKEN", "test-token")
				t.Setenv("LOG_TOKEN_FILE", "")
				t.Setenv(key, "fallback-must-not-win")
				path := filepath.Join(t.TempDir(), "secret")
				switch state {
				case "directory":
					path = t.TempDir()
				case "empty", "valid":
					value := " \n\t"
					if state == "valid" {
						value = "  file-secret\n"
					}
					if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				t.Setenv(key+"_FILE", path)
				cfg, err := loadConfig()
				if state != "valid" {
					if err == nil || !strings.Contains(err.Error(), key+"_FILE") {
						t.Fatalf("unusable secret file must fail startup: %v", err)
					}
					if strings.Contains(err.Error(), path) || strings.Contains(err.Error(), "fallback-must-not-win") {
						t.Fatal("error exposed secret source or value")
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				got := map[string]string{"LOG_TOKEN": cfg.tokens[0], "CLICKHOUSE_PASSWORD": cfg.chKey, "METRICS_TOKEN": cfg.metricsToken}[key]
				if got != "file-secret" {
					t.Fatalf("file must win and be trimmed: %q", got)
				}
			})
		}
	}
}

func TestConfigByteFloorDoesNotOverflow(t *testing.T) {
	cfg := validBaseConfig()
	cfg.maxBodyBytes = math.MaxInt64
	cfg.bufferMaxBytes = math.MaxInt64
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "BUFFER_MAX_BYTES") {
		t.Fatalf("an overflowing doubled body cap must not bypass validation: %v", err)
	}
}
