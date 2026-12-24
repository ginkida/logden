package main

import (
	"strings"
	"testing"
)

func TestConfiguredIdentifiers(t *testing.T) {
	for _, field := range []string{"CLICKHOUSE_DB", "CLICKHOUSE_TABLE"} {
		for _, name := range []string{"logs", "Logs_2026", "_archive", "", "9logs", "logs.events", "log-events", "logs events", "`logs`", "logs; SELECT 1", "logs\n", "логи"} {
			t.Run(field+"/"+name, func(t *testing.T) {
				cfg := validBaseConfig()
				if field == "CLICKHOUSE_DB" {
					cfg.chDatabase = name
				} else {
					cfg.chTable = name
				}
				valid := name == "logs" || name == "Logs_2026" || name == "_archive"
				err := cfg.validate()
				if valid && err != nil {
					t.Fatal(err)
				}
				if !valid && (err == nil || !strings.Contains(err.Error(), field)) {
					t.Fatalf("expected error naming %s, got %v", field, err)
				}
			})
		}
	}
}
