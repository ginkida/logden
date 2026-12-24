package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestSpoolOldestTracksPendingFilesAcrossRestart(t *testing.T) {
	cfg := testConfig()
	cfg.spoolDir = t.TempDir()
	old := time.Now().Add(-time.Hour).Truncate(time.Second)
	newer := old.Add(30 * time.Minute)
	for name, stamp := range map[string]time.Time{
		"1-000000000001.ndjson":           old,
		"1-000000000002.ndjson":           newer,
		"1-000000000003.ndjson.bad":       old.Add(-time.Hour),
		"1-000000000004.ndjson.tmp":       old.Add(-time.Hour),
		"1-000000000005.ndjson.delivered": old.Add(-time.Hour),
	} {
		path := filepath.Join(cfg.spoolDir, name)
		if err := os.WriteFile(path, []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want int64) {
		t.Helper()
		// A fresh ingester has no in-memory age history; metadata must suffice.
		s := newServer(cfg)
		s.ingest.updateSpoolGauge()
		if got := s.m.spoolOldest.Load(); got != want {
			t.Fatalf("oldest timestamp = %d, want %d", got, want)
		}
		if !strings.Contains(s.m.render(), "\nlogden_spool_oldest_timestamp_seconds "+strconv.FormatInt(want, 10)+"\n") {
			t.Fatal("oldest timestamp missing from metrics exposition")
		}
	}
	check(old.Unix())
	if err := os.Remove(filepath.Join(cfg.spoolDir, "1-000000000001.ndjson")); err != nil {
		t.Fatal(err)
	}
	check(newer.Unix())
	if err := os.Remove(filepath.Join(cfg.spoolDir, "1-000000000002.ndjson")); err != nil {
		t.Fatal(err)
	}
	check(0) // quarantine and temporary files do not represent pending delivery
}
