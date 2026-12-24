package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestStartupReplaysExistingSpoolImmediately(t *testing.T) {
	const body = `{"project":"p","message":"from before restart"}`
	received := make(chan string, 1)
	ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		select {
		case received <- string(data):
		default:
			t.Error("batch delivered more than once")
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer ch.Close()
	cfg := testConfig()
	cfg.chBaseURL, cfg.spoolDir = ch.URL, t.TempDir()
	cfg.replayInterval = time.Hour
	path := filepath.Join(cfg.spoolDir, "1-000000000001.ndjson")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	s := newServer(cfg)
	s.ingest.start()
	defer s.ingest.stop()
	defer s.ingest.client.CloseIdleConnections()
	select {
	case got := <-received:
		if got != body {
			t.Fatalf("replayed body = %q, want %q", got, body)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("existing backlog was not replayed at startup")
	}
	waitFor(t, 2*time.Second, func() bool {
		return s.m.spoolFiles.Load() == 0 && s.m.inserted.Load() == 1
	})
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("confirmed batch must be retired: %v", err)
	}
}
