package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestInsertAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		name, body, exception string
		truncated, wantError  bool
	}{
		{name: "empty"},
		{name: "whitespace", body: "\n"},
		{name: "zero exception", exception: "0"},
		{name: "late exception", body: "Code: 241. DB::Exception: Memory limit exceeded", wantError: true},
		{name: "exception header", exception: "209", wantError: true},
		{name: "truncated response", truncated: true, wantError: true},
		{name: "wrong upstream", body: "<html>proxy login</html>", wantError: true},
		{name: "oversized response", body: strings.Repeat(" ", 1024), wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("wait_end_of_query") != "1" || r.URL.Query().Get("wait_for_async_insert") != "1" {
					t.Error("INSERT must wait for query completion and async flush")
				}
				_, _ = io.Copy(io.Discard, r.Body)
				if tc.exception != "" {
					w.Header().Set("X-ClickHouse-Exception-Code", tc.exception)
				}
				if tc.truncated {
					w.Header().Set("Content-Length", "10")
				}
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer ch.Close()
			cfg := testConfig()
			cfg.chBaseURL = ch.URL
			ing := newServer(cfg).ingest
			defer ing.client.CloseIdleConnections()
			if err := ing.insertOnce([]byte(`{"message":"test"}`)); (err != nil) != tc.wantError {
				t.Fatalf("insertOnce error = %v, want error = %v", err, tc.wantError)
			}
		})
	}
}

func TestUnconfirmedInsertSurvivesReplay(t *testing.T) {
	var recovered atomic.Bool
	ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
		if !recovered.Load() {
			_, _ = io.WriteString(w, "Code: 241. DB::Exception: Memory limit exceeded")
		}
	}))
	defer ch.Close()
	cfg := testConfig()
	cfg.chBaseURL, cfg.spoolDir = ch.URL, t.TempDir()
	s := newServer(cfg)
	defer s.ingest.client.CloseIdleConnections()
	body := []byte(`{"project":"p","message":"keep me"}`)
	s.ingest.flush([][]byte{body})
	names := spoolNames(t, cfg.spoolDir)
	if len(names) != 1 || s.m.inserted.Load() != 0 || s.m.dropped.Load() != 0 {
		t.Fatal("unconfirmed insertion must spool without claiming delivery or loss")
	}
	s.ingest.replayOnce()
	got, err := os.ReadFile(filepath.Join(cfg.spoolDir, names[0]))
	if err != nil || string(got) != string(body) || s.m.inserted.Load() != 0 {
		t.Fatalf("failed replay must preserve original batch: body=%q err=%v", got, err)
	}
	recovered.Store(true)
	s.ingest.replayOnce()
	if len(spoolNames(t, cfg.spoolDir)) != 0 || s.m.inserted.Load() != 1 || s.m.dropped.Load() != 0 {
		t.Fatal("confirmed replay must retire the file and count delivery once")
	}
}
