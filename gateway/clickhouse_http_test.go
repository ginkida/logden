package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

func TestClickHouseRedirectsNeverReceiveRequests(t *testing.T) {
	for _, code := range []int{301, 302, 303, 307, 308} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			var forwarded atomic.Int64
			other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				forwarded.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				if r.Method == http.MethodGet {
					_, _ = io.WriteString(w, "1\n")
				}
			}))
			defer other.Close()
			ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Location", other.URL)
				w.WriteHeader(code)
			}))
			defer ch.Close()
			cfg := testConfig()
			cfg.chBaseURL, cfg.chKey, cfg.spoolDir = ch.URL, "private-key", t.TempDir()
			s := newServer(cfg)
			defer s.ingest.client.CloseIdleConnections()
			defer s.ready.client.CloseIdleConnections()
			s.ingest.flush([][]byte{[]byte(`{"project":"p","message":"preserve"}`)})
			if s.m.inserted.Load() != 0 || s.m.spoolFiles.Load() != 1 || s.m.dropped.Load() != 0 {
				t.Fatal("redirected INSERT must remain in the spool without claiming delivery")
			}
			if s.ready.check() || s.m.chReachable.Load() != 0 {
				t.Fatal("redirect must not prove ClickHouse readiness")
			}
			if forwarded.Load() != 0 {
				t.Fatal("redirect destination received ClickHouse requests")
			}
		})
	}
}

func TestReadinessRequiresCompleteResponse(t *testing.T) {
	for _, tc := range []struct {
		name, body, exception string
		truncated, ready      bool
	}{
		{name: "normal", body: "1\n", ready: true},
		{name: "zero exception", body: "1\n", exception: "0", ready: true},
		{name: "incomplete", body: "1\n", truncated: true},
		{name: "exception", body: "1\n", exception: "209"},
		{name: "late error", body: "1" + strings.Repeat(" ", 15) + "Code: 241"},
		{name: "empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.truncated {
					w.Header().Set("Content-Length", "10")
				}
				if tc.exception != "" {
					w.Header().Set("X-ClickHouse-Exception-Code", tc.exception)
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			defer ch.Close()
			cfg := testConfig()
			cfg.chBaseURL = ch.URL
			s := newServer(cfg)
			defer s.ready.client.CloseIdleConnections()
			if got := s.ready.check(); got != tc.ready {
				t.Fatalf("ready = %v, want %v", got, tc.ready)
			}
		})
	}
}
