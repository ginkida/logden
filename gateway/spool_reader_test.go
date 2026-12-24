package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestSpoolReaderCountsNonemptyRows(t *testing.T) {
	for _, tc := range []struct {
		body string
		rows int64
	}{
		{"", 0}, {" \r\n\t\n", 0}, {"{}", 1}, {"{}\n", 1}, {"{}\n\n {}\r\n", 2},
		{"{\"message\":\"" + strings.Repeat("x", 100000) + "\"}\n{}", 2},
	} {
		path := filepath.Join(t.TempDir(), "batch.ndjson")
		if err := os.WriteFile(path, []byte(tc.body), 0o600); err != nil {
			t.Fatal(err)
		}
		f, count, size, err := openSpoolBatch(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(io.NewSectionReader(f, 0, size))
		_ = f.Close()
		if err != nil || count != tc.rows || string(got) != tc.body {
			t.Fatalf("count=%d want=%d size=%d err=%v", count, tc.rows, size, err)
		}
	}
}

func TestSpoolReaderHonorsShutdown(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch.ndjson")
	if err := os.WriteFile(path, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	close(stop)
	f, _, _, err := openSpoolBatch(path, stop)
	if f != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("file=%v error=%v", f, err)
	}
}

func TestLargeSpoolStreamsWithBoundedAllocation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "1-000000000001.ndjson")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	block := []byte(`{"message":"` + strings.Repeat("x", 1<<20) + "\"}\n")
	wantHash := sha256.New()
	for i := 0; i < 16; i++ {
		if _, err := f.Write(block); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		_, _ = wantHash.Write(block)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	wantSize := int64(16 * len(block))
	wantSum := wantHash.Sum(nil)
	ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hash := sha256.New()
		n, err := io.Copy(hash, r.Body)
		if err != nil || n != wantSize || r.ContentLength != wantSize || !bytes.Equal(hash.Sum(nil), wantSum) {
			t.Errorf("stream changed: bytes=%d length=%d err=%v", n, r.ContentLength, err)
			w.WriteHeader(500)
			return
		}
		w.WriteHeader(200)
	}))
	defer ch.Close()
	cfg := testConfig()
	cfg.chBaseURL, cfg.spoolDir = ch.URL, dir
	s := newServer(cfg)
	defer s.ingest.client.CloseIdleConnections()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	s.ingest.replayOnce()
	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	// This measures cumulative allocations, so GC timing cannot hide a full
	// ReadFile allocation. Allow ample room for transport setup and test output.
	if allocated > 8<<20 {
		t.Fatalf("replaying 16 MiB allocated %d bytes", allocated)
	}
	if s.m.inserted.Load() != 16 || s.m.spoolFiles.Load() != 0 {
		t.Fatal("streamed batch was not confirmed and retired")
	}
	t.Logf("replayed %d bytes with %d bytes allocated", wantSize, allocated)
}
