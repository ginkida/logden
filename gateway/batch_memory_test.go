package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"
	"weak"
)

func TestWorkerReleasesFlushedRowsWhileIdle(t *testing.T) {
	ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer ch.Close()
	cfg := testConfig()
	cfg.chBaseURL = ch.URL
	cfg.batchSize = 2
	ing := newServer(cfg).ingest
	ing.start()
	defer ing.stop()
	defer ing.client.CloseIdleConnections()

	// Keep only a weak reference to the first row. A cleared byte counter does
	// not prove that the idle worker released the batch's backing-array pointers.
	rowRef := enqueueMemoryProbeRows(ing)
	waitFor(t, 3*time.Second, func() bool { return ing.m.inserted.Load() == 2 && ing.depthBytes() == 0 })
	waitFor(t, 3*time.Second, func() bool {
		runtime.GC()
		return rowRef.Value() == nil
	})
	runtime.KeepAlive(ing) // collect the rows while the worker is still running
}

func enqueueMemoryProbeRows(ing *ingester) weak.Pointer[byte] {
	first := make([]byte, 1<<20)
	second := make([]byte, 1<<20)
	ref := weak.Make(&first[0])
	ing.bufBytes.Add(int64(len(first) + len(second)))
	ing.ch <- first
	ing.ch <- second
	return ref
}
