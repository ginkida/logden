package logden

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"testing/slogtest"
	"time"
)

type secretValue struct{}

func (secretValue) LogValue() slog.Value { return slog.StringValue("redacted") }

func TestSlogStandardHandlerContract(t *testing.T) {
	var mu sync.Mutex
	var output []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		if err := json.NewDecoder(r.Body).Decode(&events); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, event := range events {
			// Translate the wire envelope back to slog's standard names; leave
			// context values and group structure exactly as received over HTTP.
			fields := event.Context
			if fields == nil {
				fields = make(map[string]any)
			}
			fields[slog.MessageKey] = event.Message
			fields[slog.LevelKey] = event.Level
			if event.Timestamp != "" {
				fields[slog.TimeKey] = event.Timestamp
			}
			output = append(output, fields)
		}
		w.WriteHeader(204)
	}))
	defer server.Close()
	h := NewSlogHandler(server.URL, "token", "app", nil)
	defer h.Close()
	if err := slogtest.TestHandler(h, func() []map[string]any {
		mu.Lock()
		defer mu.Unlock()
		return output
	}); err != nil {
		t.Fatal(err)
	}
}

func TestSlogAttributesAndBatching(t *testing.T) {
	var mu sync.Mutex
	var events []Event
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var batch []Event
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			t.Error(err)
		}
		mu.Lock()
		events = append(events, batch...)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	var level slog.LevelVar
	h := NewSlogHandler(server.URL, "token", "app", &level, WithBatch(100, time.Hour))
	defer h.Close()
	logger := slog.New(h).With("service", "api").WithGroup("request").With("id", "one")
	logger.Debug("filtered")
	stamp := time.Date(2026, 9, 14, 10, 0, 0, 123000000, time.UTC)
	record := slog.NewRecord(stamp, slog.LevelWarn, "warning", 0)
	record.AddAttrs(slog.Any("secret", secretValue{}), slog.Any("error", errors.New("oops")),
		slog.Group("", slog.Int("attempt", 2)), slog.Group("empty"), slog.Attr{})
	if err := logger.Handler().Handle(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	// Derived attributes must remain independent under concurrent use.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) { defer wg.Done(); logger.With("branch", i).Info("parallel") }(i)
	}
	wg.Wait()
	level.Set(slog.LevelDebug)
	logger.Debug("enabled")
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(events) != 10 {
		t.Fatalf("got %d events", len(events))
	}
	event := events[0]
	if event.Timestamp != stamp.Format(time.RFC3339Nano) || event.Level != "warning" || event.Project != "app" {
		t.Fatalf("record metadata changed: %+v", event)
	}
	want := map[string]any{"service": "api", "request": map[string]any{"id": "one", "secret": "redacted", "error": "oops", "attempt": float64(2)}}
	if !reflect.DeepEqual(event.Context, want) {
		t.Fatalf("context = %#v, want %#v", event.Context, want)
	}
	last := events[len(events)-1]
	if last.Level != "debug" || len(last.Context["request"].(map[string]any)) != 1 {
		t.Fatalf("derived attrs leaked: %+v", last)
	}
}

func TestSlogReportsDirectFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }))
	defer server.Close()
	sink := &errSink{}
	h := NewSlogHandler(server.URL, "token", "app", nil, WithOnError(sink.add))
	defer h.Close()
	slog.New(h).Error("failure")
	if sink.len() != 1 {
		t.Fatalf("slog must report ignored Handle errors, got %d", sink.len())
	}
}

func TestSlogCyclicContextUsesClientFallback(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }))
	defer server.Close()
	h := NewSlogHandler(server.URL, "token", "app", nil, WithOnError(func(error) {}))
	defer h.Close()
	cycle := map[string]any{}
	cycle["self"] = cycle
	slog.New(h).Info("cycle", "value", cycle)
}

type nilUnsafeError struct{ text string }

func (e *nilUnsafeError) Error() string { return e.text }

type panickingError struct{}

func (panickingError) Error() string { panic("application bug") }

// A typed-nil error is the classic way to log "err" and get a panic. Error() is
// called on the application's own goroutine here, before the event reaches the
// client, and slog's stock handlers survive the same record.
func TestSlogErrorAttributeThatPanicsIsContained(t *testing.T) {
	var got []Event
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		_ = json.NewDecoder(r.Body).Decode(&events)
		got = append(got, events...)
		w.WriteHeader(204)
	}))
	defer server.Close()
	h := NewSlogHandler(server.URL, "token", "app", nil)
	defer h.Close()

	var typedNil *nilUnsafeError
	logger := slog.New(h)
	logger.Info("direct", "err", typedNil)
	logger.With("err", typedNil).Info("with")
	logger.Info("other", "err", panickingError{})

	want := []string{"<nil>", "<nil>", "!PANIC: application bug"}
	if len(got) != len(want) {
		t.Fatalf("delivered %d events, want %d", len(got), len(want))
	}
	for i, event := range got {
		if event.Context["err"] != want[i] {
			t.Errorf("%s: err = %v, want %q", event.Message, event.Context["err"], want[i])
		}
	}
}

// Both records are ordinary for slog and come out of its own handlers intact.
func TestSlogNilMapAndBlankMessage(t *testing.T) {
	var got []Event
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		_ = json.NewDecoder(r.Body).Decode(&events)
		got = append(got, events...)
		w.WriteHeader(204)
	}))
	defer server.Close()
	h := NewSlogHandler(server.URL, "token", "app", nil)
	defer h.Close()

	var none map[string]any
	slog.New(h).With("request", none).WithGroup("request").Info("grouped", "id", 1)
	slog.New(h).Error(" ", "err", "disk")

	if len(got) != 2 {
		t.Fatalf("delivered %d events, want 2", len(got))
	}
	if want := map[string]any{"request": map[string]any{"id": float64(1)}}; !reflect.DeepEqual(got[0].Context, want) {
		t.Errorf("context = %#v, want %#v", got[0].Context, want)
	}
	// The gateway discards an event without a message, and inside a batch it
	// still answers 204, so the attributes would vanish without a report.
	if got[1].Message != "(empty message)" || got[1].Context["err"] != "disk" {
		t.Errorf("blank message was sent as %+v", got[1])
	}
}
