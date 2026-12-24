package logden

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"
)

// SlogHandler sends standard-library structured logs through a Client. Derived
// handlers share its delivery queue; close the original handler on shutdown.
type SlogHandler struct {
	client   *Client
	level    slog.Leveler
	groups   []string
	bindings []slogBinding
}

type slogBinding struct {
	groups []string
	fields map[string]any
}

// NewSlogHandler creates a handler. A nil level means Info. Client options also
// apply here, including WithBatch and WithOnError. The default error sink writes
// directly to stderr, independently of slog.SetDefault. A custom error sink must
// not log back through this handler. Context cancellation does not discard logs.
func NewSlogHandler(endpoint, token, project string, level slog.Leveler, opts ...Option) *SlogHandler {
	if level == nil {
		level = slog.LevelInfo
	}
	errlog := log.New(os.Stderr, "logden: ", log.LstdFlags)
	options := append([]Option{WithOnError(func(err error) { errlog.Print(err) })}, opts...)
	return &SlogHandler{client: New(endpoint, token, project, options...), level: level}
}

func (h *SlogHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level.Level()
}

func (h *SlogHandler) Handle(_ context.Context, record slog.Record) error {
	fields := make(map[string]any)
	for _, binding := range h.bindings {
		mergeSlogFields(fields, binding.groups, binding.fields)
	}
	attrs := make([]slog.Attr, 0, record.NumAttrs())
	record.Attrs(func(a slog.Attr) bool { attrs = append(attrs, a); return true })
	mergeSlogFields(fields, h.groups, slogFields(attrs))
	level := "debug"
	switch {
	case record.Level >= slog.LevelError:
		level = "error"
	case record.Level >= slog.LevelWarn:
		level = "warning"
	case record.Level >= slog.LevelInfo:
		level = "info"
	}
	stamp := ""
	if !record.Time.IsZero() {
		stamp = record.Time.UTC().Format(time.RFC3339Nano)
	}
	message := record.Message
	if strings.TrimSpace(message) == "" {
		// Legal in slog, but the gateway discards such an event, and answers 204
		// if anything else in the batch is valid.
		message = "(empty message)"
	}
	err := h.client.record(Event{Project: h.client.project, Level: level,
		Message: message, Context: fields, Timestamp: stamp})
	// slog.Logger ignores Handle's return value, so direct-mode failures need
	// the error sink as well. Batch-mode errors are reported by the flusher.
	h.client.report(err)
	return err
}

func (h *SlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := *h
	next.bindings = slices.Clone(h.bindings)
	next.bindings = append(next.bindings, slogBinding{slices.Clone(h.groups), slogFields(attrs)})
	return &next
}

func (h *SlogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	next := *h
	next.groups = append(slices.Clone(h.groups), name)
	return &next
}

// Flush sends currently buffered events. Close also stops the batching worker.
func (h *SlogHandler) Flush() error { return h.client.Flush() }
func (h *SlogHandler) Close() error { return h.client.Close() }

type slogGroup map[string]any

func slogFields(attrs []slog.Attr) slogGroup {
	fields := make(slogGroup)
	for _, attr := range attrs {
		value := attr.Value.Resolve()
		if attr.Key == "" && value.Equal(slog.Value{}) {
			continue
		}
		if value.Kind() == slog.KindGroup {
			group := slogFields(value.Group())
			if len(group) == 0 {
				continue
			}
			if attr.Key == "" {
				mergeSlogFields(fields, nil, group)
			} else {
				fields[attr.Key] = group
			}
			continue
		}
		if err, ok := value.Any().(error); ok {
			fields[attr.Key] = slogErrorText(err)
		} else {
			fields[attr.Key] = value.Any()
		}
	}
	return fields
}

// slogErrorText survives an Error method that panics, most often a typed-nil
// error, with the same text slog's own handlers print. This runs on the caller's
// goroutine, before encode's guard: logging an error must not crash its caller.
func slogErrorText(err error) (text string) {
	defer func() {
		if r := recover(); r != nil {
			if v := reflect.ValueOf(err); v.Kind() == reflect.Pointer && v.IsNil() {
				text = "<nil>"
				return
			}
			text = fmt.Sprintf("!PANIC: %v", r)
		}
	}()
	return err.Error()
}

// Clone nested maps while merging so a derived handler never mutates the
// attributes of its parent. Context is a JSON object: later duplicate keys win.
func mergeSlogFields(dst map[string]any, groups []string, fields map[string]any) {
	if len(fields) == 0 {
		return
	}
	for _, name := range groups {
		group, ok := dst[name].(map[string]any)
		if !ok || group == nil { // a logged nil map: Clone would keep it nil
			group = make(map[string]any)
		} else {
			group = maps.Clone(group)
		}
		dst[name] = group
		dst = group
	}
	for key, value := range fields {
		if nested, ok := value.(slogGroup); ok {
			copy := make(map[string]any)
			mergeSlogFields(copy, nil, nested)
			dst[key] = copy
		} else {
			dst[key] = value
		}
	}
}

var _ slog.Handler = (*SlogHandler)(nil)
