package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Exercise main in a child process: flag errors and configuration errors must
// return the documented exit status instead of starting a long-running server.
func TestCommandProcess(t *testing.T) {
	if os.Getenv("LOGDEN_COMMAND_TEST") != "1" {
		return
	}
	var args []string
	if err := json.Unmarshal([]byte(os.Getenv("LOGDEN_COMMAND_ARGS")), &args); err != nil {
		os.Exit(99)
	}
	os.Args = append([]string{"logden"}, args...)
	main()
	os.Exit(0)
}

func TestCommandModes(t *testing.T) {
	probe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			t.Errorf("healthcheck requested %s", r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer probe.Close()
	for _, tc := range []struct {
		name string
		args []string
		env  []string
		code int
		want string
	}{
		{name: "valid config", args: []string{"-check-config"}, want: "configuration valid"},
		{name: "invalid config", args: []string{"-check-config"}, env: []string{"BATCH_SIZE=invalid"}, code: 2, want: "BATCH_SIZE"},
		{name: "invalid table", args: []string{"-check-config"}, env: []string{"CLICKHOUSE_TABLE=logs.events"}, code: 2, want: "CLICKHOUSE_TABLE"},
		{name: "bracketed IPv6", args: []string{"-check-config"}, env: []string{"CLICKHOUSE_URL=http://[::1]:8123"}, want: "configuration valid"},
		{name: "bare IPv6", args: []string{"-check-config"}, env: []string{"CLICKHOUSE_URL=http://::1:8123"}, code: 2, want: "needs brackets"},
		{name: "missing secret file", args: []string{"-check-config"}, env: []string{"METRICS_TOKEN_FILE=/logden-test-missing/secret"}, code: 2, want: "METRICS_TOKEN_FILE"},
		{name: "unknown option", args: []string{"-check-confgi"}, code: 2, want: "flag provided but not defined"},
		{name: "positional argument", args: []string{"start"}, code: 2, want: "usage error"},
		{name: "conflicting modes", args: []string{"-check-config", "-healthcheck"}, code: 2, want: "usage error"},
		{name: "help", args: []string{"-help"}, want: "-check-config"},
		{name: "healthcheck needs no config", args: []string{"-healthcheck"}, env: []string{"LOG_TOKEN=", "BATCH_SIZE=invalid", "LISTEN_ADDR=" + strings.TrimPrefix(probe.URL, "http://")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCommandProcess$")
			args, err := json.Marshal(tc.args)
			if err != nil {
				t.Fatal(err)
			}
			spool := filepath.Join(t.TempDir(), "must-not-be-created")
			// An isolated environment keeps host credentials and settings out of
			// the subprocess. No ClickHouse instance is needed for validation.
			cmd.Env = append([]string{
				"LOGDEN_COMMAND_TEST=1", "LOGDEN_COMMAND_ARGS=" + string(args),
				"LOG_TOKEN=do-not-print-this-token", "SPOOL_DIR=" + spool,
				"CLICKHOUSE_URL=http://127.0.0.1:1",
			}, tc.env...)
			out, err := cmd.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatal("command started services instead of exiting")
			}
			code := 0
			if err != nil {
				if exit, ok := err.(*exec.ExitError); ok {
					code = exit.ExitCode()
				} else {
					t.Fatal(err)
				}
			}
			if code != tc.code || !strings.Contains(string(out), tc.want) {
				t.Fatalf("exit=%d output=%q, want exit=%d containing %q", code, out, tc.code, tc.want)
			}
			if strings.Contains(string(out), "do-not-print-this-token") {
				t.Fatal("command printed a secret")
			}
			if _, err := os.Stat(spool); !os.IsNotExist(err) {
				t.Fatalf("command touched the spool: %v", err)
			}
		})
	}
}

// A port conflict must end the process before it touches the spool. Otherwise a
// restart loop re-sends the same batch again and again, and a second gateway
// started by mistake deletes the running one's .tmp files.
func TestOccupiedPortLeavesSpoolUntouched(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	var inserts atomic.Int64
	ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			inserts.Add(1)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer ch.Close()
	spool := t.TempDir()
	batch := filepath.Join(spool, "1-000000000001.ndjson")
	inProgress := filepath.Join(spool, "1-000000000002.ndjson.tmp")
	for _, path := range []string{batch, inProgress} {
		if err := os.WriteFile(path, []byte(`{"message":"a"}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCommandProcess$")
	cmd.Env = []string{
		"LOGDEN_COMMAND_TEST=1", "LOGDEN_COMMAND_ARGS=[]", "LOG_TOKEN=t",
		"SPOOL_DIR=" + spool, "CLICKHOUSE_URL=" + ch.URL,
		"LISTEN_ADDR=" + occupied.Addr().String(),
	}
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("err = %v, want exit 1; output: %s", err, out)
	}
	for _, path := range []string{batch, inProgress} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("spool was touched: %v", err)
		}
	}
	if n := inserts.Load(); n != 0 {
		t.Errorf("%d batches were replayed by a process that never served", n)
	}
}
