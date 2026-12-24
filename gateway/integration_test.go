//go:build integration

package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Run against a real ClickHouse. Run with:
//
//	CLICKHOUSE_URL=http://localhost:8123 CLICKHOUSE_USER=default \
//	  go test -tags=integration ./...
func TestIntegrationInsert(t *testing.T) {
	chURL := os.Getenv("CLICKHOUSE_URL")
	if chURL == "" {
		t.Skip("CLICKHOUSE_URL not set")
	}
	chUser := envOr("CLICKHOUSE_USER", "default")
	chKey := os.Getenv("CLICKHOUSE_PASSWORD")

	applySchema(t, chURL, chUser, chKey)

	cfg := testConfig()
	cfg.chBaseURL = chURL
	cfg.chUser = chUser
	cfg.chKey = chKey
	cfg.batchSize = 1
	cfg.flushInterval = 50 * time.Millisecond
	s := newServer(cfg)
	s.ingest.start()
	defer s.ingest.stop()

	project := "itest_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	body := fmt.Sprintf(`{"project":%q,"level":"error","message":"integration","context":{"k":1}}`, project)
	if rr := doLogs(s, "POST", "secret", body, nil); rr.Code != http.StatusNoContent {
		t.Fatalf("ingest: want 204 got %d (%s)", rr.Code, rr.Body.String())
	}

	deadline := time.Now().Add(15 * time.Second)
	var count string
	for time.Now().Before(deadline) {
		count = strings.TrimSpace(chQuery(t, chURL, chUser, chKey,
			fmt.Sprintf("SELECT count() FROM logs.logs WHERE project='%s'", project)))
		if count == "1" {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if count != "1" {
		t.Fatalf("expected 1 row for %s, got %q", project, count)
	}

	got := strings.TrimSpace(chQuery(t, chURL, chUser, chKey,
		fmt.Sprintf("SELECT level || '|' || message || '|' || context FROM logs.logs WHERE project='%s' LIMIT 1", project)))
	if got != `error|integration|{"k":1}` {
		t.Fatalf("row mismatch: %q", got)
	}

	// The gateway stamps every row itself now, so the format it writes must be a
	// DateTime64(3) ClickHouse accepts — a stub server cannot catch a bad layout
	// (JSONEachRow would either reject the insert or store the epoch).
	age := strings.TrimSpace(chQuery(t, chURL, chUser, chKey,
		fmt.Sprintf("SELECT abs(dateDiff('second', timestamp, now64(3))) FROM logs.logs WHERE project='%s' LIMIT 1", project)))
	if age == "" || age == "\\N" {
		t.Fatalf("timestamp did not round-trip: %q", age)
	}
	if secs, err := strconv.Atoi(age); err != nil || secs > 300 {
		t.Fatalf("stored timestamp is %s seconds away from now (err=%v): the ingest stamp is not being parsed", age, err)
	}

	// A client-supplied timestamp must survive verbatim, to the millisecond.
	clientTS := time.Now().UTC().Add(-90 * time.Minute).Truncate(time.Millisecond)
	body2 := fmt.Sprintf(`{"project":%q,"message":"with client time","timestamp":%q}`,
		project, clientTS.Format(time.RFC3339Nano))
	if rr := doLogs(s, "POST", "secret", body2, nil); rr.Code != http.StatusNoContent {
		t.Fatalf("ingest with client time: want 204 got %d (%s)", rr.Code, rr.Body.String())
	}
	want := clientTS.Format("2006-01-02 15:04:05.000")
	deadline = time.Now().Add(15 * time.Second)
	var stored string
	for time.Now().Before(deadline) {
		stored = strings.TrimSpace(chQuery(t, chURL, chUser, chKey,
			fmt.Sprintf("SELECT toString(timestamp) FROM logs.logs WHERE project='%s' AND message='with client time' LIMIT 1", project)))
		if stored != "" {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if stored != want {
		t.Fatalf("client timestamp stored as %q, want %q", stored, want)
	}
}

func TestIntegrationSpoolRecoveryAfterRestart(t *testing.T) {
	chURL := os.Getenv("CLICKHOUSE_URL")
	if chURL == "" {
		t.Skip("CLICKHOUSE_URL not set")
	}
	chUser, chKey := envOr("CLICKHOUSE_USER", "default"), os.Getenv("CLICKHOUSE_PASSWORD")
	applySchema(t, chURL, chUser, chKey)
	// Reproduce an unavailable upstream without disturbing the shared database.
	// Recovery below sends the persisted bytes to the real ClickHouse instance.
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer unavailable.Close()
	cfg := testConfig()
	cfg.chBaseURL, cfg.chUser, cfg.chKey = unavailable.URL, chUser, chKey
	cfg.spoolDir, cfg.batchSize, cfg.replayInterval = t.TempDir(), 2, time.Hour
	project := "recovery_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	stamp := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	body := fmt.Sprintf(`[{"project":%q,"level":"error","message":"first","timestamp":%q,"context":{"sequence":1}},`+
		`{"project":%q,"level":"warning","message":"second","timestamp":%q,"context":{"sequence":2}}]`,
		project, stamp.Format(time.RFC3339Nano), project, stamp.Format(time.RFC3339Nano))
	before := newServer(cfg)
	before.ingest.start()
	func() {
		defer before.ingest.stop()
		if rr := doLogs(before, http.MethodPost, "secret", body, nil); rr.Code != http.StatusNoContent {
			t.Fatalf("offline acceptance: %d %s", rr.Code, rr.Body.String())
		}
		waitFor(t, 5*time.Second, func() bool { return before.m.spoolFiles.Load() == 1 })
	}()
	before.ingest.client.CloseIdleConnections()
	if before.m.inserted.Load() != 0 || before.m.dropped.Load() != 0 {
		t.Fatal("offline batch must be spooled without counting delivery or loss")
	}
	names := spoolNames(t, cfg.spoolDir)
	if len(names) != 1 {
		t.Fatalf("expected one persisted batch, got %v", names)
	}
	if got := strings.TrimSpace(chQuery(t, chURL, chUser, chKey,
		fmt.Sprintf("SELECT count() FROM logs.logs WHERE project='%s'", project))); got != "0" {
		t.Fatalf("offline batch unexpectedly reached ClickHouse: %q", got)
	}

	// Construct an entirely new gateway: no in-memory queue or timestamps survive.
	cfg.chBaseURL = chURL
	after := newServer(cfg)
	after.ingest.start()
	defer after.ingest.stop()
	defer after.ingest.client.CloseIdleConnections()
	waitFor(t, 15*time.Second, func() bool {
		return after.m.inserted.Load() == 2 && after.m.spoolFiles.Load() == 0
	})
	if _, err := os.Stat(filepath.Join(cfg.spoolDir, names[0])); !os.IsNotExist(err) {
		t.Fatalf("confirmed spool file was not retired: %v", err)
	}
	got := strings.TrimSpace(chQuery(t, chURL, chUser, chKey,
		fmt.Sprintf("SELECT message, level, toString(timestamp), JSONExtractInt(context, 'sequence') "+
			"FROM logs.logs WHERE project='%s' ORDER BY message", project)))
	ts := stamp.Format("2006-01-02 15:04:05.000")
	want := "first\terror\t" + ts + "\t1\nsecond\twarning\t" + ts + "\t2"
	if got != want {
		t.Fatalf("persisted rows changed or duplicated after recovery:\ngot %q\nwant %q", got, want)
	}
	if after.m.dropped.Load() != 0 || after.m.spoolOldest.Load() != 0 {
		t.Fatal("recovered queue must have no drops or pending age")
	}
}

// applySchema applies clickhouse/schema.sql (several DDL statements split on ';').
func applySchema(t *testing.T, base, user, key string) {
	t.Helper()
	data, err := os.ReadFile("../clickhouse/schema.sql")
	if err != nil {
		t.Fatalf("read schema.sql: %v", err)
	}
	for _, stmt := range strings.Split(string(data), ";") {
		if isCommentOnly(stmt) {
			continue // splitting on ';' may carve off a comment — skip chunks with no SQL
		}
		chQuery(t, base, user, key, stmt)
	}
}

func isCommentOnly(s string) bool {
	for _, ln := range strings.Split(s, "\n") {
		t := strings.TrimSpace(ln)
		if t != "" && !strings.HasPrefix(t, "--") {
			return false
		}
	}
	return true
}

func chQuery(t *testing.T, base, user, key, q string) string {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, base+"/", bytes.NewReader([]byte(q)))
	req.Header.Set("X-ClickHouse-User", user)
	if key != "" {
		req.Header.Set("X-ClickHouse-Key", key)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("ch query: %v", err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read ch response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ch query %d: %s", resp.StatusCode, b)
	}
	return string(b)
}
