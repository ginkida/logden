package main

import (
	"crypto/subtle"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func itoa(n int) string { return strconv.Itoa(n) }

// splitTokens splits LOG_TOKEN on commas and newlines only. Spaces and tabs are
// NOT separators: a passphrase with a space in it would otherwise become several
// independently valid tokens, each shorter and easier to guess than the secret
// the operator thinks they configured.
func splitTokens(s string) []string {
	fields := strings.FieldsFunc(s, func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r'
	})
	out := make([]string, 0, len(fields))
	for _, f := range fields {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

func bearer(r *http.Request) string {
	// The Authorization scheme is case-insensitive (RFC 7235).
	if h := r.Header.Get("Authorization"); len(h) >= 7 && strings.EqualFold(h[:7], "Bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return strings.TrimSpace(r.Header.Get("X-Log-Token"))
}

func secureEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func parseCIDRs(s string) ([]*net.IPNet, error) {
	var nets []*net.IPNet
	for _, tok := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' }) {
		tok = strings.TrimSpace(tok)
		if tok == "" {
			continue
		}
		if !strings.Contains(tok, "/") {
			ip := net.ParseIP(tok)
			if ip == nil {
				return nil, fmt.Errorf("invalid IP %q", tok)
			}
			bits := 32
			if ip.To4() == nil {
				bits = 128
			}
			tok = fmt.Sprintf("%s/%d", tok, bits)
		}
		_, n, err := net.ParseCIDR(tok)
		if err != nil {
			return nil, err
		}
		nets = append(nets, n)
	}
	return nets, nil
}

func isTrusted(ip net.IP, nets []*net.IPNet) bool {
	if ip == nil {
		return false
	}
	for _, n := range nets {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// rateLimiter is a simple token bucket on the stdlib (no golang.org/x/time/rate).
type rateLimiter struct {
	mu     sync.Mutex
	tokens float64
	max    float64
	refill float64
	last   time.Time
}

func newRateLimiter(rps, burst float64) *rateLimiter {
	if burst <= 0 {
		burst = rps
	}
	if burst < 1 {
		// allow() spends a whole token, so a bucket that can never hold one would
		// reject every request forever — a fractional RATE_LIMIT_RPS (say 0.5)
		// would silently take the whole ingest path down. The average rate still
		// comes from refill; burst is only the ceiling.
		burst = 1
	}
	return &rateLimiter{tokens: burst, max: burst, refill: rps, last: time.Now()}
}

func (rl *rateLimiter) allow() bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	now := time.Now()
	rl.tokens += now.Sub(rl.last).Seconds() * rl.refill
	if rl.tokens > rl.max {
		rl.tokens = rl.max
	}
	rl.last = now
	if rl.tokens >= 1 {
		rl.tokens--
		return true
	}
	return false
}
