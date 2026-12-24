package main

import (
	"net/http"
	"time"
)

// ClickHouse requests go directly to the configured endpoint. In particular,
// redirects must not forward X-ClickHouse-Key or turn an INSERT into a GET.
// Both readiness and ingestion use the same transport policy; proxy environment
// variables must not send their credentials through an unrelated HTTP proxy.
func newClickHouseClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     90 * time.Second,
		},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
