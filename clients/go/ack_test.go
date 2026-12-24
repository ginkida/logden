package logden

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
)

func TestOnlyGateway204ConfirmsDelivery(t *testing.T) {
	for _, status := range []int{200, 201, 202, 204, 301, 302, 303, 307, 308} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var redirected atomic.Int64
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				redirected.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(204)
			}))
			defer target.Close()
			gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Location", target.URL)
				w.WriteHeader(status)
			}))
			defer gateway.Close()
			client := New(gateway.URL, "private-token", "app")
			defer client.http.CloseIdleConnections()
			err := client.Info("message", nil)
			if status == 204 {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				var response *GatewayError
				if !errors.As(err, &response) || response.StatusCode != status {
					t.Fatalf("want status %d error, got %v", status, err)
				}
			}
			if redirected.Load() != 0 {
				t.Fatal("redirect forwarded the request")
			}
		})
	}
}
