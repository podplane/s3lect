// S3lect <https://s3lect.dev>
// Copyright The Podplane Authors
// SPDX-License-Identifier: Apache-2.0

package s3lect

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// fixedReporter reports a fixed leadership status.
type fixedReporter struct{ status LeadershipStatus }

// IsLeader reports whether the status is leading.
func (r fixedReporter) IsLeader() bool { return r.status.IsLeader }

// Status returns the status.
func (r fixedReporter) Status() LeadershipStatus { return r.status }

// TestLeadershipHandler checks that only a leader answers a GET, with the
// leader record fields followers compare against storage.
func TestLeadershipHandler(t *testing.T) {
	leading := LeadershipStatus{
		IsLeader: true, LeaderID: "server-1", LeaderAddr: "10.0.0.1:8443",
		LeaderToken: "token-1", Term: 7, ServerID: "server-1",
	}
	following := LeadershipStatus{LeaderID: "server-2", LeaderAddr: "10.0.0.2:8443", LeaderToken: "token-2", Term: 7}
	for _, tc := range []struct {
		name       string
		method     string
		status     LeadershipStatus
		wantStatus int
	}{
		{"leader", http.MethodGet, leading, http.StatusOK},
		{"follower", http.MethodGet, following, http.StatusNotFound},
		{"leader, POST", http.MethodPost, leading, http.StatusMethodNotAllowed},
		{"follower, HEAD", http.MethodHead, following, http.StatusMethodNotAllowed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			before := time.Now()
			NewLeadershipHandler(fixedReporter{tc.status}, nil)(rec, httptest.NewRequest(tc.method, "/health/leadership", nil))
			if rec.Code != tc.wantStatus {
				t.Fatalf("got status %d, want %d", rec.Code, tc.wantStatus)
			}
			if tc.wantStatus != http.StatusOK {
				return
			}
			if got := rec.Header().Get("Content-Type"); got != "application/json" {
				t.Errorf("got Content-Type %q, want application/json", got)
			}
			var got LeaderRecord
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.LeaderID != "server-1" || got.LeaderAddr != "10.0.0.1:8443" || got.LeaderToken != "token-1" || got.Term != 7 {
				t.Errorf("got record %+v, want the leader's ID, address, token and term", got)
			}
			if got.LastUpdated.Before(before) || got.ResignedAt != nil || got.Successor != "" {
				t.Errorf("got record %+v, want lastUpdated set to the response time and no resignation", got)
			}
		})
	}
}

// TestHealthServerStart checks that Start reports a port that's in use, and
// that the server can be stopped and started again.
func TestHealthServerStart(t *testing.T) {
	busy := httptest.NewTLSServer(http.NotFoundHandler())
	defer busy.Close()
	elector, _ := newCountingElector(t, nil, Config{})
	newServer := func(addr string) *HealthServer {
		hs, err := NewHealthServer(HealthServerConfig{BindAddress: addr, Certificate: busy.TLS.Certificates[0], Elector: elector})
		if err != nil {
			t.Fatal(err)
		}
		return hs
	}
	if err := newServer(busy.Listener.Addr().String()).Start(context.Background()); err == nil {
		t.Fatal("Start succeeded on a port that's in use")
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	hs := newServer(addr)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	for i := range 2 {
		if err := hs.Start(context.Background()); err != nil {
			t.Fatalf("start %d: %v", i+1, err)
		}
		resp, err := client.Get("https://" + addr + "/health/leadership")
		if err != nil {
			t.Fatalf("start %d: server not serving: %v", i+1, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("start %d: got status %d from a server that isn't leading, want 404", i+1, resp.StatusCode)
		}
		if err := hs.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}
