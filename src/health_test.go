package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hcbridge/src/internal/homeconnect/hcfake"
)

// waitHealth polls the report until cond holds.
func waitHealth(t *testing.T, h *ctlHarness, cond func(healthReport) bool) healthReport {
	t.Helper()
	var r healthReport
	if !waitFor(t, 5*time.Second, func() bool { r = h.b.health(); return cond(r) }) {
		t.Fatalf("health report %+v", r)
	}
	return r
}

func plainClient() *http.Client {
	return &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
}

func getReport(t *testing.T, url string) healthReport {
	t.Helper()
	resp, err := plainClient().Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("GET %s: %d %q %s", url, resp.StatusCode, resp.Header.Get("Content-Type"), body)
	}
	var r healthReport
	if err := json.Unmarshal(body, &r); err != nil {
		t.Fatalf("body %s: %v", body, err)
	}
	return r
}

func TestHealthOKWithBrokerAndHob(t *testing.T) {
	srv := hcfake.New()
	defer srv.Close()
	fb := newFakeBroker(t)
	h := startControllerWith(t, srv, brokerBridge(t, fb), "")
	r := waitHealth(t, h, func(r healthReport) bool { return r.Status == "ok" })
	if !r.MQTTConnected || !r.LinkOnline || r.LinkState != "connected" || r.LinkSince == "" || r.PowerCycleNeeded || r.Version != version {
		t.Fatalf("report %+v", r)
	}
}

// A dry-run bridge has no broker connection: the hob part alone is not ok.
func TestHealthDegradedWithoutBroker(t *testing.T) {
	srv := hcfake.New()
	defer srv.Close()
	h := startController(t, srv)
	r := waitHealth(t, h, func(r healthReport) bool { return r.LinkOnline })
	if r.Status != "degraded" || r.MQTTConnected || r.LinkState != "connected" {
		t.Fatalf("report %+v", r)
	}
}

func TestHealthReportsARefusingHob(t *testing.T) {
	srv := hcfake.New()
	defer srv.Close()
	srv.Refuse(503, nil, "")
	fb := newFakeBroker(t)
	h := startControllerWith(t, srv, brokerBridge(t, fb), "")
	r := waitHealth(t, h, func(r healthReport) bool { return r.PowerCycleNeeded })
	if r.Status != "degraded" || !r.MQTTConnected || r.LinkOnline || r.LinkState != "refused" {
		t.Fatalf("report %+v", r)
	}
	srv.Refuse(0, nil, "") // the breaker was flipped
	waitHealth(t, h, func(r healthReport) bool {
		return r.Status == "ok" && !r.PowerCycleNeeded && r.LinkState == "connected"
	})
}

// Nothing published yet (the bridge before run): not online, not ok.
func TestHealthBeforeAnythingIsPublished(t *testing.T) {
	if r := newTestBridge().health(); r.Status != "degraded" || r.LinkOnline || r.LinkState != "" || r.LinkSince != "" {
		t.Fatalf("report %+v", r)
	}
}

func TestHealthHandlerRoutes(t *testing.T) {
	cfg, err := parseConfig([]byte(testConfigBase + "state_dir: " + t.TempDir() + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	h := newController(cfg, hcfake.Profile(), "0a1b2c3d", newTestBridge(), quietLogger()).healthHandler()
	for _, tc := range []struct {
		method, path string
		code         int
	}{
		{http.MethodGet, "/health", http.StatusOK},
		{http.MethodHead, "/health", http.StatusOK},
		{http.MethodPost, "/health", http.StatusMethodNotAllowed},
		{http.MethodGet, "/", http.StatusNotFound},
		{http.MethodGet, "/health/x", http.StatusNotFound},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != tc.code {
			t.Errorf("%s %s = %d, want %d", tc.method, tc.path, rec.Code, tc.code)
		}
	}
}

// health.listen starts the endpoint with the bridge and stops it with it.
func TestHealthEndpointFollowsTheBridge(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	srv := hcfake.New()
	defer srv.Close()
	h := startControllerWith(t, srv, newTestBridge(), fmt.Sprintf("health:\n  listen: %q\n", addr))
	url := "http://" + addr + "/health"
	if !waitFor(t, 5*time.Second, func() bool {
		resp, err := plainClient().Get(url)
		if err == nil {
			resp.Body.Close()
		}
		return err == nil
	}) {
		t.Fatal("endpoint never came up")
	}
	if r := getReport(t, url); r.Version != version || r.Status != "degraded" {
		t.Fatalf("report %+v", r)
	}
	h.stop()
	if resp, err := plainClient().Get(url); err == nil {
		resp.Body.Close()
		t.Fatal("endpoint still answering after the bridge stopped")
	}
}

// A port already taken is an error for the caller (run logs it and goes on).
func TestServeHealthBindError(t *testing.T) {
	cfg, err := parseConfig([]byte(testConfigBase + "state_dir: " + t.TempDir() + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	c := newController(cfg, hcfake.Profile(), "0a1b2c3d", newTestBridge(), quietLogger())
	addr, stop, err := c.serveHealth("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	if _, stop2, err := c.serveHealth(addr.String()); err == nil {
		stop2()
		t.Fatal("second bind on the same port succeeded")
	}
}
