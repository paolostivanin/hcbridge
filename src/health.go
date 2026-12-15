package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"time"
)

// healthReport is the body of GET /health. Status is "ok" while the broker
// connection is open and the link topic says online (HA has the hob's data;
// a reconnect inside the 30 s grace stays ok), "degraded" otherwise. The
// endpoint answers 200 either way, so a monitor can show which part failed.
// LinkState, LinkSince and PowerCycleNeeded are the status/link_state,
// status/link_since and status/power_cycle_needed topics.
type healthReport struct {
	Status           string `json:"status"`
	Version          string `json:"version"`
	MQTTConnected    bool   `json:"mqtt_connected"`
	LinkOnline       bool   `json:"link_online"`
	LinkState        string `json:"link_state"`
	LinkSince        string `json:"link_since"`
	PowerCycleNeeded bool   `json:"power_cycle_needed"`
}

// health reads the broker connection and the link state as published, so
// the report says what HA sees. Before anything is published the link is
// not online.
func (b *Bridge) health() healthReport {
	r := healthReport{Version: version, MQTTConnected: b.MQTTConnected()}
	b.mu.Lock()
	r.LinkOnline = b.lastPub["link"] == "online"
	r.LinkState = b.lastPub["status/link_state"]
	r.LinkSince = b.lastPub["status/link_since"]
	r.PowerCycleNeeded = b.lastPub["status/power_cycle_needed"] == "true"
	b.mu.Unlock()
	if r.LinkSince == noValue {
		r.LinkSince = ""
	}
	r.Status = "degraded"
	if r.MQTTConnected && r.LinkOnline {
		r.Status = "ok"
	}
	return r
}

// healthHandler serves GET (and HEAD) /health and nothing else.
func (c *controller) healthHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		body, err := json.Marshal(c.bridge.health())
		if err != nil {
			http.Error(w, "encode health report", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(append(body, '\n'))
	})
	return mux
}

// serveHealth starts the endpoint on addr and returns the bound address and
// a stop function. A listen error is returned to the caller, which logs it
// and runs on: the bridge's work does not depend on the endpoint, and a
// monitor notices it missing.
func (c *controller) serveHealth(addr string) (net.Addr, func(), error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	srv := &http.Server{
		Handler:           c.healthHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    8 << 10,
	}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			c.log.Warn("health endpoint stopped: %v", err)
		}
	}()
	stop := func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}
	return ln.Addr(), stop, nil
}
