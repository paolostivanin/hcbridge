package main

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	hc "hcbridge/src/internal/homeconnect"
)

const (
	// linkOfflineGrace: how long the session may be down before the data
	// entities are marked unavailable. A routine reconnect takes seconds;
	// the grace keeps it from flapping every entity.
	linkOfflineGrace = 30 * time.Second

	heartbeatEvery = 5 * time.Minute  // MQTT heartbeat for HA
	aliveEvery     = time.Minute      // liveness file for the OpenRC healthcheck
	linkEvalEvery  = 30 * time.Second // power_cycle_needed threshold check
)

// controller connects the local client to the bridge: values go to MQTT,
// link states go through the power-cycle monitor, and the main loop keeps
// the heartbeat and the liveness file fresh.
type controller struct {
	cfg      *Config
	prof     *hc.Profile
	deviceID string
	bridge   *Bridge
	log      *Logger

	// link is the episode shared with local-watch through link.json. Its
	// lock is held across every link decision, its link.json write and its
	// publish (the dispatcher, the main loop's threshold check, the dial
	// loop). The bridge's publishes only queue, so holding it there never
	// waits on MQTT.
	link *linkBook

	capture *captureWriter // diagnostics.capture; nil when off

	// streamMu likewise covers each availability decision and its publish.
	streamMu      sync.Mutex
	streamUp      bool
	streamOffline bool   // link=offline is published: a new outage needs no grace
	streamGen     uint64 // bumped on every up and every grace started: identifies the live grace timer
	offlineTimer  *time.Timer
	offlineGrace  time.Duration // linkOfflineGrace; a field so tests can shrink it
	evalEvery     time.Duration // linkEvalEvery, heartbeatEvery, aliveEvery: likewise
	beatEvery     time.Duration
	aliveEvery    time.Duration

	optsHook func(*hc.Options) // tests shorten the client's timings
	now      func() time.Time
}

func newController(cfg *Config, prof *hc.Profile, deviceID string, bridge *Bridge, log *Logger) *controller {
	return &controller{
		cfg: cfg, prof: prof, deviceID: deviceID, bridge: bridge, log: log,
		link:         openLinkBook(cfg.StateDir(), cfg.Link.PowerCycleAfter, log),
		offlineGrace: linkOfflineGrace,
		evalEvery:    linkEvalEvery,
		beatEvery:    heartbeatEvery,
		aliveEvery:   aliveEvery,
		now:          time.Now,
	}
}

func (c *controller) alivePath() string { return filepath.Join(c.cfg.StateDir(), "alive") }

// run blocks until a signal arrives on sigCh, then closes the session
// cleanly and returns.
func (c *controller) run(ctx context.Context, cancel context.CancelFunc, sigCh <-chan os.Signal) {
	// Carry the link episode over from the previous run (or local-watch): a
	// restart in the middle of a 503 episode keeps its power-cycle clock,
	// and the dials stay as far apart as they had grown.
	c.link.mu.Lock()
	if rec := c.link.loaded; rec.State != "" {
		pc := c.link.mon.powerCycleNeeded(c.now())
		if pc {
			c.log.Warn("the hob still needs a power cycle: refused local connections since %s (breaker off ~30 s)", rec.RefusedSince.Format(time.RFC3339))
		}
		c.bridge.PublishLink(hc.LinkState(rec.State), rec.Since, pc)
	}
	c.link.mu.Unlock()

	// The session is not up yet, and nothing says the broker's retained
	// values are current: the data entities are unavailable until it is.
	c.streamMu.Lock()
	c.streamUp, c.streamOffline = false, true
	c.bridge.SetLink(false)
	c.streamMu.Unlock()

	if addr := c.cfg.Health.Listen; addr != "" {
		if bound, stop, err := c.serveHealth(addr); err != nil {
			c.log.Warn("health endpoint: %v; running without it", err)
		} else {
			c.log.Info("health endpoint on http://%s/health", bound)
			defer stop()
		}
	}

	opts := hc.Options{Host: c.cfg.Appliance.Host, DeviceID: c.deviceID, Log: c.log}
	if path := c.cfg.Diagnostics.Capture; path != "" {
		// The same session, not a second client: the hob's frames are
		// copied as they arrive.
		if w, err := openCapture(path, c.prof, c.log); err != nil {
			c.log.Warn("diagnostic capture: %v; running without it", err)
		} else {
			c.log.Info("diagnostic capture on: every frame from the hob goes to %s (up to %d MB)", path, maxCaptureBytes>>20)
			c.capture = w
			opts.Raw = true
			defer w.close() // after Run's last event: deferred before it returns
		}
	}
	c.link.clientOptions(&opts, true)
	if wait := time.Until(opts.NotBefore); wait > time.Second {
		c.log.Info("first dial in %s, spaced from the previous one", wait.Round(time.Second))
	}
	if c.optsHook != nil {
		c.optsHook(&opts)
	}
	client, err := hc.NewClient(opts, c.prof, c.handle)
	if err != nil {
		c.log.Error("local client: %v", err)
		return
	}
	done := make(chan struct{})
	go func() {
		client.Run(ctx)
		close(done)
	}()

	heartbeatTicker := time.NewTicker(c.beatEvery)
	defer heartbeatTicker.Stop()
	aliveTicker := time.NewTicker(c.aliveEvery)
	defer aliveTicker.Stop()
	evalTicker := time.NewTicker(c.evalEvery)
	defer evalTicker.Stop()

	c.bridge.PublishHeartbeat(c.now())
	c.touchAlive()

	for {
		select {
		case sig := <-sigCh:
			c.log.Info("got signal %s, shutting down", sig)
			cancel()
			// Long enough for an upgrade in progress to finish and its
			// session to be closed with a Close frame: exiting earlier
			// drops the connection on the hob, the kind of abrupt
			// disconnect its firmware may answer with days of 503s.
			wait := client.ShutdownTimeout()
			select {
			case <-done:
			case <-time.After(wait):
				c.log.Warn("local session did not close within %s", wait)
			}
			c.link.save()
			return
		case now := <-heartbeatTicker.C:
			c.bridge.PublishHeartbeat(now)
		case <-aliveTicker.C:
			// Refreshed whatever the link state: a hob refusing connections is
			// not a reason for the supervisor to restart the bridge.
			c.touchAlive()
		case <-evalTicker.C:
			c.evaluateLink()
		}
	}
}

// handle receives the client's events, one at a time, in wire order.
func (c *controller) handle(ev hc.Event) {
	switch ev.Kind {
	case hc.EvValues:
		c.bridge.ApplyValues(ev.Values, ev.Snapshot)
	case hc.EvDescription:
		c.bridge.ApplyDescriptions(ev.Changes)
	case hc.EvLink:
		if c.capture != nil {
			c.capture.link(ev.Link)
		}
		c.onLink(ev.Link)
	case hc.EvInfo:
		c.onInfo(ev.Info)
	case hc.EvRaw:
		if c.capture != nil && ev.Raw.Dir == "rx" {
			c.capture.frame(ev.Raw.Plain)
		}
	}
}

func (c *controller) onLink(st hc.LinkStatus) {
	c.link.mu.Lock()
	was := c.link.mon.latched
	c.link.mon.update(st)
	pc := c.link.mon.powerCycleNeeded(c.now())
	if pc && !was {
		c.warnPowerCycle()
	}
	c.link.saveLocked() // persist before announcing
	c.bridge.PublishLink(st.State, st.Since, pc)
	c.link.mu.Unlock()
	if st.State == hc.LinkConnected {
		c.streamUpNow()
	} else {
		c.streamDown()
	}
}

// evaluateLink re-checks the power-cycle threshold: retries in the same
// state produce no events, so the clock is checked on a timer.
//
// The whole check runs under the link lock: a session connecting meanwhile
// cannot publish connected/false only to be overwritten by a refused/true
// decided a moment before.
func (c *controller) evaluateLink() {
	c.link.mu.Lock()
	defer c.link.mu.Unlock()
	m := &c.link.mon
	was := m.latched
	if pc := m.powerCycleNeeded(c.now()); pc && !was {
		c.warnPowerCycle()
		c.link.saveLocked() // persist before announcing
		c.bridge.PublishLink(m.state, m.since, pc)
	}
}

func (c *controller) warnPowerCycle() {
	c.log.Warn("the hob has refused local connections for %s; power cycle it (breaker off ~30 s)", c.cfg.Link.PowerCycleAfter)
}

func (c *controller) onInfo(info *hc.DeviceInfo) {
	meta := c.bridge.Meta()
	meta.Brand, meta.VIB, meta.Serial = c.prof.Brand, c.prof.VIB, c.prof.Serial
	if info.Brand != "" {
		meta.Brand = info.Brand
	}
	if info.VIB != "" {
		meta.VIB = info.VIB
	}
	meta.HaVersion, meta.SwVersion, meta.HwVersion = info.HaVersion, info.SwVersion, info.HwVersion
	meta.SeenAt = c.now().UTC()
	rssi := "?"
	if info.RSSI != nil {
		rssi = strconv.Itoa(*info.RSSI) + " dBm"
	}
	c.log.Info("connected to %s %s: appliance %s, network module %s (hw %s), Wi-Fi %s",
		meta.Brand, info.ENumber, info.HaVersion, info.SwVersion, info.HwVersion, rssi)
	if c.bridge.SetDeviceInfo(meta) {
		c.log.Info("firmware versions changed; republishing discovery")
	}
	if err := saveDeviceMeta(c.cfg.StateDir(), meta); err != nil {
		c.log.Warn("write device.json: %v", err)
	}
}

// touchAlive refreshes the liveness file the OpenRC healthcheck watches. It
// is written from the main loop, so a wedged loop stops refreshing it.
func (c *controller) touchAlive() {
	if err := os.WriteFile(c.alivePath(), []byte(c.now().UTC().Format(time.RFC3339)+"\n"), 0o600); err != nil {
		c.log.Warn("write liveness file: %v", err)
	}
}

func (c *controller) streamUpNow() {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	c.streamUp, c.streamOffline = true, false
	c.streamGen++ // a grace callback already running finds itself superseded
	if c.offlineTimer != nil {
		c.offlineTimer.Stop()
		c.offlineTimer = nil
	}
	c.bridge.SetLink(true)
}

// streamDown starts the grace period after which the data entities are
// marked unavailable, unless the session is back by then (or they already
// are: at startup, or after an earlier grace ran out).
func (c *controller) streamDown() {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	c.streamUp = false
	if c.offlineTimer != nil || c.streamOffline {
		return
	}
	c.streamGen++
	gen := c.streamGen
	c.offlineTimer = time.AfterFunc(c.offlineGrace, func() { c.offlineExpired(gen) })
}

// offlineExpired ends the grace period gen. Decision and publish are one
// critical section, and a grace that the session coming back (or a newer
// grace) superseded does nothing: the expired timer of an old outage can
// neither mark a recovered session unavailable nor drop a newer timer.
func (c *controller) offlineExpired(gen uint64) {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	if gen != c.streamGen {
		return
	}
	// Still the current grace: streamUpNow bumps the generation, so the
	// session has not come back since.
	c.offlineTimer, c.streamOffline = nil, true
	c.log.Warn("local session down for %s; marking cooktop data unavailable", c.offlineGrace)
	c.bridge.SetLink(false)
}
