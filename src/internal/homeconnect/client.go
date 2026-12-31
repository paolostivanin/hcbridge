package homeconnect

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Logger is the logging the client needs; *main.Logger satisfies it.
type Logger interface {
	Debug(format string, args ...any)
	Info(format string, args ...any)
	Warn(format string, args ...any)
	Error(format string, args ...any)
}

// Options configures a Client. Zero durations take the defaults below,
// which follow what keeps these appliances healthy: one connection held for
// days, generous liveness timeouts, and slow, jittered reconnects.
type Options struct {
	Host       string // "ip" or "ip:port"; port 80 if omitted
	DeviceID   string // stable per installation; announced in the handshake
	DeviceName string // shown in the appliance's registered clients
	Log        Logger

	ConnectTimeout time.Duration // TCP connect (10 s)
	UpgradeTimeout time.Duration // TCP connect + HTTP upgrade (15 s)
	InitTimeout    time.Duration // wait for the appliance's first message (20 s)
	RequestTimeout time.Duration // per request (20 s)
	PingEvery      time.Duration // WebSocket ping interval (60 s)
	PongTimeout    time.Duration // max silence after a ping (30 s)
	BackoffMin     time.Duration // first retry delay (5 s)
	BackoffMax     time.Duration // retry delay cap (5 min)
	StableAfter    time.Duration // a session this long resets the backoff (60 s)
	MinDialGap     time.Duration // never dial more often than this (5 s)
	KeyErrorAfter  int           // first-frame MAC failures in a row before key_error (3)
	ResyncEvery    time.Duration // re-read all values on the live session (6 h; <0 disables, retries of a failed read still run)
	// After a failed full read (at connect or a resync) it is retried on the
	// same session from SnapshotRetryMin, doubling up to SnapshotRetryMax.
	SnapshotRetryMin time.Duration // 5 s
	SnapshotRetryMax time.Duration // 5 min

	// NotBefore delays the first dial (carried over from a previous run so
	// a restart loop cannot hammer the appliance).
	NotBefore time.Time
	// ResumeBackoff continues the retry spacing of a previous run's failure
	// episode: the backoff starts there (capped at BackoffMax) instead of
	// at BackoffMin.
	ResumeBackoff time.Duration
	// OnDial is called right before every dial attempt.
	OnDial func(time.Time)
	// Resume continues a failure episode from a previous run (refused,
	// unreachable, ...): the client starts in that state instead of
	// reporting "connecting", so retries in the same state stay silent and
	// Since keeps marking the start of the episode.
	Resume LinkStatus
	// Raw emits an EvRaw event with every decrypted frame, ahead of what
	// the frame decodes to (local-watch --raw, the diagnostic capture).
	Raw bool

	netDial func(ctx context.Context, network, addr string) (net.Conn, error) // tests
	jitter  func() float64                                                    // tests; [0,1)
}

func (o *Options) setDefaults() {
	def := func(d *time.Duration, v time.Duration) {
		if *d == 0 {
			*d = v
		}
	}
	def(&o.ConnectTimeout, 10*time.Second)
	def(&o.UpgradeTimeout, 15*time.Second)
	def(&o.InitTimeout, 20*time.Second)
	def(&o.RequestTimeout, 20*time.Second)
	def(&o.PingEvery, 60*time.Second)
	def(&o.PongTimeout, 30*time.Second)
	def(&o.BackoffMin, 5*time.Second)
	def(&o.BackoffMax, 5*time.Minute)
	def(&o.StableAfter, 60*time.Second)
	def(&o.MinDialGap, 5*time.Second)
	def(&o.ResyncEvery, 6*time.Hour)
	def(&o.SnapshotRetryMin, 5*time.Second)
	def(&o.SnapshotRetryMax, 5*time.Minute)
	if o.KeyErrorAfter == 0 {
		o.KeyErrorAfter = 3
	}
	if o.DeviceName == "" {
		o.DeviceName = "hcbridge"
	}
	if o.jitter == nil {
		o.jitter = rand.Float64
	}
}

// LinkState is the health of the local connection.
type LinkState string

const (
	LinkConnecting  LinkState = "connecting"
	LinkConnected   LinkState = "connected"
	LinkRefused     LinkState = "refused"     // HTTP 503 on the upgrade: the firmware refuses local sessions
	LinkUnreachable LinkState = "unreachable" // no TCP connection: hob off the network or path blocked
	LinkKeyError    LinkState = "key_error"   // frames fail authentication: profile key wrong or stale
	LinkError       LinkState = "error"       // anything else
)

// LinkStates lists every state, for fixed-option HA enum sensors.
var LinkStates = []LinkState{LinkConnecting, LinkConnected, LinkRefused, LinkUnreachable, LinkKeyError, LinkError}

// LinkStatus is reported on every state change.
type LinkStatus struct {
	State    LinkState
	Since    time.Time // when this state began (unchanged across retries)
	Err      error     // last error, nil when connected
	Attempts int       // failed attempts in this state
	// Upgraded: the last failed attempt got past the HTTP upgrade, so the
	// appliance accepted the session (and was not refusing) before it
	// failed. A change of this alone is reported too.
	Upgraded bool
}

// EventKind tells the Event fields apart.
type EventKind int

const (
	EvLink        EventKind = iota + 1 // Link
	EvInfo                             // Info, after every handshake
	EvValues                           // Values; Snapshot for /ro/allMandatoryValues
	EvDescription                      // Changes (access/availability)
	EvRaw                              // Raw (only with Options.Raw)
)

// Event is delivered to the handler, one at a time and in wire order.
type Event struct {
	Kind     EventKind
	Link     LinkStatus
	Info     *DeviceInfo
	Values   []Value
	Snapshot bool
	Changes  []Description
	Raw      *RawFrame
}

// Description is one access/availability change.
type Description struct {
	UID       int
	Name      string
	Access    string
	Available *bool
	Value     *Value
}

// RawFrame is a decrypted frame, for local-watch --raw.
type RawFrame struct {
	Dir   string // "rx" or "tx"
	Plain []byte
}

// Client keeps one local session to one appliance alive.
type Client struct {
	opts     Options
	prof     *Profile
	hostport string
	log      Logger
	handler  func(Event)

	events     chan Event
	link       LinkStatus
	lastLogged time.Time       // last "still <state>" summary
	sighted    map[string]bool // undecoded message kinds already logged at INFO
	mu         sync.Mutex
}

// firstSighting reports whether what is new for this process (across
// sessions: a reconnect does not log the same thing again).
func (c *Client) firstSighting(what string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sighted[what] {
		return false
	}
	if c.sighted == nil {
		c.sighted = map[string]bool{}
	}
	c.sighted[what] = true
	return true
}

// closeWait bounds each half of the WebSocket Close handshake: sending our
// Close, then waiting for the appliance's.
const closeWait = 2 * time.Second

// ShutdownTimeout is the longest Run can take to return once its context
// is cancelled. An upgrade in progress cannot be cut short cleanly (the
// appliance is in the middle of answering, and the WebSocket library does
// not watch the context), so it runs to UpgradeTimeout, and the session it
// opens is then closed with a Close handshake. Give Run at least this long
// on shutdown, or the process exits with the connection half-open.
func (c *Client) ShutdownTimeout() time.Duration {
	return c.opts.UpgradeTimeout + 2*closeWait + time.Second
}

// NewClient validates the options. Run does the work.
func NewClient(o Options, p *Profile, h func(Event)) (*Client, error) {
	o.setDefaults()
	if p == nil {
		return nil, errors.New("homeconnect: no profile")
	}
	if o.Log == nil {
		return nil, errors.New("homeconnect: no logger")
	}
	if o.DeviceID == "" {
		return nil, errors.New("homeconnect: no device ID")
	}
	host := strings.TrimSpace(o.Host)
	if host == "" {
		return nil, errors.New("homeconnect: no host")
	}
	if _, _, err := net.SplitHostPort(host); err != nil {
		host = net.JoinHostPort(strings.Trim(host, "[]"), "80")
	}
	return &Client{opts: o, prof: p, hostport: host, log: o.Log, handler: h}, nil
}

func (c *Client) emit(ev Event) {
	select {
	case c.events <- ev:
	default:
		c.log.Error("event queue full; the handler is not keeping up")
		c.events <- ev
	}
}

// Run connects and stays connected until ctx is cancelled, then closes the
// session cleanly and returns once every event has been handled.
func (c *Client) Run(ctx context.Context) {
	c.events = make(chan Event, 1024)
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for ev := range c.events {
			c.handler(ev)
		}
	}()
	defer func() {
		close(c.events)
		<-drained
	}()

	o := &c.opts
	if o.Resume.State != "" && o.Resume.State != LinkConnected && o.Resume.State != LinkConnecting {
		c.mu.Lock()
		c.link = o.Resume
		c.lastLogged = time.Now()
		c.mu.Unlock()
	} else {
		c.setLink(LinkConnecting, nil)
	}
	backoff := o.BackoffMin
	if o.ResumeBackoff > backoff {
		backoff = min(o.ResumeBackoff, o.BackoffMax)
	}
	firstFrameFails := 0
	var lastDial time.Time
	for {
		next := lastDial.Add(o.MinDialGap)
		if o.NotBefore.After(next) {
			next = o.NotBefore
		}
		if !sleepCtx(ctx, time.Until(next)) {
			return
		}
		lastDial = time.Now()
		if o.OnDial != nil {
			o.OnDial(lastDial)
		}
		connectedAt, upgraded, err := c.runSession(ctx)
		if ctx.Err() != nil {
			return
		}
		if !connectedAt.IsZero() {
			up := time.Since(connectedAt)
			firstFrameFails = 0
			if up >= o.StableAfter {
				backoff = o.BackoffMin
			}
			c.log.Warn("local session ended after %s: %v", up.Round(time.Second), err)
			c.setLink(LinkConnecting, err)
		} else {
			if errors.Is(err, ErrFirstFrameMAC) {
				firstFrameFails++
			} else {
				firstFrameFails = 0
			}
			c.setLinkAfter(classify(err, firstFrameFails, o.KeyErrorAfter), err, upgraded)
		}
		if !sleepCtx(ctx, applyJitter(backoff, o.jitter())) {
			return
		}
		backoff = nextBackoff(backoff, o.BackoffMax)
	}
}

// runSession dials, handshakes and serves one connection. connectedAt is
// zero if the handshake never completed; upgraded reports whether the
// appliance accepted the WebSocket upgrade.
func (c *Client) runSession(ctx context.Context) (connectedAt time.Time, upgraded bool, err error) {
	conn, err := c.dial(ctx)
	if err != nil {
		return time.Time{}, false, err
	}
	s, err := newSession(c, conn)
	if err != nil {
		conn.Close()
		return time.Time{}, true, err
	}
	go s.readLoop()

	sctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var init *Message
	select {
	case init = <-s.initCh:
	case <-s.fail:
		s.end()
		return time.Time{}, true, s.closedErr()
	case <-time.After(c.opts.InitTimeout):
		s.closeGracefully(1000, "")
		return time.Time{}, true, &TimeoutError{Resource: "/ei/initialValues"}
	case <-ctx.Done():
		s.closeGracefully(1000, "")
		return time.Time{}, true, ctx.Err()
	}
	if ctx.Err() != nil {
		// Shut down while the upgrade was in progress: no handshake, just
		// the Close (init and the cancellation can arrive together).
		s.closeGracefully(1000, "")
		return time.Time{}, true, ctx.Err()
	}
	setup := func(init *Message) (info *DeviceInfo, snapFailed, err error) {
		if info, err = s.handshake(sctx, init); err != nil {
			return nil, nil, err
		}
		snapFailed, err = s.snapshot(sctx)
		return info, snapFailed, err
	}
	info, snapFailed, err := setup(init)
	if err != nil {
		s.end()
		if errors.Is(err, ErrFirstFrameMAC) || errors.Is(err, ErrDesync) {
			return time.Time{}, true, err
		}
		return time.Time{}, true, fmt.Errorf("handshake: %w", err)
	}
	connectedAt = time.Now()
	c.emit(Event{Kind: EvInfo, Info: info})
	c.setLink(LinkConnected, nil)

	pingErr := make(chan error, 1)
	go s.pingLoop(sctx, pingErr)

	// The next full read: ResyncEvery after a good one. After a failed one
	// (the snapshot at connect included) soon, backing off, on this same
	// session: values that changed while the bridge was away must not stay
	// stale until the next push or for hours.
	resync := time.NewTimer(time.Hour)
	resync.Stop()
	defer resync.Stop()
	retry, failures := c.opts.SnapshotRetryMin, 0
	schedule := func(failed error) {
		if failed == nil {
			if failures > 0 {
				c.log.Info("full read succeeded after %d failed attempts", failures)
			}
			retry, failures = c.opts.SnapshotRetryMin, 0
			if c.opts.ResyncEvery > 0 {
				resync.Reset(c.opts.ResyncEvery)
			}
			return
		}
		d := applyJitter(retry, c.opts.jitter())
		retry = nextBackoff(retry, c.opts.SnapshotRetryMax)
		failures++
		if failures == 1 {
			c.log.Warn("%v; continuing without a snapshot, retrying in %s (backing off to %s)", failed, d.Round(time.Millisecond), c.opts.SnapshotRetryMax)
		} else {
			c.log.Debug("%v; full read retry %d in %s", failed, failures, d.Round(time.Millisecond))
		}
		resync.Reset(d)
	}
	schedule(snapFailed)
	for {
		select {
		case <-ctx.Done():
			s.closeGracefully(1000, "")
			return connectedAt, true, ctx.Err()
		case <-s.fail:
			s.end()
			return connectedAt, true, s.closedErr()
		case err := <-pingErr:
			s.closeGracefully(1000, "")
			return connectedAt, true, err
		case m := <-s.initCh:
			// The appliance restarted the handshake on the same socket.
			c.log.Warn("appliance re-sent /ei/initialValues; redoing the handshake")
			info, snapFailed, err := setup(m)
			if err != nil {
				s.closeGracefully(1000, "")
				return connectedAt, true, fmt.Errorf("re-handshake: %w", err)
			}
			c.emit(Event{Kind: EvInfo, Info: info})
			resync.Stop()
			schedule(snapFailed)
		case <-resync.C:
			_, err := s.get(sctx, "/ro/allMandatoryValues", s.version("/ro"), nil)
			var re *RequestError
			var te *TimeoutError
			if err != nil && !errors.As(err, &re) && !errors.As(err, &te) {
				s.closeGracefully(1000, "")
				return connectedAt, true, fmt.Errorf("resync: %w", err)
			}
			schedule(err) // an error answer or a timeout: read again soon
		}
	}
}

// setLink records and reports a link state. Retries in the same state do
// not re-emit, so Since marks the start of the episode.
func (c *Client) setLink(state LinkState, err error) { c.setLinkAfter(state, err, false) }

// setLinkAfter is setLink for a failed attempt that may have got past the
// upgrade. A change of upgraded alone is reported as well, with Since
// unchanged: the bridge's refusal clock has to learn that the appliance
// accepted a session in between, even if the state stays "error".
func (c *Client) setLinkAfter(state LinkState, err error, upgraded bool) {
	c.mu.Lock()
	prev := c.link
	now := time.Now()
	changed := prev.State != state
	if changed {
		c.link = LinkStatus{State: state, Since: now, Err: err, Upgraded: upgraded}
		c.lastLogged = now
	} else {
		c.link.Err, c.link.Upgraded = err, upgraded
	}
	if state != LinkConnected && state != LinkConnecting {
		c.link.Attempts++
	}
	st := c.link
	summary := !changed && now.Sub(c.lastLogged) >= time.Hour
	if summary {
		c.lastLogged = now
	}
	c.mu.Unlock()

	switch {
	case changed && state == LinkConnected:
		if prev.State != "" && prev.State != LinkConnecting {
			c.log.Info("local link connected after %s for %s (%d attempts)", prev.State, now.Sub(prev.Since).Round(time.Second), prev.Attempts)
		} else {
			c.log.Info("local link connected")
		}
	case changed && err != nil && state != LinkConnecting:
		c.log.Warn("local link %s: %s", state, describe(err))
	case summary:
		c.log.Info("local link still %s: %d attempts since %s", state, st.Attempts, st.Since.Format(time.RFC3339))
	case err != nil:
		c.log.Debug("local link %s: %v", state, err)
	}
	if changed || prev.Upgraded != upgraded {
		c.emit(Event{Kind: EvLink, Link: st})
	}
}

// describe adds the HTTP details of a refused upgrade to the error text.
func describe(err error) string {
	var ue *UpgradeError
	if !errors.As(err, &ue) {
		return err.Error()
	}
	var b strings.Builder
	b.WriteString(ue.Error())
	for _, h := range []string{"Server", "Content-Type", "Retry-After"} {
		if v := ue.Header.Get(h); v != "" {
			fmt.Fprintf(&b, ", %s: %s", h, v)
		}
	}
	if len(ue.Body) > 0 {
		b.WriteString(", body: ")
		b.WriteString(strconv.Quote(string(ue.Body)))
	}
	return b.String()
}

// classify maps a failed connection attempt to a link state.
func classify(err error, firstFrameFails, keyErrorAfter int) LinkState {
	var ue *UpgradeError
	var de *DialError
	switch {
	case errors.As(err, &ue) && ue.Status == 503:
		return LinkRefused
	case errors.As(err, &de):
		return LinkUnreachable
	case errors.Is(err, ErrFirstFrameMAC) && firstFrameFails >= keyErrorAfter:
		return LinkKeyError
	}
	return LinkError
}

func nextBackoff(cur, max time.Duration) time.Duration {
	if cur *= 2; cur > max {
		return max
	}
	return cur
}

// applyJitter spreads d over [0.8d, 1.2d).
func applyJitter(d time.Duration, r float64) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*r))
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
