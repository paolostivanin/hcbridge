package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	hc "hcbridge/src/internal/homeconnect"
)

// The diagnostic capture writes every decrypted frame the hob sends, before
// any filtering, as JSON lines: what the bridge decodes and everything it
// drops (NOTIFYs on other resources, fields it does not read, UIDs the
// profile does not name). It exists to settle what the hob transmits, for
// one whether the energy it displays after power-off ever reaches the
// network module (README 3.1). Opt-in: diagnostics.capture in run mode,
// --capture in local-watch. --mode=capture-report reads it.
//
// Frames are kept as sent (whitespace aside), except that the values of identity fields
// (serial number, MAC, device IDs, addresses, SSIDs, authentication data)
// are replaced; the frame is then re-encoded with its keys sorted. The
// profile key never appears in a frame: it only keys the encryption.

// maxCaptureBytes stops a forgotten capture from filling the disk. On this
// hob a day of normal use is a few MB.
const maxCaptureBytes = 64 << 20

// captureHints names UIDs that other BSH appliances use for energy and that
// a hob profile does not list. BSH.Common UIDs are the same on every
// appliance (PowerState is 539 on this hob and on washers), so if the hob
// ever sends one of these it is likely what the hint says.
var captureHints = map[int]string{
	625: "BSH.Common.Status.ProgramSessionSummary.Latest",
	627: "BSH.Common.Status.Program.All.Energy.Consumed",
	628: "BSH.Common.Status.Program.Last.Energy.Consumed",
}

// sensitiveKeys are matched case-insensitively against every object key of
// a frame, at any depth; their values are redacted.
var sensitiveKeys = map[string]bool{
	"key": true, "iv": true, "psk": true, "password": true, "passphrase": true, "secret": true,
	"token": true, "nonce": true, "response": true, "challenge": true,
	"ssid": true, "bssid": true, "mac": true, "macaddress": true,
	"serial": true, "serialnumber": true, "deviceid": true, "devicename": true, "haid": true,
	"ipaddress": true, "ipv4": true, "ipv6": true, "gateway": true, "dnsserver": true,
	"netmask": true, "hostname": true, "email": true, "username": true,
}

const redacted = "<redacted>"

type captureItem struct {
	UID     int             `json:"uid"`
	Name    string          `json:"name,omitempty"`
	Unknown bool            `json:"unknown,omitempty"` // the profile does not name the UID
	Hint    string          `json:"hint,omitempty"`    // what other appliances call it
	Value   json.RawMessage `json:"value,omitempty"`
	Symbol  string          `json:"symbol,omitempty"`
}

type captureRecord struct {
	T        time.Time       `json:"t"`
	Seq      uint64          `json:"seq"`
	Kind     string          `json:"kind"`              // start, link, frame, truncated
	Session  int             `json:"session,omitempty"` // counts connected sessions in this capture
	Info     string          `json:"info,omitempty"`    // start: bridge version and profile
	Link     string          `json:"link,omitempty"`
	Action   string          `json:"action,omitempty"`
	Resource string          `json:"resource,omitempty"`
	Items    []captureItem   `json:"items,omitempty"` // data items that carry a uid, resolved
	Frame    json.RawMessage `json:"frame,omitempty"` // the decrypted message, identity fields redacted
	Text     string          `json:"text,omitempty"`  // a frame that is not JSON, verbatim (truncated)
}

type captureWriter struct {
	mu      sync.Mutex
	f       *os.File
	path    string
	prof    *hc.Profile
	log     *Logger
	seq     uint64
	session int
	size    int64
	stopped bool // capped or failed: nothing more is written
	limit   int64
	now     func() time.Time
}

// openCapture opens (appending) or creates the capture file, mode 0600.
func openCapture(path string, prof *hc.Profile, log *Logger) (*captureWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		f.Close()
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		_ = f.Chmod(0o600) // it records when the hob is used
	}
	w := &captureWriter{f: f, path: path, prof: prof, log: log, size: fi.Size(), limit: maxCaptureBytes, now: time.Now}
	w.write(captureRecord{Kind: "start", Info: fmt.Sprintf("%s; profile %s %s %s, description %s",
		buildString(), prof.Brand, prof.VIB, prof.Type, prof.DDFVersion)})
	return w, nil
}

func (w *captureWriter) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f != nil {
		w.f.Close()
		w.f = nil
	}
}

// link records a link change; a connected session starts a new session number.
func (w *captureWriter) link(st hc.LinkStatus) {
	w.mu.Lock()
	if st.State == hc.LinkConnected {
		w.session++
	}
	w.mu.Unlock()
	w.write(captureRecord{Kind: "link", Link: string(st.State)})
}

// frame records one decrypted frame received from the hob.
func (w *captureWriter) frame(plain []byte) {
	w.write(w.describe(plain))
}

// describe turns a frame into its record: redacted, with the uid items resolved.
func (w *captureWriter) describe(plain []byte) captureRecord {
	r := captureRecord{Kind: "frame"}
	var msg any
	dec := json.NewDecoder(bytes.NewReader(plain))
	dec.UseNumber() // numbers stay exactly as sent
	// Valid first: the decoder alone accepts a value followed by a stray
	// "}" or "]", which the record then could not hold.
	if !json.Valid(plain) || dec.Decode(&msg) != nil {
		const max = 4096
		r.Text = string(plain)
		if len(r.Text) > max {
			r.Text = r.Text[:max] + "..."
		}
		return r
	}
	changed := redact(msg) // first: the items must not carry what it removes
	if obj, ok := msg.(map[string]any); ok {
		r.Resource, _ = obj["resource"].(string)
		if a, ok := obj["action"].(string); ok {
			r.Action = strings.ToUpper(a)
		}
		r.Items = w.items(obj["data"])
	}
	if changed {
		b, err := marshalPlain(msg)
		if err != nil {
			r.Text = "frame could not be re-encoded after redaction"
			return r
		}
		r.Frame = bytes.TrimSpace(b)
	} else {
		r.Frame = json.RawMessage(bytes.TrimSpace(plain))
	}
	return r
}

// items resolves the data items that carry a uid against the profile.
func (w *captureWriter) items(data any) []captureItem {
	var list []any
	switch d := data.(type) {
	case []any:
		list = d
	case map[string]any:
		list = []any{d}
	}
	var out []captureItem
	for _, el := range list {
		obj, ok := el.(map[string]any)
		if !ok {
			continue
		}
		n, ok := obj["uid"].(json.Number)
		if !ok {
			continue
		}
		uid64, err := n.Int64()
		if err != nil {
			continue
		}
		uid := int(uid64)
		it := captureItem{UID: uid}
		var raw json.RawMessage
		if v, ok := obj["value"]; ok {
			if b, err := marshalPlain(v); err == nil {
				raw = bytes.TrimSpace(b)
				it.Value = raw
			}
		}
		if f, ok := w.prof.Feature(uid); ok && f.Name != "" {
			it.Name = f.Name
			if raw != nil {
				it.Symbol = w.prof.Decode(uid, raw).Symbol
			}
		} else {
			it.Unknown = true
			it.Hint = captureHints[uid]
		}
		out = append(out, it)
	}
	return out
}

// marshalPlain is json.Marshal plus a newline, without the HTML escaping
// that would turn "<redacted>" or a "<" in a frame into \u003c.
func marshalPlain(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// redact replaces the values of sensitive keys in place and reports whether
// it changed anything.
func redact(v any) bool {
	changed := false
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if sensitiveKeys[strings.ToLower(k)] {
				if s, ok := val.(string); !ok || s != redacted {
					x[k] = redacted
					changed = true
				}
				continue
			}
			if redact(val) {
				changed = true
			}
		}
	case []any:
		for _, el := range x {
			if redact(el) {
				changed = true
			}
		}
	}
	return changed
}

func (w *captureWriter) write(r captureRecord) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped || w.f == nil {
		return
	}
	w.seq++
	r.Seq, r.T, r.Session = w.seq, w.now().UTC(), w.session
	b, err := marshalPlain(r)
	if err != nil {
		w.log.Warn("diagnostic capture: %v; record %d skipped", err, r.Seq)
		return
	}
	if w.size+int64(len(b)) > w.limit {
		end, _ := marshalPlain(captureRecord{T: r.T, Seq: r.Seq, Kind: "truncated", Session: r.Session,
			Info: fmt.Sprintf("capture reached %d bytes; nothing more is recorded", w.limit)})
		_, _ = w.f.Write(end)
		w.stopped = true
		w.log.Warn("diagnostic capture %s reached %d MB; stopped recording (the bridge runs on)", w.path, w.limit>>20)
		return
	}
	n, err := w.f.Write(b)
	w.size += int64(n)
	if err != nil {
		w.stopped = true
		w.log.Warn("diagnostic capture %s: %v; stopped recording (the bridge runs on)", w.path, err)
	}
}
