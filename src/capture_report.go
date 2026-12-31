package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// --mode=capture-report summarizes a diagnostic capture: what the hob sent
// that the bridge does not decode, UIDs outside the profile, every frame
// around each power-off, and, given the kWh the display showed, every number
// in the capture that could encode it. Needs no config, profile or network.

// decodedKinds are the messages the bridge decodes. Everything else in a
// capture is something it currently drops.
var decodedKinds = map[string]bool{
	"POST /ei/initialValues":             true,
	"RESPONSE /ci/services":              true,
	"RESPONSE /ci/authentication":        true,
	"RESPONSE /ci/info":                  true,
	"RESPONSE /iz/info":                  true,
	"RESPONSE /ni/info":                  true,
	"RESPONSE /ro/allDescriptionChanges": true,
	"RESPONSE /ro/allMandatoryValues":    true,
	"RESPONSE /ro/values":                true,
	"NOTIFY /ro/values":                  true,
	"NOTIFY /ro/descriptionChange":       true,
}

// readKeys are the item fields the bridge reads, per kind of resource.
var (
	valueResources = map[string]bool{"/ro/values": true, "/ro/allMandatoryValues": true}
	descResources  = map[string]bool{"/ro/descriptionChange": true, "/ro/allDescriptionChanges": true}
	valueItemKeys  = map[string]bool{"uid": true, "value": true}
	descItemKeys   = map[string]bool{"uid": true, "parentUID": true, "access": true, "available": true, "value": true, "min": true, "max": true}
	messageKeys    = map[string]bool{"sID": true, "msgID": true, "resource": true, "version": true, "action": true, "data": true, "code": true}
	// protocolKeys hold message bookkeeping, never a measured value.
	protocolKeys = map[string]bool{"sID": true, "msgID": true, "version": true, "uid": true, "parentUID": true, "code": true, "edMsgID": true}
)

// energyUnits are the encodings a kWh figure could plausibly have on the wire.
var energyUnits = []struct {
	name   string
	perKWh float64
}{
	{"kWh", 1}, {"0.1 kWh", 10}, {"10 Wh", 100}, {"Wh", 1000}, {"0.1 Wh", 10000},
	{"kJ (kWs)", 3600}, {"J (Ws)", 3.6e6},
}

const powerStateKey = "BSH.Common.Setting.PowerState"

// beforeOff: frames this long before PowerState Off belong to the
// switch-off. The hob pushes the zones' final states a few tenths of a
// second ahead of it, and a finished timer's values up to 1.3 s ahead
// (2026-11-09); an energy value could come the same way.
const beforeOff = 2 * time.Second

type reportFrame struct {
	captureRecord
	kind string // "ACTION resource"
	obj  any    // decoded frame (numbers as json.Number), nil for text frames
}

func runCaptureReport(path, kwhArg string, window time.Duration, out io.Writer) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	var (
		frames      []*reportFrame
		starts      int
		truncated   bool
		first, last time.Time
		maxSession  int
	)
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 8<<20)
	line := 0
	for sc.Scan() {
		line++
		var r captureRecord
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			return fmt.Errorf("%s:%d: %v", path, line, err)
		}
		if first.IsZero() || r.T.Before(first) {
			first = r.T
		}
		if r.T.After(last) {
			last = r.T
		}
		maxSession = max(maxSession, r.Session)
		switch r.Kind {
		case "start":
			starts++
		case "truncated":
			truncated = true
		case "frame":
			fr := &reportFrame{captureRecord: r, kind: strings.TrimSpace(r.Action + " " + r.Resource)}
			if fr.kind == "" {
				fr.kind = "(no action or resource)"
			}
			if len(r.Frame) > 0 {
				dec := json.NewDecoder(bytes.NewReader(r.Frame))
				dec.UseNumber()
				_ = dec.Decode(&fr.obj)
			}
			frames = append(frames, fr)
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("%s:%d: %v", path, line+1, err)
	}

	fmt.Fprintf(out, "capture %s\n", path)
	if line == 0 {
		fmt.Fprintln(out, "  empty")
		return nil
	}
	fmt.Fprintf(out, "  %s to %s (%s), %d frames, %d connected sessions, %d bridge starts\n",
		first.Local().Format("2006-01-02 15:04:05"), last.Local().Format("2006-01-02 15:04:05"),
		last.Sub(first).Round(time.Second), len(frames), maxSession, starts)
	if truncated {
		fmt.Fprintln(out, "  WARNING: the capture hit its size limit; later frames are missing")
	}

	undecoded := reportKinds(out, frames)
	extras := reportExtraFields(out, frames)
	unknown := reportUnknownUIDs(out, frames)
	offs := powerOffs(frames)
	reportPowerOffs(out, frames, offs, window)

	if kwhArg == "" {
		fmt.Fprintln(out, "\nno --kwh given: pass the value the display showed (e.g. --kwh=1.08) to search for it")
		return nil
	}
	kwh, err := strconv.ParseFloat(kwhArg, 64)
	if err != nil || kwh <= 0 {
		return fmt.Errorf("--kwh must be a positive number as displayed, e.g. 1.08, got %q", kwhArg)
	}
	unit := 1.0 // one unit of the last digit shown
	if i := strings.IndexByte(kwhArg, '.'); i >= 0 {
		unit = math.Pow(10, -float64(len(kwhArg)-i-1))
	}
	matches := searchEnergy(out, frames, offs, displayRange{shown: kwhArg, units: math.Round(kwh / unit), unit: unit}, window)
	fmt.Fprintln(out, "\nverdict for this capture:")
	switch {
	case matches.inWindow > 0:
		fmt.Fprintf(out, "  %d number(s) at a switch-off match %s kWh: check them against a second cooking session with a different reading\n", matches.inWindow, kwhArg)
	case matches.total > 0:
		fmt.Fprintf(out, "  %d number(s) match %s kWh, none at a switch-off: most likely coincidences (see their names)\n", matches.total, kwhArg)
	default:
		fmt.Fprintf(out, "  no number in the capture encodes %s kWh in any of: %s\n", kwhArg, unitNames())
	}
	if len(offs) == 0 {
		fmt.Fprintln(out, "  but the capture holds no power-off: switch the hob off while capturing")
	}
	if undecoded == 0 && extras == 0 && unknown == 0 {
		fmt.Fprintln(out, "  the hob sent nothing the bridge does not decode (no other resource, no unread field, no UID outside the profile)")
	}
	return nil
}

func unitNames() string {
	names := make([]string, len(energyUnits))
	for i, u := range energyUnits {
		names[i] = u.name
	}
	return strings.Join(names, ", ")
}

// reportKinds counts the messages per action and resource and returns how
// many kinds the bridge does not decode.
func reportKinds(out io.Writer, frames []*reportFrame) int {
	counts := map[string]int{}
	text := 0
	for _, fr := range frames {
		if fr.Text != "" {
			text++
			continue
		}
		counts[fr.kind]++
	}
	kinds := make([]string, 0, len(counts))
	for k := range counts {
		kinds = append(kinds, k)
	}
	sort.Slice(kinds, func(i, j int) bool {
		if counts[kinds[i]] != counts[kinds[j]] {
			return counts[kinds[i]] > counts[kinds[j]]
		}
		return kinds[i] < kinds[j]
	})
	fmt.Fprintln(out, "\nmessages received:")
	undecoded := 0
	for _, k := range kinds {
		mark := ""
		if !decodedKinds[k] {
			mark = "   <-- not decoded by the bridge"
			undecoded++
		}
		fmt.Fprintf(out, "  %7d  %s%s\n", counts[k], k, mark)
	}
	if text > 0 {
		fmt.Fprintf(out, "  %7d  frames that are not JSON   <-- not decoded by the bridge\n", text)
		undecoded++
	}
	return undecoded
}

// reportExtraFields lists message and item fields the bridge never reads and
// returns how many distinct ones there are.
func reportExtraFields(out io.Writer, frames []*reportFrame) int {
	seen := map[string]int{}
	for _, fr := range frames {
		obj, ok := fr.obj.(map[string]any)
		if !ok {
			continue
		}
		for k := range obj {
			if !messageKeys[k] {
				seen[fmt.Sprintf("%s: message field %q", fr.kind, k)]++
			}
		}
		read := valueItemKeys
		switch {
		case descResources[fr.Resource]:
			read = descItemKeys
		case !valueResources[fr.Resource]:
			continue // other resources are reported whole above
		}
		list, _ := obj["data"].([]any)
		if m, ok := obj["data"].(map[string]any); ok {
			list = []any{m}
		}
		for _, el := range list {
			item, ok := el.(map[string]any)
			if !ok {
				continue
			}
			for k := range item {
				if !read[k] {
					seen[fmt.Sprintf("%s: item field %q", fr.kind, k)]++
				}
			}
		}
	}
	if len(seen) == 0 {
		fmt.Fprintln(out, "\nfields the bridge does not read: none")
		return 0
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fmt.Fprintln(out, "\nfields the bridge does not read:")
	for _, k := range keys {
		fmt.Fprintf(out, "  %7d  %s\n", seen[k], k)
	}
	return len(keys)
}

type uidSeen struct {
	count       int
	hint        string
	first, last time.Time
	values      []string
	kinds       map[string]bool
}

// reportUnknownUIDs lists UIDs the profile does not name and returns how many.
func reportUnknownUIDs(out io.Writer, frames []*reportFrame) int {
	seen := map[int]*uidSeen{}
	for _, fr := range frames {
		for _, it := range fr.Items {
			if !it.Unknown {
				continue
			}
			s := seen[it.UID]
			if s == nil {
				s = &uidSeen{hint: it.Hint, first: fr.T, kinds: map[string]bool{}}
				seen[it.UID] = s
			}
			s.count++
			s.last = fr.T
			s.kinds[fr.kind] = true
			if v := string(it.Value); len(s.values) < 8 && !contains(s.values, v) {
				s.values = append(s.values, v)
			}
		}
	}
	if len(seen) == 0 {
		fmt.Fprintln(out, "\nUIDs not in the profile: none")
		return 0
	}
	uids := make([]int, 0, len(seen))
	for u := range seen {
		uids = append(uids, u)
	}
	sort.Ints(uids)
	fmt.Fprintln(out, "\nUIDs not in the profile:")
	for _, u := range uids {
		s := seen[u]
		hint := ""
		if s.hint != "" {
			hint = " (other appliances: " + s.hint + ")"
		}
		fmt.Fprintf(out, "  uid %d%s: %d times in %s, %s to %s, values %s\n", u, hint, s.count,
			strings.Join(sortedKeys(s.kinds), ", "), s.first.Local().Format("15:04:05"), s.last.Local().Format("15:04:05"),
			strings.Join(s.values, " "))
	}
	return len(uids)
}

// powerOffs returns the indexes of the frames in which the hob pushed
// PowerState Off (the full reads repeat the state; they do not count).
func powerOffs(frames []*reportFrame) []int {
	var offs []int
	for i, fr := range frames {
		if fr.Action != "NOTIFY" {
			continue
		}
		for _, it := range fr.Items {
			if it.Name == powerStateKey && it.Symbol == "Off" {
				offs = append(offs, i)
				break
			}
		}
	}
	return offs
}

func reportPowerOffs(out io.Writer, frames []*reportFrame, offs []int, window time.Duration) {
	if len(offs) == 0 {
		fmt.Fprintln(out, "\npower-offs: none in this capture")
		return
	}
	fmt.Fprintf(out, "\npower-offs: %d (each with every frame from %s before to %s after; the display shows the energy for 10 s)\n", len(offs), beforeOff, window)
	for _, i := range offs {
		t0 := frames[i].T
		fmt.Fprintf(out, "\n  power-off at %s\n", t0.Local().Format("2006-01-02 15:04:05.000"))
		for _, fr := range frames {
			d := fr.T.Sub(t0)
			if d < -beforeOff || d > window {
				continue
			}
			mark := " "
			if fr.Text != "" || !decodedKinds[fr.kind] {
				mark = "!"
			}
			fmt.Fprintf(out, "   %s %+8.3fs  %s\n", mark, d.Seconds(), frameSummary(fr))
		}
	}
}

// frameSummary is one line per frame: the resolved items, or the frame
// itself when it carries none.
func frameSummary(fr *reportFrame) string {
	if fr.Text != "" {
		return "not JSON: " + clip(fr.Text, 300)
	}
	if len(fr.Items) == 0 {
		return fr.kind + " " + clip(string(fr.Frame), 300)
	}
	parts := make([]string, 0, len(fr.Items))
	for _, it := range fr.Items {
		name := it.Name
		if it.Unknown {
			name = "!UNKNOWN"
			if it.Hint != "" {
				name += "(" + it.Hint + ")"
			}
		}
		p := fmt.Sprintf("%d %s", it.UID, name)
		if it.Value != nil {
			p += "=" + string(it.Value)
			if it.Symbol != "" {
				p += "(" + it.Symbol + ")"
			}
		}
		parts = append(parts, p)
	}
	return fr.kind + ": " + strings.Join(parts, ", ")
}

type matchCount struct{ total, inWindow int }

// displayRange is what a reading covers. The display may round (1.075 to
// 1.0849 show as 1.08) or cut digits off (1.08 to 1.0899 do), which is not
// known, so both count: from half a unit below the reading up to, not
// including, one unit above it. units is the reading in units of its last
// digit, so the comparison is free of float noise at the edges.
type displayRange struct {
	shown string
	units float64
	unit  float64
}

func (r displayRange) covers(kwh float64) bool {
	const eps = 1e-6
	x := kwh / r.unit
	return x >= r.units-0.5-eps && x < r.units+1-eps
}

// searchEnergy lists every number in the capture that would show as the
// reading in one of energyUnits.
func searchEnergy(out io.Writer, frames []*reportFrame, offs []int, r displayRange, window time.Duration) matchCount {
	fmt.Fprintf(out, "\nnumbers that would show as %s kWh, rounded or cut off (%g to just under %g kWh), as %s:\n",
		r.shown, (r.units-0.5)*r.unit, (r.units+1)*r.unit, unitNames())
	var mc matchCount
	for _, fr := range frames {
		if fr.obj == nil {
			continue
		}
		// The latest switch-off this frame can belong to: from beforeOff
		// ahead of it to 10 minutes after, the "*" window ending at window.
		since := ""
		inWindow := false
		for _, o := range offs {
			d := fr.T.Sub(frames[o].T)
			if d < -beforeOff || d > 10*time.Minute {
				continue
			}
			rel := "after"
			if d < 0 {
				rel = "before"
			}
			since = fmt.Sprintf(", %s %s the power-off at %s", d.Abs().Round(time.Millisecond), rel, frames[o].T.Local().Format("15:04:05"))
			inWindow = d <= window
		}
		walkNumbers(fr.obj, "", "", func(path, key string, v float64) {
			if protocolKeys[key] {
				return
			}
			for _, u := range energyUnits {
				if r.covers(v / u.perKWh) {
					mc.total++
					mark := " "
					if inWindow {
						mc.inWindow++
						mark = "*"
					}
					fmt.Fprintf(out, "  %s %s  %s %s = %v as %s%s%s\n", mark, fr.T.Local().Format("15:04:05.000"), fr.kind, path, v, u.name, itemName(fr, path), since)
				}
			}
		})
	}
	if mc.total == 0 {
		fmt.Fprintln(out, "  none")
	} else {
		fmt.Fprintf(out, "  (* = at a switch-off: from %s before to %s after it)\n", beforeOff, window)
	}
	return mc
}

// itemName names the uid item a path such as data[3].value points into.
func itemName(fr *reportFrame, path string) string {
	if !strings.HasPrefix(path, "data[") {
		return ""
	}
	end := strings.IndexByte(path, ']')
	idx, err := strconv.Atoi(path[5:end])
	if err != nil {
		return ""
	}
	obj, _ := fr.obj.(map[string]any)
	list, _ := obj["data"].([]any)
	if idx >= len(list) {
		return ""
	}
	item, _ := list[idx].(map[string]any)
	n, ok := item["uid"].(json.Number)
	if !ok {
		return ""
	}
	for _, it := range fr.Items {
		if n.String() == strconv.Itoa(it.UID) {
			if it.Unknown {
				return fmt.Sprintf(" (uid %s, NOT IN PROFILE %s)", n, it.Hint)
			}
			return fmt.Sprintf(" (uid %s %s)", n, it.Name)
		}
	}
	return " (uid " + n.String() + ")"
}

// walkNumbers calls fn for every number, or string holding one, in v.
func walkNumbers(v any, path, key string, fn func(path, key string, v float64)) {
	switch x := v.(type) {
	case map[string]any:
		for _, k := range sortedKeys(x) {
			p := k
			if path != "" {
				p = path + "." + k
			}
			walkNumbers(x[k], p, k, fn)
		}
	case []any:
		for i, el := range x {
			walkNumbers(el, fmt.Sprintf("%s[%d]", path, i), key, fn)
		}
	case json.Number:
		if f, err := x.Float64(); err == nil {
			fn(path, key, f)
		}
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil && !math.IsInf(f, 0) && !math.IsNaN(f) {
			fn(path, key, f)
		}
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
