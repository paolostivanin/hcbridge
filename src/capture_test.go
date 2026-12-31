package main

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	hc "hcbridge/src/internal/homeconnect"
	"hcbridge/src/internal/homeconnect/hcfake"
)

func readCapture(t *testing.T, path string) []captureRecord {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []captureRecord
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 8<<20)
	for sc.Scan() {
		var r captureRecord
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatalf("%v: %s", err, sc.Text())
		}
		out = append(out, r)
	}
	return out
}

// A fixed clock: each call advances by step.
func stepClock(start time.Time, step time.Duration) func() time.Time {
	t := start.Add(-step)
	return func() time.Time { t = t.Add(step); return t }
}

func TestCaptureRecordsEveryFrameRedactedAndResolved(t *testing.T) {
	path := filepath.Join(t.TempDir(), "capture.jsonl")
	w, err := openCapture(path, hcfake.Profile(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	notify := `{"sID":1,"msgID":7,"resource":"/ro/values","version":1,"action":"NOTIFY","data":[{"uid":4409,"value":18},{"uid":627,"value":1080},{"uid":99999,"value":{"a":1}}]}`
	w.frame([]byte(`{"sID":1,"msgID":2,"resource":"/ci/info","version":2,"action":"RESPONSE","data":[{"vib":"TESTHOB01","serialNumber":"SN-SECRET-1","mac":"00-00-5E-00-53-01","deviceID":"dev-secret"}]}`))
	w.frame([]byte(`{"sID":1,"msgID":3,"resource":"/ni/info","version":1,"action":"RESPONSE","data":[{"rssi":-50,"ipV4":{"ipaddress":"192.0.2.7","gateway":"192.0.2.1"},"SSID":"home-secret"}]}`))
	w.link(hc.LinkStatus{State: hc.LinkConnected})
	w.frame([]byte(notify + "\n"))
	w.frame([]byte(`not json`))
	w.frame([]byte(`{"a":1} {"b":2}`))
	w.close()
	w.frame([]byte(notify)) // after close: dropped, no panic

	raw, _ := os.ReadFile(path)
	for _, secret := range []string{"SN-SECRET-1", "00-00-5E-00-53-01", "dev-secret", "192.0.2.7", "home-secret", "AAECAwQF", hcfake.Profile().HaID} {
		if strings.Contains(string(raw), secret) {
			t.Errorf("capture leaks %q:\n%s", secret, raw)
		}
	}
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Errorf("capture mode %v, want 0600", fi.Mode().Perm())
	}

	recs := readCapture(t, path)
	if len(recs) != 7 {
		t.Fatalf("%d records, want 7:\n%s", len(recs), raw)
	}
	if recs[0].Kind != "start" || !strings.Contains(recs[0].Info, "hcbridge") || !strings.Contains(recs[0].Info, "TESTHOB01") {
		t.Errorf("start record %+v", recs[0])
	}
	for i, r := range recs {
		if r.Seq != uint64(i+1) {
			t.Errorf("record %d has seq %d", i, r.Seq)
		}
	}
	ci := recs[1]
	if ci.Kind != "frame" || ci.Action != "RESPONSE" || ci.Resource != "/ci/info" || !strings.Contains(string(ci.Frame), `"vib":"TESTHOB01"`) ||
		!strings.Contains(string(ci.Frame), `"serialNumber":"<redacted>"`) || ci.Session != 0 {
		t.Errorf("/ci/info record %+v %s", ci, ci.Frame)
	}
	if ni := string(recs[2].Frame); !strings.Contains(ni, `"ipV4":"<redacted>"`) || !strings.Contains(ni, `"SSID":"<redacted>"`) || !strings.Contains(ni, `"rssi":-50`) {
		t.Errorf("/ni/info frame %s", ni)
	}
	if recs[3].Kind != "link" || recs[3].Link != "connected" || recs[3].Session != 1 {
		t.Errorf("link record %+v", recs[3])
	}
	v := recs[4]
	if string(v.Frame) != notify {
		t.Errorf("a frame with nothing to redact is not kept byte for byte:\n%s\n%s", v.Frame, notify)
	}
	if v.Session != 1 || len(v.Items) != 3 {
		t.Fatalf("values record %+v", v)
	}
	if it := v.Items[0]; it.UID != 4409 || it.Name != "Cooking.Hob.Setting.Ventilation" || it.Symbol != "Level08" || it.Unknown || string(it.Value) != "18" {
		t.Errorf("known item %+v", it)
	}
	if it := v.Items[1]; it.UID != 627 || !it.Unknown || it.Hint != "BSH.Common.Status.Program.All.Energy.Consumed" || string(it.Value) != "1080" {
		t.Errorf("energy item %+v", it)
	}
	if it := v.Items[2]; it.UID != 99999 || !it.Unknown || it.Hint != "" || string(it.Value) != `{"a":1}` {
		t.Errorf("unknown item %+v", it)
	}
	if recs[5].Text != "not json" || recs[5].Frame != nil || recs[6].Text == "" {
		t.Errorf("non-JSON frames %+v %+v", recs[5], recs[6])
	}
}

func TestCaptureStopsAtItsLimitAndOnErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "capture.jsonl")
	os.WriteFile(path, []byte(`{"t":"2026-01-01T00:00:00Z","seq":1,"kind":"start"}`+"\n"), 0o644)
	w, err := openCapture(path, hcfake.Profile(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Errorf("an existing capture keeps mode %v, want 0600", fi.Mode().Perm())
	}
	w.limit = w.size + 2000
	for range 100 {
		w.frame([]byte(`{"resource":"/ro/values","action":"NOTIFY","data":[{"uid":4409,"value":18}]}`))
	}
	recs := readCapture(t, path)
	if last := recs[len(recs)-1]; last.Kind != "truncated" || len(recs) > 20 {
		t.Fatalf("%d records, last %+v", len(recs), last)
	}
	if fi, _ := os.Stat(path); fi.Size() > w.limit+300 {
		t.Errorf("capture grew to %d bytes past its limit %d", fi.Size(), w.limit)
	}
	w.close()

	if _, err := openCapture(t.TempDir(), hcfake.Profile(), quietLogger()); err == nil {
		t.Error("a directory accepted as the capture file")
	}
	if _, err := openCapture("/dev/null", hcfake.Profile(), quietLogger()); err == nil {
		t.Error("a device accepted as the capture file")
	}

	// A write error stops the capture, not the caller.
	w2, err := openCapture(filepath.Join(t.TempDir(), "c.jsonl"), hcfake.Profile(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	w2.f.Close()
	w2.frame([]byte(`{}`))
	if !w2.stopped {
		t.Error("capture still on after a write error")
	}
}

func TestControllerWritesTheCaptureFromItsOwnSession(t *testing.T) {
	srv := hcfake.New()
	defer srv.Close()
	srv.SetValues(map[int]any{4409: 18, 531: 2})
	path := filepath.Join(t.TempDir(), "capture.jsonl")
	h := startControllerWith(t, srv, newTestBridge(), "diagnostics:\n  capture: "+path+"\n")
	h.wait(t, "status/fan_level", "4.5")
	srv.SendRaw([]byte(`{"sID":1,"msgID":5,"resource":"/ce/energy","version":1,"action":"NOTIFY","data":[{"energy":1080}]}`))
	srv.Notify(map[int]any{531: 1})
	h.wait(t, "status/power_state", "Off")
	h.stop()
	if srv.Sessions() != 1 {
		t.Fatalf("%d sessions: the capture must use the bridge's own session", srv.Sessions())
	}

	raw, _ := os.ReadFile(path)
	for _, secret := range []string{"000000000000000001", "00-00-5E-00-53-01", "0a1b2c3d"} {
		if strings.Contains(string(raw), secret) {
			t.Errorf("capture leaks %q", secret)
		}
	}
	kinds := map[string]int{}
	for _, r := range readCapture(t, path) {
		kinds[r.Kind+" "+r.Action+" "+r.Resource]++
		if r.Action == "RESPONSE" && r.Resource == "/ei/initialValues" {
			t.Error("the bridge's own frames are captured")
		}
		if r.Kind == "frame" && r.Resource == "/ce/energy" && r.Session != 1 {
			t.Errorf("frame outside session 1: %+v", r)
		}
	}
	for _, want := range []string{"start  ", "link  ", "frame POST /ei/initialValues", "frame RESPONSE /ci/info",
		"frame RESPONSE /ro/allMandatoryValues", "frame NOTIFY /ce/energy", "frame NOTIFY /ro/values"} {
		if kinds[want] == 0 {
			t.Errorf("capture lacks %q: %v", want, kinds)
		}
	}
}

func TestControllerRunsWithoutAnUnwritableCapture(t *testing.T) {
	srv := hcfake.New()
	defer srv.Close()
	srv.SetValues(map[int]any{4409: 18})
	h := startControllerWith(t, srv, newTestBridge(), "diagnostics:\n  capture: /nonexistent/dir/capture.jsonl\n")
	h.wait(t, "status/fan_level", "4.5")
	if h.c.capture != nil {
		t.Error("capture writer set although the file could not be opened")
	}
}

func TestLocalWatchCapturesWithoutPrintingRawFrames(t *testing.T) {
	srv := hcfake.New()
	defer srv.Close()
	srv.SetValues(map[int]any{4409: 18})
	cfg := localTestConfig(t, srv.Host())
	path := filepath.Join(t.TempDir(), "capture.jsonl")
	out := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runLocalWatch(ctx, cfg, false, "", path, out) }()
	if !waitFor(t, 5*time.Second, func() bool { return strings.Contains(out.String(), "=== snapshot") }) {
		t.Fatalf("no snapshot:\n%s", out)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "[RAW]") {
		t.Error("--capture without --raw printed raw frames")
	}
	n := 0
	for _, r := range readCapture(t, path) {
		if r.Kind == "frame" {
			n++
		}
	}
	if n < 5 {
		t.Errorf("%d frames captured", n)
	}
	if err := runLocalWatch(context.Background(), cfg, false, "", t.TempDir(), &syncBuffer{}); err == nil || !strings.Contains(err.Error(), "capture") {
		t.Errorf("unwritable capture: %v", err)
	}
}

// writeTestCapture builds a capture with one power-off: the energy arrives
// 2 s later on a resource the bridge does not decode, as 1080 (Wh).
func writeTestCapture(t *testing.T, withEnergy bool) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "capture.jsonl")
	w, err := openCapture(path, hcfake.Profile(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 30, 19, 0, 0, 0, time.UTC)
	at := func(d time.Duration) { w.now = func() time.Time { return base.Add(d) } }
	at(0)
	w.link(hc.LinkStatus{State: hc.LinkConnected})
	w.frame([]byte(`{"sID":1,"msgID":3,"resource":"/ro/allMandatoryValues","version":1,"action":"RESPONSE","data":[{"uid":531,"value":1},{"uid":4409,"value":0}]}`))
	at(time.Minute)
	w.frame([]byte(`{"sID":1,"msgID":4,"resource":"/ro/values","version":1,"action":"NOTIFY","data":[{"uid":531,"value":2}]}`))
	at(19 * time.Minute) // elapsed time 1080 s: a coincidence, long before the power-off
	w.frame([]byte(`{"sID":1,"msgID":5,"resource":"/ro/values","version":1,"action":"NOTIFY","data":[{"uid":4409,"value":1080}]}`))
	at(20 * time.Minute)
	w.frame([]byte(`{"sID":1,"msgID":6,"resource":"/ro/values","version":1,"action":"NOTIFY","data":[{"uid":531,"value":1}]}`))
	if withEnergy {
		at(20*time.Minute + 2*time.Second)
		w.frame([]byte(`{"sID":1,"msgID":7,"resource":"/ce/energy","version":1,"action":"NOTIFY","data":[{"energy":1080}]}`))
		at(20*time.Minute + 3*time.Second)
		w.frame([]byte(`{"sID":1,"msgID":8,"resource":"/ro/values","version":1,"action":"NOTIFY","data":[{"uid":627,"value":5000},{"uid":4409,"value":101,"unit":"x"}]}`))
		w.frame([]byte(`garbage`))
	}
	at(25 * time.Minute)
	w.frame([]byte(`{"sID":1,"msgID":9,"resource":"/ro/values","version":1,"action":"NOTIFY","data":[{"uid":4409,"value":0}]}`))
	w.close()
	return path
}

func TestCaptureReportFindsTheDisplayedEnergy(t *testing.T) {
	path := writeTestCapture(t, true)
	var out syncBuffer
	if err := runCaptureReport(path, "1.08", 30*time.Second, &out); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	for _, want := range []string{
		"1 connected sessions, 1 bridge starts",
		"NOTIFY /ce/energy   <-- not decoded by the bridge",
		"frames that are not JSON   <-- not decoded by the bridge",
		`NOTIFY /ro/values: item field "unit"`,
		"uid 627 (other appliances: BSH.Common.Status.Program.All.Energy.Consumed): 1 times in NOTIFY /ro/values",
		"power-offs: 1 ",
		"!   +2.000s  NOTIFY /ce/energy",
		"627 !UNKNOWN(BSH.Common.Status.Program.All.Energy.Consumed)=5000",
		"NOTIFY /ce/energy data[0].energy = 1080 as Wh, 2s after the power-off",
		"NOTIFY /ro/values data[0].value = 1080 as Wh (uid 4409 Cooking.Hob.Setting.Ventilation)",
		"1 number(s) at a switch-off match 1.08 kWh",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("report lacks %q\n%s", want, got)
		}
	}
	if strings.Count(got, "\n  power-off at ") != 1 {
		t.Errorf("the full read's PowerState Off counted as a power-off:\n%s", got)
	}
	if strings.Contains(got, "msgID") && strings.Contains(got, "= 7 as") {
		t.Error("protocol fields searched as values")
	}

	// A reading one digit off does not match; a coarser one does.
	out = syncBuffer{}
	runCaptureReport(path, "1.09", 30*time.Second, &out)
	if !strings.Contains(out.String(), "no number in the capture encodes 1.09 kWh") {
		t.Errorf("1.09 matched:\n%s", out.String())
	}
	out = syncBuffer{}
	runCaptureReport(path, "1.1", 30*time.Second, &out)
	if !strings.Contains(out.String(), "= 1080 as Wh") {
		t.Errorf("1.1 (+/- 0.05) did not match 1080 Wh:\n%s", out.String())
	}
}

func TestCaptureReportOnACleanCapture(t *testing.T) {
	path := writeTestCapture(t, false)
	var out syncBuffer
	if err := runCaptureReport(path, "0.42", 30*time.Second, &out); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	for _, want := range []string{
		"fields the bridge does not read: none",
		"UIDs not in the profile: none",
		"no number in the capture encodes 0.42 kWh",
		"the hob sent nothing the bridge does not decode",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("report lacks %q\n%s", want, got)
		}
	}
	if strings.Contains(got, "not decoded by the bridge") {
		t.Errorf("standard traffic flagged:\n%s", got)
	}

	out = syncBuffer{}
	runCaptureReport(path, "", 30*time.Second, &out)
	if !strings.Contains(out.String(), "no --kwh given") {
		t.Errorf("without --kwh:\n%s", out.String())
	}
	out = syncBuffer{}
	runCaptureReport(path, "1.08", 30*time.Second, &out)
	if !strings.Contains(out.String(), "none at a switch-off: most likely coincidences") {
		t.Errorf("the elapsed-time coincidence:\n%s", out.String())
	}
}

func TestCaptureReportErrors(t *testing.T) {
	dir := t.TempDir()
	if err := runCaptureReport(filepath.Join(dir, "missing"), "", time.Second, &syncBuffer{}); err == nil {
		t.Error("missing file accepted")
	}
	bad := filepath.Join(dir, "bad.jsonl")
	os.WriteFile(bad, []byte(`{"kind":"start"}`+"\n{oops\n"), 0o600)
	if err := runCaptureReport(bad, "", time.Second, &syncBuffer{}); err == nil || !strings.Contains(err.Error(), ":2:") {
		t.Errorf("malformed line: %v", err)
	}
	empty := filepath.Join(dir, "empty.jsonl")
	os.WriteFile(empty, nil, 0o600)
	var out syncBuffer
	if err := runCaptureReport(empty, "", time.Second, &out); err != nil || !strings.Contains(out.String(), "empty") {
		t.Errorf("empty capture: %v %s", err, out.String())
	}
	noOff := filepath.Join(dir, "nooff.jsonl")
	os.WriteFile(noOff, []byte(`{"t":"2026-12-30T19:00:00Z","seq":1,"kind":"truncated"}`+"\n"), 0o600)
	out = syncBuffer{}
	if err := runCaptureReport(noOff, "1", time.Second, &out); err != nil ||
		!strings.Contains(out.String(), "size limit") || !strings.Contains(out.String(), "holds no power-off") {
		t.Errorf("capture without a power-off: %v\n%s", err, out.String())
	}
	for _, k := range []string{"abc", "-1", "0"} {
		if err := runCaptureReport(noOff, k, time.Second, &syncBuffer{}); err == nil {
			t.Errorf("--kwh=%s accepted", k)
		}
	}
}

// Shapes the hob has not been seen to send but the protocol allows: data as
// one object, items without a numeric uid, numbers as strings, extra
// message fields, long frames.
func TestCaptureAndReportOddShapes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "capture.jsonl")
	w, err := openCapture(path, hcfake.Profile(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 30, 19, 0, 0, 0, time.UTC)
	w.now = stepClock(base, time.Second)
	w.frame([]byte(`{"resource":"/ro/values","action":"notify","extra":1,"data":{"uid":4409,"value":"18"}}`))
	w.frame([]byte(`{"resource":"/ro/values","action":"NOTIFY","data":[{"uid":531,"value":1}]}`))
	w.frame([]byte(`{"resource":"/ro/values","action":"NOTIFY","data":[5,{"uid":"x"},{"uid":1.5},{"uid":77777,"value":2},{"uid":77777,"value":2}]}`))
	w.frame([]byte(`{"resource":"/ce/summary","action":"NOTIFY","data":[{"kwh":" 1.08 ","note":"` + strings.Repeat("x", 400) + `"}]}`))
	w.frame([]byte(`{"resource":"/ro/descriptionChange","action":"NOTIFY","data":[{"uid":4409,"access":"read","stepSize":1}]}`))
	w.frame([]byte(`["not","an","object"]`))
	w.close()

	recs := readCapture(t, path)
	if it := recs[1].Items; len(it) != 1 || it[0].UID != 4409 || recs[1].Action != "NOTIFY" {
		t.Errorf("data as one object: %+v", recs[1])
	}
	if it := recs[3].Items; len(it) != 2 || it[0].UID != 77777 || !it[0].Unknown {
		t.Errorf("odd items: %+v", it)
	}

	var out syncBuffer
	if err := runCaptureReport(path, "1.08", time.Minute, &out); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	for _, want := range []string{
		`NOTIFY /ro/values: message field "extra"`,
		`NOTIFY /ro/descriptionChange: item field "stepSize"`,
		// The report shows local times: CI runs in UTC.
		"uid 77777: 2 times in NOTIFY /ro/values, " + clock(base.Add(2*time.Second)) + " to " + clock(base.Add(2*time.Second)) + ", values 2\n",
		"(no action or resource)   <-- not decoded by the bridge",
		"NOTIFY /ce/summary data[0].kwh = 1.08 as kWh, 2s after the power-off",
		"xxx...",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("report lacks %q\n%s", want, got)
		}
	}
	if strings.Contains(got, "NOTIFY /ro/values data[0].value = 18") {
		t.Error("a value that is no match reported")
	}
}

func TestItemNameEdgeCases(t *testing.T) {
	fr := &reportFrame{obj: map[string]any{"data": []any{map[string]any{"uid": json.Number("627")}, map[string]any{"x": 1}}},
		captureRecord: captureRecord{Items: []captureItem{{UID: 627, Unknown: true, Hint: "h"}}}}
	for path, want := range map[string]string{
		"data[0].value": " (uid 627, NOT IN PROFILE h)",
		"data[1].x":     "",
		"data[9].value": "",
		"other.value":   "",
	} {
		if got := itemName(fr, path); got != want {
			t.Errorf("itemName(%s) = %q, want %q", path, got, want)
		}
	}
	fr.Items = nil
	if got := itemName(fr, "data[0].value"); got != " (uid 627)" {
		t.Errorf("uid without an item: %q", got)
	}
}

// testOff is the switch-off in energyCapture.
var testOff = time.Date(2026, 12, 30, 19, 0, 0, 0, time.UTC)

// clock is a time as the report prints it: local, like the phone photo of
// the display it is compared with.
func clock(t time.Time) string { return t.Local().Format("15:04:05") }

// energyCapture holds one switch-off at testOff and an energy frame offset
// from it.
func energyCapture(t *testing.T, offset time.Duration, wh string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "capture.jsonl")
	w, err := openCapture(path, hcfake.Profile(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	at := func(d time.Duration) { w.now = func() time.Time { return testOff.Add(d) } }
	at(-10 * time.Minute)
	w.frame([]byte(`{"resource":"/ro/values","action":"NOTIFY","data":[{"uid":531,"value":2}]}`))
	frames := map[time.Duration]string{
		0:      `{"resource":"/ro/values","action":"NOTIFY","data":[{"uid":531,"value":1}]}`,
		offset: `{"resource":"/ce/energy","action":"NOTIFY","data":[{"energy":` + wh + `}]}`,
	}
	order := []time.Duration{0, offset}
	if offset < 0 {
		order = []time.Duration{offset, 0}
	}
	for _, d := range order {
		at(d)
		w.frame([]byte(frames[d]))
	}
	w.close()
	return path
}

// The hob may cut digits off rather than round: 1.089 kWh shows as 1.08.
func TestCaptureReportAcceptsTruncatedReadings(t *testing.T) {
	for _, tc := range []struct {
		wh, kwh string
		match   bool
	}{
		{"1089", "1.08", true},  // truncated
		{"1075", "1.08", true},  // rounded up
		{"1074", "1.08", false}, // would show 1.07 either way
		{"1090", "1.08", false}, // shows 1.09 either way
		{"1080", "1.07", false},
		{"1400", "1", true}, // whole kWh: 1.4 truncates to 1
	} {
		var out syncBuffer
		if err := runCaptureReport(energyCapture(t, time.Second, tc.wh), tc.kwh, 30*time.Second, &out); err != nil {
			t.Fatal(err)
		}
		if got := strings.Contains(out.String(), "data[0].energy = "+tc.wh); got != tc.match {
			t.Errorf("%s Wh vs a displayed %s kWh: match %v, want %v\n%s", tc.wh, tc.kwh, got, tc.match, out.String())
		}
	}
}

// The hob pushes some values a fraction of a second before PowerState Off:
// a match there counts as one at the switch-off.
func TestCaptureReportFlagsValuesJustBeforeTheSwitchOff(t *testing.T) {
	var out syncBuffer
	if err := runCaptureReport(energyCapture(t, -100*time.Millisecond, "1080"), "1.08", 30*time.Second, &out); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	early := testOff.Add(-100 * time.Millisecond).Local().Format("15:04:05.000")
	for _, want := range []string{"* " + early + "  NOTIFY /ce/energy data[0].energy = 1080 as Wh, 100ms before the power-off at " + clock(testOff),
		"1 number(s) at a switch-off match"} {
		if !strings.Contains(got, want) {
			t.Errorf("report lacks %q\n%s", want, got)
		}
	}
	// 3 s early is outside the 2 s the listing shows: not flagged.
	out = syncBuffer{}
	runCaptureReport(energyCapture(t, -3*time.Second, "1080"), "1.08", 30*time.Second, &out)
	if !strings.Contains(out.String(), "none at a switch-off") {
		t.Errorf("a match 3 s early flagged:\n%s", out.String())
	}
}

// A frame that is not valid JSON is kept as text, whatever the reason.
func TestCaptureKeepsInvalidJSONAsText(t *testing.T) {
	path := filepath.Join(t.TempDir(), "capture.jsonl")
	w, err := openCapture(path, hcfake.Profile(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{`{"a":1}}`, `{"a":1}]`, `{"a":1} {"b":2}`, `{"a":`} {
		w.frame([]byte(f))
	}
	w.close()
	recs := readCapture(t, path)
	if len(recs) != 5 {
		t.Fatalf("%d records, want the start and 4 frames", len(recs))
	}
	for i, want := range []string{`{"a":1}}`, `{"a":1}]`, `{"a":1} {"b":2}`, `{"a":`} {
		if r := recs[i+1]; r.Text != want || r.Frame != nil {
			t.Errorf("frame %q recorded as %+v", want, r)
		}
	}
}
