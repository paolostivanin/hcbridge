package main

import (
	"encoding/json"
	"log"
	"strings"
	"testing"
	"time"

	hc "hcbridge/src/internal/homeconnect"
)

func want(t *testing.T, b *Bridge, suffix, value string) {
	t.Helper()
	if got, ok := b.get(suffix); !ok || got != value {
		t.Errorf("%s = %q (published %v), want %q", suffix, got, ok, value)
	}
}

func TestProgramLevelMapping(t *testing.T) {
	b := newTestBridge()
	apply(b,
		sym("BSH.Common.Status.OperationState", "Run"),
		sym("BSH.Common.Setting.PowerState", "On"),
		boolv("BSH.Common.Setting.ChildLock", true),
		boolv("BSH.Common.Status.LocalControlActive", false),
		sym("BSH.Common.Root.ActiveProgram", "Cooking.Hob.Program.PowerLevelMode"),
		num("BSH.Common.Option.Duration", 124),
		sym("Cooking.Hob.Option.ZoneSelector", "RearRight"),
		num("BSH.Common.Status.WiFiSignalStrength", -44),
	)
	want(t, b, "status/operation_state", "Run")
	want(t, b, "status/power_state", "On")
	want(t, b, "status/child_lock", "true")
	want(t, b, "status/local_control", "false")
	want(t, b, "status/active_program", "Cooking.Hob.Program.PowerLevelMode")
	want(t, b, "status/program_duration", "124")
	want(t, b, "status/focused_zone", "RearRight")
	want(t, b, "status/wifi_signal", "-44")

	// ActiveProgram 0 (no program) decodes to nil: an empty payload.
	b.ApplyValues([]hc.Value{{UID: 256, Name: "BSH.Common.Root.ActiveProgram"}}, false)
	want(t, b, "status/active_program", noValue)
}

func TestZonePowerAndState(t *testing.T) {
	b := newTestBridge()
	apply(b,
		sym("Cooking.Hob.Status.Zone.100.State", "Active"),
		sym("Cooking.Hob.Status.Zone.100.OperationState", "Run"),
		sym("Cooking.Hob.Status.Zone.100.PowerLevel", "65"),
		sym("Cooking.Hob.Status.Zone.300.PowerLevel", "Boost2"),
		sym("Cooking.Hob.Status.Zone.400.State", "ResiduelHeat"),
	)
	want(t, b, "zone/front_left/power", "6.5")
	want(t, b, "zone/front_left/state", "active")
	want(t, b, "zone/rear_right/power", "Boost2")
	want(t, b, "zone/front_right/state", "residual_heat")

	apply(b, sym("Cooking.Hob.Status.Zone.100.OperationState", "Pause"))
	want(t, b, "zone/front_left/state", "paused")
	apply(b, sym("Cooking.Hob.Status.Zone.100.OperationState", "Run"))
	want(t, b, "zone/front_left/state", "active")

	// Combined and venting zones carry nothing on this hob: ignored.
	apply(b, sym("Cooking.Hob.Status.Zone.120.PowerLevel", "50"), sym("Cooking.Hob.Status.Zone.F55.State", "Active"))
	for suffix := range b.lastPub {
		if strings.Contains(suffix, "120") || strings.Contains(suffix, "f55") {
			t.Errorf("unexpected topic %s", suffix)
		}
	}
}

// Observed on the PXX801D67E: a flex-joined pair is both base zones active
// at the same level, and Option.JoinZone true while the focus is on that side.
func TestFlexJoin(t *testing.T) {
	b := newTestBridge()
	join := func(on bool) { apply(b, boolv("Cooking.Hob.Option.JoinZone", on)) }

	apply(b, sym("Cooking.Hob.Option.ZoneSelector", "RearLeft"), sym("Cooking.Hob.Option.ZoneSelector", "FrontLeft"))
	join(true)
	want(t, b, "joined_left", "false") // flagged, but nothing cooks yet
	apply(b,
		sym("Cooking.Hob.Status.Zone.100.State", "Active"), sym("Cooking.Hob.Status.Zone.100.PowerLevel", "35"),
		sym("Cooking.Hob.Status.Zone.200.State", "Active"), sym("Cooking.Hob.Status.Zone.200.PowerLevel", "35"),
	)
	want(t, b, "joined_left", "true")
	want(t, b, "joined_right", "false")
	want(t, b, "zone/front_left/power", "3.5")
	want(t, b, "zone/rear_left/power", "3.5")

	// Focus moves to the right side, which is not joined: the left stays joined.
	apply(b, sym("Cooking.Hob.Option.ZoneSelector", "RearRight"))
	join(false)
	want(t, b, "joined_left", "true")

	// Unjoin on the left: the flag goes false and front-left switches off.
	apply(b, sym("Cooking.Hob.Option.ZoneSelector", "FrontLeft"))
	join(false)
	apply(b, sym("Cooking.Hob.Status.Zone.100.State", "Off"), sym("Cooking.Hob.Status.Zone.100.PowerLevel", "Off"))
	want(t, b, "joined_left", "false")
	want(t, b, "zone/front_left/power", "off")
	want(t, b, "zone/rear_left/power", "3.5")

	// A stale flag cannot outlive the cooking.
	join(true)
	want(t, b, "joined_left", "false")
}

func TestTimers(t *testing.T) {
	b := newTestBridge()
	start := time.Now()
	apply(b, num("Cooking.Hob.Status.Zone.200.RemainingProgramTime", 86))
	got, _ := b.get("zone/rear_left/timer_deadline")
	deadline, err := time.Parse(time.RFC3339, got)
	if err != nil || deadline.Sub(start) < 84*time.Second || deadline.Sub(start) > 88*time.Second {
		t.Fatalf("zone timer %q (%v)", got, err)
	}
	// The next tick a second later lands on the same deadline: no republish.
	b.mu.Lock()
	before := b.lastAt["zone/rear_left/timer_deadline"]
	b.mu.Unlock()
	apply(b, num("Cooking.Hob.Status.Zone.200.RemainingProgramTime", 85))
	b.mu.Lock()
	after := b.lastAt["zone/rear_left/timer_deadline"]
	b.mu.Unlock()
	if !after.Equal(before) {
		t.Error("timer tick republished the deadline")
	}
	apply(b, num("Cooking.Hob.Status.Zone.200.RemainingProgramTime", 0))
	want(t, b, "zone/rear_left/timer_deadline", noValue)

	apply(b, num("BSH.Common.Option.RemainingProgramTime", 600))
	if got, _ := b.get("status/program_timer_deadline"); got == "" {
		t.Fatal("program timer not published")
	}
	if _, ok := b.get("status/remaining_program_time"); ok {
		t.Fatal("remaining time published as its own topic")
	}
}

// Seen 2026-11-12 19:07: the panel is touched, the zone timer stands still at
// its new 7:00 until the panel is released about 10 s later, then the hob
// pushes it again and starts it. Only the started timer reaches HA.
func TestTimerHeldWhilePanelTouched(t *testing.T) {
	b := newTestBridge()
	b.settleDelay = 200 * time.Millisecond
	const suffix = "zone/front_left/timer_deadline"
	out := capture(b)
	touch := func(on bool) { apply(b, boolv("BSH.Common.Status.LocalControlActive", on)) }
	timer := func(s float64) { apply(b, num("Cooking.Hob.Status.Zone.100.RemainingProgramTime", s)) }

	touch(true)
	timer(60)  // the "1" of 12 minutes
	timer(720) // standing still while the panel is touched
	if got := sent(b, out, suffix); len(got) != 0 {
		t.Fatalf("published while touched: %v", got)
	}
	want(t, b, "status/local_control", "true") // still published itself
	touch(false)
	time.Sleep(10 * time.Millisecond)
	start := time.Now()
	timer(725)                         // the hob's push at release, within timerSettle
	time.Sleep(300 * time.Millisecond) // past timerSettle: nothing stale follows
	got := sent(b, out, suffix)
	if len(got) != 1 {
		t.Fatalf("sent %v, want only the started timer", got)
	}
	if d, err := time.Parse(time.RFC3339, got[0]); err != nil || d.Sub(start) < 723*time.Second || d.Sub(start) > 726*time.Second {
		t.Fatalf("deadline %q (%v)", got[0], err)
	}

	// Touched for something else (a power change) while the timer runs: its
	// next push is held, then dropped by the jitter filter.
	touch(true)
	timer(724)
	touch(false)
	time.Sleep(300 * time.Millisecond)
	if got := sent(b, out, suffix); len(got) != 1 {
		t.Fatalf("running timer republished: %v", got)
	}

	// Changed while touched, released without a push: the held value goes
	// out after timerSettle.
	touch(true)
	timer(120)
	touch(false)
	if !waitFor(t, time.Second, func() bool { return len(sent(b, out, suffix)) == 2 }) {
		t.Fatalf("held deadline never published: %v", sent(b, out, suffix))
	}

	// Touched again before timerSettle: the held value waits for the new
	// release.
	touch(true)
	timer(300)
	touch(false)
	touch(true)
	time.Sleep(300 * time.Millisecond)
	if got := sent(b, out, suffix); len(got) != 2 {
		t.Fatalf("published while touched again: %v", got)
	}
	touch(false)
	if !waitFor(t, time.Second, func() bool { return len(sent(b, out, suffix)) == 3 }) {
		t.Fatalf("held deadline never published: %v", sent(b, out, suffix))
	}

	// Cleared while touched: at once.
	touch(true)
	timer(0)
	want(t, b, suffix, noValue)
	touch(false)
}

// A timer held while the panel is touched does not outlive a power-off, and
// a panel touched for longer than holdMax still gets its timer out.
func TestTimerHoldLimits(t *testing.T) {
	b := newTestBridge()
	b.settleDelay = 20 * time.Millisecond
	apply(b, sym("BSH.Common.Setting.PowerState", "On"), boolv("BSH.Common.Status.LocalControlActive", true))
	apply(b, num("Cooking.Hob.Status.Zone.200.RemainingProgramTime", 300))
	apply(b, sym("BSH.Common.Setting.PowerState", "Off"), boolv("BSH.Common.Status.LocalControlActive", false))
	time.Sleep(60 * time.Millisecond)
	want(t, b, "zone/rear_left/timer_deadline", noValue)

	b.holdMax = 30 * time.Millisecond
	apply(b, boolv("BSH.Common.Status.LocalControlActive", true))
	apply(b, num("Cooking.Hob.Status.Zone.200.RemainingProgramTime", 300))
	if got, _ := b.get("zone/rear_left/timer_deadline"); got != noValue {
		t.Fatalf("published at once while touched: %q", got)
	}
	time.Sleep(40 * time.Millisecond)
	apply(b, num("Cooking.Hob.Status.Zone.200.RemainingProgramTime", 299))
	if got, _ := b.get("zone/rear_left/timer_deadline"); got == noValue {
		t.Fatal("timer held past holdMax")
	}
}

func TestEventsAreNotRetainedAndSkippedInSnapshots(t *testing.T) {
	b := newTestBridge()
	out := capture(b)
	b.ApplyValues([]hc.Value{sym("BSH.Common.Event.ProgramFinished", "Off")}, true)
	if strings.Contains(out.String(), "event/") {
		t.Fatalf("snapshot fired an event:\n%s", out)
	}
	apply(b, sym("BSH.Common.Event.ProgramFinished", "Present"))
	line := out.String()
	if !strings.Contains(line, "homeconnect/cooktop/event/program_finished") || !strings.Contains(line, "= Present") || strings.Contains(line, "[retained]") {
		t.Fatalf("event publish: %s", line)
	}
}

func TestFanLevel(t *testing.T) {
	b := newTestBridge()
	apply(b, sym("Cooking.Hob.Setting.Ventilation", "Level08"))
	want(t, b, "status/fan_level", "4.5")
	// After power-off the hob reports the after-run inside an access change.
	b.ApplyDescriptions([]hc.Description{{UID: 4409, Name: "Cooking.Hob.Setting.Ventilation", Value: &hc.Value{Name: "Cooking.Hob.Setting.Ventilation", Symbol: "AfterRun"}}})
	want(t, b, "status/fan_level", "afterrun")
}

func TestCarbonFilter(t *testing.T) {
	b := newTestBridge()
	sat := func(pct float64) {
		b.ApplyDescriptions([]hc.Description{{UID: 4096, Name: "Cooking.Hob.Status.CarbonFilterSaturation", Access: "read",
			Value: &hc.Value{Name: "Cooking.Hob.Status.CarbonFilterSaturation", V: pct}}})
	}
	if _, ok := b.get("status/carbon_filter_replace"); ok {
		t.Fatal("replace flag published before anything is known")
	}
	sat(96)
	want(t, b, "status/carbon_filter_saturation", "96")
	want(t, b, "status/carbon_filter_replace", "true")
	sat(40)
	want(t, b, "status/carbon_filter_replace", "false")

	// The hob's own event latches the flag until the saturation reads low.
	b2 := newTestBridge()
	apply(b2, sym("Cooking.Hob.Event.CarbonFilterMaxSaturationNearlyReached", "Present"))
	want(t, b2, "status/carbon_filter_replace", "true")
	b2.ApplyDescriptions([]hc.Description{{Name: "Cooking.Hob.Status.CarbonFilterSaturation", Value: &hc.Value{V: 80.0}}})
	want(t, b2, "status/carbon_filter_replace", "true")
	b2.ApplyDescriptions([]hc.Description{{Name: "Cooking.Hob.Status.CarbonFilterSaturation", Value: &hc.Value{V: 3.0}}})
	want(t, b2, "status/carbon_filter_replace", "false")
	// Event keys inside access changes are ignored.
	b2.ApplyDescriptions([]hc.Description{{Name: "Cooking.Hob.Event.CarbonFilterMaxSaturationReached", Value: &hc.Value{Symbol: "Present"}}})
	want(t, b2, "status/carbon_filter_replace", "false")
}

func TestPowerOffResets(t *testing.T) {
	b := newTestBridge()
	apply(b,
		sym("BSH.Common.Setting.PowerState", "On"),
		sym("Cooking.Hob.Option.ZoneSelector", "FrontLeft"), boolv("Cooking.Hob.Option.JoinZone", true),
		sym("Cooking.Hob.Status.Zone.100.State", "Active"), sym("Cooking.Hob.Status.Zone.100.PowerLevel", "50"),
		sym("Cooking.Hob.Status.Zone.200.State", "Active"), sym("Cooking.Hob.Status.Zone.200.PowerLevel", "50"),
		sym("Cooking.Hob.Status.Zone.400.State", "ResiduelHeat"),
		num("Cooking.Hob.Status.Zone.100.RemainingProgramTime", 300),
		num("BSH.Common.Option.RemainingProgramTime", 300),
		sym("Cooking.Hob.Setting.Ventilation", "Level05"),
	)
	want(t, b, "joined_left", "true")
	apply(b, sym("BSH.Common.Setting.PowerState", "Off"))
	want(t, b, "zone/front_left/power", "off")
	want(t, b, "zone/front_left/state", "off")
	want(t, b, "zone/front_right/state", "residual_heat") // reported by the hob, kept
	want(t, b, "zone/front_left/timer_deadline", noValue)
	want(t, b, "status/program_timer_deadline", noValue)
	want(t, b, "joined_left", "false")
	want(t, b, "status/fan_level", "3") // the fan is the hob's to report (after-run)
}

// sent returns the payloads a dry-run bridge printed for suffix, in order.
func sent(b *Bridge, out *syncBuffer, suffix string) []string {
	topic := b.cfg.StateTopic(suffix)
	var vals []string
	for _, l := range strings.Split(out.String(), "\n") {
		f := strings.SplitN(l, " = ", 2)
		if len(f) != 2 || !strings.HasSuffix(strings.TrimSpace(f[0]), " "+topic) {
			continue
		}
		vals = append(vals, strings.TrimSuffix(f[1], " [retained]"))
	}
	return vals
}

func TestThrottledTopics(t *testing.T) {
	b := newTestBridge()
	const suffix = "status/elapsed_program_time"
	b.throttle[suffix] = time.Hour // nothing held back gets out during the test
	out := capture(b)
	tick := func(s float64) { apply(b, num("BSH.Common.Option.ElapsedProgramTime", s)) }
	tick(0)
	tick(1) // from zero: at once
	tick(2) // within the gap: held back
	tick(3) // replaces the held-back 2
	if got := strings.Join(sent(b, out, suffix), ","); got != "0,1" {
		t.Fatalf("sent %s, want 0,1 (2 and 3 held back)", got)
	}
	want(t, b, suffix, "3") // the desired state is current all the same
	// Back to zero, then no value, then a value again: each at once.
	tick(0)
	b.ApplyValues([]hc.Value{{UID: 1, Name: "BSH.Common.Option.ElapsedProgramTime"}}, false)
	tick(5)
	if got := strings.Join(sent(b, out, suffix), ","); got != "0,1,0,None,5" {
		t.Fatalf("sent %s, want 0,1,0,None,5", got)
	}
}

// The last value inside the throttle gap is delivered when the gap ends,
// with no further input: progress must not stick at 99 when the hob's
// final 100 arrives within the gap.
func TestThrottledTopicDeliversTheFinalValue(t *testing.T) {
	b := newTestBridge()
	const suffix = "status/program_progress"
	b.throttle[suffix] = 80 * time.Millisecond
	out := capture(b)
	prog := func(v float64) { apply(b, num("BSH.Common.Option.ProgramProgress", v)) }
	prog(98)
	prog(99)
	prog(100)
	if got := strings.Join(sent(b, out, suffix), ","); got != "98" {
		t.Fatalf("sent %s inside the gap, want 98", got)
	}
	if !waitFor(t, 2*time.Second, func() bool { return strings.Join(sent(b, out, suffix), ",") == "98,100" }) {
		t.Fatalf("sent %v, want 98 then the final 100", sent(b, out, suffix))
	}
}

func TestUnknownAndIgnoredKeys(t *testing.T) {
	b := newTestBridge()
	b.ApplyValues([]hc.Value{{UID: 99999, Raw: []byte("1"), V: 1.0}}, false)
	apply(b, sym("Cooking.Hob.Setting.BuzzerBeepLevel", "AllActive"), num("BSH.Common.Status.StopWatchTime", 3))
	if len(b.lastPub) != 0 {
		t.Fatalf("published %v", b.lastPub)
	}
	if !b.unmapped["uid 99999"] || !b.unmapped["Cooking.Hob.Setting.BuzzerBeepLevel"] {
		t.Fatalf("unmapped %v", b.unmapped)
	}
}

func TestPublishLink(t *testing.T) {
	b := newTestBridge()
	since := time.Date(2026, 11, 9, 16, 0, 0, 0, time.UTC)
	b.PublishLink(hc.LinkRefused, since, true)
	want(t, b, "status/link_state", "refused")
	want(t, b, "status/link_since", "2026-11-09T16:00:00Z")
	want(t, b, "status/power_cycle_needed", "true")
}

func TestFailedPublishIsSentAgain(t *testing.T) {
	b := newTestBridge()
	b.retryWait = 10 * time.Millisecond
	f := newFakeMQTT()
	b.cli = f
	topic := b.cfg.StateTopic("status/x")
	f.failures[topic] = 1 // the broker never acks the first one
	if !b.publish("status/x", "1") {
		t.Fatal("first publish skipped")
	}
	if !waitFor(t, 2*time.Second, func() bool { return f.count(topic) == 2 }) {
		t.Fatalf("published %d times, want the failed one sent again", f.count(topic))
	}
	if b.publish("status/x", "1") {
		t.Fatal("unchanged value republished")
	}
	b.settle(time.Second)
	if n := f.count(topic); n != 2 {
		t.Fatalf("published %d times, want 2", n)
	}
}

func TestLabels(t *testing.T) {
	power := map[string]string{"Off": "off", "10": "1", "15": "1.5", "45": "4.5", "90": "9", "KeepWarm": "KeepWarm", "Boost1": "Boost1"}
	for in, out := range power {
		if got := powerLevelAPIToLabel(in); got != out {
			t.Errorf("power %q = %q, want %q", in, got, out)
		}
	}
	fan := map[string]string{"Off": "off", "Automatic": "auto", "Level01": "1", "Level02": "1.5", "Level08": "4.5", "Level15": "8", "Level17": "9",
		"BoostLevel1": "boost1", "BoostLevel2": "boost2", "AfterRun": "afterrun", "Mystery": "mystery"}
	for in, out := range fan {
		if got := fanLabel(in); got != out {
			t.Errorf("fan %q = %q, want %q", in, got, out)
		}
	}
	if got := fanLabel(42.0); got != "42" {
		t.Errorf("unknown numeric fan value = %q", got)
	}
	states := []struct{ state, op, want string }{
		{"Active", "Run", "active"}, {"Off", "Ready", "off"}, {"ResiduelHeat", "", "residual_heat"},
		{"NotSelectable", "", "not_selectable"}, {"Active", "Pause", "paused"}, {"Off", "Error", "error"}, {"", "", "off"},
	}
	for _, s := range states {
		if got := zoneStateLabel(s.state, s.op); got != s.want {
			t.Errorf("zoneStateLabel(%q, %q) = %q, want %q", s.state, s.op, got, s.want)
		}
	}
}

// Seen on the real hob (2026-11-10 07:09): PowerState=Off arrives, and the
// zone's ResiduelHeat push follows 0.24 s later. The reset must not publish
// "off" for the zone in between.
func TestPowerOffDoesNotContradictResidualHeat(t *testing.T) {
	b := newTestBridge()
	b.powerOffDelay = 100 * time.Millisecond
	out := capture(b)
	apply(b, sym("BSH.Common.Setting.PowerState", "On"),
		sym("Cooking.Hob.Status.Zone.300.State", "Active"), sym("Cooking.Hob.Status.Zone.300.PowerLevel", "65"))
	apply(b, sym("BSH.Common.Setting.PowerState", "Off"))
	apply(b, sym("Cooking.Hob.Status.Zone.300.State", "ResiduelHeat"), sym("Cooking.Hob.Status.Zone.300.PowerLevel", "Off"))
	time.Sleep(250 * time.Millisecond) // past the grace
	want(t, b, "zone/rear_right/state", "residual_heat")
	for _, l := range strings.Split(out.String(), "\n") {
		if strings.Contains(l, "zone/rear_right/state") && strings.HasSuffix(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(l), "[retained]")), "= off") {
			t.Fatalf("rear_right state went off before residual heat:\n%s", out)
		}
	}
}

// A push the hob never sends is still cleaned up, after the grace.
func TestPowerOffResetsMissedPushesAfterGrace(t *testing.T) {
	b := newTestBridge()
	b.powerOffDelay = 50 * time.Millisecond
	apply(b, sym("BSH.Common.Setting.PowerState", "On"),
		sym("Cooking.Hob.Status.Zone.100.State", "Active"), sym("Cooking.Hob.Status.Zone.100.PowerLevel", "50"))
	apply(b, sym("BSH.Common.Setting.PowerState", "Off")) // and no zone push follows
	want(t, b, "zone/front_left/state", "active")         // not yet
	if !waitFor(t, 2*time.Second, func() bool { v, _ := b.get("zone/front_left/state"); return v == "off" }) {
		t.Fatal("stale active zone never reset")
	}
	want(t, b, "zone/front_left/power", "off")
}

// Switched on again inside the grace: nothing is reset.
func TestPowerOffResetCancelledByPowerOn(t *testing.T) {
	b := newTestBridge()
	b.powerOffDelay = 60 * time.Millisecond
	apply(b, sym("BSH.Common.Setting.PowerState", "On"),
		sym("Cooking.Hob.Status.Zone.100.State", "Active"), sym("Cooking.Hob.Status.Zone.100.PowerLevel", "50"))
	apply(b, sym("BSH.Common.Setting.PowerState", "Off"))
	apply(b, sym("BSH.Common.Setting.PowerState", "On"))
	time.Sleep(200 * time.Millisecond)
	want(t, b, "zone/front_left/state", "active")
	want(t, b, "zone/front_left/power", "5")
}

// Off, On, Off in quick succession: the first Off's reset must not fire
// inside the second Off's grace, which belongs to the hob to report its zones.
func TestPowerOffResetBelongsToTheLatestOff(t *testing.T) {
	b := newTestBridge()
	b.powerOffDelay = 300 * time.Millisecond
	apply(b, sym("BSH.Common.Setting.PowerState", "On"),
		sym("Cooking.Hob.Status.Zone.100.State", "Active"), sym("Cooking.Hob.Status.Zone.100.PowerLevel", "50"))
	apply(b, sym("BSH.Common.Setting.PowerState", "Off")) // its grace ends at 300 ms
	time.Sleep(150 * time.Millisecond)
	apply(b, sym("BSH.Common.Setting.PowerState", "On"))
	apply(b, sym("BSH.Common.Setting.PowerState", "Off")) // this grace ends at 450 ms
	time.Sleep(200 * time.Millisecond)                    // 350 ms: past the first, inside the second
	want(t, b, "zone/front_left/state", "active")
	want(t, b, "zone/front_left/power", "5")
	if !waitFor(t, 2*time.Second, func() bool { v, _ := b.get("zone/front_left/state"); return v == "off" }) {
		t.Fatal("the latest Off's reset never ran")
	}
}

// A value that is not there (a JSON null in an access change) must not erase
// the retained filter state, but a value carried by its symbol still applies.
func TestApplyDescriptionsIgnoresAValueThatIsNotThere(t *testing.T) {
	b := newTestBridge()
	const carbon = "Cooking.Hob.Status.CarbonFilterSaturation"
	b.ApplyDescriptions([]hc.Description{{UID: 4096, Name: carbon, Value: &hc.Value{Name: carbon, V: 96.0}}})
	want(t, b, "status/carbon_filter_saturation", "96")
	out := capture(b)

	b.ApplyDescriptions([]hc.Description{{UID: 4096, Name: carbon, Value: &hc.Value{Name: carbon}}}) // null
	if out.String() != "" {
		t.Fatalf("a null access change published something:\n%s", out)
	}
	want(t, b, "status/carbon_filter_saturation", "96")

	const fan = "Cooking.Hob.Setting.Ventilation"
	b.ApplyDescriptions([]hc.Description{{UID: 4409, Name: fan, Value: &hc.Value{Name: fan, Symbol: "AfterRun"}}})
	want(t, b, "status/fan_level", "afterrun")
}

// "No value" is retained as the word None, never as an empty payload: an
// empty retained payload deletes the topic, and a client that was offline then
// never hears that the value is gone.
func TestNoValueIsRetainedAsNone(t *testing.T) {
	b := newTestBridge()
	out := capture(b)
	apply(b, num("Cooking.Hob.Status.Zone.200.RemainingProgramTime", 86))
	apply(b, num("Cooking.Hob.Status.Zone.200.RemainingProgramTime", 0))
	b.ApplyValues([]hc.Value{{UID: 256, Name: "BSH.Common.Root.ActiveProgram"}}, false) // program 0 decodes to nil
	b.PublishLink(hc.LinkConnecting, time.Time{}, false)                                // no start time yet
	want(t, b, "zone/rear_left/timer_deadline", noValue)
	want(t, b, "status/active_program", noValue)
	want(t, b, "status/link_since", noValue)
	for _, l := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if strings.HasSuffix(strings.TrimSuffix(l, " [retained]"), "= ") {
			t.Errorf("an empty retained payload went out: %q", l)
		}
	}
}

// The deletion of removed entities is the one place empty retained payloads
// are wanted, and it must keep working: on every connect, exactly those
// topics are emptied and nothing else is.
func TestOnlyRemovedTopicsGetAnEmptyRetainedPayload(t *testing.T) {
	b := newTestBridge()
	apply(b, sym("BSH.Common.Setting.PowerState", "On"), num("Cooking.Hob.Status.Zone.100.RemainingProgramTime", 300))
	apply(b, sym("BSH.Common.Setting.PowerState", "Off"))
	b.ApplyValues([]hc.Value{{UID: 256, Name: "BSH.Common.Root.ActiveProgram"}}, false)
	f := newFakeMQTT()
	b.cli = f
	b.onConnect(f)
	b.settle(time.Second)

	allowed := map[string]bool{}
	for _, d := range removedDiscovery {
		allowed[discoveryTopic(b.cfg, d.component, d.objectID)] = true
	}
	for _, s := range removedStateTopics {
		allowed[b.cfg.StateTopic(s)] = true
	}
	emptied := 0
	for _, p := range f.published() {
		if p.payload != "" {
			continue
		}
		if !p.retained || !allowed[p.topic] {
			t.Errorf("unexpected empty publish: %+v", p)
		}
		emptied++
	}
	if emptied != len(allowed) {
		t.Errorf("%d removed topics emptied, want %d", emptied, len(allowed))
	}
}

// Values also arrive inside access changes: an unknown UID there is logged
// once, like a pushed one, and so is one that comes without a value.
func TestUnknownUIDsInAccessChangesAreLogged(t *testing.T) {
	b := newTestBridge()
	buf := &syncBuffer{}
	b.log = &Logger{level: lvlInfo, std: log.New(buf, "", 0)}
	avail := true
	for range 2 {
		b.ApplyDescriptions([]hc.Description{
			{UID: 77777, Access: "read", Available: &avail, Value: &hc.Value{UID: 77777, Raw: json.RawMessage("1080"), V: 1080.0}},
			{UID: 77778, Access: "read"},
		})
	}
	got := buf.String()
	for _, want := range []string{
		"unmapped key uid 77777 = 1080 (logged once)",
		"unmapped key uid 77778 (access change, no value) = access=read (logged once)",
	} {
		if strings.Count(got, want) != 1 {
			t.Errorf("log has %q %d times, want once:\n%s", want, strings.Count(got, want), got)
		}
	}
	if len(b.lastPub) != 0 {
		t.Errorf("published %v", b.lastPub)
	}
}
