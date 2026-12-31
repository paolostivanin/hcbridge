# hcbridge

[![CI](https://github.com/paolostivanin/hcbridge/actions/workflows/ci.yml/badge.svg)](https://github.com/paolostivanin/hcbridge/actions/workflows/ci.yml)

A small single-binary bridge from a Bosch/Siemens/Neff (BSH) hob to MQTT,
written in Go, speaking the appliance's **local** Home Connect protocol: no
cloud at runtime, no API quota, no OAuth. Version 2.3.0 (`hcbridge --version`).

## Contents

1. [Overview](#1-overview)
2. [How it works](#2-how-it-works)
3. [Home Assistant entities](#3-home-assistant-entities)
   - [3.1 The energy display](#31-the-energy-display)
4. [Known issue: the hob refuses local connections (HTTP 503)](#4-known-issue-the-hob-refuses-local-connections-http-503)
5. [Installation](#5-installation)
   - [5.1 Network](#51-network)
   - [5.2 Profile](#52-profile)
   - [5.3 Build](#53-build)
   - [5.4 Install](#54-install)
   - [5.5 Configure and check](#55-configure-and-check)
   - [5.6 Try it without MQTT](#56-try-it-without-mqtt)
   - [5.7 Start](#57-start)
6. [Configuration](#6-configuration)
7. [Upgrading from 1.x](#7-upgrading-from-1x)
8. [Operation](#8-operation)
   - [8.1 Modes](#81-modes)
   - [8.2 Resilience](#82-resilience)
   - [8.3 Health endpoint](#83-health-endpoint)
9. [Home Assistant automations](#9-home-assistant-automations)
10. [MQTT topics](#10-mqtt-topics)
11. [Development](#11-development)
    - [11.1 Project layout](#111-project-layout)
    - [11.2 Testing](#112-testing)
    - [11.3 CI](#113-ci)
12. [Security notes](#12-security-notes)
13. [Credits](#13-credits)

## 1. Overview

Built for a Bosch induction cooktop with integrated ventilation (PXX801D67E).
The bridge is **read-only** towards the appliance: it only reads what the hob
pushes and never writes to it, and there are no MQTT command topics.

Status: it runs around the clock on a PXX801D67E (appliance software 1.332,
network module 2.17.1.13549). Other BSH hobs that use the same local protocol
should work but are untested; only profiles with `connectionType: AES` (port
80) are supported, not TLS ones (port 443).

What you need:
- a hob with an AES profile, reachable by TCP on port 80 from the bridge
- a Home Connect account, once, to download the hob's profile (see
  [5.2](#52-profile))
- an MQTT broker, and Home Assistant with the MQTT integration
- a Linux host to run the single static binary (Alpine/OpenRC and
  Debian/systemd are covered)

## 2. How it works

BSH appliances run a WebSocket server on the LAN (`ws://<hob>/homeconnect`,
the same one the official app uses when it is on the same network). Frames
are AES-256-CBC with a chained HMAC-SHA256, keyed per appliance; the key and
the description of the hob's features (which numeric UID means what) come
from a one-time download from the Home Connect account (see
[5.2](#52-profile)). After that the bridge needs nothing from the cloud.

The bridge keeps **one** session open around the clock. The hob pushes every
change within milliseconds: each zone's level, state and timer, the fan, the
program state. A full snapshot is read on every connect and every 6 hours; if
the hob answers it with an error, it is read again on the same session after
5 s, backing off to 5 min, until it succeeds.

## 3. Home Assistant entities

Published via MQTT discovery. Every entity pins its entity ID with
`default_entity_id`, so the IDs survive a re-registration. Appliance data
entities use two availability topics (the bridge's last will and the local
link): they show `unavailable`, not frozen values, while the bridge cannot see
the hob.

Appliance data:
- `sensor.cooktop_operation_state` - Inactive / Ready / Run / Pause / Finished / ...
- `sensor.cooktop_power_state` - On / Off
- `sensor.cooktop_active_program`
- `sensor.cooktop_program_duration`, `_elapsed_program_time`, `_program_progress`
  - the clock of the zone the panel has focus on: elapsed since that zone was
  switched on, and with a timer set, duration = elapsed + timer. Not the
  timer itself.
- `sensor.cooktop_program_timer` - the program-level remaining time as a
  wall-clock deadline. It follows the panel's focus (no value while a zone
  without a timer has focus, even if another zone's timer runs), so use the
  zone timers for a countdown
- `sensor.cooktop_front_left_zone` / `_front_right_zone` / `_rear_left_zone` /
  `_rear_right_zone` - each zone's power level: `off`, `1`, `1.5`, ..., `9`,
  `KeepWarm`, `Boost1`, `Boost2`
- `sensor.cooktop_<zone>_zone_state` - `off`, `active`, `residual_heat`,
  `paused`, `error`, `not_selectable`
- `sensor.cooktop_<zone>_zone_timer` - that zone's timer as a deadline. A
  timer being set or changed on the panel is published once the hob starts
  counting it (see [8.2](#82-resilience)), so a dashboard can count down from
  the deadline with no correction
- `binary_sensor.cooktop_left_zones_joined` / `_right_zones_joined` - flex pairs merged
- `sensor.cooktop_focused_zone` - the zone the panel has focus on
- `sensor.cooktop_fan_level` - the integrated fan: `off`, `auto`, `1` ... `9`
  in half steps, `boost1`, `boost2`, `afterrun`
- `sensor.cooktop_carbon_filter_saturation` (%) and
  `binary_sensor.cooktop_carbon_filter_replace` (from 90 %, or when the hob
  itself reports the filter nearly saturated)
- `binary_sensor.cooktop_child_lock`

Diagnostics:
- `binary_sensor.cooktop_local_control` - someone is touching the panel
- `sensor.cooktop_wifi_signal` (dBm) - the hob's own Wi-Fi signal
- `sensor.cooktop_local_link` - `connecting`, `connected`, `refused` (the hob
  answers HTTP 503, see [chapter 4](#4-known-issue-the-hob-refuses-local-connections-http-503)),
  `unreachable` (no TCP connection), `key_error` (the profile key no longer
  matches), `error`
- `sensor.cooktop_local_link_since` - when the current link state began
- `binary_sensor.cooktop_power_cycle_needed` - on after the hob has refused
  local connections for 30 minutes; off again once a session connects
- `sensor.cooktop_bridge_heartbeat` - refreshed every 5 min by the main loop;
  alert on it going stale (a wedged process keeps its MQTT connection, so the
  last will alone does not catch it)

The link and heartbeat entities are gated only by the bridge's last will, so
they stay visible exactly when the hob cannot be reached. The HA device page
shows the hob's model, serial number and firmware (`<appliance>-<network
module>`, as in the Home Connect app).

Removed in 2.0.0 (the bridge deletes their discovery configs and retained
topics on connect): the cloud-only API rate limit, API call count, cloud
connection and appliance connected entities, plus the entities 1.x had
(alarm clock, remaining program time, focused zone power, focused "zones
joined", remote start allowed).

Not published: the energy the hob displays after it is switched off. As far as
can be checked, the hob does not send it over the local protocol (see
[3.1](#31-the-energy-display)).

### 3.1 The energy display

With the display turned on in the hob's basic settings, the hob shows the
energy used between switching it on and off for 10 seconds after it is
switched off, e.g. `1.08 kWh`. hcbridge does not publish that figure, and it
does not estimate one from power levels and time: an estimate would not be the
hob's figure.

What has been checked (December 2026, appliance software 1.332, network module
2.17.1.13549):
- **The profile.** The device description (version 1, revision 14) has 340
  UIDs, and the feature mapping names every one. The only energy entry is the
  setting `Cooking.Hob.Setting.EnergyConsumptionIndication` (uid 4354,
  `IndicationOff` / `IndicationOn`). There is no energy status, and the profile
  uses no energy content type at all.
- **What the hob sends.** A 15.6 h recording (2026-11-09) with the display on
  covered five switch-offs, two of them after real cooking. From 2 s before to
  10 s after each one, the hob pushed only keys it also reports at other
  times: the power, operation and zone states, the programs, the zones' last
  levels, elapsed and remaining time, progress, the stopwatch (always 0), the
  alarm clock, the fan's after-run and the panel lock. No UID outside the
  profile appeared, either in the values or in any of the 455 access changes
  (214 of which carried a value). Seven weeks of the service's log (from
  2026-11-10) have no `unmapped key uid ...` line, so the hob pushed no value
  for a UID the profile does not name. That log did not cover access changes;
  it does now.
- **What the hob offers.** Its local server advertises only the services
  `ci`, `ei`, `ni` and `ro`.
- **Other hobs.** Two other hob profiles also list only the setting: a Siemens
  EX851LYV5E (in homeconnect_direct's test fixtures) and a Siemens EX97BNVV6E
  (Home Connect Local issue #434). So does Kessel's catalogue of hob keys. BSH
  appliances do have energy keys (`BSH.Common.Status.Program.Last.Energy.Consumed`,
  uid 628, and `...Program.All.Energy.Consumed`, uid 627, in Wh), but only
  washers and washer-dryers are known to report them. The Home Connect app
  shows energy figures for washing appliances and dishwashers, not for hobs.
- **The hardware.** Hobs without Home Connect have the same display, so the
  hob's own control electronics work the figure out. The network module (COM1:
  an STM32F415 running BSH firmware, which is not published) talks to those
  electronics over the internal D-Bus. Community work on hob buses has decoded
  power levels, but no energy value.

Not ruled out by those checks: something sent outside `/ro/values` and
`/ro/descriptionChange`, or in a field the parser does not read. The
recordings did not include such messages, and the bridge used to log them only
at DEBUG. It now logs the first of each kind at INFO (`appliance sent ...,
which the bridge does not decode`), and the diagnostic capture records them in
full.

**Testing it on your hob.** The capture runs inside the service, on its one
session, so no second client talks to the hob:
1. Turn the capture on in the config and restart the service (one clean close
   and reconnect). The log says `diagnostic capture on`. Keep the file in the
   state directory: the systemd unit lets the bridge write nowhere else except
   its log directory.
   ```yaml
   diagnostics:
     capture: /var/lib/hcbridge/capture.jsonl
   ```
2. Cook as usual for at least 15 minutes, so the reading is well above
   0.1 kWh, and switch the hob off with the main switch. During the 10 s, note
   the kWh shown and the time (a phone photo of the display records both).
3. Repeat for two more sessions with different readings (cook for a different
   time or at a different level). One reading can match a number by chance;
   the same field matching three different readings cannot.
4. Run the report once for each reading:
   ```sh
   hcbridge --mode=capture-report --capture=/var/lib/hcbridge/capture.jsonl --kwh=1.08
   ```
   It lists the messages the bridge does not decode, the fields it does not
   read, the UIDs outside the profile, and every frame from 2 s before to 30 s
   after each switch-off (`!` marks the ones the bridge drops). It also lists
   every number that would show as the reading in kWh, 0.1 kWh, 10 Wh, Wh,
   0.1 Wh, kJ or J. It is not known whether the display rounds or cuts digits
   off, so both count: for 1.08, anything from 1.075 up to, not including,
   1.09 kWh. A `*` marks numbers from 2 s before to 30 s after a switch-off.
5. Remove the `diagnostics` block and restart.

What the result means:
- **The same field matches the reading after every switch-off:** the hob does
  send the energy, and the last-session and lifetime energy sensors can be
  built on that field. Keep the capture.
- **Something is flagged but nothing matches:** read the flagged messages
  before concluding anything. The figure could be in a unit or format the
  search does not try.
- **Nothing is flagged and nothing matches** (the expected outcome): the local
  protocol does not carry the figure. The cloud gets its data from the same
  network module, so it very likely lacks it too; whether the figure ever
  reaches the module internally cannot be seen from outside. That could change
  with a firmware update that adds a key (run `check-config` after an update),
  or by tapping the hob's internal bus, which means opening a 7.4 kW appliance
  and is out of scope here.

## 4. Known issue: the hob refuses local connections (HTTP 503)

Hobs and hoods with the older Home Connect network module (firmware
2.17.1.13549 in every report so far) sometimes start answering every local
WebSocket upgrade with `HTTP 503`, for anything from about half an hour to
days, while Wi-Fi and ping keep working. The firmware does this itself; no
fix has been published. Power-cycling the hob (breaker off for ~30 s) clears
it; forcing the hob to re-join Wi-Fi from the access point may also work.

Abrupt disconnects seem to trigger it, so the bridge is careful with the
connection:
- exactly one connection, held for days; a persistent device ID, so a
  reconnect replaces the bridge's own stale session on the hob
- WebSocket pings every 60 s with a 30 s pong timeout (idle hobs answer
  slowly; a 10 s timeout dropped the connection dozens of times a day in
  other projects); any frame counts as a sign of life
- no `Origin` header (the hob ignores upgrades that carry one)
- a clean WebSocket Close before every deliberate disconnect and on shutdown;
  a stop during a connection attempt lets the upgrade finish (at most 15 s)
  and closes that session cleanly too, so the service files allow 40 s to stop
- reconnects back off from 5 s to 5 min with jitter; the last dial and the
  spacing reached survive a restart and carry over between the service and
  `local-watch` in both directions. A session that ended within 2 minutes of
  connecting (a crash loop) is spaced like a failure: at least 30 s apart

When the hob refuses anyway, `sensor.cooktop_local_link` turns `refused` and,
after `link.power_cycle_after` (30 min), `binary_sensor.cooktop_power_cycle_needed`
turns on (see the automation in [chapter 9](#9-home-assistant-automations)).
It clears when a session connects again. Failed attempts of other kinds in
between (a dropped or garbled answer, a timeout) don't restart the clock; an
upgrade the hob accepts, or the hob dropping off the network, does. The clock
only runs while the bridge (or `local-watch`) is watching: time it was
stopped does not count.

Do not run another local client (hcpy, the Home Connect Local integration)
against the same hob, and do not probe its port 80 with nc or curl.

## 5. Installation

### 5.1 Network

Give the hob a DHCP reservation. The bridge dials that IP on TCP port 80; it
does not use mDNS, so the hob may be on another VLAN as long as the bridge's
TCP connection and the hob's replies are allowed. With `health.listen` set,
the monitor must also reach that TCP port on the bridge.

### 5.2 Profile

One-time, needs the Home Connect account. Run
[homeconnect-profile-downloader](https://github.com/bruestel/homeconnect-profile-downloader)
on a desktop, log in, and download the profile for the hob (target "Home
Connect Local" or "homeconnect_direct"). It writes a ZIP with `<haId>.json`
and the two XML files. Only `connectionType: AES` profiles (port 80) are
supported; the bridge rejects TLS ones. Download it again after re-pairing the
hob or resetting its Wi-Fi (the key changes; the bridge reports `key_error`),
and after a firmware update if new keys show up as unmapped in the log.

### 5.3 Build

Go toolchain pinned in `go.mod`:

```sh
git clone https://github.com/paolostivanin/hcbridge
cd hcbridge
make release      # tests, refuses a dirty tree, prints version + sha256
```

The binary is static (`CGO_ENABLED=0`), so a build from any distro runs on
Alpine (musl). Deploy only release builds: `hcbridge --version` must not say
`-dirty`. A plain `make build` (or `go build ./src`) builds the same binary
without the checks.

### 5.4 Install

On a Linux host or LXC. The config holds the MQTT password and the profile
holds the hob's key: both readable by the service, owned by root.

On **Alpine** (OpenRC):
```sh
addgroup -S hcbridge
adduser -S -D -H -s /sbin/nologin -G hcbridge hcbridge
install -d -m 0755 /opt/hcbridge /etc/hcbridge
install -d -m 0750 -o root -g hcbridge /etc/hcbridge/profile
install -d -m 0700 -o hcbridge -g hcbridge /var/lib/hcbridge /var/log/hcbridge
install -m 0755 hcbridge /opt/hcbridge/
install -m 0640 -o root -g hcbridge config.example.yaml /etc/hcbridge/config.yaml
install -m 0640 -o root -g hcbridge <profile>.zip /etc/hcbridge/profile/
install -m 0755 openrc/hcbridge /etc/init.d/hcbridge
```
`logfile: /var/log/hcbridge/hcbridge.log` in the config (there is no
journald); stdout/stderr land in `/var/log/hcbridge/std{out,err}.log`.

On **Debian** (systemd):
```sh
sudo useradd --system --no-create-home --shell /usr/sbin/nologin hcbridge
sudo install -d -m 0755 /opt/hcbridge /etc/hcbridge
sudo install -d -m 0750 -o root -g hcbridge /etc/hcbridge/profile
sudo install -m 0755 hcbridge /opt/hcbridge/
sudo install -m 0640 -o root -g hcbridge config.example.yaml /etc/hcbridge/config.yaml
sudo install -m 0640 -o root -g hcbridge <profile>.zip /etc/hcbridge/profile/
sudo install -m 0644 hcbridge.service /etc/systemd/system/
sudo systemctl daemon-reload
```
The unit creates `/var/lib/hcbridge` and `/var/log/hcbridge` itself.

### 5.5 Configure and check

Edit `/etc/hcbridge/config.yaml` - at minimum `appliance.host`,
`appliance.profile` and `mqtt.host` (all keys are in
[chapter 6](#6-configuration)) - then check it. This reads the profile and
lists what the hob can report, without touching the network:

```sh
su -s /bin/sh hcbridge -c '/opt/hcbridge/hcbridge --mode=check-config --config=/etc/hcbridge/config.yaml'
```

Unknown keys are errors.

### 5.6 Try it without MQTT

As the service user, with the service stopped:

```sh
su -s /bin/sh hcbridge -c '/opt/hcbridge/hcbridge --mode=local-watch --config=/etc/hcbridge/config.yaml'
```

Switch the hob on and touch a zone: every value prints as it arrives, with
the `[PUB]` lines run mode would publish. Stop it with Ctrl-C (it closes the
session cleanly). The first run creates the device ID in the state directory.

### 5.7 Start

`rc-update add hcbridge default && rc-service hcbridge start` (Alpine) or
`systemctl enable --now hcbridge` (Debian). The log's first line is the
version, then "connected to ... appliance <version>, network module
<version>".

## 6. Configuration

`config.example.yaml` documents every key. Unknown keys are errors.

| Key | Default | Meaning |
|---|---|---|
| `appliance.host` | required | the hob's IP or hostname, optional `:port` (default 80) |
| `appliance.profile` | required | profile ZIP from the downloader, or a directory with its extracted files |
| `appliance.ha_id` | - | must match the profile; picks one if the ZIP holds several |
| `appliance.topic_slug` | `cooktop` | MQTT topic root `homeconnect/<slug>/...` (`[a-z0-9_-]`) |
| `appliance.friendly_id` | `Cooktop` | the HA device's name |
| `mqtt.host` | required for `run` | broker address |
| `mqtt.port` | 1883 (8883 with TLS) | |
| `mqtt.username`, `mqtt.password` | - | |
| `mqtt.client_id` | `hcbridge-<hostname>` | must be unique per running bridge |
| `mqtt.discovery_topic` | `homeassistant` | HA's discovery prefix |
| `mqtt.tls`, `mqtt.ca_file` | `false`, - | TLS 1.2+ to the broker; CA for its certificate |
| `link.power_cycle_after` | `30m` (min `1m`) | HTTP 503 refusals with no session in between before `power_cycle_needed` turns on |
| `health.listen` | - (off) | `[host]:port` of the read-only `GET /health` endpoint, e.g. `:8080` (see [8.3](#83-health-endpoint)) |
| `diagnostics.capture` | - (off) | file that receives every frame the hob sends, before any filtering, identity fields redacted (see [3.1](#31-the-energy-display)) |
| `state_dir` | `/var/lib/hcbridge` | device ID, lock, link episode, device info, liveness file |
| `logfile` | stdout | log file (rotated); empty logs to stdout |
| `log_level` | `INFO` | `DEBUG`, `INFO`, `WARN` or `ERROR` |

## 7. Upgrading from 1.x

2.0.0 talks to the hob locally instead of the cloud API and does not read the
1.x config (the `oauth` block is gone). On Alpine:

1. Build with `make release` and note the sha256. Install the profile and
   check the hob connects with `--mode=local-watch` ([5.6](#56-try-it-without-mqtt);
   the 1.x service may keep running meanwhile, it only uses the cloud).
2. Keep the old setup for a rollback: `cp /etc/hcbridge/config.yaml /etc/hcbridge/config.yaml.1x`,
   and stop 1.x with its own init script: `rc-service hcbridge stop`.
3. Write the new config: remove `oauth`, add `appliance.host` and
   `appliance.profile` (keep `ha_id`, `mqtt`, `logfile`). Validate it with the
   new binary (`/opt/hcbridge/hcbridge.new --mode=check-config ...`).
4. Swap the binary atomically, keeping the old one:
   `ln -f /opt/hcbridge/hcbridge /opt/hcbridge/hcbridge.prev && mv -f /opt/hcbridge/hcbridge.new /opt/hcbridge/hcbridge`,
   and install the new `openrc/hcbridge`.
5. `rc-service hcbridge start`, then check the log (version, MQTT connected,
   "connected to ...") and in HA `sensor.cooktop_local_link` = `connected`.
6. Rollback: restore `hcbridge.prev`, `config.yaml.1x` and the old init
   script. `token.json` is left alone; if its refresh token has expired, 1.x
   needs `--mode=auth` again.

Update anything in HA that used the removed entities
(`binary_sensor.cooktop_cloud_connection`, `binary_sensor.cooktop_api_rate_limited`, ...).

## 8. Operation

### 8.1 Modes

- `run` (default) - the service.
- `check-config` - load and validate the config and the profile, print what
  the profile says the hob can report (fan key, zones), exit. No network.
- `local-watch` - connect to the hob like the service does, without MQTT:
  prints every pushed value (`[VAL]`), access change (`[DESC]`), link change
  (`[LINK]`) and what run mode would publish (`[PUB]`). `--raw` adds the
  decrypted frames; `--record=<file>` appends the values as JSON lines
  (never the key or the device info); `--capture=<file>` appends every frame
  from the hob to a diagnostic capture, like `diagnostics.capture` in run mode. It takes the same lock as the service,
  so the two cannot run at once, and shares its `link.json`: the first dial
  keeps the spacing the service had reached (up to 5 min while the hob was
  refusing), and a session it gets clears the service's refusal episode.
- `capture-report` - summarize a diagnostic capture (`--capture=<file>`):
  messages and fields the bridge drops, UIDs outside the profile, the frames
  around each switch-off, and, with `--kwh=<as displayed>`, every number that
  could encode that energy (`--window`, default 30 s, sets how long after a
  switch-off to look). Needs no config and no network. See
  [3.1](#31-the-energy-display).
- `--version` - print version, VCS revision and toolchain.

### 8.2 Resilience

- **Local link**: see [chapter 4](#4-known-issue-the-hob-refuses-local-connections-http-503)
  for the connection rules. A corrupted frame or a missing pong ends the
  session with a Close frame and a reconnect; a stale key shows as `key_error`
  after three failed connects. The data entities go unavailable 30 s after the
  session drops (a routine reconnect takes a second), and from startup until
  the first session is up.
- **State**: the state directory holds the device ID (never replaced on its
  own: a damaged file is an error), the lock, the last link episode
  (`link.json`: a restart keeps the power-cycle clock, paused while stopped,
  and the dial spacing)
  and the last device info (`device.json`: the firmware in HA
  before the first connect).
- **MQTT**: auto-reconnect (backoff capped at 30 s) with a last will
  (`connected = offline`), which the bridge counters on every connect with the
  hob link and then `online`, before anything else. On a cold start the link
  is `offline` until the session with the hob is up, so HA does not show the
  previous run's retained values as current while the bridge cannot see the
  hob (if the hob answers the snapshot with an error, values it does not push
  stay stale until a retry succeeds). The full retained state is republished
  on every reconnect. Every state and event publish goes through one sender
  that always sends a topic's newest value, so a republish cannot overwrite a
  newer value, and the hob's session never waits on a slow broker (writes
  time out after 5 s); only discovery and the final `offline` are sent
  directly. A state publish that is not acknowledged is sent again (events
  are not). The first broker connection may take as long as it needs (no exit
  on a boot race).
  Elapsed time and progress are published at most every 15 s; the last one
  is always delivered. On this hob they arrive once a minute, or every 1% of
  the duration while a timer runs (about 20 s), so the limit only guards
  against a firmware that pushes every second.
- **Timers**: each remaining time becomes a wall-clock deadline, republished
  only when it moves by 2 s or more. While the panel is touched (setting or
  changing a timer), the hob pushes each typed digit and then holds the new
  value still until about 10 s after the last touch, when it starts counting.
  Deadlines that arrive while the panel is touched are held and published 1 s
  after the release, unless the hob's own push at release replaced them
  first, so HA never counts down a half-typed or stationary timer. A cleared
  timer goes out at once, and a hold ends after 30 s of continuous touching.
- **Process**: under OpenRC `supervise-daemon` (see `openrc/hcbridge`) the
  bridge is restarted if it exits, and the healthcheck restarts it if the main
  loop stops refreshing `<state_dir>/alive`. A hob refusing connections does
  not stop that file being refreshed: a restart would not help.
- **Logs**: lumberjack rotation, 5 MB x 7 backups x 14 days, gzip. The
  profile key never appears in logs or recordings.

### 8.3 Health endpoint

With `health.listen` set (for example `:8080`), the bridge answers
`GET /health`:

```json
{"status":"ok","version":"2.3.0","mqtt_connected":true,"link_online":true,
 "link_state":"connected","link_since":"2026-12-15T15:06:21Z","power_cycle_needed":false}
```

`status` is `ok` while the broker connection is open and the `link` topic is
`online`, i.e. HA has the hob's data (a reconnect inside the 30 s grace stays
`ok`), and `degraded` otherwise. The reply is HTTP 200 either way, so a
monitor such as Uptime Kuma can check `status == ok` with a JSON query and
still show which part failed. `link_state`, `link_since` and
`power_cycle_needed` are the values of the topics of the same name. There are
no other routes. If the port cannot be bound, the bridge logs a warning and
runs without the endpoint.

## 9. Home Assistant automations

Notify when the hob needs a power cycle, and when it is back:

```yaml
- id: cooktop_power_cycle_needed
  alias: "Cooktop: power cycle needed"
  triggers:
    - trigger: state
      entity_id: binary_sensor.cooktop_power_cycle_needed
      from: "off"
      to: "on"
  actions:
    - action: notify.mobile_app_PHONE
      data:
        title: "Cooktop: local link stuck"
        message: >-
          The hob has refused local connections since
          {{ as_timestamp(states('sensor.cooktop_local_link_since')) | timestamp_custom('%H:%M') }}.
          Switch its breaker off for about 30 seconds.
- id: cooktop_link_restored
  alias: "Cooktop: local link restored"
  triggers:
    - trigger: state
      entity_id: binary_sensor.cooktop_power_cycle_needed
      from: "on"
      to: "off"
  actions:
    - action: notify.mobile_app_PHONE
      data:
        title: "Cooktop: link restored"
        message: "The bridge is connected to the hob again."
- id: cooktop_profile_key_rejected
  alias: "Cooktop: profile key rejected"
  triggers:
    - trigger: state
      entity_id: sensor.cooktop_local_link
      to: key_error
      for: "00:10:00"
  actions:
    - action: notify.mobile_app_PHONE
      data:
        title: "Cooktop: profile stale"
        message: "Download the hob's profile again and restart hcbridge."
```

Also worth an alert: `sensor.cooktop_bridge_heartbeat` older than 15 minutes,
and `binary_sensor.cooktop_carbon_filter_replace` turning on.

## 10. MQTT topics

Verify with a subscription; touch the hob and the state topics update within
a second:

```sh
mosquitto_sub -h <broker> -t 'homeconnect/cooktop/#' -v
```

State (retained, published by the bridge):
- `homeconnect/cooktop/connected` - `online` | `offline` (last will)
- `homeconnect/cooktop/link` - `online` | `offline` (live session with the hob)
- `homeconnect/cooktop/status/operation_state`
- `homeconnect/cooktop/status/power_state`
- `homeconnect/cooktop/status/active_program`
- `homeconnect/cooktop/status/child_lock` - `true` | `false`
- `homeconnect/cooktop/status/local_control` - `true` | `false`
- `homeconnect/cooktop/status/program_duration`
- `homeconnect/cooktop/status/elapsed_program_time`
- `homeconnect/cooktop/status/program_progress`
- `homeconnect/cooktop/status/program_timer_deadline` - RFC3339 or `None`
- `homeconnect/cooktop/status/focused_zone`
- `homeconnect/cooktop/status/fan_level`
- `homeconnect/cooktop/status/carbon_filter_saturation`
- `homeconnect/cooktop/status/carbon_filter_replace` - `true` | `false`
- `homeconnect/cooktop/status/wifi_signal`
- `homeconnect/cooktop/status/link_state`
- `homeconnect/cooktop/status/link_since` - RFC3339
- `homeconnect/cooktop/status/power_cycle_needed` - `true` | `false`
- `homeconnect/cooktop/status/heartbeat` - RFC3339
- `homeconnect/cooktop/zone/{front_left,front_right,rear_left,rear_right}/power`
- `homeconnect/cooktop/zone/{...}/state`
- `homeconnect/cooktop/zone/{...}/timer_deadline` - RFC3339 or `None`
- `homeconnect/cooktop/joined_left` / `joined_right` - `true` | `false`

Events (not retained; payload `Present`, `Confirmed` or `Off`):
- `homeconnect/cooktop/event/alarm_clock_elapsed`
- `homeconnect/cooktop/event/program_finished`
- `homeconnect/cooktop/event/program_aborted`
- `homeconnect/cooktop/event/carbon_filter_nearly_saturated`
- `homeconnect/cooktop/event/carbon_filter_saturated`

`None` as a payload means "no value" (no timer running, no program active):
Home Assistant shows it as unknown. It is retained rather than an empty
payload, which would delete the topic from the broker so that a client that
was offline at that moment never learned the value is gone. The only empty
retained payloads the bridge sends are the deletions of removed entities.

There are no command topics.

## 11. Development

### 11.1 Project layout

```
.
├── src/                          Go sources (package main) and their tests
│   ├── main.go                   flags and modes
│   ├── config.go                 YAML config and validation
│   ├── controller.go             main loop: client events to the bridge, link monitor, heartbeat
│   ├── health.go                 optional GET /health for a monitor
│   ├── link.go                   the power_cycle_needed latch
│   ├── state.go                  device ID, lock, device.json, link.json
│   ├── mqttbridge.go             MQTT connection, values to topics, zone and timer logic
│   ├── mapping.go                feature names to topic suffixes, value labels
│   ├── discovery.go              Home Assistant discovery entities
│   ├── localwatch.go             --mode=local-watch and the profile summary
│   ├── capture.go                diagnostics.capture / --capture: every frame from the hob, redacted
│   ├── capture_report.go         --mode=capture-report
│   ├── log.go, util.go, version.go
│   └── internal/homeconnect/     the local protocol
│       ├── crypto.go             AES-CBC + HMAC frame codec
│       ├── message.go            message encoding and lenient parsing
│       ├── profile.go            device profile: key, UID names, enums
│       ├── session.go            handshake, requests, liveness
│       ├── client.go             supervisor: link state, backoff, reconnects
│       ├── errors.go
│       └── hcfake/               fake hob for tests, with a synthetic profile
├── openrc/hcbridge               Alpine init script
├── hcbridge.service              systemd unit
├── config.example.yaml
├── Makefile                      build, test, check, e2e, release
├── .github/workflows/ci.yml
└── go.mod, go.sum                module at the repository root
```

`go.mod` stays at the root, so `go test ./...` and `go mod tidy` run from
there; the binary builds from `./src`.

### 11.2 Testing

`make test` runs vet plus the unit tests under the race detector; `make check`
adds staticcheck and govulncheck. The tests drive the real client and bridge
against `src/internal/homeconnect/hcfake`, a fake hob that speaks the protocol
and can refuse with 503, stop answering pings, corrupt a frame, change its key
or drop the connection. `make e2e` runs the end-to-end test against a
throwaway Mosquitto container (needs docker).

### 11.3 CI

GitHub Actions (`.github/workflows/ci.yml`) runs on every push and pull
request to `main`: gofmt, `go mod tidy`, vet, a static build, the race tests,
staticcheck, govulncheck, and the end-to-end test in a second job.

## 12. Security notes

- The profile's key gives full local control of the hob to anyone on the
  LAN who has it: keep it `0640 root:hcbridge`, never commit it (the repo's
  `.gitignore` covers profile ZIPs and XMLs). `check-config` warns about a
  world-readable profile.
- The bridge only sends the protocol's read requests and its handshake
  answers; there is no code path that writes a setting or starts a program.
- MQTT supports TLS (`mqtt.tls: true`, optional `mqtt.ca_file`, TLS 1.2+).
  On a plain-TCP broker, restrict the bridge's user with an ACL to
  `homeconnect/<slug>/#` and `homeassistant/+/hcbridge_<slug>/#`.
- The MQTT client ID defaults to `hcbridge-<hostname>`; it must be unique per
  running bridge because the session is persistent.
- The diagnostic capture (`diagnostics.capture`, `--capture`) holds every
  frame the hob sends. The values of identity fields (serial number, MAC,
  device IDs, addresses, SSIDs, authentication data) are redacted, and the key
  is never in a frame, but the capture shows when the hob was used. It is
  written with mode 0600: delete it when you are done. The redaction goes by
  field name and has not been checked against this hob's real replies, so skim
  a capture before sharing it.
- `health.listen` opens a plain-HTTP, unauthenticated, read-only endpoint
  that shows only the version and the connection states. `:port` listens on
  every interface; give a host address to narrow it.

## 13. Credits

The local protocol was reverse-engineered by
[hcpy](https://github.com/osresearch/hcpy) and documented further by
[homeconnect_websocket](https://github.com/chris-mc1/homeconnect_websocket),
[homeconnect_direct](https://github.com/Asmir1975/homeconnect_direct),
[go-homeconnect2mqtt](https://github.com/SukramJ/go-homeconnect2mqtt) and
[Kessel](https://github.com/ediiiz/Kessel); the profile comes from
[homeconnect-profile-downloader](https://github.com/bruestel/homeconnect-profile-downloader).
hcbridge's implementation is its own (Go standard library crypto, gorilla/websocket).

Licensed under the MIT license (see `LICENSE`).
