# wunderground-scraper

[![CI](https://github.com/rkuris/wunderground-scraper/actions/workflows/ci.yml/badge.svg)](https://github.com/rkuris/wunderground-scraper/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A small Rust service that fetches current observations from a Weather
Underground personal weather station (default: [KCABRISB41](https://www.wunderground.com/dashboard/pws/KCABRISB41))
and publishes them to MQTT with Home Assistant discovery, so the station
shows up automatically as a device with sensors for:

- Temperature, humidity, dewpoint
- Wind speed, wind gust, wind direction (degrees + cardinal)
- Pressure

It runs as a long-lived service (default fetch interval: 5 minutes) and keeps
a persistent MQTT connection with a last-will availability topic, so Home
Assistant marks the sensors unavailable if the service dies. Discovery is
re-published automatically whenever the broker connection is re-established
or Home Assistant restarts.

Data comes from the `api.weather.com` PWS observations endpoint that the
Wunderground dashboard itself uses (no HTML scraping). By default it uses the
public API key embedded in wunderground.com; if you own the station you can
use your own key from wunderground.com → My Profile → API Keys.

## Build

```sh
cargo build --release
# binary at target/release/wunderground-scraper
```

## Configure

Everything is settable via CLI flags or environment variables (`--help` for
the full list):

| Env var                 | Default          | Description                        |
|-------------------------|------------------|------------------------------------|
| `MQTT_HOST`             | `localhost`      | MQTT broker host                   |
| `MQTT_PORT`             | `1883`           | MQTT broker port                   |
| `MQTT_USERNAME`         | (none)           | MQTT username                      |
| `MQTT_PASSWORD`         | (none)           | MQTT password                      |
| `WU_STATION_ID`         | `KCABRISB41`     | Station to fetch                   |
| `WU_UNITS`              | `imperial`       | `imperial` or `metric`             |
| `WU_INTERVAL`           | `300`            | Seconds between fetches            |
| `WU_API_KEY`            | public web key   | api.weather.com API key            |
| `MQTT_DISCOVERY_PREFIX` | `homeassistant`  | HA discovery prefix                |
| `MQTT_BASE_TOPIC`       | `wunderground`   | Base topic for state/availability  |

Useful flags:

- `--dry-run` — fetch once and print every MQTT topic/payload without
  connecting to a broker.
- `--clear-retained` — delete the retained discovery/state/availability
  messages from the broker (removes the device and its entities from Home
  Assistant), then exit.

## Try it

```sh
./target/release/wunderground-scraper --dry-run
MQTT_HOST=192.168.1.10 MQTT_USERNAME=ha MQTT_PASSWORD=secret \
  ./target/release/wunderground-scraper
```

With Home Assistant's MQTT integration connected to the same broker (and
discovery enabled, which is the default), a device named
**Wunderground KCABRISB41** appears under Settings → Devices & Services →
MQTT with all eight sensors — no YAML needed.

## Run as a service

### Linux (systemd)

```sh
sudo cp target/release/wunderground-scraper /usr/local/bin/
sudo cp deploy/wunderground-scraper.env.example /etc/wunderground-scraper.env
sudo $EDITOR /etc/wunderground-scraper.env   # set MQTT_HOST etc.
sudo cp deploy/wunderground-scraper.service /etc/systemd/system/
sudo systemctl enable --now wunderground-scraper
journalctl -u wunderground-scraper -f
```

### macOS (launchd)

```sh
sudo cp target/release/wunderground-scraper /usr/local/bin/
cp deploy/com.wunderground-scraper.plist ~/Library/LaunchAgents/
$EDITOR ~/Library/LaunchAgents/com.wunderground-scraper.plist  # set MQTT_HOST etc.
launchctl load ~/Library/LaunchAgents/com.wunderground-scraper.plist
```

## MQTT topics

| Topic                                              | Payload                          |
|----------------------------------------------------|----------------------------------|
| `wunderground/<STATION>/state`                     | JSON with all values (retained)  |
| `wunderground/<STATION>/availability`              | `online` / `offline` (retained, LWT) |
| `homeassistant/sensor/wu_<station>/<key>/config`   | HA discovery config (retained)   |

Sensor values expire in Home Assistant after 3 missed fetch intervals, so a
wedged upstream API shows up as `unavailable` rather than stale data.

## License

[MIT](LICENSE)
