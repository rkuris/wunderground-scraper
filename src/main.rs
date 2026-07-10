use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Parser, ValueEnum};
use rumqttc::{AsyncClient, Event, Incoming, LastWill, MqttOptions, Outgoing, QoS};
use serde::Deserialize;
use serde_json::{Value, json};

const OBSERVATIONS_URL: &str = "https://api.weather.com/v2/pws/observations/current";
// Public API key embedded in wunderground.com pages. PWS owners can generate
// their own key at wunderground.com -> My Profile -> API Keys and pass it
// via --api-key / WU_API_KEY.
const DEFAULT_API_KEY: &str = "e1f10a1e78da46f5b10a1e78da96f525";

#[derive(Parser)]
#[command(
    version,
    about = "Publish Weather Underground PWS observations to MQTT for Home Assistant"
)]
struct Args {
    /// Weather Underground station ID
    #[arg(long, env = "WU_STATION_ID", default_value = "KCABRISB41")]
    station_id: String,

    /// api.weather.com API key
    #[arg(long, env = "WU_API_KEY", default_value = DEFAULT_API_KEY)]
    api_key: String,

    /// Units to fetch and publish
    #[arg(long, env = "WU_UNITS", value_enum, default_value = "imperial")]
    units: Units,

    /// Seconds between fetches
    #[arg(long, env = "WU_INTERVAL", default_value_t = 300)]
    interval: u64,

    /// MQTT broker hostname or IP
    #[arg(long, env = "MQTT_HOST", default_value = "localhost")]
    mqtt_host: String,

    /// MQTT broker port
    #[arg(long, env = "MQTT_PORT", default_value_t = 1883)]
    mqtt_port: u16,

    #[arg(long, env = "MQTT_USERNAME")]
    mqtt_username: Option<String>,

    #[arg(long, env = "MQTT_PASSWORD")]
    mqtt_password: Option<String>,

    /// Home Assistant MQTT discovery prefix
    #[arg(long, env = "MQTT_DISCOVERY_PREFIX", default_value = "homeassistant")]
    discovery_prefix: String,

    /// Base topic for state and availability
    #[arg(long, env = "MQTT_BASE_TOPIC", default_value = "wunderground")]
    base_topic: String,

    /// Fetch once and print the MQTT messages without connecting to a broker
    #[arg(long)]
    dry_run: bool,

    /// Delete this station's retained discovery/state/availability messages
    /// from the broker (removes the device from Home Assistant), then exit
    #[arg(long)]
    clear_retained: bool,
}

#[derive(Copy, Clone, ValueEnum)]
enum Units {
    Imperial,
    Metric,
}

impl Units {
    const fn api_code(self) -> &'static str {
        match self {
            Units::Imperial => "e",
            Units::Metric => "m",
        }
    }
    const fn temperature(self) -> &'static str {
        match self {
            Units::Imperial => "°F",
            Units::Metric => "°C",
        }
    }
    const fn speed(self) -> &'static str {
        match self {
            Units::Imperial => "mph",
            Units::Metric => "km/h",
        }
    }
    const fn pressure(self) -> &'static str {
        match self {
            Units::Imperial => "inHg",
            Units::Metric => "hPa",
        }
    }
}

#[derive(Deserialize)]
struct ApiResponse {
    observations: Vec<Observation>,
}

#[derive(Deserialize)]
struct Observation {
    #[serde(rename = "stationID")]
    station_id: String,
    #[serde(rename = "obsTimeUtc")]
    obs_time_utc: Option<String>,
    epoch: Option<i64>,
    neighborhood: Option<String>,
    humidity: Option<f64>,
    winddir: Option<f64>,
    imperial: Option<Measurements>,
    metric: Option<Measurements>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Measurements {
    temp: Option<f64>,
    dewpt: Option<f64>,
    wind_speed: Option<f64>,
    wind_gust: Option<f64>,
    pressure: Option<f64>,
}

struct SensorDef {
    key: &'static str,
    name: &'static str,
    device_class: Option<&'static str>,
    unit: Option<&'static str>,
    icon: Option<&'static str>,
    state_class: Option<&'static str>,
}

fn sensor_defs(units: Units) -> Vec<SensorDef> {
    vec![
        SensorDef {
            key: "temperature",
            name: "Temperature",
            device_class: Some("temperature"),
            unit: Some(units.temperature()),
            icon: None,
            state_class: Some("measurement"),
        },
        SensorDef {
            key: "humidity",
            name: "Humidity",
            device_class: Some("humidity"),
            unit: Some("%"),
            icon: None,
            state_class: Some("measurement"),
        },
        SensorDef {
            key: "dewpoint",
            name: "Dewpoint",
            device_class: Some("temperature"),
            unit: Some(units.temperature()),
            icon: Some("mdi:water-thermometer"),
            state_class: Some("measurement"),
        },
        SensorDef {
            key: "wind_speed",
            name: "Wind speed",
            device_class: Some("wind_speed"),
            unit: Some(units.speed()),
            icon: None,
            state_class: Some("measurement"),
        },
        SensorDef {
            key: "wind_gust",
            name: "Wind gust",
            device_class: Some("wind_speed"),
            unit: Some(units.speed()),
            icon: Some("mdi:weather-windy"),
            state_class: Some("measurement"),
        },
        SensorDef {
            key: "wind_direction",
            name: "Wind direction",
            device_class: None,
            unit: Some("°"),
            icon: Some("mdi:compass"),
            state_class: Some("measurement"),
        },
        SensorDef {
            key: "wind_direction_cardinal",
            name: "Wind direction cardinal",
            device_class: None,
            unit: None,
            icon: Some("mdi:compass-rose"),
            state_class: None,
        },
        SensorDef {
            key: "pressure",
            name: "Pressure",
            device_class: Some("pressure"),
            unit: Some(units.pressure()),
            icon: None,
            state_class: Some("measurement"),
        },
    ]
}

struct Config {
    args: Args,
    station_slug: String,
    state_topic: String,
    availability_topic: String,
    ha_status_topic: String,
}

impl Config {
    fn new(args: Args) -> Self {
        let station_slug = args.station_id.to_lowercase();
        let state_topic = format!("{}/{}/state", args.base_topic, args.station_id);
        let availability_topic = format!("{}/{}/availability", args.base_topic, args.station_id);
        let ha_status_topic = format!("{}/status", args.discovery_prefix);
        Config {
            args,
            station_slug,
            state_topic,
            availability_topic,
            ha_status_topic,
        }
    }

    fn discovery_topic(&self, key: &str) -> String {
        format!(
            "{}/sensor/wu_{}/{}/config",
            self.args.discovery_prefix, self.station_slug, key
        )
    }

    fn discovery_payload(&self, def: &SensorDef) -> Value {
        let uid = format!("wu_{}_{}", self.station_slug, def.key);
        let mut payload = json!({
            "name": def.name,
            "unique_id": uid,
            "object_id": uid,
            "state_topic": self.state_topic,
            "availability_topic": self.availability_topic,
            "value_template": format!(
                "{{{{ value_json.{key} if value_json.{key} is not none }}}}",
                key = def.key
            ),
            // Go stale if we miss ~3 fetches even though the service is up
            // (e.g. the Wunderground API is down or the station stops reporting).
            "expire_after": self.args.interval.saturating_mul(3).saturating_add(60),
            "device": {
                "identifiers": [format!("wu_{}", self.station_slug)],
                "name": format!("Wunderground {}", self.args.station_id),
                "manufacturer": "Weather Underground",
                "model": "Personal Weather Station",
                "configuration_url": format!("https://www.wunderground.com/dashboard/pws/{}", self.args.station_id),
            },
        });
        if let Some(obj) = payload.as_object_mut() {
            if let Some(dc) = def.device_class {
                obj.insert("device_class".to_owned(), dc.into());
            }
            if let Some(unit) = def.unit {
                obj.insert("unit_of_measurement".to_owned(), unit.into());
            }
            if let Some(icon) = def.icon {
                obj.insert("icon".to_owned(), icon.into());
            }
            if let Some(sc) = def.state_class {
                obj.insert("state_class".to_owned(), sc.into());
            }
        }
        payload
    }

    fn state_payload(&self, obs: &Observation) -> Value {
        const EMPTY: Measurements = Measurements {
            temp: None,
            dewpt: None,
            wind_speed: None,
            wind_gust: None,
            pressure: None,
        };
        let m = match self.args.units {
            Units::Imperial => obs.imperial.as_ref(),
            Units::Metric => obs.metric.as_ref(),
        }
        .unwrap_or(&EMPTY);
        json!({
            "station_id": obs.station_id,
            "temperature": m.temp,
            "humidity": obs.humidity,
            "dewpoint": m.dewpt,
            "wind_speed": m.wind_speed,
            "wind_gust": m.wind_gust,
            "wind_direction": obs.winddir,
            "wind_direction_cardinal": obs.winddir.map(cardinal),
            "pressure": m.pressure,
            "neighborhood": obs.neighborhood,
            "observed_at": obs.obs_time_utc,
            "epoch": obs.epoch,
        })
    }

    /// Every retained topic this station uses, for --clear-retained.
    fn all_retained_topics(&self) -> Vec<String> {
        let mut topics: Vec<String> = sensor_defs(self.args.units)
            .iter()
            .map(|d| self.discovery_topic(d.key))
            .collect();
        topics.push(self.state_topic.clone());
        topics.push(self.availability_topic.clone());
        topics
    }
}

fn cardinal(degrees: f64) -> &'static str {
    const DIRS: [&str; 16] = [
        "N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE", "S", "SSW", "SW", "WSW", "W", "WNW",
        "NW", "NNW",
    ];
    // rem_euclid(360.0) keeps the value in [0.0, 360.0), so the cast can't lose a sign
    #[expect(clippy::cast_sign_loss)]
    let idx = ((degrees.rem_euclid(360.0) / 22.5) + 0.5).floor() as usize % 16;
    DIRS.get(idx).copied().unwrap_or("N")
}

async fn fetch_observation(http: &reqwest::Client, cfg: &Config) -> Result<Observation> {
    let resp = http
        .get(OBSERVATIONS_URL)
        .query(&[
            ("stationId", cfg.args.station_id.as_str()),
            ("format", "json"),
            ("units", cfg.args.units.api_code()),
            ("apiKey", cfg.args.api_key.as_str()),
        ])
        .send()
        .await
        .context("request to api.weather.com failed")?;
    if resp.status() == reqwest::StatusCode::NO_CONTENT {
        bail!("station has no recent observation (HTTP 204)");
    }
    if !resp.status().is_success() {
        bail!("api.weather.com returned HTTP {}", resp.status());
    }
    let body: ApiResponse = resp.json().await.context("failed to parse API response")?;
    body.observations
        .into_iter()
        .next()
        .context("API response contained no observations")
}

fn mqtt_options(cfg: &Config, with_will: bool) -> MqttOptions {
    let client_id = format!("wu-scraper-{}", cfg.station_slug);
    let mut opts = MqttOptions::new(client_id, &cfg.args.mqtt_host, cfg.args.mqtt_port);
    opts.set_keep_alive(Duration::from_secs(30));
    if let Some(user) = &cfg.args.mqtt_username {
        opts.set_credentials(user, cfg.args.mqtt_password.as_deref().unwrap_or(""));
    }
    if with_will {
        opts.set_last_will(LastWill::new(
            &cfg.availability_topic,
            "offline",
            QoS::AtLeastOnce,
            true,
        ));
    }
    opts
}

/// Publish availability, (re)subscribe to the HA status topic, and publish
/// all discovery configs. Called on every (re)connect and whenever Home
/// Assistant announces it came back online.
async fn announce(client: &AsyncClient, cfg: &Config) -> Result<()> {
    client
        .publish(&cfg.availability_topic, QoS::AtLeastOnce, true, "online")
        .await?;
    client
        .subscribe(&cfg.ha_status_topic, QoS::AtLeastOnce)
        .await?;
    for def in sensor_defs(cfg.args.units) {
        client
            .publish(
                cfg.discovery_topic(def.key),
                QoS::AtLeastOnce,
                true,
                cfg.discovery_payload(&def).to_string(),
            )
            .await?;
    }
    Ok(())
}

async fn mqtt_event_task(mut eventloop: rumqttc::EventLoop, client: AsyncClient, cfg: Arc<Config>) {
    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                println!(
                    "connected to MQTT broker at {}:{}",
                    cfg.args.mqtt_host, cfg.args.mqtt_port
                );
                if let Err(e) = announce(&client, &cfg).await {
                    eprintln!("failed to publish discovery: {e:#}");
                }
            }
            Ok(Event::Incoming(Incoming::Publish(p))) => {
                if p.topic == cfg.ha_status_topic && p.payload.as_ref() == b"online" {
                    println!("Home Assistant restarted; re-publishing discovery");
                    if let Err(e) = announce(&client, &cfg).await {
                        eprintln!("failed to re-publish discovery: {e:#}");
                    }
                }
            }
            Ok(_) => {}
            Err(e) => {
                eprintln!("MQTT connection error: {e}; retrying in 5s");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
}

fn summary(state: &Value) -> String {
    let fmt = |key: &str| match &state[key] {
        Value::Null => "?".to_owned(),
        v => v.to_string(),
    };
    format!(
        "temp={} hum={} dewpt={} wind={} gust={} dir={} ({}) pres={}",
        fmt("temperature"),
        fmt("humidity"),
        fmt("dewpoint"),
        fmt("wind_speed"),
        fmt("wind_gust"),
        fmt("wind_direction"),
        state["wind_direction_cardinal"].as_str().unwrap_or("?"),
        fmt("pressure"),
    )
}

async fn dry_run(cfg: &Config) -> Result<()> {
    let http = http_client()?;
    let obs = fetch_observation(&http, cfg).await?;
    println!("--- discovery messages (retained) ---");
    for def in sensor_defs(cfg.args.units) {
        println!("{}", cfg.discovery_topic(def.key));
        println!("  {}", cfg.discovery_payload(&def));
    }
    println!("--- availability (retained) ---");
    println!("{}\n  online", cfg.availability_topic);
    println!("--- state (retained) ---");
    println!("{}", cfg.state_topic);
    println!(
        "  {}",
        serde_json::to_string_pretty(&cfg.state_payload(&obs))?
    );
    Ok(())
}

/// Publish empty retained payloads to every topic we own, deleting them from
/// the broker and removing the device from Home Assistant.
async fn clear_retained(cfg: &Config) -> Result<()> {
    let (client, mut eventloop) = AsyncClient::new(mqtt_options(cfg, false), 64);
    let topics = cfg.all_retained_topics();
    let mut pending = topics.len();
    let work = async {
        loop {
            match eventloop.poll().await? {
                Event::Incoming(Incoming::ConnAck(_)) => {
                    for topic in &topics {
                        println!("clearing {topic}");
                        client.publish(topic, QoS::AtLeastOnce, true, "").await?;
                    }
                }
                Event::Incoming(Incoming::PubAck(_)) => {
                    pending = pending.saturating_sub(1);
                    if pending == 0 {
                        client.disconnect().await?;
                    }
                }
                Event::Outgoing(Outgoing::Disconnect) => return anyhow::Ok(()),
                _ => {}
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), work)
        .await
        .context("timed out talking to MQTT broker")??;
    println!("cleared {} retained topics", topics.len());
    Ok(())
}

fn http_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .user_agent(concat!("wunderground-scraper/", env!("CARGO_PKG_VERSION")))
        .build()
        .context("failed to build HTTP client")
}

async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
}

async fn run_service(cfg: Arc<Config>) -> Result<()> {
    let (client, eventloop) = AsyncClient::new(mqtt_options(&cfg, true), 64);
    tokio::spawn(mqtt_event_task(eventloop, client.clone(), cfg.clone()));

    let http = http_client()?;
    let mut interval = tokio::time::interval(Duration::from_secs(cfg.args.interval));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    println!(
        "publishing {} every {}s to {}",
        cfg.args.station_id, cfg.args.interval, cfg.state_topic
    );

    loop {
        tokio::select! {
            _ = interval.tick() => {
                match fetch_observation(&http, &cfg).await {
                    Ok(obs) => {
                        let state = cfg.state_payload(&obs);
                        println!(
                            "{} {}",
                            obs.obs_time_utc.as_deref().unwrap_or("(no obs time)"),
                            summary(&state)
                        );
                        if let Err(e) = client
                            .publish(&cfg.state_topic, QoS::AtLeastOnce, true, state.to_string())
                            .await
                        {
                            eprintln!("failed to queue MQTT publish: {e}");
                        }
                    }
                    Err(e) => eprintln!("fetch failed: {e:#}"),
                }
            }
            () = shutdown_signal() => {
                println!("shutting down");
                // Cleanly mark the device offline; the LWT only covers crashes.
                let _ = client
                    .publish(&cfg.availability_topic, QoS::AtLeastOnce, true, "offline")
                    .await;
                tokio::time::sleep(Duration::from_millis(500)).await;
                let _ = client.disconnect().await;
                return Ok(());
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cfg = Arc::new(Config::new(Args::parse()));
    if cfg.args.dry_run {
        return dry_run(&cfg).await;
    }
    if cfg.args.clear_retained {
        return clear_retained(&cfg).await;
    }
    run_service(cfg).await
}
