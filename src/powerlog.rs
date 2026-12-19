// A standalone MQTT to InfluxDB power logger.
//
// * Zigbee2MQTT: `<base>/<friendly_name>` JSON state topics, plus
//   `<base>/bridge/devices` for the room of every device.
// * Tasmota: `<prefix>/stat/<topic>/RESULT`, `<prefix>/stat/<topic>/<key>`,
//   `<prefix>/tele/<topic>/SENSOR`, `<prefix>/tele/<topic>/STATE`, and the
//   discovery message that tells us a custom `FullTopic`.
// * mbmd: `<base_topic>/<device>/<measurement>`, where a measurement may carry
//   a second segment (`Power/L1`, `Sum/T1`).
//
// The write rate is the update rate of the devices. A device that publishes
// every second produces one point per second; a device that publishes every
// minute produces one point per minute. The points are only batched for the
// HTTP request to InfluxDB, they are never sampled or averaged.
//
// Schema:
//
// * measurement: the normalized quantity, e.g. `power`, `energy`, `voltage`,
//   `current`, `temperature`, `energy_total`
// * field: `value`
// * tags: `source`, `device`, `unit`, and as applicable `room`, `phase`,
//   `tariff`, `string`, `channel`, `instance`, `retained`
// * timestamp: the time the MQTT message arrived
//
// Retained messages are written as well and carry `retained=true`, so a
// restart of the logger does not look like a fresh measurement of a device
// that has not published for a day.

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use clap::Parser;
use reqwest::Client as HttpClient;
use rumqttc::{AsyncClient, Event, EventLoop, Incoming, MqttOptions, QoS};
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio::sync::mpsc;
use tracing_subscriber::EnvFilter;

/// How many points may wait for the InfluxDB writer before the MQTT event loop
/// is held back. The queue is deliberately large: a busy Zigbee network can
/// produce a few thousand points in a burst.
const QUEUE_CAPACITY: usize = 50_000;

/// How long a single InfluxDB request may take.
const INFLUX_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Parser)]
#[command(
    name = "powerlog",
    about = "Log the power readings of Majel's MQTT integrations to InfluxDB"
)]
struct Args {
    /// The MQTT broker.
    #[arg(long, env = "MQTT_HOST", default_value = "127.0.0.1")]
    mqtt_host: String,

    /// The MQTT port.
    #[arg(long, env = "MQTT_PORT", default_value_t = 1883)]
    mqtt_port: u16,

    /// The MQTT user name.
    #[arg(long, env = "MQTT_USERNAME")]
    mqtt_username: Option<String>,

    /// The MQTT password.
    #[arg(long, env = "MQTT_PASSWORD")]
    mqtt_password: Option<String>,

    /// The prefix of the MQTT client id. The process id is appended.
    #[arg(long, env = "MQTT_CLIENT_ID", default_value = "powerlog")]
    mqtt_client_id: String,

    /// The MQTT packet limit. Zigbee2MQTT sends its whole device list in one
    /// message, so the default is the same 8 MiB Majel uses.
    #[arg(
        long,
        env = "MQTT_MAX_PACKET_SIZE",
        default_value_t = 8 * 1024 * 1024
    )]
    mqtt_max_packet_size: usize,

    /// The Zigbee2MQTT base topic.
    #[arg(long, env = "ZIGBEE2MQTT_BASE_TOPIC", default_value = "zigbee2mqtt")]
    zigbee2mqtt_base_topic: String,

    /// The Tasmota topic prefix.
    #[arg(long, env = "TASMOTA_PREFIX", default_value = "tasmota")]
    tasmota_prefix: String,

    /// The mbmd base topic. Use a nested root such as `mbmd/garage` when
    /// several mbmd installations publish to the same broker.
    #[arg(long, env = "MBMD_BASE_TOPIC", default_value = "mbmd")]
    mbmd_base_topic: String,

    /// The InfluxDB v2 URL, e.g. `http://127.0.0.1:8086`.
    #[arg(long, env = "INFLUX_URL")]
    influx_url: Option<String>,

    /// The InfluxDB organization.
    #[arg(long, env = "INFLUX_ORG")]
    influx_org: Option<String>,

    /// The InfluxDB bucket.
    #[arg(long, env = "INFLUX_BUCKET")]
    influx_bucket: Option<String>,

    /// The InfluxDB API token.
    #[arg(long, env = "INFLUX_TOKEN")]
    influx_token: Option<String>,

    /// How many points are sent in one InfluxDB request.
    #[arg(long, env = "INFLUX_BATCH_SIZE", default_value_t = 5_000)]
    influx_batch_size: usize,

    /// How long to wait before a partial batch is sent, in milliseconds.
    #[arg(long, env = "INFLUX_FLUSH_MS", default_value_t = 1_000)]
    influx_flush_ms: u64,

    /// Print the line protocol instead of writing it. No InfluxDB settings are
    /// needed in this mode.
    #[arg(long, env = "POWERLOG_DRY_RUN", default_value_t = false)]
    dry_run: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    validate_topics(&args)?;

    let writer = InfluxWriter::from_args(&args)?;
    let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
    let writer_task = tokio::spawn(run_writer(
        rx,
        writer,
        args.influx_batch_size.max(1),
        Duration::from_millis(args.influx_flush_ms.max(100)),
    ));

    let logger = Logger::new(&args, tx).await?;
    let result = tokio::select! {
        result = logger.run() => result,
        _ = tokio::signal::ctrl_c() => {
            tracing::info!("stopping");
            Ok(())
        }
    };
    writer_task.abort();
    result
}

fn validate_topics(args: &Args) -> Result<()> {
    for (name, topic) in [
        ("ZIGBEE2MQTT_BASE_TOPIC", &args.zigbee2mqtt_base_topic),
        ("TASMOTA_PREFIX", &args.tasmota_prefix),
        ("MBMD_BASE_TOPIC", &args.mbmd_base_topic),
    ] {
        if trim_topic(topic).is_empty() {
            return Err(anyhow!("{name} must not be empty"));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// InfluxDB
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct InfluxWriter {
    client: HttpClient,
    url: String,
    org: String,
    bucket: String,
    token: String,
    dry_run: bool,
}

impl InfluxWriter {
    fn from_args(args: &Args) -> Result<Self> {
        let client = HttpClient::builder()
            .timeout(INFLUX_TIMEOUT)
            .build()
            .context("could not build the HTTP client")?;

        if args.dry_run {
            return Ok(InfluxWriter {
                client,
                url: String::new(),
                org: String::new(),
                bucket: String::new(),
                token: String::new(),
                dry_run: true,
            });
        }

        let url = required(&args.influx_url, "INFLUX_URL")?;
        let org = required(&args.influx_org, "INFLUX_ORG")?;
        let bucket = required(&args.influx_bucket, "INFLUX_BUCKET")?;
        let token = required(&args.influx_token, "INFLUX_TOKEN")?;

        Ok(InfluxWriter {
            client,
            url: format!("{}/api/v2/write", url.trim_end_matches('/')),
            org,
            bucket,
            token,
            dry_run: false,
        })
    }

    async fn write(&self, body: &str) -> Result<()> {
        if self.dry_run {
            println!("{body}");
            return Ok(());
        }

        let response = self
            .client
            .post(&self.url)
            .query(&[
                ("org", self.org.as_str()),
                ("bucket", self.bucket.as_str()),
                ("precision", "ns"),
            ])
            .header("Authorization", format!("Token {}", self.token))
            .header("Content-Type", "text/plain; charset=utf-8")
            .body(body.to_string())
            .send()
            .await
            .context("could not reach InfluxDB")?;

        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(anyhow!("InfluxDB returned {status}: {text}"));
        }
        Ok(())
    }
}

fn required(value: &Option<String>, name: &str) -> Result<String> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| anyhow!("{name} is not set"))
}

/// One InfluxDB point with exactly one numeric field.
#[derive(Debug, Clone)]
struct Point {
    measurement: String,
    tags: BTreeMap<String, String>,
    value: f64,
    timestamp_ns: i64,
}

impl Point {
    fn new(measurement: impl Into<String>, value: f64, timestamp_ns: i64) -> Self {
        Point {
            measurement: measurement.into(),
            tags: BTreeMap::new(),
            value,
            timestamp_ns,
        }
    }

    fn tag(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let value = value.into();
        if !value.trim().is_empty() {
            self.tags.insert(key.into(), value);
        }
        self
    }

    fn line(&self) -> String {
        let mut line = escape_measurement(&self.measurement);
        for (key, value) in &self.tags {
            line.push(',');
            line.push_str(&escape_tag(key));
            line.push('=');
            line.push_str(&escape_tag(value));
        }
        line.push_str(" value=");
        line.push_str(&format_field(self.value));
        line.push(' ');
        line.push_str(&self.timestamp_ns.to_string());
        line
    }
}

fn escape_measurement(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for character in input.chars() {
        match character {
            ',' | ' ' | '\\' => {
                out.push('\\');
                out.push(character);
            }
            '\n' | '\r' => out.push(' '),
            other => out.push(other),
        }
    }
    out
}

fn escape_tag(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for character in input.chars() {
        match character {
            ',' | '=' | ' ' | '\\' => {
                out.push('\\');
                out.push(character);
            }
            '\n' | '\r' => out.push(' '),
            other => out.push(other),
        }
    }
    out
}

fn format_field(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        value.to_string()
    }
}

/// Receive points and write them in batches.
async fn run_writer(
    mut receiver: mpsc::Receiver<Point>,
    writer: InfluxWriter,
    batch_size: usize,
    flush_every: Duration,
) {
    let mut batch: Vec<Point> = Vec::with_capacity(batch_size);
    let mut ticker = tokio::time::interval(flush_every);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            point = receiver.recv() => {
                match point {
                    Some(point) => {
                        batch.push(point);
                        if batch.len() >= batch_size {
                            flush(&writer, &mut batch).await;
                        }
                    }
                    None => {
                        flush(&writer, &mut batch).await;
                        break;
                    }
                }
            }
            _ = ticker.tick() => {
                if !batch.is_empty() {
                    flush(&writer, &mut batch).await;
                }
            }
        }
    }
}

/// Write a batch, retrying until InfluxDB accepts it.
///
/// The batch is kept in memory while the write is failing, so a short outage
/// of InfluxDB does not lose the readings. If InfluxDB stays unreachable, the
/// queue fills up and the MQTT event loop waits, which is the backpressure we
/// want in a logger.
async fn flush(writer: &InfluxWriter, batch: &mut Vec<Point>) {
    if batch.is_empty() {
        return;
    }

    let count = batch.len();
    let body = batch.iter().map(Point::line).collect::<Vec<_>>().join("\n");
    batch.clear();

    let mut delay = Duration::from_secs(1);
    loop {
        match writer.write(&body).await {
            Ok(()) => {
                tracing::debug!(points = count, "wrote a batch to InfluxDB");
                return;
            }
            Err(error) => {
                tracing::warn!(
                    points = count,
                    retry_in_secs = delay.as_secs(),
                    %error,
                    "the InfluxDB write failed; retrying"
                );
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(30));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// MQTT
// ---------------------------------------------------------------------------

struct Logger {
    client: AsyncClient,
    eventloop: EventLoop,
    tx: mpsc::Sender<Point>,

    z2m_prefix: String,
    z2m_bridge_prefix: String,
    z2m_bridge_devices: String,
    z2m_rooms: HashMap<String, String>,

    tasmota_base: String,
    tasmota_discovery_prefix: String,
    tasmota: HashMap<String, TasmotaMeta>,
    tasmota_roots: BTreeMap<String, String>,

    mbmd_prefix: String,
}

impl Logger {
    async fn new(args: &Args, tx: mpsc::Sender<Point>) -> Result<Self> {
        let client_id = format!("{}-{}", args.mqtt_client_id, std::process::id());
        let mut options = MqttOptions::new(client_id, args.mqtt_host.clone(), args.mqtt_port);
        options.set_keep_alive(Duration::from_secs(30));
        options.set_clean_session(true);
        let packet_size = args.mqtt_max_packet_size.max(1024);
        options.set_max_packet_size(packet_size, packet_size);
        if let (Some(user), Some(password)) = (
            non_empty(&args.mqtt_username),
            non_empty(&args.mqtt_password),
        ) {
            options.set_credentials(user, password);
        }

        let (client, eventloop) = AsyncClient::new(options, 100);

        let z2m_base = trim_topic(&args.zigbee2mqtt_base_topic).to_string();
        let tasmota_base = trim_topic(&args.tasmota_prefix).to_string();
        let mbmd_base = trim_topic(&args.mbmd_base_topic).to_string();

        Ok(Logger {
            client,
            eventloop,
            tx,
            z2m_prefix: format!("{z2m_base}/"),
            z2m_bridge_prefix: format!("{z2m_base}/bridge/"),
            z2m_bridge_devices: format!("{z2m_base}/bridge/devices"),
            z2m_rooms: HashMap::new(),
            tasmota_base: tasmota_base.clone(),
            tasmota_discovery_prefix: format!("{tasmota_base}/discovery/"),
            tasmota: HashMap::new(),
            tasmota_roots: BTreeMap::new(),
            mbmd_prefix: format!("{mbmd_base}/"),
        })
    }

    async fn run(mut self) -> Result<()> {
        loop {
            match self.eventloop.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    tracing::info!("connected to the MQTT broker");
                    self.subscribe_all().await;
                }
                Ok(Event::Incoming(Incoming::Publish(publish))) => {
                    self.handle_publish(&publish.topic, &publish.payload, publish.retain)
                        .await;
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error, "the MQTT connection failed; retrying in one second");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    async fn subscribe_all(&self) {
        for filter in [
            format!("{}/#", self.tasmota_base),
            format!("{}/#", trim_topic(&self.z2m_prefix)),
            format!("{}/#", trim_topic(&self.mbmd_prefix)),
        ] {
            if let Err(error) = self
                .client
                .subscribe(filter.clone(), QoS::AtLeastOnce)
                .await
            {
                tracing::warn!(filter, %error, "could not subscribe");
            }
        }

        // A Tasmota device with its own FullTopic publishes outside the
        // standard prefix. The roots come from its discovery message.
        for root in self.tasmota_roots.keys() {
            let filter = format!("{root}#");
            if let Err(error) = self
                .client
                .subscribe(filter.clone(), QoS::AtLeastOnce)
                .await
            {
                tracing::warn!(filter, %error, "could not subscribe to a Tasmota device");
            }
        }
    }

    async fn subscribe_root(&self, root: &str) {
        let filter = format!("{root}#");
        if let Err(error) = self
            .client
            .subscribe(filter.clone(), QoS::AtLeastOnce)
            .await
        {
            tracing::warn!(filter, %error, "could not subscribe to a Tasmota device");
        }
    }

    async fn handle_publish(&mut self, topic: &str, payload: &[u8], retained: bool) {
        let timestamp_ns = now_ns();

        if topic == self.z2m_bridge_devices {
            self.load_z2m_devices(payload);
            return;
        }
        if topic.starts_with(&self.z2m_bridge_prefix) {
            return;
        }
        if let Some(device) = topic.strip_prefix(&self.z2m_prefix) {
            if device.is_empty()
                || device.ends_with("/set")
                || device.ends_with("/get")
                || device.ends_with("/availability")
            {
                return;
            }
            let room = self.z2m_rooms.get(device).map(String::as_str);
            let points = z2m_points(device, room, payload, retained, timestamp_ns);
            self.send(points).await;
            return;
        }

        if let Some(rest) = topic.strip_prefix(&self.tasmota_discovery_prefix) {
            if rest.ends_with("/config") {
                if let Some(meta) = tasmota_discovery_meta(payload) {
                    self.register_tasmota(meta).await;
                }
            }
            return;
        }
        if let Some((device, key)) = self.tasmota_device_and_key(topic) {
            let room = self
                .tasmota
                .get(&device)
                .and_then(|meta| meta.room.as_deref());
            let points = tasmota_points(&device, room, &key, payload, retained, timestamp_ns);
            self.send(points).await;
            return;
        }

        if let Some(rest) = topic.strip_prefix(&self.mbmd_prefix) {
            let points = mbmd_points(rest, payload, retained, timestamp_ns);
            self.send(points).await;
        }
    }

    async fn send(&self, points: Vec<Point>) {
        for point in points {
            if let Err(error) = self.tx.send(point).await {
                tracing::warn!(%error, "the InfluxDB writer is gone; dropping the point");
                break;
            }
        }
    }

    fn load_z2m_devices(&mut self, payload: &[u8]) {
        match serde_json::from_slice::<Vec<Z2mDeviceDefinition>>(payload) {
            Ok(definitions) => {
                let mut rooms = HashMap::new();
                for definition in definitions {
                    let name = definition.friendly_name.trim();
                    if name.is_empty() {
                        continue;
                    }
                    if let Some(room) = z2m_room(&definition) {
                        rooms.insert(name.to_string(), room);
                    }
                }
                tracing::info!(devices = rooms.len(), "loaded the Zigbee2MQTT devices");
                self.z2m_rooms = rooms;
            }
            Err(error) => {
                tracing::warn!(%error, "could not parse the Zigbee2MQTT device list");
            }
        }
    }

    async fn register_tasmota(&mut self, meta: TasmotaMeta) {
        let topic = meta.topic.clone();
        let roots = [meta.stat_root.clone(), meta.tele_root.clone()];
        self.tasmota.insert(topic.clone(), meta);

        for root in roots {
            if root.is_empty() || self.tasmota_roots.contains_key(&root) {
                continue;
            }
            self.tasmota_roots.insert(root.clone(), topic.clone());
            self.subscribe_root(&root).await;
        }
    }

    /// The device and the key of a Tasmota topic.
    ///
    /// The roots from the discovery message win, because they also cover a
    /// custom `FullTopic`. The standard `/stat/` and `/tele/` shape is the
    /// fallback for a device whose discovery message has not arrived yet.
    fn tasmota_device_and_key(&self, topic: &str) -> Option<(String, String)> {
        let mut best: Option<(&str, &str)> = None;
        for (root, device) in &self.tasmota_roots {
            if topic.starts_with(root.as_str())
                && best.is_none_or(|(best_root, _)| root.len() > best_root.len())
            {
                best = Some((root.as_str(), device.as_str()));
            }
        }
        if let Some((root, device)) = best {
            let key = &topic[root.len()..];
            if key.is_empty() {
                return None;
            }
            return Some((device.to_string(), key.to_string()));
        }

        split_tasmota_standard(topic).map(|(device, key)| (device.to_string(), key.to_string()))
    }
}

fn non_empty(value: &Option<String>) -> Option<String> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn trim_topic(topic: &str) -> &str {
    topic.trim().trim_end_matches('/')
}

// ---------------------------------------------------------------------------
// A reading
// ---------------------------------------------------------------------------

struct Reading {
    measurement: &'static str,
    unit: Option<&'static str>,
    value: f64,
    phase: Option<&'static str>,
    tariff: Option<&'static str>,
    string: Option<&'static str>,
    channel: Option<String>,
}

fn push_reading(
    points: &mut Vec<Point>,
    source: &str,
    device: &str,
    room: Option<&str>,
    reading: Reading,
    retained: bool,
    timestamp_ns: i64,
) {
    let device = device.trim();
    if device.is_empty() || !reading.value.is_finite() {
        return;
    }

    let mut point = Point::new(reading.measurement, reading.value, timestamp_ns)
        .tag("source", source)
        .tag("device", device);
    if let Some(unit) = reading.unit {
        point = point.tag("unit", unit);
    }
    if let Some(room) = room {
        point = point.tag("room", room.trim());
    }
    if let Some(phase) = reading.phase {
        point = point.tag("phase", phase);
    }
    if let Some(tariff) = reading.tariff {
        point = point.tag("tariff", tariff);
    }
    if let Some(string) = reading.string {
        point = point.tag("string", string);
    }
    if let Some(channel) = reading.channel {
        point = point.tag("channel", channel);
    }
    if retained {
        point = point.tag("retained", "true");
    }
    points.push(point);
}

// ---------------------------------------------------------------------------
// Zigbee2MQTT
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct Z2mDeviceDefinition {
    friendly_name: String,
    #[serde(default)]
    description: Option<String>,
}

fn z2m_room(definition: &Z2mDeviceDefinition) -> Option<String> {
    if let Some(description) = definition
        .description
        .as_deref()
        .map(str::trim)
        .filter(|description| !description.is_empty())
    {
        return room_from_location(description);
    }

    // Zigbee2MQTT structures a friendly name as "room/device".
    definition
        .friendly_name
        .split_once('/')
        .map(|(room, _)| room.trim().to_string())
        .filter(|room| !room.is_empty())
}

fn z2m_points(
    device: &str,
    room: Option<&str>,
    payload: &[u8],
    retained: bool,
    timestamp_ns: i64,
) -> Vec<Point> {
    let Ok(value) = serde_json::from_slice::<Value>(payload) else {
        tracing::warn!(device, "the Zigbee2MQTT state is not JSON");
        return Vec::new();
    };
    let Some(object) = value.as_object() else {
        return Vec::new();
    };

    let mut numbers = BTreeMap::new();
    flatten_numbers(object, "", &mut numbers);

    let mut points = Vec::new();
    for (name, value) in numbers {
        if let Some(reading) = z2m_reading(&name, value) {
            push_reading(
                &mut points,
                "zigbee2mqtt",
                device,
                room,
                reading,
                retained,
                timestamp_ns,
            );
        }
    }
    points
}

fn z2m_reading(name: &str, value: f64) -> Option<Reading> {
    let (base, phase, tariff) = split_phase_or_tariff(name);
    let (measurement, unit) = match base {
        "power" => ("power", Some("W")),
        "apparent_power" => ("apparent_power", Some("VA")),
        "reactive_power" => ("reactive_power", Some("var")),
        "energy" => ("energy", Some("kWh")),
        "voltage" => ("voltage", Some("V")),
        "current" => ("current", Some("A")),
        "power_factor" => ("power_factor", None),
        "frequency" => ("frequency", Some("Hz")),
        "temperature" => ("temperature", Some("°C")),
        "humidity" => ("humidity", Some("%")),
        "moisture" => ("moisture", Some("%")),
        "pressure" => ("pressure", Some("hPa")),
        "illuminance" => ("illuminance", Some("lx")),
        "battery" => ("battery", Some("%")),
        _ => return None,
    };

    Some(Reading {
        measurement,
        unit,
        value,
        phase,
        tariff,
        string: None,
        channel: None,
    })
}

fn split_phase_or_tariff(name: &str) -> (&str, Option<&'static str>, Option<&'static str>) {
    for (suffix, phase) in [("_l1", "L1"), ("_l2", "L2"), ("_l3", "L3")] {
        if let Some(base) = name.strip_suffix(suffix) {
            return (base, Some(phase), None);
        }
    }
    for (suffix, tariff) in [("_t1", "T1"), ("_t2", "T2")] {
        if let Some(base) = name.strip_suffix(suffix) {
            return (base, None, Some(tariff));
        }
    }
    (name, None, None)
}

// ---------------------------------------------------------------------------
// Tasmota
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
struct TasmotaMeta {
    topic: String,
    #[allow(dead_code)]
    name: String,
    room: Option<String>,
    full_topic: String,
    topic_prefixes: Vec<String>,
    stat_root: String,
    tele_root: String,
}

fn tasmota_discovery_meta(payload: &[u8]) -> Option<TasmotaMeta> {
    let value: Value = serde_json::from_slice(payload).ok()?;
    let object = value.as_object()?;
    // Tasmota 13 uses short keys, newer versions use long ones.
    let topic = string_of(object, &["t", "topic"])?;
    let friendly_names = strings_of(object, &["fn", "friendly_name"]);
    let name = string_of(object, &["dn", "device"])
        .or_else(|| {
            friendly_names
                .iter()
                .find(|name| !name.trim().is_empty())
                .cloned()
        })
        .unwrap_or_else(|| topic.clone());
    let room = friendly_names
        .first()
        .and_then(|friendly_name| room_from_location(friendly_name));

    let mut meta = TasmotaMeta {
        topic,
        name,
        room,
        full_topic: string_of(object, &["ft"]).unwrap_or_default(),
        topic_prefixes: strings_of(object, &["tp"]),
        stat_root: String::new(),
        tele_root: String::new(),
    };
    meta.stat_root = tasmota_root(&meta, 1);
    meta.tele_root = tasmota_root(&meta, 2);
    Some(meta)
}

fn tasmota_root(meta: &TasmotaMeta, kind: usize) -> String {
    const DEFAULT_PREFIXES: [&str; 3] = ["cmnd", "stat", "tele"];
    let prefix = meta
        .topic_prefixes
        .get(kind)
        .map(String::as_str)
        .unwrap_or(DEFAULT_PREFIXES[kind]);
    let pattern = if meta.full_topic.is_empty() {
        "%prefix%/%topic%/"
    } else {
        meta.full_topic.as_str()
    };
    let mut root = pattern
        .replace("%prefix%", prefix)
        .replace("%topic%", &meta.topic);
    if !root.ends_with('/') {
        root.push('/');
    }
    root
}

fn split_tasmota_standard(topic: &str) -> Option<(&str, &str)> {
    for marker in ["/stat/", "/tele/"] {
        if let Some((_, rest)) = topic.split_once(marker) {
            let (device, key) = rest.split_once('/')?;
            return Some((device, key));
        }
    }
    None
}

fn tasmota_points(
    device: &str,
    room: Option<&str>,
    key: &str,
    payload: &[u8],
    retained: bool,
    timestamp_ns: i64,
) -> Vec<Point> {
    if key == "LWT" || key.starts_with("INFO") {
        return Vec::new();
    }

    let mut numbers = BTreeMap::new();
    if key == "RESULT" || key == "SENSOR" || key == "STATE" {
        if let Ok(value) = serde_json::from_slice::<Value>(payload) {
            if let Some(object) = value.as_object() {
                flatten_numbers(object, "", &mut numbers);
            }
        }
    } else {
        let value = value_of(payload);
        match &value {
            Value::Object(object) => flatten_numbers(object, "", &mut numbers),
            other => {
                if let Some(number) = as_number(other) {
                    numbers.insert(key.to_string(), number);
                }
            }
        }
    }

    let mut points = Vec::new();
    for (name, value) in numbers {
        if let Some(reading) = tasmota_reading(&name, value) {
            push_reading(
                &mut points,
                "tasmota",
                device,
                room,
                reading,
                retained,
                timestamp_ns,
            );
        }
    }
    points
}

fn tasmota_reading(key: &str, value: f64) -> Option<Reading> {
    let (base, channel) = split_trailing_digits(key);
    let (measurement, unit) = match base {
        "Power" => ("power", Some("W")),
        "ApparentPower" => ("apparent_power", Some("VA")),
        "ReactivePower" => ("reactive_power", Some("var")),
        "Voltage" => ("voltage", Some("V")),
        "Current" => ("current", Some("A")),
        "PowerFactor" | "Factor" => ("power_factor", Some("%")),
        "Frequency" => ("frequency", Some("Hz")),
        "Temperature" => ("temperature", Some("°C")),
        "Humidity" => ("humidity", Some("%")),
        "Pressure" => ("pressure", Some("hPa")),
        "DewPoint" => ("dew_point", Some("°C")),
        "SeaPressure" => ("sea_pressure", Some("hPa")),
        "BatteryPercent" => ("battery", Some("%")),
        "Dimmer" => ("brightness", Some("%")),
        // Tasmota's ENERGY object: Total, Today, Yesterday and Month are kWh.
        "Today" => ("energy_today", Some("kWh")),
        "Yesterday" => ("energy_yesterday", Some("kWh")),
        "Month" => ("energy_month", Some("kWh")),
        "Total" => ("energy_total", Some("kWh")),
        // The older standalone Energy counter is in Wh.
        "Energy" => ("energy", Some("Wh")),
        _ => return None,
    };

    Some(Reading {
        measurement,
        unit,
        value,
        phase: None,
        tariff: None,
        string: None,
        channel: (channel > 1).then(|| channel.to_string()),
    })
}

fn split_trailing_digits(key: &str) -> (&str, u32) {
    let digits: String = key
        .chars()
        .rev()
        .take_while(|character| character.is_ascii_digit())
        .collect();
    if digits.is_empty() {
        return (key, 1);
    }
    let base = &key[..key.len() - digits.len()];
    let channel = digits
        .chars()
        .rev()
        .collect::<String>()
        .parse()
        .unwrap_or(1);
    (base, channel)
}

// ---------------------------------------------------------------------------
// mbmd
// ---------------------------------------------------------------------------

struct MbmdReading {
    measurement: &'static str,
    unit: Option<&'static str>,
    phase: Option<&'static str>,
    tariff: Option<&'static str>,
    string: Option<&'static str>,
}

fn mbmd_points(rest: &str, payload: &[u8], retained: bool, timestamp_ns: i64) -> Vec<Point> {
    if rest == "status" || rest.ends_with("/status") {
        return Vec::new();
    }

    let Some((device, reading)) = split_mbmd_reading(rest) else {
        return Vec::new();
    };
    let Some(value) = parse_number(payload) else {
        return Vec::new();
    };
    if device.trim().is_empty() {
        return Vec::new();
    }

    let mut points = Vec::new();
    let mut point = Point::new(reading.measurement, value, timestamp_ns)
        .tag("source", "mbmd")
        .tag("device", device.trim());
    if let Some(unit) = reading.unit {
        point = point.tag("unit", unit);
    }
    if let Some((instance, _)) = device.split_once('/') {
        point = point.tag("instance", instance.trim());
    }
    if let Some(phase) = reading.phase {
        point = point.tag("phase", phase);
    }
    if let Some(tariff) = reading.tariff {
        point = point.tag("tariff", tariff);
    }
    if let Some(string) = reading.string {
        point = point.tag("string", string);
    }
    if retained {
        point = point.tag("retained", "true");
    }
    points.push(point);
    points
}

/// Split `<device>/<measurement>` or `<device>/<measurement>/<suffix>`.
///
/// The measurement may be one segment (`Power`) or two (`Power/L1`), and the
/// device key may itself be nested (`garage/meter/Power`). The longest known
/// measurement at the end wins, just like in Majel.
fn split_mbmd_reading(rest: &str) -> Option<(&str, MbmdReading)> {
    let (device, last) = rest.rsplit_once('/')?;

    if let Some((prefix, _)) = device.rsplit_once('/') {
        let measurement = &rest[prefix.len() + 1..];
        if let Some(reading) = mbmd_reading(measurement) {
            return Some((prefix, reading));
        }
    }

    mbmd_reading(last).map(|reading| (device, reading))
}

fn mbmd_reading(measurement: &str) -> Option<MbmdReading> {
    let (base, suffix) = match measurement.split_once('/') {
        Some((base, suffix)) => (base, Some(suffix)),
        None => (measurement, None),
    };
    let (measurement, unit) = mbmd_spec(base)?;

    let (phase, tariff, string) = match suffix {
        None => (None, None, None),
        Some("L1") => (Some("L1"), None, None),
        Some("L2") => (Some("L2"), None, None),
        Some("L3") => (Some("L3"), None, None),
        Some("T1") => (None, Some("T1"), None),
        Some("T2") => (None, Some("T2"), None),
        Some("S1") => (None, None, Some("S1")),
        Some("S2") => (None, None, Some("S2")),
        Some("S3") => (None, None, Some("S3")),
        Some("S4") => (None, None, Some("S4")),
        Some(_) => return None,
    };

    Some(MbmdReading {
        measurement,
        unit,
        phase,
        tariff,
        string,
    })
}

/// The measurements mbmd publishes, in Majel's vocabulary and units.
fn mbmd_spec(base: &str) -> Option<(&'static str, Option<&'static str>)> {
    let spec = match base {
        "Frequency" => ("frequency", Some("Hz")),
        "Current" => ("current", Some("A")),
        "Voltage" => ("voltage", Some("V")),
        "VoltageL_N_avg" => ("voltage_ln_average", Some("V")),
        "VoltageL_L_avg" => ("voltage_ll_average", Some("V")),
        "Power" => ("power", Some("W")),
        "ImportPower" => ("import_power", Some("W")),
        "ExportPower" => ("export_power", Some("W")),
        "ReactivePower" => ("reactive_power", Some("var")),
        "ApparentPower" => ("apparent_power", Some("VA")),
        "Cosphi" => ("power_factor", None),
        "THD" => ("thd", Some("%")),
        "ThreePhase_Vec_A" => ("three_phase_vector_current", Some("%")),
        "Sum" => ("energy", Some("kWh")),
        "Import" => ("energy_import", Some("kWh")),
        "Export" => ("energy_export", Some("kWh")),
        "ReactiveSum" => ("reactive_energy", Some("kvarh")),
        "ReactiveImport" => ("reactive_energy_import", Some("kvarh")),
        "ReactiveExport" => ("reactive_energy_export", Some("kvarh")),
        "DCCurrent" => ("dc_current", Some("A")),
        "DCVoltage" => ("dc_voltage", Some("V")),
        "DCPower" => ("dc_power", Some("W")),
        "DCEnergy" => ("generation", Some("kWh")),
        "HeatSinkTemp" => ("heat_sink_temperature", Some("°C")),
        "CabinetTemp" => ("cabinet_temperature", Some("°C")),
        "ChargeState" => ("battery", Some("%")),
        "BatteryVoltage" => ("battery_voltage", Some("V")),
        "PhaseAngle" => ("phase_angle", Some("°")),
        _ => return None,
    };
    Some(spec)
}

fn parse_number(payload: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(payload).ok()?.trim();
    let value: f64 = text.parse().ok()?;
    value.is_finite().then_some(value)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn room_from_location(location: &str) -> Option<String> {
    let location = location.trim();
    if location.is_empty() {
        return None;
    }

    // A description such as "living room, inside the aquarium cabinet" names
    // the room before the comma. Without a comma the whole string is the room.
    if let Some(index) = location.find([',', ';']) {
        let room = location[..index].trim();
        if !room.is_empty() {
            return Some(room.to_string());
        }
    }
    Some(location.to_string())
}

fn flatten_numbers(object: &Map<String, Value>, prefix: &str, out: &mut BTreeMap<String, f64>) {
    for (key, value) in object {
        let name = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}_{key}")
        };
        match value {
            Value::Object(inner) => flatten_numbers(inner, &name, out),
            other => {
                if let Some(number) = as_number(other) {
                    out.insert(name, number);
                }
            }
        }
    }
}

fn as_number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.trim().parse::<f64>().ok())
        .filter(|number| number.is_finite())
}

fn value_of(payload: &[u8]) -> Value {
    serde_json::from_slice(payload)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(payload).trim().to_string()))
}

fn string_of(object: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    keys.iter()
        .find_map(|key| object.get(*key).and_then(Value::as_str))
        .map(str::to_string)
}

fn strings_of(object: &Map<String, Value>, keys: &[&str]) -> Vec<String> {
    keys.iter()
        .find_map(|key| object.get(*key).and_then(Value::as_array))
        .map(|values| {
            values
                .iter()
                .filter_map(|value| value.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_point_is_line_protocol() {
        let point = Point::new("power", 45.3, 1_700_000_000_000_000_000)
            .tag("source", "zigbee2mqtt")
            .tag("device", "living room/light")
            .tag("unit", "W");
        assert_eq!(
            point.line(),
            "power,device=living\\ room/light,source=zigbee2mqtt,unit=W value=45.3 1700000000000000000"
        );
    }

    #[test]
    fn a_phase_is_a_tag_not_part_of_the_measurement() {
        let reading = z2m_reading("power_l2", 120.0).expect("a power reading");
        assert_eq!(reading.measurement, "power");
        assert_eq!(reading.phase, Some("L2"));
        assert_eq!(reading.unit, Some("W"));
    }

    #[test]
    fn tasmota_energy_units_are_kept_apart() {
        let total = tasmota_reading("Total", 12.5).expect("a total energy reading");
        assert_eq!(total.measurement, "energy_total");
        assert_eq!(total.unit, Some("kWh"));

        let energy = tasmota_reading("Energy", 12500.0).expect("an energy reading");
        assert_eq!(energy.measurement, "energy");
        assert_eq!(energy.unit, Some("Wh"));
    }

    #[test]
    fn a_tasmota_relay_reading_carries_its_channel() {
        let reading = tasmota_reading("Power2", 45.3).expect("a power reading");
        assert_eq!(reading.measurement, "power");
        assert_eq!(reading.channel.as_deref(), Some("2"));
    }

    #[test]
    fn an_mbmd_phase_is_a_tag() {
        let (device, reading) = split_mbmd_reading("orno3p1-1/Power/L1").expect("an mbmd reading");
        assert_eq!(device, "orno3p1-1");
        assert_eq!(reading.measurement, "power");
        assert_eq!(reading.phase, Some("L1"));
    }

    #[test]
    fn a_nested_mbmd_instance_stays_in_the_device() {
        let (device, reading) = split_mbmd_reading("garage/meter/Power").expect("an mbmd reading");
        assert_eq!(device, "garage/meter");
        assert_eq!(reading.measurement, "power");
    }

    #[test]
    fn a_description_names_the_room_before_the_comma() {
        assert_eq!(
            room_from_location("living room, inside the aquarium cabinet").as_deref(),
            Some("living room")
        );
        assert_eq!(
            room_from_location("underneath the kitchen sink").as_deref(),
            Some("underneath the kitchen sink")
        );
    }
}
