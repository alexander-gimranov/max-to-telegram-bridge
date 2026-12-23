//! WinRunner dashboard bus: NDJSON v2 (`log`, `gauge`, `flow`) over iceoryx2 pub/sub.

use std::collections::VecDeque;
use std::env;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender, TrySendError};
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

#[cfg(windows)]
use std::collections::BTreeMap;

#[cfg(windows)]
use winrunner_bus::{
    child_line_topic, iox_child::ChildBus, ChildHostTopic, HostToChild, SlotName,
};

#[cfg(windows)]
#[derive(Clone)]
struct ConfigEnvelope {
    rev: u64,
    values: BTreeMap<String, String>,
}

use serde_json::json;

const QUEUE_CAP: usize = 512;
const LINES_PER_LANE_PER_ITER: usize = 8;
const IOX_PUMP_SLICE: Duration = Duration::from_millis(2);
const WRITER_IDLE_WAIT: Duration = Duration::from_millis(50);
const PUBLISH_RETRY_ATTEMPTS: usize = 5;
const GAUGE_TICK: Duration = Duration::from_secs(5);
const CONFIG_WAIT: Duration = Duration::from_secs(120);
static LAST_APPLIED_REV: AtomicU64 = AtomicU64::new(0);
const ROLLING_SECS: u64 = 60;
const BUS_VERSION: u64 = 2;

/// Worker heartbeat stall threshold (matches `worker_down` in `main.rs`).
/// Event-loop stall uses `STALL_AFTER_SECS` (180s) in the host runtime watchdog.
pub const WORKER_STALL_SECS: u64 = 90;
const STALL_AGE_UNKNOWN: u64 = u64::MAX;

static ENABLED: AtomicBool = AtomicBool::new(false);
static TX_LOG: OnceLock<SyncSender<String>> = OnceLock::new();
static TX_METRICS: OnceLock<SyncSender<String>> = OnceLock::new();
static TX_ACTIVITY: OnceLock<SyncSender<String>> = OnceLock::new();
static DROP_WARN_AT: AtomicU64 = AtomicU64::new(0);
static DROPPED: AtomicU64 = AtomicU64::new(0);

static MSG_TIMES: Mutex<VecDeque<u64>> = Mutex::new(VecDeque::new());
static ERR_TIMES: Mutex<VecDeque<u64>> = Mutex::new(VecDeque::new());

static MAX_EXPECTED: AtomicBool = AtomicBool::new(false);
static MAX_STALL_SECS: AtomicU64 = AtomicU64::new(0);
static TG_STALL_SECS: AtomicU64 = AtomicU64::new(0);
static OUTBOX_LAG_SECS: AtomicU64 = AtomicU64::new(0);
// Last known link state: true after a good call, false after a failed one.
static TG_CONNECTED: AtomicBool = AtomicBool::new(false);
static MAX_CONNECTED: AtomicBool = AtomicBool::new(false);

static LAST_IDLE_FLOW: AtomicU64 = AtomicU64::new(0);
static LAST_TRAFFIC: AtomicU64 = AtomicU64::new(0);

struct ActiveFlow {
    correlation_id: String,
    send_started: Option<Instant>,
}

static FLOW: Mutex<Option<ActiveFlow>> = Mutex::new(None);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlowStatus {
    Ok,
    Warn,
    Error,
    Skipped,
}

impl FlowStatus {
    fn as_str(self) -> &'static str {
        match self {
            FlowStatus::Ok => "ok",
            FlowStatus::Warn => "warn",
            FlowStatus::Error => "error",
            FlowStatus::Skipped => "skipped",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlowDirection {
    In,
    Out,
    Internal,
}

impl FlowDirection {
    fn as_str(self) -> &'static str {
        match self {
            FlowDirection::In => "in",
            FlowDirection::Out => "out",
            FlowDirection::Internal => "internal",
        }
    }
}

/// Initialize the WinRunner bus. With `wait_config`, blocks on the opener thread until
/// `config_snapshot` (iceoryx2 ports are not shared across threads).
pub fn init(wait_config: bool) -> Result<(), String> {
    #[cfg(windows)]
    init_iceoryx2(wait_config)?;
    #[cfg(not(windows))]
    let _ = wait_config;
    thread::Builder::new()
        .name("winrunner-gauges".into())
        .spawn(gauge_loop)
        .ok();
    Ok(())
}

#[cfg(windows)]
fn init_iceoryx2(wait_config: bool) -> Result<(), String> {
    if env::var("WINRUNNER_BUS").as_deref() != Ok("iceoryx2") {
        return Ok(());
    }
    let slot = resolve_slot();
    let (tx_log, rx_log) = sync_channel(QUEUE_CAP);
    let (tx_metrics, rx_metrics) = sync_channel(QUEUE_CAP);
    let (tx_activity, rx_activity) = sync_channel(QUEUE_CAP);
    let (config_tx, config_rx) = sync_channel(1);
    let (ack_tx, ack_rx) = sync_channel(1);
    thread::Builder::new()
        .name("winrunner-bus-log".into())
        .spawn(move || bus_thread(slot, wait_config, config_tx, ack_rx, rx_log, rx_metrics, rx_activity))
        .ok();
    if wait_config {
        match config_rx.recv_timeout(CONFIG_WAIT) {
            Ok(Ok(envelope)) => {
                apply_values(&envelope.values);
                LAST_APPLIED_REV.store(envelope.rev, Ordering::Relaxed);
                let _ = ack_tx.send(());
            }
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                return Err(format!(
                    "timed out after {}s waiting for WinRunner config_snapshot",
                    CONFIG_WAIT.as_secs()
                ));
            }
        }
    }
    let _ = TX_LOG.set(tx_log);
    let _ = TX_METRICS.set(tx_metrics);
    let _ = TX_ACTIVITY.set(tx_activity);
    ENABLED.store(true, Ordering::Relaxed);
    Ok(())
}

#[cfg(windows)]
fn bus_thread(
    slot: SlotName,
    wait_config: bool,
    config_tx: SyncSender<Result<ConfigEnvelope, String>>,
    ack_rx: Receiver<()>,
    rx_log: std::sync::mpsc::Receiver<String>,
    rx_metrics: std::sync::mpsc::Receiver<String>,
    rx_activity: std::sync::mpsc::Receiver<String>,
) {
    let bus = match ChildBus::open(slot) {
        Ok(bus) => bus,
        Err(e) => {
            eprintln!("bridge: winrunner iceoryx2 open failed: {e}");
            if wait_config {
                let _ = config_tx.send(Err(e.to_string()));
            }
            return;
        }
    };
    if wait_config {
        let snapshot = match wait_for_config_snapshot(&bus, CONFIG_WAIT) {
            Ok(envelope) => envelope,
            Err(err) => {
                let _ = config_tx.send(Err(err));
                return;
            }
        };
        let rev = snapshot.rev;
        if config_tx.send(Ok(snapshot)).is_err() {
            return;
        }
        if ack_rx.recv().is_err() {
            return;
        }
        let _ = send_config_ack(&bus, rev, "applied");
    }
    writer_multiplex(bus, rx_log, rx_metrics, rx_activity);
}

#[cfg(windows)]
fn resolve_slot() -> SlotName {
    env::var("WINRUNNER_SLOT")
        .ok()
        .and_then(|raw| serde_json::from_value::<SlotName>(json!(raw.trim())).ok())
        .unwrap_or(SlotName::MaxBridge)
}

#[cfg(windows)]
fn parse_host_line(line: &str) -> Option<HostToChild> {
    serde_json::from_str(line.trim()).ok()
}

#[cfg(windows)]
fn apply_values(values: &BTreeMap<String, String>) {
    for (key, val) in values {
        env::set_var(key, val);
    }
}

#[cfg(windows)]
fn apply_patch(set: &BTreeMap<String, String>, unset: &[String]) {
    apply_values(set);
    for key in unset {
        env::remove_var(key);
    }
}

#[cfg(windows)]
fn wait_for_config_snapshot(bus: &ChildBus, timeout: Duration) -> Result<ConfigEnvelope, String> {
    let deadline = Instant::now() + timeout;
    let slice = Duration::from_millis(250);
    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let wait = remaining.min(slice);
        let line = bus.wait_host_line(wait).map_err(|e| e.to_string())?;
        let Some(line) = line else {
            continue;
        };
        if let Some(HostToChild::ConfigSnapshot { rev, values, .. }) = parse_host_line(&line) {
            return Ok(ConfigEnvelope { rev, values });
        }
    }
    Err(format!(
        "timed out after {}s waiting for WinRunner config_snapshot",
        timeout.as_secs()
    ))
}

#[cfg(windows)]
fn send_config_ack(bus: &ChildBus, rev: u64, status: &str) -> Result<(), String> {
    let ack = json!({
        "v": BUS_VERSION,
        "kind": "config_ack",
        "rev": rev,
        "status": status,
    })
    .to_string();
    bus.publish_line(&ack).map_err(|e| e.to_string())
}

#[cfg(windows)]
fn apply_host_config_line(bus: &ChildBus, line: &str) {
    let Some(msg) = parse_host_line(line) else {
        return;
    };
    let last = LAST_APPLIED_REV.load(Ordering::Relaxed);
    match msg {
        HostToChild::ConfigSnapshot { rev, values, .. } if rev > last => {
            apply_values(&values);
            LAST_APPLIED_REV.store(rev, Ordering::Relaxed);
            let _ = send_config_ack(bus, rev, "applied");
        }
        HostToChild::ConfigPatch { rev, set, unset, .. } if rev > last => {
            apply_patch(&set, &unset);
            LAST_APPLIED_REV.store(rev, Ordering::Relaxed);
            let _ = send_config_ack(bus, rev, "applied");
        }
        _ => {}
    }
}

pub fn emit(level: &str, target: &str, msg: &str) {
    enqueue(log_line(level, target, msg));
}

pub fn emit_flow(
    step: &str,
    direction: FlowDirection,
    summary: &str,
    correlation_id: Option<&str>,
    status: FlowStatus,
    duration_ms: Option<u64>,
) {
    let ts = utc_rfc3339_ms();
    let mut value = json!({
        "v": BUS_VERSION,
        "kind": "flow",
        "ts": ts,
        "step": step,
        "direction": direction.as_str(),
        "summary": summary,
        "status": status.as_str(),
    });
    if let Some(id) = correlation_id.filter(|id| !id.is_empty()) {
        value["correlation_id"] = json!(id);
    }
    if let Some(ms) = duration_ms {
        value["duration_ms"] = json!(ms);
    }
    touch_traffic();
    enqueue(value.to_string());
}

/// History load and reread steps, grouped in Activity under one correlation id.
pub fn emit_history(step: &str, summary: &str, status: FlowStatus, duration_ms: Option<u64>) {
    emit_flow(
        step,
        FlowDirection::Internal,
        summary,
        Some("history"),
        status,
        duration_ms,
    );
}

pub fn correlation_id(chat_id: i64, message_id: i64) -> String {
    format!("{chat_id:x}-{message_id:x}")
}

pub fn flow_begin(chat_id: i64, message_id: i64) -> String {
    let correlation_id = correlation_id(chat_id, message_id);
    let mut slot = FLOW.lock().unwrap_or_else(|err| err.into_inner());
    *slot = Some(ActiveFlow {
        correlation_id: correlation_id.clone(),
        send_started: None,
    });
    correlation_id
}

pub fn flow_clear() {
    let mut slot = FLOW.lock().unwrap_or_else(|err| err.into_inner());
    *slot = None;
}

pub fn active_correlation_id() -> Option<String> {
    FLOW.lock()
        .ok()
        .and_then(|guard| guard.as_ref().map(|flow| flow.correlation_id.clone()))
}

pub fn flow_telegram_send_start() {
    let mut slot = FLOW.lock().unwrap_or_else(|err| err.into_inner());
    if let Some(flow) = slot.as_mut() {
        if flow.send_started.is_some() {
            return;
        }
        flow.send_started = Some(Instant::now());
        emit_flow(
            "telegram.send.start",
            FlowDirection::Out,
            "Telegram API send",
            Some(&flow.correlation_id),
            FlowStatus::Ok,
            None,
        );
    }
}

pub fn flow_telegram_send_done() {
    let slot = FLOW.lock().unwrap_or_else(|err| err.into_inner());
    let Some(flow) = slot.as_ref() else {
        return;
    };
    let duration_ms = flow
        .send_started
        .map(|start| start.elapsed().as_millis() as u64);
    emit_flow(
        "telegram.send.done",
        FlowDirection::Out,
        "Telegram send OK",
        Some(&flow.correlation_id),
        FlowStatus::Ok,
        duration_ms,
    );
}

pub fn flow_telegram_send_warn(detail: &str) {
    let slot = FLOW.lock().unwrap_or_else(|err| err.into_inner());
    let Some(flow) = slot.as_ref() else {
        return;
    };
    let summary = truncate_summary(detail, 120);
    let duration_ms = flow
        .send_started
        .map(|start| start.elapsed().as_millis() as u64);
    emit_flow(
        "telegram.send.deferred",
        FlowDirection::Out,
        &summary,
        Some(&flow.correlation_id),
        FlowStatus::Warn,
        duration_ms,
    );
}

pub fn flow_telegram_send_failed(detail: &str) {
    let slot = FLOW.lock().unwrap_or_else(|err| err.into_inner());
    let Some(flow) = slot.as_ref() else {
        return;
    };
    let summary = truncate_summary(detail, 120);
    let duration_ms = flow
        .send_started
        .map(|start| start.elapsed().as_millis() as u64);
    emit_flow(
        "telegram.send.failed",
        FlowDirection::Out,
        &summary,
        Some(&flow.correlation_id),
        FlowStatus::Error,
        duration_ms,
    );
}

pub fn note_message_forwarded() {
    push_rolling(&MSG_TIMES);
    touch_traffic();
}

pub fn note_error() {
    push_rolling(&ERR_TIMES);
}

pub fn set_max_expected(expected: bool) {
    MAX_EXPECTED.store(expected, Ordering::Relaxed);
}

pub fn set_worker_ages(max_stall_secs: Option<u64>, tg_stall_secs: Option<u64>) {
    MAX_STALL_SECS.store(stall_age_atom(max_stall_secs), Ordering::Relaxed);
    TG_STALL_SECS.store(stall_age_atom(tg_stall_secs), Ordering::Relaxed);
}

fn stall_age_atom(age: Option<u64>) -> u64 {
    age.unwrap_or(STALL_AGE_UNKNOWN)
}

/// Telegram is down after getUpdates is rejected or fails several times in a row.
pub fn set_telegram_connected(up: bool) {
    TG_CONNECTED.store(up, Ordering::Relaxed);
}

/// MAX is up from `Ready` until the client reconnects, stops or logs out.
pub fn set_max_connected(up: bool) {
    MAX_CONNECTED.store(up, Ordering::Relaxed);
}

/// Severity for a 0/1 link gauge. A link nobody needs is never critical.
fn link_severity(up: bool, required: bool) -> &'static str {
    if up || !required {
        "ok"
    } else {
        "critical"
    }
}

fn emit_link_gauge(id: &str, label: &str, up: bool, required: bool) {
    emit_gauge(
        id,
        label,
        if up { 1.0 } else { 0.0 },
        0.0,
        1.0,
        "",
        Some(link_severity(up, required)),
    );
}

pub fn set_outbox_lag_secs(lag: u64) {
    OUTBOX_LAG_SECS.store(lag, Ordering::Relaxed);
}

fn touch_traffic() {
    LAST_TRAFFIC.store(unix_secs(), Ordering::Relaxed);
}

fn push_rolling(series: &Mutex<VecDeque<u64>>) {
    let now = unix_secs();
    let mut guard = series.lock().unwrap_or_else(|err| err.into_inner());
    prune_deque(&mut guard, now, ROLLING_SECS);
    guard.push_back(now);
}

fn rolling_count(series: &Mutex<VecDeque<u64>>) -> u64 {
    let now = unix_secs();
    let mut guard = series.lock().unwrap_or_else(|err| err.into_inner());
    prune_deque(&mut guard, now, ROLLING_SECS);
    guard.len() as u64
}

fn prune_deque(series: &mut VecDeque<u64>, now: u64, window: u64) {
    let floor = now.saturating_sub(window);
    while series.front().is_some_and(|&t| t < floor) {
        series.pop_front();
    }
}

fn gauge_loop() {
    let mut prev_health_severity = String::new();
    loop {
        thread::sleep(GAUGE_TICK);
        if !ENABLED.load(Ordering::Relaxed) {
            continue;
        }
        let health = health_value();
        let health_severity = severity_for_health(health);
        emit_gauge(
            "bridge.health",
            "Bridge health",
            health,
            0.0,
            1.0,
            "",
            Some(&health_severity),
        );
        if health_severity != prev_health_severity {
            let status = flow_status_for_health(health);
            emit_flow(
                "bridge.health",
                FlowDirection::Internal,
                &health_reason(),
                None,
                status,
                None,
            );
            prev_health_severity = health_severity;
        }
        let msg_rate = rolling_count(&MSG_TIMES) as f64;
        emit_gauge(
            "bridge.msg_rate",
            "Delivered",
            msg_rate,
            0.0,
            120.0,
            "",
            None,
        );
        let err_rate = rolling_count(&ERR_TIMES) as f64;
        let err_severity = if err_rate >= 10.0 {
            "critical"
        } else if err_rate >= 3.0 {
            "warn"
        } else {
            "ok"
        };
        emit_gauge(
            "bridge.error_rate",
            "Errors / min",
            err_rate,
            0.0,
            20.0,
            "",
            Some(err_severity),
        );
        let lag = OUTBOX_LAG_SECS.load(Ordering::Relaxed) as f64;
        let lag_severity = if lag >= 120.0 {
            "critical"
        } else if lag >= 30.0 {
            "warn"
        } else {
            "ok"
        };
        emit_gauge(
            "bridge.max_lag_s",
            "MAX lag (s)",
            lag,
            0.0,
            300.0,
            "s",
            Some(lag_severity),
        );
        emit_link_gauge(
            "bridge.telegram_up",
            "Telegram connected",
            TG_CONNECTED.load(Ordering::Relaxed),
            true,
        );
        emit_link_gauge(
            "bridge.max_up",
            "MAX connected",
            MAX_CONNECTED.load(Ordering::Relaxed),
            MAX_EXPECTED.load(Ordering::Relaxed),
        );
        maybe_idle_flow();
    }
}

fn maybe_idle_flow() {
    let now = unix_secs();
    let last_idle = LAST_IDLE_FLOW.load(Ordering::Relaxed);
    if now.saturating_sub(last_idle) < 60 {
        return;
    }
    let last_traffic = LAST_TRAFFIC.load(Ordering::Relaxed);
    if last_traffic != 0 && now.saturating_sub(last_traffic) < 60 {
        return;
    }
    if rolling_count(&MSG_TIMES) > 0 {
        return;
    }
    LAST_IDLE_FLOW.store(now, Ordering::Relaxed);
    let health = health_value();
    let status = if health >= 0.99 {
        FlowStatus::Ok
    } else {
        FlowStatus::Warn
    };
    let summary = if status == FlowStatus::Warn {
        "No bridge traffic (degraded health)"
    } else {
        "No bridge traffic"
    };
    emit_flow(
        "bridge.idle",
        FlowDirection::Internal,
        summary,
        None,
        status,
        None,
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkerHealth {
    Ok,
    Degraded,
    Down,
}

fn worker_health(age: u64, heartbeat_required: bool) -> WorkerHealth {
    if !heartbeat_required {
        return WorkerHealth::Ok;
    }
    if age == STALL_AGE_UNKNOWN {
        return WorkerHealth::Degraded;
    }
    if age < WORKER_STALL_SECS {
        WorkerHealth::Ok
    } else {
        WorkerHealth::Down
    }
}

fn health_value() -> f64 {
    let tg = worker_health(TG_STALL_SECS.load(Ordering::Relaxed), true);
    let max_needed = MAX_EXPECTED.load(Ordering::Relaxed);
    let max = worker_health(MAX_STALL_SECS.load(Ordering::Relaxed), max_needed);
    combine_health(tg, max)
}

fn combine_health(tg: WorkerHealth, max: WorkerHealth) -> f64 {
    let rank = |w: WorkerHealth| match w {
        WorkerHealth::Ok => 2_u8,
        WorkerHealth::Degraded => 1,
        WorkerHealth::Down => 0,
    };
    match rank(tg).min(rank(max)) {
        2 => 1.0,
        1 => 0.5,
        _ => 0.0,
    }
}

fn health_reason() -> String {
    let tg = format_worker("Telegram", TG_STALL_SECS.load(Ordering::Relaxed), true);
    if !MAX_EXPECTED.load(Ordering::Relaxed) {
        return tg;
    }
    let max = format_worker("MAX", MAX_STALL_SECS.load(Ordering::Relaxed), true);
    format!("{tg}; {max}")
}

fn format_worker(name: &str, age: u64, required: bool) -> String {
    if !required {
        return format!("{name}: not required");
    }
    if age == STALL_AGE_UNKNOWN {
        return format!("{name}: no heartbeat yet");
    }
    if age >= WORKER_STALL_SECS {
        return format!("{name}: stalled {age}s (limit {WORKER_STALL_SECS}s)");
    }
    format!("{name}: ok (last {age}s ago)")
}

fn flow_status_for_health(value: f64) -> FlowStatus {
    match severity_for_health(value).as_str() {
        "ok" => FlowStatus::Ok,
        "warn" => FlowStatus::Warn,
        _ => FlowStatus::Error,
    }
}

fn severity_for_health(value: f64) -> String {
    if value >= 0.99 {
        "ok".into()
    } else if value >= 0.5 {
        "warn".into()
    } else {
        "critical".into()
    }
}

fn emit_gauge(
    id: &str,
    label: &str,
    value: f64,
    min: f64,
    max: f64,
    unit: &str,
    severity: Option<&str>,
) {
    let ts = utc_rfc3339_ms();
    let mut payload = json!({
        "v": BUS_VERSION,
        "kind": "gauge",
        "ts": ts,
        "id": id,
        "label": label,
        "value": value,
        "min": min,
        "max": max,
        "unit": unit,
    });
    if let Some(sev) = severity {
        payload["severity"] = json!(sev);
    }
    enqueue(payload.to_string());
}

fn log_line(level: &str, target: &str, msg: &str) -> String {
    let ts = utc_rfc3339_ms();
    let mut value = json!({
        "v": BUS_VERSION,
        "kind": "log",
        "ts": ts,
        "level": level,
        "msg": msg,
    });
    if !target.is_empty() {
        value["target"] = json!(target);
    }
    value.to_string()
}

fn enqueue(line: String) {
    if !ENABLED.load(Ordering::Relaxed) {
        return;
    }
    let topic = child_line_topic(&line);
    let tx = match topic {
        ChildHostTopic::Log => TX_LOG.get(),
        ChildHostTopic::Metrics => TX_METRICS.get(),
        ChildHostTopic::Activity => TX_ACTIVITY.get(),
    };
    let Some(tx) = tx else {
        return;
    };
    match topic {
        ChildHostTopic::Log => match tx.try_send(line) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                DROPPED.fetch_add(1, Ordering::Relaxed);
            }
            Err(TrySendError::Disconnected(_)) => {}
        },
        ChildHostTopic::Metrics | ChildHostTopic::Activity => {
            let _ = tx.send(line);
        }
    }
}

fn truncate_summary(detail: &str, max_chars: usize) -> String {
    let trimmed = detail.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_owned();
    }
    trimmed.chars().take(max_chars.saturating_sub(1)).collect::<String>() + "…"
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn utc_rfc3339_ms() -> String {
    use time::OffsetDateTime;
    const FMT: &[time::format_description::FormatItem<'static>] = time::macros::format_description!(
        "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z"
    );
    OffsetDateTime::now_utc()
        .format(FMT)
        .unwrap_or_else(|_| "1970-01-01T00:00:00.000Z".into())
}

#[cfg(windows)]
fn publish_with_retry(bus: &ChildBus, topic: ChildHostTopic, line: &str) {
    for attempt in 0..PUBLISH_RETRY_ATTEMPTS {
        if bus.publish_topic(topic, line).is_ok() {
            return;
        }
        if attempt + 1 < PUBLISH_RETRY_ATTEMPTS {
            bus.pump(Duration::from_millis(2_u64 << attempt));
        }
    }
    note_publish_failure();
}

#[cfg(windows)]
struct BusLane<'a> {
    topic: ChildHostTopic,
    rx: &'a std::sync::mpsc::Receiver<String>,
}

#[cfg(windows)]
fn drain_round_robin(
    bus: &ChildBus,
    lanes: &[BusLane<'_>],
    rr: &mut usize,
) -> usize {
    let lane_count = lanes.len();
    let mut per_lane = [0usize; 3];
    let mut published = 0usize;
    loop {
        let mut progressed = false;
        for step in 0..lane_count {
            let idx = (*rr + step) % lane_count;
            if per_lane[idx] >= LINES_PER_LANE_PER_ITER {
                continue;
            }
            let lane = &lanes[idx];
            if let Ok(line) = lane.rx.try_recv() {
                publish_with_retry(bus, lane.topic, &line);
                per_lane[idx] += 1;
                published += 1;
                *rr = (idx + 1) % lane_count;
                progressed = true;
                break;
            }
        }
        if !progressed {
            break;
        }
    }
    published
}

#[cfg(windows)]
fn writer_multiplex(
    bus: ChildBus,
    rx_log: std::sync::mpsc::Receiver<String>,
    rx_metrics: std::sync::mpsc::Receiver<String>,
    rx_activity: std::sync::mpsc::Receiver<String>,
) {
    let lanes = [
        BusLane {
            topic: ChildHostTopic::Log,
            rx: &rx_log,
        },
        BusLane {
            topic: ChildHostTopic::Metrics,
            rx: &rx_metrics,
        },
        BusLane {
            topic: ChildHostTopic::Activity,
            rx: &rx_activity,
        },
    ];
    let mut rr: usize = 1;

    loop {
        poll_host_config(&bus);

        let published = drain_round_robin(&bus, &lanes, &mut rr);
        if published > 0 {
            bus.pump(IOX_PUMP_SLICE);
        }

        let wait_lane = &lanes[rr % lanes.len()];
        match wait_lane.rx.recv_timeout(WRITER_IDLE_WAIT) {
            Ok(line) => {
                publish_with_retry(&bus, wait_lane.topic, &line);
                rr = (rr + 1) % lanes.len();
                bus.pump(IOX_PUMP_SLICE);
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                flush_drop_warn(&bus);
                bus.pump(WRITER_IDLE_WAIT);
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                if rx_log.try_recv().is_err()
                    && rx_metrics.try_recv().is_err()
                    && rx_activity.try_recv().is_err()
                {
                    break;
                }
            }
        }
    }
}

#[cfg(windows)]
fn publish_bus_line(bus: &ChildBus, line: &str) -> bool {
    bus.publish_line(line).is_ok()
}

#[cfg(windows)]
fn poll_host_config(bus: &ChildBus) {
    let Ok(lines) = bus.poll_host_lines() else {
        return;
    };
    for line in lines {
        apply_host_config_line(bus, &line);
    }
}

#[cfg(windows)]
fn note_publish_failure() {
    let now = unix_secs();
    let prev = DROP_WARN_AT.load(Ordering::Relaxed);
    if now.saturating_sub(prev) < 60 {
        return;
    }
  if DROP_WARN_AT
        .compare_exchange(prev, now, Ordering::Relaxed, Ordering::Relaxed)
        .is_ok()
    {
        eprintln!("bridge: winrunner iceoryx2 publish failed; events may be dropped");
    }
}

#[cfg(windows)]
fn flush_drop_warn(bus: &ChildBus) {
    let pending = DROPPED.load(Ordering::Relaxed);
    if pending == 0 {
        return;
    }
    let now = unix_secs();
    let prev = DROP_WARN_AT.load(Ordering::Relaxed);
    if now.saturating_sub(prev) < 60 {
        return;
    }
    if DROP_WARN_AT
        .compare_exchange(prev, now, Ordering::Relaxed, Ordering::Relaxed)
        .is_err()
    {
        return;
    }
    let count = DROPPED.swap(0, Ordering::Relaxed);
    if count == 0 {
        return;
    }
    let warn = log_line(
        "warn",
        "bridge",
        &format!("dropped {count} WinRunner log line(s); log queue full"),
    );
    let _ = publish_bus_line(bus, &warn);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_line_is_v2() {
        let line = log_line("info", "bridge", "started");
        let value: serde_json::Value = serde_json::from_str(&line).expect("json");
        assert_eq!(value.get("v").and_then(serde_json::Value::as_u64), Some(2));
        assert_eq!(
            value.get("kind").and_then(serde_json::Value::as_str),
            Some("log")
        );
    }

    #[test]
    fn link_gauge_is_critical_only_when_required() {
        assert_eq!(link_severity(true, true), "ok");
        assert_eq!(link_severity(false, true), "critical");
        assert_eq!(link_severity(false, false), "ok");
    }

    #[test]
    fn correlation_is_stable() {
        assert_eq!(correlation_id(12345, 99), "3039-63");
    }

    #[test]
    fn rolling_window_prunes_old() {
        let series = Mutex::new(VecDeque::from([1_u64, 2, 100]));
        let now = 160;
        let mut guard = series.lock().unwrap();
        prune_deque(&mut guard, now, 60);
        assert_eq!(guard.len(), 1);
        assert_eq!(*guard.front().unwrap(), 100);
    }

    /// Health tests share the stall atomics, so they must not run at the same time.
    static HEALTH_LOCK: Mutex<()> = Mutex::new(());

    fn health_lock() -> std::sync::MutexGuard<'static, ()> {
        HEALTH_LOCK.lock().unwrap_or_else(|err| err.into_inner())
    }

    #[test]
    fn health_drops_to_zero_when_one_worker_stalls() {
        let _guard = health_lock();
        MAX_EXPECTED.store(true, Ordering::Relaxed);
        MAX_STALL_SECS.store(0, Ordering::Relaxed);
        TG_STALL_SECS.store(0, Ordering::Relaxed);
        assert!((health_value() - 1.0).abs() < f64::EPSILON);
        MAX_STALL_SECS.store(200, Ordering::Relaxed);
        assert!((health_value() - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn health_unknown_max_is_degraded() {
        let _guard = health_lock();
        MAX_EXPECTED.store(true, Ordering::Relaxed);
        TG_STALL_SECS.store(5, Ordering::Relaxed);
        MAX_STALL_SECS.store(STALL_AGE_UNKNOWN, Ordering::Relaxed);
        assert!((health_value() - 0.5).abs() < f64::EPSILON);
    }

    #[test]
    fn health_both_stalled_is_zero() {
        let _guard = health_lock();
        MAX_EXPECTED.store(true, Ordering::Relaxed);
        TG_STALL_SECS.store(120, Ordering::Relaxed);
        MAX_STALL_SECS.store(120, Ordering::Relaxed);
        assert!((health_value() - 0.0).abs() < f64::EPSILON);
    }
}