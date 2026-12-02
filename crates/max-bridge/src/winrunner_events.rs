//! WinRunner dashboard bus: NDJSON v2 (`log`, `gauge`, `flow`) over a Windows named pipe.

use std::collections::VecDeque;
use std::env;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, TrySendError, SyncSender};
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::json;

const QUEUE_CAP: usize = 512;
const CONNECT_PAUSE: Duration = Duration::from_millis(500);
const GAUGE_TICK: Duration = Duration::from_secs(5);
const ROLLING_SECS: u64 = 60;
const BUS_VERSION: u64 = 2;

static ENABLED: AtomicBool = AtomicBool::new(false);
static TX: OnceLock<SyncSender<String>> = OnceLock::new();
static DROP_WARN_AT: AtomicU64 = AtomicU64::new(0);
static DROPPED: AtomicU64 = AtomicU64::new(0);

static MSG_TIMES: Mutex<VecDeque<u64>> = Mutex::new(VecDeque::new());
static ERR_TIMES: Mutex<VecDeque<u64>> = Mutex::new(VecDeque::new());

static MAX_EXPECTED: AtomicBool = AtomicBool::new(false);
static MAX_STALL_SECS: AtomicU64 = AtomicU64::new(0);
static TG_STALL_SECS: AtomicU64 = AtomicU64::new(0);
static OUTBOX_LAG_SECS: AtomicU64 = AtomicU64::new(0);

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

pub fn init() {
    #[cfg(windows)]
    {
        let Some(path) = env::var("WINRUNNER_EVENT_PIPE")
            .ok()
            .filter(|value| !value.is_empty())
        else {
            return;
        };
        let (tx, rx) = sync_channel(QUEUE_CAP);
        let _ = TX.set(tx);
        ENABLED.store(true, Ordering::Relaxed);
        thread::Builder::new()
            .name("winrunner-events".into())
            .spawn(move || writer(path, rx))
            .ok();
        thread::Builder::new()
            .name("winrunner-gauges".into())
            .spawn(gauge_loop)
            .ok();
    }
    #[cfg(not(windows))]
    {
        let _ = env::var("WINRUNNER_EVENT_PIPE");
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
    MAX_STALL_SECS.store(max_stall_secs.unwrap_or(0), Ordering::Relaxed);
    TG_STALL_SECS.store(tg_stall_secs.unwrap_or(0), Ordering::Relaxed);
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
            prev_health_severity = health_severity;
        }
        let msg_rate = rolling_count(&MSG_TIMES) as f64;
        emit_gauge(
            "bridge.msg_rate",
            "Messages / min",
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

fn health_value() -> f64 {
    let tg_ok = tg_stall_ok();
    let max_needed = MAX_EXPECTED.load(Ordering::Relaxed);
    let max_ok = !max_needed || max_stall_ok();
    if tg_ok && max_ok {
        1.0
    } else if tg_ok || max_ok {
        0.5
    } else {
        0.0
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

fn tg_stall_ok() -> bool {
    let age = TG_STALL_SECS.load(Ordering::Relaxed);
    age < 90
}

fn max_stall_ok() -> bool {
    let age = MAX_STALL_SECS.load(Ordering::Relaxed);
    age < 90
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
    let Some(tx) = TX.get() else {
        return;
    };
    match tx.try_send(line) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            DROPPED.fetch_add(1, Ordering::Relaxed);
        }
        Err(TrySendError::Disconnected(_)) => {}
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
fn writer(pipe_path: String, rx: std::sync::mpsc::Receiver<String>) {
    let mut file: Option<std::fs::File> = None;
    loop {
        if file.is_none() {
            file = open_pipe_client(&pipe_path).ok();
            if file.is_none() {
                thread::sleep(CONNECT_PAUSE);
            }
        }
        match rx.recv_timeout(Duration::from_millis(200)) {
            Ok(line) => {
                if !write_ndjson(&mut file, &line) {
                    file = None;
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                flush_drop_warn(&mut file);
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
}

#[cfg(windows)]
fn flush_drop_warn(file: &mut Option<std::fs::File>) {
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
        &format!("dropped {count} WinRunner event(s); pipe writer buffer full"),
    );
    if !write_ndjson(file, &warn) {
        *file = None;
    }
}

#[cfg(windows)]
fn open_pipe_client(path: &str) -> std::io::Result<std::fs::File> {
    OpenOptions::new().write(true).open(path)
}

#[cfg(windows)]
fn write_ndjson(file: &mut Option<std::fs::File>, line: &str) -> bool {
    let Some(out) = file.as_mut() else {
        return false;
    };
    let payload = format!("{line}\n");
    match out.write_all(payload.as_bytes()) {
        Ok(()) => out.flush().is_ok(),
        Err(_) => {
            *file = None;
            false
        }
    }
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

    #[test]
    fn health_is_binary_when_both_ok() {
        MAX_EXPECTED.store(true, Ordering::Relaxed);
        MAX_STALL_SECS.store(0, Ordering::Relaxed);
        TG_STALL_SECS.store(0, Ordering::Relaxed);
        assert!((health_value() - 1.0).abs() < f64::EPSILON);
        MAX_STALL_SECS.store(200, Ordering::Relaxed);
        assert!((health_value() - 0.5).abs() < f64::EPSILON);
    }
}