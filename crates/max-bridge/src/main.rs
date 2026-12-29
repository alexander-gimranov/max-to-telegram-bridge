mod auth_http;
mod staging;
mod text;
mod winrunner_events;

use std::collections::{HashMap, HashSet, VecDeque};
use std::env;
use std::fs;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{Ipv4Addr, SocketAddr};
use std::panic::{self, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use max_client::{
    beat, beat_age, contact_error_kind, lookup_v4, lookup_v4_all, max_beat, max_beat_age, Attach,
    ChatFace, Client, ContactErrorKind, Cursor, Event, InReceipt, Links, Media, Message,
    OutReceipt, PendingMark, ReceiptStatus, Receipts, SessionLink, SpecialAttach, Store, Topic,
};
use fs2::FileExt;
use reqwest::multipart::{Form, Part};
use reqwest::Client as Http;
use serde::Deserialize;
use serde_json::{json, Value};
use time::{OffsetDateTime, UtcOffset};
use tokio::sync::{mpsc, watch};

const TELEGRAM_HOST: &str = "api.telegram.org";
const IMAGE_HOST: &str = "i.oneme.ru";
// Direct address of the photo host. Used only after the DNS name cannot be reached.
const IMAGE_FALLBACK: Ipv4Addr = Ipv4Addr::new(155, 212, 205, 252);
static TELEGRAM_ADDR: AtomicUsize = AtomicUsize::new(0);
static TELEGRAM_BEAT: AtomicU64 = AtomicU64::new(0);
static ERRORS: AtomicU64 = AtomicU64::new(0);
static ERRORS_TOLD: AtomicU64 = AtomicU64::new(0);
static ALERT_CONSOLE: AtomicU64 = AtomicU64::new(0);
static MAX_EXPECTED: AtomicBool = AtomicBool::new(false);
static ERROR_LOG: Mutex<Option<std::fs::File>> = Mutex::new(None);
static BRIDGE_LOG: Mutex<Option<std::fs::File>> = Mutex::new(None);
static UNTYPED_LOG: Mutex<Option<std::fs::File>> = Mutex::new(None);
static TELEGRAM_ABORT: Mutex<Option<tokio::task::AbortHandle>> = Mutex::new(None);
static TELEGRAM_SUPERVISOR: Mutex<Option<tokio::task::AbortHandle>> = Mutex::new(None);
static MAX_ABORT: Mutex<Option<tokio::task::AbortHandle>> = Mutex::new(None);
static TELEGRAM_409_LOGGED: AtomicU64 = AtomicU64::new(0);
const MAX_MEDIA_BYTES: usize = 20 * 1024 * 1024;
const PHOTO_DOWNLOAD_TRIES: u32 = 3;
// Chat mode copies every MAX chat into one Telegram chat, so those messages share one lane.
const SHARED_LANE: i64 = i64::MIN;
/// In group mode, `flush_outbox` sends at most this many messages for each call.
const GROUP_FLUSH_BUDGET: usize = 5;
/// Telegram accepts 20 messages a minute in a group, so history goes at this pace.
const GROUP_HISTORY_PACE_SECS: u64 = 3;
/// In group mode, only this many of the newest history messages of a chat get a status
/// reaction, because each reaction is one more call to the group.
const GROUP_HISTORY_STATUS_TAIL: usize = 10;

/// When the next group history call can go. Every call to the group moves it forward.
static GROUP_NEXT_SLOT: AtomicU64 = AtomicU64::new(0);

tokio::task_local! {
    /// Set while the bridge sends something that must not make a sound.
    static SILENT: bool;
}

/// Whether this call sends a message that must not make a sound.
fn sends_silently(method: &str) -> bool {
    method.starts_with("send") && SILENT.try_with(|silent| *silent).unwrap_or(false)
}

/// The pace clock after one more call to the group.
fn next_group_slot(slot: u64, now: u64) -> u64 {
    slot.max(now).saturating_add(GROUP_HISTORY_PACE_SECS)
}

/// Counts a call that changes a group against the group limit. Only a group has a
/// negative chat id, and read methods don't count.
fn note_group_call(method: &str, chat_id: Option<i64>) {
    if method.starts_with("get") || !chat_id.is_some_and(|id| id < 0) {
        return;
    }
    let now = unix_secs();
    let slot = GROUP_NEXT_SLOT.load(Ordering::Relaxed);
    GROUP_NEXT_SLOT.store(next_group_slot(slot, now), Ordering::Relaxed);
}
/// Keys of the values that the bridge keeps in the store.
const SETTING_DESTINATION: &str = "tg_destination";
const SETTING_COMMANDS_TOPIC: &str = "tg_commands_topic";
const SETTING_GROUP_PANEL: &str = "tg_group_panel";
const SENDER_GAP: &str = "\u{2003}\u{2003}";
const STALL_AFTER_SECS: u64 = 180;
// getUpdates must keep a positive long-poll timeout. Zero is short polling, for testing only.
const TELEGRAM_POLL_SECS: u64 = 25;
// A dead poll fails shortly after that wait. The limit stays above it so a live poll is not cut off.
const TELEGRAM_POLL_LIMIT_SECS: u64 = TELEGRAM_POLL_SECS + 10;
const TELEGRAM_CALL_SECS: u64 = 15;
// Photo and video uploads outlive a normal Bot API call.
// MAX takes a while to process a video before it can be attached.
const VIDEO_READY_WAIT: Duration = Duration::from_secs(30);
const TELEGRAM_FILE_SECS: u64 = 300;
const TELEGRAM_CONNECT_SECS: u64 = 10;
const TELEGRAM_BACKOFF_MAX_SECS: u64 = 30;
// A network error or a 5xx response is reported only after this many failed polls in a row.
const TELEGRAM_FAILURES_TO_REPORT: u32 = 3;
const TELEGRAM_CONFLICT: &str = "telegram getUpdates returned 409 Conflict";
const ERROR_ALERT: u64 = 100;
// Telegram bots may only set reactions from the Bot API allowlist.
const REACT_SENT: &str = "⚡";
const REACT_ARRIVED: &str = "👍";
const REACT_READ: &str = "👀";

struct BridgeInstance {
    _lock: std::fs::File,
}

fn main() {
    let wait_config = std::env::args().any(|arg| arg == "--wait-config")
        || env::var("WINRUNNER_WAIT_CONFIG").as_deref() == Ok("1");
    if let Err(err) = winrunner_events::init(wait_config) {
        bridge_stderr_only(&err);
        std::process::exit(1);
    }
    let _instance = match hold_bridge_instance() {
        Ok(instance) => instance,
        Err(err) => {
            bridge_stderr_only(&format!("{err}"));
            std::process::exit(1);
        }
    };
    if let Err(err) = prepare_bridge_logs() {
        bridge_stderr_only(&format!("log setup failed: {err}"));
    }
    let mut pause = Duration::from_secs(2);
    loop {
        let config = match Config::load() {
            Ok(config) => config,
            Err(err) => {
                bridge_log_line(&err);
                std::process::exit(1);
            }
        };
        match guard(config) {
            Ok(()) => break,
            Err(reason) => {
                bridge_log_line(&format!("{reason}; restarting in {}s", pause.as_secs()));
                thread::sleep(pause);
                pause = (pause * 2).min(Duration::from_secs(30));
            }
        }
    }
}

fn stalled(age: Option<u64>) -> bool {
    age.is_some_and(|age| age > STALL_AFTER_SECS)
}

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0)
}

fn note_telegram() {
    TELEGRAM_BEAT.store(unix_secs(), Ordering::Relaxed);
}

fn telegram_age() -> Option<u64> {
    let beat = TELEGRAM_BEAT.load(Ordering::Relaxed);
    if beat == 0 {
        None
    } else {
        Some(unix_secs().saturating_sub(beat))
    }
}

fn expect_max(on: bool) {
    MAX_EXPECTED.store(on, Ordering::Relaxed);
    winrunner_events::set_max_expected(on);
    if on {
        max_beat();
    }
}

fn console_error(text: &str) {
    let line = format!(": E-R-R-O-R {text}");
    eprintln!("{line}");
    winrunner_events::emit("error", "bridge", &line);
}

fn console_alert(text: &str) {
    let now = unix_secs();
    let prev = ALERT_CONSOLE.load(Ordering::Relaxed);
    if now.saturating_sub(prev) < 60 {
        return;
    }
    if ALERT_CONSOLE
        .compare_exchange(prev, now, Ordering::Relaxed, Ordering::Relaxed)
        .is_ok()
    {
        console_error(text);
    }
}

fn alert_mark(count: u64) -> Option<u64> {
    if count <= ERROR_ALERT {
        None
    } else {
        Some((count / ERROR_ALERT) * ERROR_ALERT)
    }
}

fn error_line(stamp: &str, source: &str, detail: &str) -> String {
    format!("{stamp} {source} {}", redact_telegram(detail))
}

fn error_stamp(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let time = secs % 86_400;
    let hour = time / 3_600;
    let min = (time % 3_600) / 60;
    let sec = time % 60;
    let (year, month, day) = civil_date(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z")
}

fn civil_date(mut days: i64) -> (i64, u32, u32) {
    days += 719_468;
    let era = if days >= 0 { days } else { days - 146_096 } / 146_097;
    let doe = (days - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let year = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = if month <= 2 { year + 1 } else { year };
    (year, month, day)
}

#[macro_export]
macro_rules! bridge_note {
    ($($arg:tt)*) => {
        $crate::bridge_log_line(&format!($($arg)*))
    };
}

pub fn bridge_log_line(detail: &str) {
    bridge_log_line_level("info", detail);
}

pub fn bridge_log_line_level(level: &str, detail: &str) {
    let line = format!("bridge: {detail}");
    {
        let mut stderr = std::io::stderr().lock();
        let _ = writeln!(stderr, "{line}");
        let _ = stderr.flush();
    }
    if level == "error" {
        winrunner_events::note_error();
    }
    winrunner_events::emit(level, "bridge", &line);
    let mut slot = BRIDGE_LOG.lock().unwrap_or_else(|err| err.into_inner());
    if slot.is_none() {
        let path = bridge_log_path();
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        match OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
        {
            Ok(file) => *slot = Some(file),
            Err(_) => return,
        }
    }
    if let Some(file) = slot.as_mut() {
        let _ = writeln!(file, "{line}");
        let _ = file.flush();
    }
}

fn bridge_stderr_only(detail: &str) {
    let line = format!("bridge: {detail}");
    let mut stderr = std::io::stderr().lock();
    let _ = writeln!(stderr, "{line}");
    let _ = stderr.flush();
    winrunner_events::emit("info", "bridge", &line);
}

fn should_log_pause(context: &str, err: Option<&str>, secs: u64) -> bool {
    secs >= 2
        || context.contains("rate limit")
        || context.contains("timeout")
        || err.is_some_and(|text| {
            let lower = text.to_ascii_lowercase();
            lower.contains("timeout")
                || lower.contains("timed out")
                || lower.contains("retry after")
                || lower.contains("429")
                || lower.contains("502")
                || lower.contains("504")
                || lower.contains("409")
        })
}

async fn bridge_sleep(context: &str, duration: Duration, err: Option<&str>) {
    let secs = duration.as_secs().max(1);
    if should_log_pause(context, err, secs) || duration >= Duration::from_secs(2) {
        let detail = if let Some(err) = err {
            format!("waiting {secs}s ({context}): {}", redact_telegram(err))
        } else if duration >= Duration::from_secs(1) {
            format!("waiting {secs}s: {context}")
        } else {
            format!("waiting {}ms: {context}", duration.as_millis())
        };
        let level = if err.is_some() { "warn" } else { "info" };
        bridge_log_line_level(level, &detail);
        if err.is_some() {
            winrunner_events::note_error();
        }
    }
    tokio::time::sleep(duration).await;
}

fn bridge_log_path() -> PathBuf {
    env::var("BRIDGE_LOG_FILE")
        .ok()
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| var_dir().join("bridge.log"))
}

fn env_flag(name: &str) -> bool {
    match env::var(name) {
        Ok(value) => matches!(value.as_str(), "1" | "true" | "TRUE" | "yes" | "YES"),
        Err(_) => false,
    }
}

fn prepare_bridge_logs() -> Result<(), String> {
    let dir = var_dir();
    fs::create_dir_all(&dir).map_err(|err| err.to_string())?;
    if env_flag("BRIDGE_LOG_TRUNCATE") {
        for name in ["bridge.log", "errors.log"] {
            let path = dir.join(name);
            if path.is_file() {
                fs::write(&path, []).map_err(|err| err.to_string())?;
            }
        }
        return Ok(());
    }
    for name in ["bridge.log", "errors.log"] {
        let path = dir.join(name);
        if !path.is_file() {
            continue;
        }
        let prev = dir.join(format!("{name}.prev"));
        let _ = fs::remove_file(&prev);
        fs::rename(&path, &prev).map_err(|err| {
            format!("cannot rotate {}: {err}", path.display())
        })?;
    }
    Ok(())
}

fn record_telegram_poll_error(detail: &str) {
    if detail.contains(TELEGRAM_CONFLICT) {
        let now = unix_secs();
        let prev = TELEGRAM_409_LOGGED.load(Ordering::Relaxed);
        if now.saturating_sub(prev) < 60 {
            return;
        }
        TELEGRAM_409_LOGGED.store(now, Ordering::Relaxed);
    }
    record_error("telegram", detail);
}

fn stop_telegram() {
    if let Some(handle) = TELEGRAM_ABORT
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .take()
    {
        handle.abort();
    }
    if let Some(handle) = TELEGRAM_SUPERVISOR
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .take()
    {
        handle.abort();
    }
}

fn record_error(source: &str, detail: &str) {
    let line = error_line(&error_stamp(unix_secs()), source, detail);
    ERRORS.fetch_add(1, Ordering::Relaxed);
    winrunner_events::note_error();
    let mut slot = ERROR_LOG.lock().unwrap_or_else(|err| err.into_inner());
    if slot.is_none() {
        let path = var_dir().join("errors.log");
        match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            Ok(file) => *slot = Some(file),
            Err(err) => {
                console_error(&format!("error log is not writable: {err}"));
                return;
            }
        }
    }
    if let Some(file) = slot.as_mut() {
        let _ = writeln!(file, "{line}");
        let _ = file.flush();
    }
    winrunner_events::emit("error", source, &line);
}

fn record_untyped(chat_id: i64, message_id: i64, raw: &Value) {
    let line = untyped_line(unix_ms(), chat_id, message_id, raw);
    let mut slot = UNTYPED_LOG.lock().unwrap_or_else(|err| err.into_inner());
    if slot.is_none() {
        let path = var_dir().join("untyped-msgs");
        match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            Ok(file) => *slot = Some(file),
            Err(err) => {
                bridge_log_line(&format!("untyped log is not writable: {err}"));
                return;
            }
        }
    }
    if let Some(file) = slot.as_mut() {
        let _ = writeln!(file, "{line}");
        let _ = file.flush();
    }
}

fn untyped_line(time: i64, chat_id: i64, message_id: i64, raw: &Value) -> String {
    json!({
        "time": time,
        "chatId": chat_id,
        "messageId": message_id,
        "attach": raw,
    })
    .to_string()
}

fn worker_down(age: Option<u64>) -> bool {
    age.is_some_and(|age| age > winrunner_events::WORKER_STALL_SECS)
}

fn guard(config: Config) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|err| err.to_string())?;
    beat();
    note_telegram();
    let worker = runtime.spawn(run(config));
    let abort = worker.abort_handle();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let outcome = panic::catch_unwind(AssertUnwindSafe(|| runtime.block_on(worker)));
        drop(runtime);
        let _ = done_tx.send(outcome);
    });
    watch_workers(done_rx, abort)
}

fn watch_workers(
    done: std::sync::mpsc::Receiver<
        std::thread::Result<Result<Result<(), String>, tokio::task::JoinError>>,
    >,
    abort: tokio::task::AbortHandle,
) -> Result<(), String> {
    loop {
        match done.recv_timeout(Duration::from_secs(5)) {
            Ok(outcome) => return finish_run(outcome),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err("runtime stopped".into());
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                if stalled(beat_age()) {
                    console_error("event loop stalled; restarting");
                    abort.abort();
                    continue;
                }
                supervise();
            }
        }
    }
}

fn finish_run(
    outcome: std::thread::Result<Result<Result<(), String>, tokio::task::JoinError>>,
) -> Result<(), String> {
    match outcome {
        Ok(Ok(Ok(()))) => Ok(()),
        Ok(Ok(Err(err))) => Err(err),
        Ok(Err(err)) if err.is_cancelled() => Err("event loop stalled".into()),
        Ok(Err(_)) => Err("task panicked".into()),
        Err(_) => Err("runtime panicked".into()),
    }
}

fn supervise() {
    let telegram_stalled = worker_down(telegram_age());
    let max_stalled = MAX_EXPECTED.load(Ordering::Relaxed) && worker_down(max_beat_age());
    if telegram_stalled {
        record_error("telegram", "worker is not responding");
        console_error("telegram is not responding; restarting");
        note_telegram();
        if let Some(handle) = TELEGRAM_ABORT
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
        {
            handle.abort();
        }
    }
    if max_stalled {
        record_error("max", "worker is not responding");
        console_error("MAX is not responding; restarting");
        max_beat();
        if let Some(handle) = MAX_ABORT
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
        {
            handle.abort();
        }
    }
    let count = ERRORS.load(Ordering::Relaxed);
    if telegram_stalled && alert_mark(count).is_some() {
        console_alert(&format!("bridge errors {count}, telegram is not connected"));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Chat,
    Thread,
}

struct Config {
    token: String,
    allowed: Vec<i64>,
    mode: Mode,
    /// The forum group that receives the MAX chats. `None` uses the private chats.
    group: Option<i64>,
    store: Arc<Store>,
}

impl Config {
    /// The chats that receive MAX messages and hold their topics.
    fn destinations(&self) -> &[i64] {
        match &self.group {
            Some(group) => std::slice::from_ref(group),
            None => &self.allowed,
        }
    }

    fn load() -> Result<Self, String> {
        let mut file_values = read_env_file(&env_path());
        let token = env::var("TELEGRAM_BOT_TOKEN")
            .ok()
            .filter(|value| !value.is_empty())
            .or_else(|| file_values.remove("TELEGRAM_BOT_TOKEN"))
            .ok_or_else(|| {
                "TELEGRAM_BOT_TOKEN is missing. Set it in var/bridge.env or the environment."
                    .to_owned()
            })?;
        let ids_raw = env::var("TELEGRAM_ALLOWED_USER_IDS")
            .ok()
            .filter(|value| !value.is_empty())
            .or_else(|| file_values.remove("TELEGRAM_ALLOWED_USER_IDS"))
            .ok_or_else(|| {
                "TELEGRAM_ALLOWED_USER_IDS is missing. Set it in var/bridge.env or the environment."
                    .to_owned()
            })?;
        let allowed = parse_allowed_ids(&ids_raw)?;
        let mode_raw = env::var("MODE")
            .ok()
            .filter(|value| !value.is_empty())
            .or_else(|| file_values.remove("MODE"))
            .unwrap_or_default();
        let mode = parse_mode(&mode_raw)?;
        let group_raw = env::var("TELEGRAM_GROUP_ID")
            .ok()
            .filter(|value| !value.is_empty())
            .or_else(|| file_values.remove("TELEGRAM_GROUP_ID"))
            .unwrap_or_default();
        let group = parse_group_id(&group_raw, mode)?;
        let db_path = data_path("MAX_DB_PATH", "max.db");
        let store = Arc::new(Store::open(&db_path).map_err(|err| err.to_string())?);
        Ok(Config {
            token,
            allowed,
            mode,
            group,
            store,
        })
    }
}

fn parse_group_id(raw: &str, mode: Mode) -> Result<Option<i64>, String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    let group: i64 = raw
        .parse()
        .map_err(|_| format!("TELEGRAM_GROUP_ID is not a number: {raw}"))?;
    if group >= 0 {
        return Err(format!(
            "TELEGRAM_GROUP_ID must be a group ID, which is negative: {raw}"
        ));
    }
    if mode != Mode::Thread {
        return Err("TELEGRAM_GROUP_ID requires MODE=Thread.".to_owned());
    }
    Ok(Some(group))
}

fn parse_mode(raw: &str) -> Result<Mode, String> {
    match raw.trim() {
        "" | "Chat" => Ok(Mode::Chat),
        "Thread" => Ok(Mode::Thread),
        other => Err(format!("MODE must be Chat or Thread, got {other}")),
    }
}

fn var_dir() -> PathBuf {
    if let Ok(dir) = env::var("MAX_VAR") {
        if !dir.is_empty() {
            return PathBuf::from(dir);
        }
    }
    if let Some(root) = workspace_root() {
        return root.join("var");
    }
    PathBuf::from("var")
}

fn instance_lock_path() -> PathBuf {
    #[cfg(windows)]
    {
        if let Ok(dir) = env::var("LOCALAPPDATA") {
            if !dir.is_empty() {
                return PathBuf::from(dir).join("max-bridge").join("bridge.lock");
            }
        }
    }
    #[cfg(not(windows))]
    {
        if let Ok(dir) = env::var("XDG_RUNTIME_DIR") {
            if !dir.is_empty() {
                return PathBuf::from(dir).join("max-bridge.lock");
            }
        }
        if let Ok(dir) = env::var("TMPDIR").or_else(|_| env::var("TEMP")) {
            if !dir.is_empty() {
                return PathBuf::from(dir).join("max-bridge.lock");
            }
        }
    }
    var_dir().join("bridge.lock")
}

fn hold_bridge_instance() -> Result<BridgeInstance, String> {
    let path = instance_lock_path();
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(|err| err.to_string())?;
    }
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|err| format!("cannot open {}: {err}", path.display()))?;
    file.try_lock_exclusive()
        .map_err(|err| instance_lock_err(&path, err))?;
    let _ = file.set_len(0);
    let _ = writeln!(&file, "{}", std::process::id());
    let _ = file.sync_all();
    Ok(BridgeInstance { _lock: file })
}

fn instance_lock_err(path: &std::path::Path, err: std::io::Error) -> String {
    if instance_lock_busy(&err) {
        "another bridge is already running on this computer".to_owned()
    } else {
        format!("cannot lock {}: {err}", path.display())
    }
}

fn instance_lock_busy(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::WouldBlock
        || err
            .raw_os_error()
            .is_some_and(|code| code == 33 || code == 11)
}

fn workspace_root() -> Option<PathBuf> {
    let mut dir = env::current_exe().ok()?;
    dir.pop();
    for _ in 0..6 {
        let marker = dir.join("Cargo.toml");
        if marker.is_file() {
            if let Ok(text) = fs::read_to_string(&marker) {
                if text.contains("max-bridge") {
                    return Some(dir);
                }
            }
        }
        if !dir.pop() {
            break;
        }
    }
    None
}

fn env_path() -> PathBuf {
    env::var("MAX_ENV_PATH")
        .ok()
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| var_dir().join("bridge.env"))
}

fn data_path(key: &str, name: &str) -> PathBuf {
    env::var(key)
        .ok()
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| var_dir().join(name))
}

fn parse_allowed_ids(raw: &str) -> Result<Vec<i64>, String> {
    let mut ids = Vec::new();
    for part in raw.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let id: i64 = part.parse().map_err(|_| {
            format!("TELEGRAM_ALLOWED_USER_IDS has a value that is not a number: {part}")
        })?;
        ids.push(id);
    }
    if ids.is_empty() {
        return Err("TELEGRAM_ALLOWED_USER_IDS is empty".into());
    }
    Ok(ids)
}

fn read_env_file(path: &std::path::Path) -> HashMap<String, String> {
    let mut values = HashMap::new();
    let Ok(raw) = fs::read_to_string(path) else {
        return values;
    };
    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let value = value.trim().trim_matches('"').trim_matches('\'');
        values.insert(key.trim().to_owned(), value.to_owned());
    }
    values
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LinkState {
    Off,
    Connecting,
    Ready,
}

fn history_allowed(link: LinkState) -> bool {
    link == LinkState::Ready
}

async fn refuse_history(
    http: &Http,
    config: &Config,
    link: LinkState,
    panels: &mut HashMap<i64, i64>,
    tg_user: i64,
    status_thread: Option<i64>,
) {
    bridge_note!("history refused while MAX is {link:?}");
    sync_controls(http, config, link, panels).await;
    let _ = post_status(
        http,
        config,
        tg_user,
        status_thread,
        text::HISTORY_NOT_READY,
    )
    .await;
}

fn is_setup_command(text: &str) -> bool {
    let text = text.trim().to_lowercase();
    text == "/setup" || text.starts_with("/setup@") || text == text::SETUP.to_lowercase()
}

fn is_logout_command(text: &str) -> bool {
    let text = text.trim().to_lowercase();
    text == "/logout" || text.starts_with("/logout@") || text == text::SIGN_OUT.to_lowercase()
}

fn session_rejected(note: &str) -> bool {
    note.contains("saved MAX session was rejected")
        || note.contains("FAIL_LOGIN_TOKEN")
        || note.contains("FAIL_WRONG_PASSWORD")
        || note.contains("login.token")
        || note.contains("login.cred")
}

fn panel_text(link: LinkState) -> &'static str {
    match link {
        LinkState::Off => text::PANEL_OFF,
        LinkState::Connecting => text::PANEL_CONNECTING,
        LinkState::Ready => text::PANEL_READY,
    }
}

fn mini_app_button(link: LinkState) -> Value {
    let label = match link {
        LinkState::Ready => text::ADD_CONTACT,
        LinkState::Off | LinkState::Connecting => text::SETUP,
    };
    json!({
        "text": label,
        "web_app": {"url": auth_http::MINI_APP_URL}
    })
}

fn is_cleanup_command(text: &str) -> bool {
    let text = text.trim().to_lowercase();
    text == "/cleanup" || text.starts_with("/cleanup@")
}

/// The private panel. In group mode, the history buttons are on the group panel.
fn private_panel_markup(link: LinkState, grouped: bool, old_topics: bool) -> Value {
    if !grouped {
        return panel_markup(link);
    }
    let mut rows = vec![json!([mini_app_button(link)])];
    if old_topics {
        rows.push(json!([{"text": text::DELETE_OLD_TOPICS, "callback_data": "cleanup"}]));
    }
    json!({"inline_keyboard": rows})
}

/// The group panel. Telegram refuses mini app buttons in groups.
fn group_panel_markup(link: LinkState) -> Value {
    match link {
        LinkState::Off | LinkState::Connecting => json!({"inline_keyboard": []}),
        LinkState::Ready => json!({
            "inline_keyboard": [
                [{"text": text::LOAD_HISTORY, "callback_data": "history"}],
                [{"text": text::RELOAD_HISTORY, "callback_data": "reread"}],
                [{"text": text::SIGN_OUT, "callback_data": "logout"}]
            ]
        }),
    }
}

fn group_panel_text(link: LinkState) -> &'static str {
    match link {
        LinkState::Ready => text::PANEL_READY,
        LinkState::Off | LinkState::Connecting => text::GROUP_PANEL_SIGN_IN,
    }
}

fn panel_markup(link: LinkState) -> Value {
    match link {
        LinkState::Off | LinkState::Connecting => json!({
            "inline_keyboard": [[mini_app_button(link)]]
        }),
        LinkState::Ready => json!({
            "inline_keyboard": [
                [mini_app_button(link)],
                [{"text": text::LOAD_HISTORY, "callback_data": "history"}],
                [{"text": text::RELOAD_HISTORY, "callback_data": "reread"}],
                [{"text": text::SIGN_OUT, "callback_data": "logout"}]
            ]
        }),
    }
}

fn command_list(link: LinkState) -> Value {
    match link {
        LinkState::Ready => json!([
            {"command": "history", "description": text::LOAD_HISTORY.to_lowercase()},
            {"command": "reread", "description": text::RELOAD_HISTORY.to_lowercase()},
            {"command": "logout", "description": text::SIGN_OUT.to_lowercase()}
        ]),
        LinkState::Connecting => json!([]),
        LinkState::Off => json!([
            {"command": "setup", "description": text::SETUP.to_lowercase()}
        ]),
    }
}

fn sent_message_id(payload: &Value) -> Option<i64> {
    payload
        .get("result")
        .and_then(|result| result.get("message_id"))
        .and_then(Value::as_i64)
}

async fn max_event(client: Option<&mut Client>) -> Option<Event> {
    match client {
        Some(client) => client.next_event().await,
        None => std::future::pending().await,
    }
}

enum Wake {
    Max(Option<Event>),
    Telegram(Result<Vec<Update>, String>),
    TelegramStopped,
    Tick,
    Outbox,
    Auth { changed: bool },
}

#[derive(Default)]
struct Outbox {
    lanes: HashMap<i64, Vec<Message>>,
    tries: HashMap<i64, u32>,
    wait_until: HashMap<i64, u64>,
    /// Queued history messages. `true` sends one without a sound.
    history: HashMap<(i64, i64), bool>,
    /// The newest peer read mark of each chat whose history is loading.
    read_marks: HashMap<i64, i64>,
    /// Group mode: history is paced, live messages go first, and a rate limit pauses
    /// every lane, because all lanes share the group limit.
    grouped: bool,
    paused_until: u64,
    history_after: u64,
    /// MAX chats, with contact names, that need a topic (group mode).
    wanted_topics: Vec<(i64, String)>,
    /// History results to post after the queued history is sent (group mode).
    done_notes: Vec<DoneNote>,
    /// Sent history messages that get their status reaction after the load (group mode).
    waiting_statuses: VecDeque<Message>,
    /// Whether the history being queued is a reload, which makes no sound.
    reread: bool,
    /// Media of queued messages that is already in Telegram, so a retry skips it.
    sent_media: HashSet<SentMedia>,
    /// Group mode: history that goes through the private chat.
    staging: staging::Staging,
}

/// Telegram chat, MAX chat, MAX message, and the position of the media in the message.
type SentMedia = (i64, i64, i64, usize);

struct DoneNote {
    /// The MAX chat of a one-chat load. `None` is a load of all chats.
    chat: Option<i64>,
    text: &'static str,
}

impl Outbox {
    fn clear_queued(&mut self) {
        *self = Outbox {
            grouped: self.grouped,
            staging: std::mem::take(&mut self.staging).discarded(),
            ..Outbox::default()
        };
    }

    /// The time before which group mode doesn't send this lane.
    fn group_hold(&self, queue: &[Message]) -> u64 {
        if !self.grouped {
            return 0;
        }
        // A staged message has its own pace, because it goes to the private chat.
        let paced = queue
            .first()
            .is_some_and(|head| self.is_history(head) && !staging::stages(self, head));
        let pace = if paced { self.history_after } else { 0 };
        self.paused_until.max(pace)
    }

    fn is_history(&self, message: &Message) -> bool {
        message
            .chat_id
            .is_some_and(|chat_id| self.history.contains_key(&(chat_id, message.id)))
    }

    /// Whether the history message that the lane just sent gets a status reaction.
    /// `chat_queued` isn't used here, because it also counts live messages.
    fn shows_history_status(&self, lane: i64) -> bool {
        if !self.grouped {
            return true;
        }
        let left = self.lanes.get(&lane).map_or(0, |queue| {
            queue.iter().filter(|item| self.is_history(item)).count()
        });
        left < GROUP_HISTORY_STATUS_TAIL
    }

    /// Makes history wait for the calls that the bridge made to the group.
    fn sync_group_pace(&mut self) {
        if self.grouped {
            let slot = GROUP_NEXT_SLOT.load(Ordering::Relaxed);
            self.history_after = self.history_after.max(slot);
        }
    }

    /// When the next status that waits for the load can go. `None` while
    /// history is still loading.
    fn after_load_ready_at(&self) -> Option<u64> {
        (!self.waiting_statuses.is_empty() && !self.history_pending(None))
            .then(|| self.paused_until.max(self.history_after))
    }

    /// Keeps the newest peer read mark, for the statuses that are still waiting.
    fn note_read_mark(&mut self, mark: &max_client::ReadMark, me: Option<i64>) {
        if mark.user_id.is_some() && mark.user_id == me {
            return;
        }
        if let Some(known) = self.read_marks.get_mut(&mark.chat_id) {
            *known = (*known).max(mark.mark);
        }
    }

    fn history_pending(&self, chat: Option<i64>) -> bool {
        match chat {
            Some(chat) => {
                self.history.keys().any(|(id, _)| *id == chat) || self.staging.holds(chat)
            }
            None => {
                !self.history.is_empty()
                    || !self.wanted_topics.is_empty()
                    || self.staging.staged().next().is_some()
            }
        }
    }
}

async fn sync_controls(
    http: &Http,
    config: &Config,
    link: LinkState,
    panels: &mut HashMap<i64, i64>,
) {
    let grouped = config.group.is_some();
    let text = if grouped && link == LinkState::Ready {
        text::GROUP_PRIVATE_READY
    } else {
        panel_text(link)
    };
    let topics = if grouped {
        config.store.load_topics()
    } else {
        HashMap::new()
    };
    for user_id in &config.allowed {
        let old_topics = grouped && has_topics(&topics, *user_id);
        let markup = private_panel_markup(link, grouped, old_topics);
        let mut commands = command_list(link);
        if old_topics {
            if let Some(list) = commands.as_array_mut() {
                list.push(json!({
                    "command": "cleanup",
                    "description": text::DELETE_OLD_TOPICS.to_lowercase(),
                }));
            }
        }
        if let Err(err) = telegram(
            http,
            &config.token,
            "setMyCommands",
            json!({
                "commands": commands.clone(),
                "scope": {"type": "chat", "chat_id": user_id}
            }),
        )
        .await
        {
            bridge_note!("{err}");
        }
        if let Some(message_id) = panels.get(user_id).copied() {
            match telegram(
                http,
                &config.token,
                "editMessageText",
                json!({
                    "chat_id": user_id,
                    "message_id": message_id,
                    "text": text,
                    "reply_markup": markup.clone(),
                }),
            )
            .await
            {
                Ok(_) => continue,
                Err(err) if grouped && not_modified(&err) => continue,
                Err(err) => bridge_note!("{err}"),
            }
        }
        match telegram(
            http,
            &config.token,
            "sendMessage",
            json!({
                "chat_id": user_id,
                "text": text,
                "reply_markup": markup.clone(),
            }),
        )
        .await
        {
            Ok(payload) => {
                if let Some(message_id) = sent_message_id(&payload) {
                    panels.insert(*user_id, message_id);
                }
            }
            Err(err) => bridge_note!("{err}"),
        }
    }
    sync_group_panel(http, config, link, panels).await;
}

fn not_modified(err: &str) -> bool {
    err.to_ascii_lowercase().contains("message is not modified")
}

fn has_topics(topics: &HashMap<String, Topic>, tg_chat: i64) -> bool {
    let prefix = format!("{tg_chat}:");
    topics.keys().any(|key| key.starts_with(&prefix))
}

fn commands_topic(config: &Config) -> Option<i64> {
    config
        .store
        .load_setting(SETTING_COMMANDS_TOPIC)
        .and_then(|raw| raw.parse().ok())
}

/// The topic of the group that holds commands, history status, and alerts.
async fn ensure_commands_topic(http: &Http, config: &Config, group: i64) -> Option<i64> {
    if let Some(thread_id) = commands_topic(config) {
        return Some(thread_id);
    }
    let created = telegram(
        http,
        &config.token,
        "createForumTopic",
        json!({"chat_id": group, "name": text::BOT_COMMANDS_TOPIC}),
    )
    .await;
    match created {
        Ok(payload) => {
            let thread_id = payload
                .get("result")
                .and_then(|result| result.get("message_thread_id"))
                .and_then(Value::as_i64)?;
            config
                .store
                .save_setting(SETTING_COMMANDS_TOPIC, &thread_id.to_string());
            Some(thread_id)
        }
        Err(err) => {
            bridge_note!("bot commands topic failed: {err}");
            None
        }
    }
}

/// Updates the pinned panel in the bot commands topic, and creates both if they're gone.
async fn sync_group_panel(
    http: &Http,
    config: &Config,
    link: LinkState,
    panels: &mut HashMap<i64, i64>,
) {
    let Some(group) = config.group else {
        return;
    };
    if let Err(err) = telegram(
        http,
        &config.token,
        "setMyCommands",
        json!({
            "commands": command_list(link),
            "scope": {"type": "chat", "chat_id": group}
        }),
    )
    .await
    {
        bridge_note!("{err}");
    }
    let text = group_panel_text(link);
    let markup = group_panel_markup(link);
    if let Some(message_id) = panels.get(&group).copied() {
        match telegram(
            http,
            &config.token,
            "editMessageText",
            json!({
                "chat_id": group,
                "message_id": message_id,
                "text": text,
                "reply_markup": markup.clone(),
            }),
        )
        .await
        {
            Ok(_) => return,
            Err(err) if not_modified(&err) => return,
            Err(err) => bridge_note!("{err}"),
        }
    }
    for _ in 0..2 {
        let Some(thread_id) = ensure_commands_topic(http, config, group).await else {
            return;
        };
        let sent = telegram(
            http,
            &config.token,
            "sendMessage",
            json!({
                "chat_id": group,
                "message_thread_id": thread_id,
                "text": text,
                "reply_markup": markup.clone(),
            }),
        )
        .await;
        match sent {
            Ok(payload) => {
                let Some(message_id) = sent_message_id(&payload) else {
                    return;
                };
                panels.insert(group, message_id);
                config
                    .store
                    .save_setting(SETTING_GROUP_PANEL, &message_id.to_string());
                if let Err(err) = telegram(
                    http,
                    &config.token,
                    "pinChatMessage",
                    json!({
                        "chat_id": group,
                        "message_id": message_id,
                        "disable_notification": true
                    }),
                )
                .await
                {
                    bridge_note!("group panel pin failed: {err}");
                }
                return;
            }
            Err(err) if thread_missing(&err) => {
                config.store.save_setting(SETTING_COMMANDS_TOPIC, "");
            }
            Err(err) => {
                bridge_note!("{err}");
                return;
            }
        }
    }
}

/// What the group lacks for the bridge, from the `getChat` and `getChatMember` results.
fn group_gaps(chat: &Value, member: &Value) -> Vec<&'static str> {
    let flag = |value: &Value, name: &str| value.get(name).and_then(Value::as_bool) == Some(true);
    let mut gaps = Vec::new();
    if !flag(chat, "is_forum") {
        gaps.push(text::GROUP_GAP_TOPICS);
    }
    if member.get("status").and_then(Value::as_str) != Some("administrator") {
        gaps.push(text::GROUP_GAP_ADMIN);
        return gaps;
    }
    for (right, label) in [
        ("can_manage_topics", text::GROUP_GAP_MANAGE_TOPICS),
        ("can_delete_messages", text::GROUP_GAP_DELETE),
        ("can_pin_messages", text::GROUP_GAP_PIN),
    ] {
        if !flag(member, right) {
            gaps.push(label);
        }
    }
    gaps
}

/// The bot's user ID, which is the part of the token before the colon.
fn bot_id(token: &str) -> Option<i64> {
    token.split(':').next()?.parse().ok()
}

/// Tells the allowed users if the configured group can't work.
async fn check_group(http: &Http, config: &Config, group: i64) {
    let chat = telegram(http, &config.token, "getChat", json!({"chat_id": group})).await;
    let member = telegram(
        http,
        &config.token,
        "getChatMember",
        json!({"chat_id": group, "user_id": bot_id(&config.token)}),
    )
    .await;
    let alert = match (chat, member) {
        (Ok(chat), Ok(member)) => {
            let gaps = group_gaps(&chat["result"], &member["result"]);
            if gaps.is_empty() {
                return;
            }
            format!("{} {}", text::GROUP_NOT_READY, gaps.join(", "))
        }
        (Err(err), _) | (_, Err(err)) => {
            bridge_note!("group check failed: {err}");
            text::GROUP_UNREACHABLE.to_owned()
        }
    };
    bridge_note!("{alert}");
    notify_private(http, config, &alert).await;
}

/// Clears the stored state that belongs to one Telegram chat when the destination changes.
/// Message IDs are unique only inside one chat.
fn reset_for_destination(
    store: &Store,
    group: Option<i64>,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
) -> bool {
    let next = group
        .map(|id| id.to_string())
        .unwrap_or_else(|| "private".to_owned());
    let previous = store
        .load_setting(SETTING_DESTINATION)
        .unwrap_or_else(|| "private".to_owned());
    if previous == next {
        return false;
    }
    links.tg.clear();
    links.max.clear();
    store.save_links(links);
    receipts.inbound.clear();
    receipts.pending_marks.clear();
    store.save_receipts(receipts);
    map.clear();
    store.save_map(map);
    store.save_setting(SETTING_COMMANDS_TOPIC, "");
    store.save_setting(SETTING_GROUP_PANEL, "");
    store.save_setting(SETTING_DESTINATION, &next);
    true
}

async fn clear_reply_keyboard(http: &Http, config: &Config) {
    for user_id in &config.allowed {
        let Ok(payload) = telegram(
            http,
            &config.token,
            "sendMessage",
            json!({
                "chat_id": user_id,
                "text": text::PANEL_UPDATED,
                "reply_markup": {"remove_keyboard": true}
            }),
        )
        .await
        else {
            continue;
        };
        let Some(message_id) = sent_message_id(&payload) else {
            continue;
        };
        let _ = telegram(
            http,
            &config.token,
            "deleteMessage",
            json!({"chat_id": user_id, "message_id": message_id}),
        )
        .await;
    }
}

fn forget_session(store: &Store) {
    let _ = store.clear_session();
}

async fn ask_logout(http: &Http, config: &Config, asks: &mut HashMap<i64, i64>, user_id: i64) {
    if let Some(message_id) = asks.remove(&user_id) {
        let _ = telegram(
            http,
            &config.token,
            "deleteMessage",
            json!({"chat_id": user_id, "message_id": message_id}),
        )
        .await;
    }
    let mut body = json!({
        "chat_id": user_id,
        "text": text::LOGOUT_ASK,
        "reply_markup": {
            "inline_keyboard": [[
                {"text": text::YES, "callback_data": "logout_yes"},
                {"text": text::NO, "callback_data": "logout_no"}
            ]]
        }
    });
    if config.group == Some(user_id) {
        if let Some(thread_id) = commands_topic(config) {
            body["message_thread_id"] = json!(thread_id);
        }
    }
    let Ok(payload) = telegram(http, &config.token, "sendMessage", body).await else {
        return;
    };
    if let Some(message_id) = sent_message_id(&payload) {
        asks.insert(user_id, message_id);
    }
}

fn set_client(
    slot: &mut Option<Client>,
    published: &watch::Sender<Option<SessionLink>>,
    next: Option<Client>,
) {
    if let Some(client) = next.as_ref() {
        let mut abort = MAX_ABORT.lock().unwrap_or_else(|err| err.into_inner());
        *abort = Some(client.abort_handle());
        expect_max(true);
    }
    // A new client is not connected until MAX sends Ready.
    winrunner_events::set_max_connected(false);
    let _ = published.send(next.as_ref().map(Client::link));
    *slot = next;
}

async fn begin_logout(
    config: &Config,
    http: &Http,
    client: &mut Option<Client>,
    session_link: &watch::Sender<Option<SessionLink>>,
    link: &mut LinkState,
    me: &mut Option<i64>,
    panels: &mut HashMap<i64, i64>,
    logout_asks: &mut HashMap<i64, i64>,
    user_id: i64,
) {
    set_client(client, session_link, None);
    expect_max(false);
    *link = LinkState::Off;
    *me = None;
    forget_session(&config.store);
    sync_controls(http, config, *link, panels).await;
    ask_logout(http, config, logout_asks, user_id).await;
}

async fn close_logout_ask(
    http: &Http,
    config: &Config,
    asks: &mut HashMap<i64, i64>,
    user_id: i64,
) {
    let Some(message_id) = asks.remove(&user_id) else {
        return;
    };
    let _ = telegram(
        http,
        &config.token,
        "deleteMessage",
        json!({"chat_id": user_id, "message_id": message_id}),
    )
    .await;
}

async fn run(config: Config) -> Result<(), String> {
    let mut map = config.store.load_map();
    let mut links = config.store.load_links();
    let mut receipts = config.store.load_receipts();
    let mut topics = config.store.load_topics();
    let mut offset = config.store.load_offset();
    let mut seen = config.store.load_seen();
    let mut ready_count = 0u32;
    if reset_for_destination(
        &config.store,
        config.group,
        &mut map,
        &mut links,
        &mut receipts,
    ) {
        bridge_note!("telegram destination changed: cleared stored message links");
    }
    bridge_note!(
        "mode is {}",
        match config.mode {
            Mode::Chat => "Chat",
            Mode::Thread => "Thread",
        }
    );
    let auth = auth_http::AuthHub::new(Arc::clone(&config.store));
    let mut auth_notes = auth.subscribe();
    let auth_page = auth.clone();
    tokio::spawn(async move {
        if let Err(err) = auth_page.listen().await {
            bridge_note!("auth page failed: {err}");
        }
    });
    let (session_link, contacts_link) = watch::channel(None::<SessionLink>);
    let contacts_dir = var_dir();
    let mini_auth = auth.clone();
    tokio::spawn(async move {
        if let Err(err) = auth_http::listen_mini(mini_auth, contacts_link, contacts_dir).await {
            bridge_note!("mini app failed: {err}");
        }
    });
    let mut http = telegram_http().await?;
    clear_reply_keyboard(&http, &config).await;
    if let Some(group) = config.group {
        bridge_note!("group mode, telegram group {group}");
        check_group(&http, &config, group).await;
    }
    // getUpdates runs on its own task. The main thread only watches it.
    let (mut offset_tx, mut poll_rx) = start_telegram(&config.token, offset);
    let mut tick = tokio::time::interval(Duration::from_secs(30));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut client = None;
    let mut link = LinkState::Off;
    if config
        .store
        .read_session()
        .map_err(|err| err.to_string())?
        .is_some()
    {
        match Client::start(Arc::clone(&config.store)).await {
            Ok(started) => {
                set_client(&mut client, &session_link, Some(started));
                link = LinkState::Connecting;
            }
            Err(err) => bridge_note!("{err}"),
        }
    }
    let mut panels = HashMap::new();
    if let (Some(group), Some(message_id)) = (
        config.group,
        config
            .store
            .load_setting(SETTING_GROUP_PANEL)
            .and_then(|raw| raw.parse::<i64>().ok()),
    ) {
        panels.insert(group, message_id);
    }
    let mut logout_asks = HashMap::new();
    sync_controls(&http, &config, link, &mut panels).await;
    bridge_note!("listening");
    winrunner_events::emit_flow(
        "max.poll.start",
        winrunner_events::FlowDirection::Internal,
        "Bridge listeners active",
        None,
        winrunner_events::FlowStatus::Ok,
        None,
    );
    let mut me: Option<i64> = None;
    let mut echoes = HashSet::<i64>::new();
    let mut outbox = Outbox {
        grouped: config.group.is_some(),
        ..Outbox::default()
    };
    staging::delete_leftovers(&config, &http).await;
    if config.group.is_some() && config.mode == Mode::Thread {
        outbox.staging.private = config.allowed.first().copied();
    }
    loop {
        beat();
        refresh_winrunner_workers();
        refresh_winrunner_outbox_lag(&outbox);
        if client.is_none() && config.store.read_session().ok().flatten().is_some() {
            bridge_note!("MAX client stopped; starting again");
            tokio::time::sleep(Duration::from_secs(2)).await;
            beat();
            match Client::start(Arc::clone(&config.store)).await {
                Ok(started) => {
                    set_client(&mut client, &session_link, Some(started));
                    link = LinkState::Connecting;
                    sync_controls(&http, &config, link, &mut panels).await;
                }
                Err(err) => {
                    record_error("max", &err.to_string());
                    bridge_note!("{err}");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            }
        } else if client.is_none() {
            expect_max(false);
        }
        if link == LinkState::Ready {
            if let Some(active) = client.as_mut() {
                if outbox_wake(&outbox, unix_secs()) == Some(Duration::ZERO) {
                    flush_outbox(
                        &config,
                        &mut http,
                        active,
                        &mut map,
                        &mut links,
                        &mut receipts,
                        &mut topics,
                        me,
                        &mut seen,
                        &mut outbox,
                    )
                    .await;
                }
            }
        }
        // A zero wait means that the message budget ran out: read MAX and Telegram, then
        // go on.
        let retry = (link == LinkState::Ready)
            .then(|| outbox_wake(&outbox, unix_secs()))
            .flatten();
        let retry_wait = retry.unwrap_or_default();
        let retry_in = retry_wait.as_secs();
        // A wait for the group pace is normal, so only a longer one is worth a note.
        let paced = outbox.history_after.saturating_sub(unix_secs());
        if retry_in > paced.max(GROUP_HISTORY_PACE_SECS) {
            bridge_note!("outbox waiting {retry_in}s before the next send");
        }
        let wake = tokio::select! {
            event = max_event(client.as_mut()) => Wake::Max(event),
            polled = poll_rx.recv() => match polled {
                Some(result) => Wake::Telegram(result),
                None => Wake::TelegramStopped,
            },
            _ = tick.tick() => Wake::Tick,
            _ = tokio::time::sleep(retry_wait), if retry.is_some() => Wake::Outbox,
            changed = auth_notes.changed() => Wake::Auth { changed: changed.is_ok() },
        };
        match wake {
            Wake::Auth { changed: false } => {}
            Wake::Auth { changed: true } => {
                if client.is_none() && config.store.read_session().ok().flatten().is_some() {
                    match Client::start(Arc::clone(&config.store)).await {
                        Ok(started) => {
                            set_client(&mut client, &session_link, Some(started));
                            link = LinkState::Connecting;
                            sync_controls(&http, &config, link, &mut panels).await;
                        }
                        Err(err) => bridge_note!("{err}"),
                    }
                }
            }
            Wake::Tick => {
                maybe_alert(&http, &config).await;
            }
            Wake::Outbox => {}
            Wake::TelegramStopped => {
                record_error("telegram", "poll task stopped");
                console_error("telegram poll stopped; starting again");
                let restarted = start_telegram(&config.token, offset);
                offset_tx = restarted.0;
                poll_rx = restarted.1;
            }
            Wake::Telegram(Err(_)) => {
                maybe_alert(&http, &config).await;
            }
            Wake::Telegram(Ok(updates)) => {
                let got_updates = !updates.is_empty();
                for update in updates {
                    offset = update.update_id.saturating_add(1);
                    config.store.save_offset(offset);
                    if let Err(err) = handle_update(
                        &config,
                        &mut http,
                        &mut client,
                        &session_link,
                        &mut link,
                        &mut map,
                        &mut links,
                        &mut receipts,
                        &mut topics,
                        &mut seen,
                        &mut echoes,
                        &mut me,
                        &mut panels,
                        &mut logout_asks,
                        &mut outbox,
                        &update,
                    )
                    .await
                    {
                        bridge_note!("{err}");
                    }
                }
                if got_updates {
                    let _ = offset_tx.send(offset);
                }
            }
            Wake::Max(None) => {
                set_client(&mut client, &session_link, None);
                if link != LinkState::Off {
                    link = LinkState::Off;
                    me = None;
                    sync_controls(&http, &config, link, &mut panels).await;
                }
            }
            Wake::Max(Some(event)) => match event {
                Event::Ready { me: id } => {
                    me = Some(id);
                    let restored = ready_count > 0;
                    ready_count = ready_count.saturating_add(1);
                    let became_ready = link != LinkState::Ready;
                    link = LinkState::Ready;
                    winrunner_events::set_max_connected(true);
                    if restored {
                        bridge_note!("MAX connection restored");
                    } else {
                        bridge_note!("MAX session is ready");
                    }
                    if became_ready {
                        sync_controls(&http, &config, link, &mut panels).await;
                    }
                    if let Some(active) = client.as_mut() {
                        if let Err(err) = flush_pending_marks(active, &config, &mut receipts).await
                        {
                            bridge_note!("pending mark flush failed: {err}");
                        }
                        if let Err(err) =
                            resync_out_receipts(active, &config, &mut http, &mut receipts, id).await
                        {
                            bridge_note!("receipt resync failed: {err}");
                        }
                        match catch_up(
                            &config,
                            &mut http,
                            active,
                            &mut map,
                            &mut links,
                            &mut receipts,
                            &mut topics,
                            me,
                            &mut seen,
                            &mut echoes,
                            &mut outbox,
                        )
                        .await
                        {
                            Ok(0) if restored && !outbox_pending(&outbox) => {
                                bridge_note!("no missed messages")
                            }
                            Ok(0) => {}
                            Ok(count) => bridge_note!("forwarded {count} missed messages"),
                            Err(err) => bridge_note!("catch-up failed: {err}"),
                        }
                    }
                }
                Event::Logged { note } => {
                    bridge_note!("{note}");
                    if note.contains("reconnecting") || session_rejected(&note) {
                        winrunner_events::set_max_connected(false);
                        record_error("max", &note);
                        maybe_alert(&http, &config).await;
                    }
                    if session_rejected(&note) {
                        let tell = link != LinkState::Off;
                        expect_max(false);
                        set_client(&mut client, &session_link, None);
                        link = LinkState::Off;
                        me = None;
                        sync_controls(&http, &config, link, &mut panels).await;
                        if tell {
                            notify_main(&http, &config, text::SESSION_REFRESH_FAILED).await;
                        }
                    }
                }
                Event::Contact { dialog, name } => {
                    if config.mode != Mode::Thread {
                        bridge_note!("contact saved, topic needs Thread mode");
                        continue;
                    }
                    let Some(active) = client.as_mut() else {
                        continue;
                    };
                    if config.group.is_some() {
                        // The outbox opens it, at the pace of the group limit.
                        outbox.wanted_topics.insert(0, (dialog, name));
                        continue;
                    }
                    let users = config.allowed.clone();
                    for tg_user in users {
                        if let Err(err) = open_history_topic(
                            &config,
                            &mut http,
                            active,
                            &mut topics,
                            tg_user,
                            dialog,
                            &name,
                        )
                        .await
                        {
                            bridge_note!("contact topic failed for chat {dialog}: {err}");
                        }
                    }
                }
                Event::Delivered(mark) => {
                    apply_delivery_status(&config, &mut http, &mut receipts, &mark).await;
                }
                Event::Read(mark) => {
                    outbox.note_read_mark(&mark, me);
                    apply_read_status(&config, &mut http, &mut receipts, &mark, me).await;
                }
                Event::Message(message) => {
                    let Some(active) = client.as_mut() else {
                        continue;
                    };
                    if echoes.contains(&message.id) {
                        for item in &message.media {
                            if let Media::Video { video_type, .. } = item {
                                bridge_note!(
                                    "max echo video id={} video_type={video_type:?}",
                                    message.id
                                );
                            }
                        }
                        if mark_seen_ready(&outbox, config.mode, &mut seen, &config.store, &message)
                        {
                            echoes.remove(&message.id);
                        }
                        continue;
                    }
                    if !is_unseen(&message, cursor_of(&seen, message.chat_id)) {
                        continue;
                    }
                    if !forward_message(&message, me) || skipped_status(&message) {
                        emit_skipped_flow(&message, me);
                        mark_seen_ready(&outbox, config.mode, &mut seen, &config.store, &message);
                        continue;
                    }
                    if let Some(chat_id) = message.chat_id {
                        let correlation_id =
                            winrunner_events::correlation_id(chat_id, message.id);
                        winrunner_events::emit_flow(
                            "max.message.received",
                            winrunner_events::FlowDirection::In,
                            &format!("MAX message chat={chat_id}"),
                            Some(&correlation_id),
                            winrunner_events::FlowStatus::Ok,
                            None,
                        );
                    }
                    enqueue_outbox(&mut outbox, config.mode, message, false);
                    flush_outbox(
                        &config,
                        &mut http,
                        active,
                        &mut map,
                        &mut links,
                        &mut receipts,
                        &mut topics,
                        me,
                        &mut seen,
                        &mut outbox,
                    )
                    .await;
                }
            },
        }
    }
}

fn cursor_of(seen: &HashMap<i64, Cursor>, chat_id: Option<i64>) -> Option<Cursor> {
    chat_id.and_then(|chat_id| seen.get(&chat_id).copied())
}

fn is_unseen(message: &Message, cursor: Option<Cursor>) -> bool {
    let Some(cursor) = cursor else {
        return true;
    };
    if message.time == 0 || cursor.time == 0 {
        return message.id > cursor.id;
    }
    message.time > cursor.time || (message.time == cursor.time && message.id > cursor.id)
}

fn skipped_status(message: &Message) -> bool {
    matches!(message.status.as_deref(), Some("REMOVED") | Some("EDITED"))
}

fn emit_skipped_flow(message: &Message, me: Option<i64>) {
    let Some(chat_id) = message.chat_id else {
        return;
    };
    let correlation_id = winrunner_events::correlation_id(chat_id, message.id);
    let summary = if skipped_status(message) {
        "MAX message skipped (REMOVED/EDITED status)"
    } else if !forward_message(message, me) {
        "MAX message skipped (not eligible to forward)"
    } else {
        "MAX message skipped"
    };
    winrunner_events::emit_flow(
        "max.message.skipped",
        winrunner_events::FlowDirection::In,
        summary,
        Some(&correlation_id),
        winrunner_events::FlowStatus::Skipped,
        None,
    );
}

fn take_missed(messages: Vec<Message>, cursor: Option<Cursor>) -> Vec<Message> {
    let mut missed: Vec<Message> = messages
        .into_iter()
        .filter(|message| is_unseen(message, cursor))
        .collect();
    missed.sort_by_key(|message| (message.time, message.id));
    missed.dedup_by(|left, right| left.id == right.id);
    missed
}

fn baseline_cursor(messages: &[Message]) -> Option<Cursor> {
    messages
        .iter()
        .max_by_key(|message| (message.time, message.id))
        .map(|message| Cursor {
            time: message.time,
            id: message.id,
        })
}

fn mark_seen(seen: &mut HashMap<i64, Cursor>, store: &Store, message: &Message) {
    let Some(chat_id) = message.chat_id else {
        return;
    };
    if !is_unseen(message, seen.get(&chat_id).copied()) {
        return;
    }
    seen.insert(
        chat_id,
        Cursor {
            time: message.time,
            id: message.id,
        },
    );
    store.save_seen(seen);
}

fn unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

async fn apply_out_status(
    config: &Config,
    http: &mut Http,
    receipts: &mut Receipts,
    max_message: i64,
    next: ReceiptStatus,
) {
    let Some(receipt) = receipts.out.get_mut(&max_message) else {
        return;
    };
    if !raise_out_status(receipt, next) {
        return;
    }
    let tg_chat = receipt.tg_chat;
    let tg_message = receipt.tg_message;
    let emoji = status_emoji(receipt.status);
    config.store.save_receipts(receipts);
    if let Err(err) = set_reaction(http, &config.token, tg_chat, tg_message, emoji).await {
        bridge_note!("reaction failed: {err}");
    }
}

async fn apply_delivery_status(
    config: &Config,
    http: &mut Http,
    receipts: &mut Receipts,
    mark: &max_client::DeliveryMark,
) {
    if mark.message_ids.is_empty() {
        return;
    }
    for max_id in &mark.message_ids {
        apply_out_status(config, http, receipts, *max_id, ReceiptStatus::Arrived).await;
    }
}

async fn apply_read_status(
    config: &Config,
    http: &mut Http,
    receipts: &mut Receipts,
    mark: &max_client::ReadMark,
    me: Option<i64>,
) {
    let mut targets: Vec<i64> = mark.message_ids.clone();
    if targets.is_empty() && mark.mark > 0 {
        targets = receipts
            .out
            .iter()
            .filter(|(_, item)| {
                item.max_chat == mark.chat_id
                    && item.time > 0
                    && item.time <= mark.mark
                    && item.status < ReceiptStatus::Read
                    && match mark.user_id {
                        Some(user) => Some(user) != me,
                        None => true,
                    }
            })
            .map(|(id, _)| *id)
            .collect();
    }
    for max_id in targets {
        apply_out_status(config, http, receipts, max_id, ReceiptStatus::Read).await;
    }
}

async fn flush_pending_marks(
    client: &Client,
    config: &Config,
    receipts: &mut Receipts,
) -> Result<(), String> {
    if receipts.pending_marks.is_empty() {
        return Ok(());
    }
    let pending = std::mem::take(&mut receipts.pending_marks);
    let mut left = Vec::new();
    for item in pending {
        match client
            .mark_read(item.max_chat, item.max_message, item.mark)
            .await
        {
            Ok(()) => {}
            Err(err) => {
                bridge_note!("mark read failed: {err}");
                left.push(item);
            }
        }
    }
    receipts.pending_marks = left;
    config.store.save_receipts(receipts);
    Ok(())
}

async fn resync_out_receipts(
    client: &Client,
    config: &Config,
    http: &mut Http,
    receipts: &mut Receipts,
    me: i64,
) -> Result<(), String> {
    for chat_id in pending_out_chats(receipts) {
        let peer_mark = peer_read_mark(client, chat_id, me).await;
        if peer_mark <= 0 {
            continue;
        }
        let ready: Vec<i64> = receipts
            .out
            .iter()
            .filter(|(_, item)| {
                item.max_chat == chat_id
                    && item.time > 0
                    && item.time <= peer_mark
                    && item.status < ReceiptStatus::Read
            })
            .map(|(id, _)| *id)
            .collect();
        for max_id in ready {
            apply_out_status(config, http, receipts, max_id, ReceiptStatus::Read).await;
        }
    }
    Ok(())
}

/// The newest read mark of anyone else in the chat, or 0 when there is none.
async fn peer_read_mark(client: &Client, chat_id: i64, me: i64) -> i64 {
    match client.chat_peer_marks(chat_id).await {
        Ok(marks) => marks
            .iter()
            .filter(|(user, _)| **user != me)
            .map(|(_, mark)| *mark)
            .max()
            .unwrap_or(0),
        Err(err) => {
            bridge_note!("chat marks failed for {chat_id}: {err}");
            0
        }
    }
}

/// Whether a history copy of this message shows a status. Saved messages
/// (chat 0) have no reader, and system events have no author.
fn has_history_status(message: &Message, me: Option<i64>) -> bool {
    message.control.is_none()
        && message.chat_id.is_some_and(|id| id != 0)
        && me.is_some_and(|id| message.sender == Some(id))
}

/// The receipt for a history copy. A saved status never moves backward.
fn history_receipt(
    previous: Option<&OutReceipt>,
    tg_chat: i64,
    tg_message: i64,
    max_chat: i64,
    time: i64,
    peer_mark: i64,
) -> OutReceipt {
    let mut receipt = OutReceipt {
        tg_chat,
        tg_message,
        max_chat,
        time,
        status: previous.map(|item| item.status).unwrap_or_default(),
    };
    if time > 0 && time <= peer_mark {
        raise_out_status(&mut receipt, ReceiptStatus::Read);
    }
    receipt
}

/// Puts the status reaction on the Telegram copy of the user's own message.
async fn track_history_status(
    config: &Config,
    http: &Http,
    links: &Links,
    receipts: &mut Receipts,
    outbox: &Outbox,
    message: &Message,
    me: Option<i64>,
) -> Result<(), String> {
    if !has_history_status(message, me) {
        return Ok(());
    }
    let Some(chat_id) = message.chat_id else {
        return Ok(());
    };
    let Some(tg_message) = links.max.get(&message.id).copied() else {
        return Ok(());
    };
    // `links` holds the copy sent to the last destination, so use that chat.
    let Some(tg_chat) = config.destinations().last().copied() else {
        return Ok(());
    };
    let previous = receipts.out.get(&message.id).cloned();
    let peer_mark = outbox.read_marks.get(&chat_id).copied().unwrap_or(0);
    let receipt = history_receipt(
        previous.as_ref(),
        tg_chat,
        tg_message,
        chat_id,
        message.time,
        peer_mark,
    );
    if previous.as_ref().is_some_and(|item| {
        (item.tg_chat, item.tg_message, item.status)
            == (receipt.tg_chat, receipt.tg_message, receipt.status)
    }) {
        return Ok(());
    }
    let emoji = status_emoji(receipt.status);
    receipts.out.insert(message.id, receipt);
    config.store.save_receipts(receipts);
    if let Err(err) = set_reaction(http, &config.token, tg_chat, tg_message, emoji).await {
        // Forget the unshown status, so the next history load sends it again.
        match previous {
            Some(previous) => receipts.out.insert(message.id, previous),
            None => receipts.out.remove(&message.id),
        };
        config.store.save_receipts(receipts);
        return Err(err);
    }
    Ok(())
}

async fn handle_read_reaction(
    config: &Config,
    http: &mut Http,
    client: &mut Option<Client>,
    receipts: &mut Receipts,
    reaction: &MessageReactionUpdate,
) -> Result<(), String> {
    let Some(user) = reaction.user.as_ref() else {
        return Ok(());
    };
    // Message IDs repeat between chats, so only the destination chat counts.
    let from_destination = match config.group {
        Some(group) => reaction.chat.id == group && config.allowed.contains(&user.id),
        None => {
            reaction.chat.id > 0
                && (config.allowed.contains(&user.id) || config.allowed.contains(&reaction.chat.id))
        }
    };
    if !from_destination {
        return Ok(());
    }
    let eyes = reaction
        .new_reaction
        .iter()
        .any(|item| item.kind == "emoji" && item.emoji.as_deref() == Some(REACT_READ));
    if !eyes {
        return Ok(());
    }
    let Some(inbound) = receipts.inbound.get(&reaction.message_id).cloned() else {
        return Ok(());
    };
    let mark = if inbound.time > 0 {
        inbound.time
    } else {
        unix_ms()
    };
    if let Some(active) = client.as_ref() {
        match active
            .mark_read(inbound.max_chat, inbound.max_message, mark)
            .await
        {
            Ok(()) => return Ok(()),
            Err(err) => bridge_note!("mark read failed: {err}"),
        }
    }
    receipts.pending_marks.push(PendingMark {
        max_chat: inbound.max_chat,
        max_message: inbound.max_message,
        mark,
    });
    config.store.save_receipts(receipts);
    let _ = http;
    Ok(())
}

fn media_retryable(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("socket closed")
        || lower.contains("connection is quiet")
        || lower.contains("reconnect")
        || lower.contains("not responding")
        || lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("broken pipe")
        || lower.contains("connection reset")
        || lower.contains("forcibly closed")
}

fn media_deferred(err: &str) -> bool {
    err.starts_with("media deferred:")
}

#[cfg(test)]
fn note_pending_media(pending: &mut Vec<Message>, message: &Message) {
    if pending.iter().any(|item| item.id == message.id) {
        return;
    }
    pending.push(message.clone());
}

fn outbox_lane(mode: Mode, chat_id: i64) -> i64 {
    match mode {
        Mode::Thread => chat_id,
        Mode::Chat => SHARED_LANE,
    }
}

fn enqueue_outbox(outbox: &mut Outbox, mode: Mode, message: Message, history: bool) {
    let Some(chat_id) = message.chat_id else {
        return;
    };
    let message_id = message.id;
    if outbox.staging.contains(chat_id, message_id) {
        return;
    }
    let lane = outbox_lane(mode, chat_id);
    let queue = outbox.lanes.entry(lane).or_default();
    if let Some(index) = queue
        .iter()
        .position(|item| item.chat_id == Some(chat_id) && item.id == message_id)
    {
        if history {
            queue[index] = message;
        }
    } else {
        queue.push(message);
    }
    queue.sort_by_key(|item| (item.time, item.id));
    if history {
        outbox.history.insert((chat_id, message_id), false);
    }
}

fn due_lanes(outbox: &Outbox, now: u64) -> Vec<i64> {
    let mut lanes: Vec<i64> = outbox
        .lanes
        .iter()
        .filter(|(lane, queue)| {
            !queue.is_empty()
                && outbox.wait_until.get(lane).copied().unwrap_or(0) <= now
                && outbox.group_hold(queue) <= now
        })
        .map(|(lane, _)| *lane)
        .collect();
    lanes.sort_by_key(|lane| {
        let queue = outbox.lanes.get(lane);
        // Group mode finishes a chat with a live message before other chats' history.
        let history_only = outbox.grouped
            && queue.is_some_and(|queue| queue.iter().all(|item| outbox.is_history(item)));
        let (time, id) = queue
            .and_then(|queue| queue.first())
            .map(|message| (message.time, message.id))
            .unwrap_or((i64::MAX, i64::MAX));
        (history_only, time, id)
    });
    lanes
}

#[cfg(test)]
fn due_head(outbox: &Outbox, now: u64) -> Option<(i64, i64, i64)> {
    let lane = due_lanes(outbox, now).into_iter().next()?;
    let head = outbox.lanes.get(&lane)?.first()?;
    Some((lane, head.chat_id?, head.id))
}

fn head_pause_secs(err: &str) -> u64 {
    retry_after(err).unwrap_or(1).max(1)
}

fn hold_head(outbox: &mut Outbox, lane: i64, err: &str, now: u64) -> u32 {
    let tries = outbox.tries.entry(lane).or_insert(0);
    // A rate limit isn't a failed try, so a real error after it is still reported.
    if retry_after(err).is_none() {
        *tries = tries.saturating_add(1);
    }
    let attempt = (tries.saturating_sub(1) % PHOTO_DOWNLOAD_TRIES) + 1;
    let mut pause = head_pause_secs(err);
    // Group mode sends one history message per pace step, so a lane that keeps failing
    // must wait longer than the step.
    if outbox.grouped && retry_after(err).is_none() {
        pause = (u64::from(*tries) * 2 * GROUP_HISTORY_PACE_SECS).min(60);
    }
    outbox
        .wait_until
        .insert(lane, now.saturating_add(pause));
    if outbox.grouped && retry_after(err).is_some() {
        outbox.paused_until = now.saturating_add(pause);
    }
    if should_log_pause("outbox", Some(err), pause) {
        bridge_log_line_level(
            "warn",
            &format!(
                "outbox lane {lane} paused {pause}s: {}",
                redact_telegram(err)
            ),
        );
    }
    attempt
}

fn pop_head(outbox: &mut Outbox, lane: i64, message_id: i64) {
    let removed = if let Some(queue) = outbox.lanes.get_mut(&lane) {
        if queue.first().is_some_and(|item| item.id == message_id) {
            Some(queue.remove(0))
        } else {
            None
        }
    } else {
        None
    };
    if let Some(chat_id) = removed.and_then(|message| message.chat_id) {
        outbox.history.remove(&(chat_id, message_id));
        outbox
            .sent_media
            .retain(|(_, chat, message, _)| (*chat, *message) != (chat_id, message_id));
        outbox.staging.direct.remove(&(chat_id, message_id));
    }
    let empty = match outbox.lanes.get(&lane) {
        Some(queue) => queue.is_empty(),
        None => true,
    };
    outbox.tries.remove(&lane);
    outbox.wait_until.remove(&lane);
    if empty {
        outbox.lanes.remove(&lane);
    }
}

fn outbox_pending(outbox: &Outbox) -> bool {
    outbox.lanes.values().any(|queue| !queue.is_empty()) || outbox.staging.staged().next().is_some()
}

fn refresh_winrunner_outbox_lag(outbox: &Outbox) {
    let now = unix_secs();
    let mut oldest = None::<u64>;
    for queue in outbox.lanes.values() {
        for message in queue {
            let Some(secs) = max_message_unix_secs(message.time) else {
                continue;
            };
            oldest = Some(oldest.map(|current| current.min(secs)).unwrap_or(secs));
        }
    }
    let lag = oldest
        .map(|stamp| now.saturating_sub(stamp))
        .unwrap_or(0);
    winrunner_events::set_outbox_lag_secs(lag);
}

fn max_message_unix_secs(unix_ms: i64) -> Option<u64> {
    let secs = unix_seconds(unix_ms)?;
    (secs >= 0).then_some(secs as u64)
}

fn refresh_winrunner_workers() {
    winrunner_events::set_worker_ages(max_beat_age(), telegram_age());
}

fn outbox_delay(outbox: &Outbox, now: u64) -> Option<u64> {
    let mut delay = outbox
        .after_load_ready_at()
        .map(|ready_at| ready_at.saturating_sub(now));
    if !outbox.wanted_topics.is_empty() {
        let ready_at = outbox.paused_until.max(outbox.history_after);
        let wait = ready_at.saturating_sub(now);
        delay = Some(delay.map_or(wait, |item: u64| item.min(wait)));
    }
    for (lane, queue) in &outbox.lanes {
        if queue.is_empty() {
            continue;
        }
        let ready_at = outbox
            .wait_until
            .get(lane)
            .copied()
            .unwrap_or(now)
            .max(outbox.group_hold(queue));
        if ready_at <= now {
            // `staging::wake` times the lanes that wait for a batch or the staging pace.
            let waits = queue
                .first()
                .is_some_and(|head| staging::gate(outbox, *lane, head, now) == staging::Gate::Wait);
            if waits {
                continue;
            }
            return Some(0);
        }
        let wait = ready_at.saturating_sub(now);
        delay = Some(delay.map(|item: u64| item.min(wait)).unwrap_or(wait));
    }
    delay
}

/// How long until the outbox has something to do. `None` if only an event can help.
fn outbox_wake(outbox: &Outbox, now: u64) -> Option<Duration> {
    let queued = outbox_delay(outbox, now).map(Duration::from_secs);
    let staged = staging::wake(outbox, now);
    queued.into_iter().chain(staged).min()
}

fn outbox_has_older(outbox: &Outbox, mode: Mode, message: &Message) -> bool {
    let Some(chat_id) = message.chat_id else {
        return false;
    };
    let lane = outbox_lane(mode, chat_id);
    let rank = (message.time, message.id);
    outbox
        .lanes
        .get(&lane)
        .into_iter()
        .flatten()
        .chain(outbox.staging.staged())
        .any(|item| item.chat_id == Some(chat_id) && (item.time, item.id) < rank)
}

fn mark_seen_ready(
    outbox: &Outbox,
    mode: Mode,
    seen: &mut HashMap<i64, Cursor>,
    store: &Store,
    message: &Message,
) -> bool {
    if outbox_has_older(outbox, mode, message) {
        return false;
    }
    mark_seen(seen, store, message);
    true
}

async fn flush_outbox(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    me: Option<i64>,
    seen: &mut HashMap<i64, Cursor>,
    outbox: &mut Outbox,
) -> usize {
    let mut sent = 0usize;
    let mut attempts = 0usize;
    'flush: loop {
        outbox.sync_group_pace();
        let now = unix_secs();
        let lanes = due_lanes(outbox, now);
        // Before the queued history, which takes every paced slot.
        let mut progressed = open_wanted_topic(config, http, client, topics, outbox).await;
        progressed |=
            staging::settle(config, http, client, links, receipts, topics, seen, outbox).await;
        for lane in lanes {
            let Some(head) = outbox
                .lanes
                .get(&lane)
                .and_then(|queue| queue.first())
                .cloned()
            else {
                continue;
            };
            let Some(chat_id) = head.chat_id else {
                pop_head(outbox, lane, head.id);
                progressed = true;
                continue;
            };
            let queued_history = outbox.history.get(&(chat_id, head.id)).copied();
            let history = queued_history.is_some();
            let silent = queued_history == Some(true);
            if outbox.grouped {
                if attempts >= GROUP_FLUSH_BUDGET {
                    break 'flush;
                }
                // A send earlier in this pass can start a pause or the history pace.
                if outbox.group_hold(std::slice::from_ref(&head)) > unix_secs() {
                    continue;
                }
            }
            let gate = staging::gate(outbox, lane, &head, unix_secs());
            if gate == staging::Gate::Wait {
                continue;
            }
            if outbox.grouped {
                if history && gate == staging::Gate::Send {
                    outbox.history_after = unix_secs() + GROUP_HISTORY_PACE_SECS;
                }
                attempts += 1;
            }
            let forwarded = if gate == staging::Gate::Stage {
                match staging::stage(
                    config, http, client, map, links, receipts, topics, me, outbox, lane, &head,
                )
                .await
                {
                    Ok(staged) => {
                        sent += usize::from(staged);
                        progressed |= staged;
                        continue;
                    }
                    Err(err) => Err(err),
                }
            } else {
                SILENT
                    .scope(
                        silent,
                        forward_max(
                            config, http, client, map, links, receipts, topics, &head, me, history,
                            &mut outbox.sent_media,
                        ),
                    )
                    .await
            };
            outbox.sync_group_pace();
            match forwarded {
                Ok(()) => {
                    if let Some(chat_id) = head.chat_id {
                        let correlation_id =
                            winrunner_events::correlation_id(chat_id, head.id);
                        winrunner_events::emit_flow(
                            "max.ack",
                            winrunner_events::FlowDirection::Out,
                            "MAX message handled",
                            Some(&correlation_id),
                            winrunner_events::FlowStatus::Ok,
                            None,
                        );
                    }
                    winrunner_events::note_message_forwarded();
                    winrunner_events::flow_clear();
                    pop_head(outbox, lane, head.id);
                    mark_seen(seen, &config.store, &head);
                    if history && outbox.shows_history_status(lane) {
                        if outbox.grouped {
                            outbox.waiting_statuses.push_back(head);
                        } else {
                            history_status(config, http, links, receipts, outbox, &head, me).await;
                        }
                    }
                    sent += 1;
                    progressed = true;
                }
                Err(err) => {
                    if err.starts_with("media deferred:") {
                        winrunner_events::flow_telegram_send_warn(&err);
                    }
                    winrunner_events::flow_clear();
                    let attempt = hold_head(outbox, lane, &err, unix_secs());
                    // For a rate limit, the warning that `hold_head` logs is enough.
                    if retry_after(&err).is_none() {
                        bridge_note!("send failed ({attempt}/{PHOTO_DOWNLOAD_TRIES}): {err}");
                        if !media_deferred(&err) && outbox.tries.get(&lane) == Some(&1) {
                            bridge_note!("telegram send failed");
                            record_error("telegram", &err);
                        }
                        if !media_deferred(&err) && attempt == 1 {
                            if let Ok(fresh) = telegram_http().await {
                                *http = fresh;
                            }
                        }
                    }
                }
            }
        }
        progressed |= send_waiting_status(config, http, links, receipts, outbox, me).await;
        if !progressed {
            break;
        }
    }
    post_done_notes(config, http, topics, outbox).await;
    sent
}

/// Sets one history status that waited for the load to end. Returns `true` if it did.
async fn send_waiting_status(
    config: &Config,
    http: &Http,
    links: &Links,
    receipts: &mut Receipts,
    outbox: &mut Outbox,
    me: Option<i64>,
) -> bool {
    outbox.sync_group_pace();
    let now = unix_secs();
    if !outbox.after_load_ready_at().is_some_and(|ready_at| ready_at <= now) {
        return false;
    }
    let Some(message) = outbox.waiting_statuses.pop_front() else {
        return false;
    };
    let shown = track_history_status(config, http, links, receipts, outbox, &message, me).await;
    outbox.sync_group_pace();
    let Err(err) = shown else {
        return true;
    };
    let Some(wait) = retry_after(&err) else {
        bridge_note!("reaction failed: {err}");
        return true;
    };
    outbox.paused_until = unix_secs() + wait.max(1);
    outbox.waiting_statuses.push_front(message);
    bridge_log_line_level(
        "warn",
        &format!("history status paused {wait}s: {}", redact_telegram(&err)),
    );
    false
}

/// Sets a history status now, and logs a failure.
async fn history_status(
    config: &Config,
    http: &Http,
    links: &Links,
    receipts: &mut Receipts,
    outbox: &Outbox,
    message: &Message,
    me: Option<i64>,
) {
    if let Err(err) =
        track_history_status(config, http, links, receipts, outbox, message, me).await
    {
        bridge_note!("reaction failed: {err}");
    }
}

/// Opens one topic that has no message to send. Returns `true` if it did.
async fn open_wanted_topic(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    topics: &mut HashMap<String, Topic>,
    outbox: &mut Outbox,
) -> bool {
    let Some(group) = config.group else {
        return false;
    };
    let now = unix_secs();
    if outbox.wanted_topics.is_empty() || outbox.paused_until.max(outbox.history_after) > now {
        return false;
    }
    let (chat_id, name) = outbox.wanted_topics.remove(0);
    outbox.history_after = now + GROUP_HISTORY_PACE_SECS;
    let opened = open_history_topic(config, http, client, topics, group, chat_id, &name).await;
    // The new topic and its photo take paced group slots.
    outbox.sync_group_pace();
    match opened {
        Ok(()) => true,
        Err(err) => {
            bridge_note!("topic failed for chat {chat_id}: {err}");
            if let Some(wait) = retry_after(&err) {
                outbox.paused_until = now + wait.max(1);
            }
            if telegram_temporary(&err) {
                outbox.wanted_topics.insert(0, (chat_id, name));
            }
            false
        }
    }
}

/// Takes the history results whose queued messages are all sent.
fn take_done_notes(outbox: &mut Outbox) -> Vec<DoneNote> {
    let (waiting, done): (Vec<_>, Vec<_>) = std::mem::take(&mut outbox.done_notes)
        .into_iter()
        .partition(|note| outbox.history_pending(note.chat));
    outbox.done_notes = waiting;
    done
}

async fn post_done_notes(
    config: &Config,
    http: &Http,
    topics: &HashMap<String, Topic>,
    outbox: &mut Outbox,
) {
    let Some(group) = config.group else {
        return;
    };
    for note in take_done_notes(outbox) {
        let thread_id = note
            .chat
            .and_then(|chat| topics.get(&topic_key(group, chat)))
            .map(|topic| topic.thread_id);
        if let Err(err) = post_status(http, config, group, thread_id, note.text).await {
            bridge_note!("history status failed: {err}");
            if telegram_temporary(&err) {
                if let Some(wait) = retry_after(&err) {
                    outbox.paused_until = unix_secs() + wait.max(1);
                }
                outbox.done_notes.push(note);
            }
        }
    }
}

async fn catch_up(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    me: Option<i64>,
    seen: &mut HashMap<i64, Cursor>,
    echoes: &mut HashSet<i64>,
    outbox: &mut Outbox,
) -> Result<usize, String> {
    let mut chats = client.chat_ids().await.map_err(|err| err.to_string())?;
    for chat_id in seen.keys().copied() {
        if !chats.contains(&chat_id) {
            chats.push(chat_id);
        }
    }
    chats.sort_unstable();
    'chats: for chat_id in chats {
        beat();
        let cursor = seen.get(&chat_id).copied();
        let mut from = unix_ms();
        let mut missed = Vec::new();
        for _ in 0..5 {
            let batch = match client.fetch_history(chat_id, 40, from).await {
                Ok(batch) => batch,
                Err(err) => {
                    bridge_note!("history read failed for chat {chat_id}: {err}");
                    if err.to_string().contains("too.many.requests") {
                        break 'chats;
                    }
                    break;
                }
            };
            if batch.is_empty() {
                break;
            }
            if cursor.is_none() {
                if let Some(head) = baseline_cursor(&batch) {
                    seen.insert(chat_id, head);
                    config.store.save_seen(seen);
                }
                break;
            }
            let oldest = batch
                .iter()
                .filter_map(|message| (message.time > 0).then_some(message.time))
                .min()
                .unwrap_or(from);
            let hit_old = batch.iter().any(|message| !is_unseen(message, cursor));
            missed.extend(take_missed(batch, cursor));
            if hit_old || oldest >= from {
                break;
            }
            from = oldest;
        }
        for message in take_missed(missed, seen.get(&chat_id).copied()) {
            if echoes.contains(&message.id) {
                if mark_seen_ready(outbox, config.mode, seen, &config.store, &message) {
                    echoes.remove(&message.id);
                }
                continue;
            }
            if !forward_message(&message, me) || skipped_status(&message) {
                emit_skipped_flow(&message, me);
                mark_seen_ready(outbox, config.mode, seen, &config.store, &message);
                continue;
            }
            enqueue_outbox(outbox, config.mode, message, false);
        }
    }
    Ok(flush_outbox(
        config, http, client, map, links, receipts, topics, me, seen, outbox,
    )
    .await)
}

fn forward_message(message: &Message, me: Option<i64>) -> bool {
    // Chat 0 is the saved-messages dialog. A note there is from this account,
    // and that is the one outgoing chat the bridge copies.
    if message.chat_id.is_none() {
        return false;
    }
    let own = me.is_some_and(|id| message.sender == Some(id));
    !own || message.chat_id == Some(0)
}

async fn forward_author(client: &Client, message: &Message) -> Option<String> {
    let source = message.forward.as_ref()?;
    let looked = lookup_name(client, source.sender).await;
    if !looked.is_empty() {
        return Some(looked);
    }
    source.name.clone().filter(|name| !name.is_empty())
}

fn header_prefix(
    forward_name: Option<&str>,
    own: bool,
    group: bool,
    chat_id: i64,
    sender: &str,
) -> String {
    if let Some(name) = forward_name.map(str::trim).filter(|name| !name.is_empty()) {
        return format!("{}{name}", text::FORWARDED_BY);
    }
    if own {
        return text::YOU.to_owned();
    }
    if group && chat_id != 0 && !sender.is_empty() {
        return sender.to_owned();
    }
    String::new()
}

fn message_stamp(unix_ms: i64) -> String {
    stamped_at(unix_ms, local_offset_secs(unix_ms))
}

fn stamped_at(unix_ms: i64, offset_secs: i32) -> String {
    let Some(secs) = unix_seconds(unix_ms) else {
        return String::new();
    };
    let local = secs.saturating_add(i64::from(offset_secs));
    if local < 0 {
        return String::new();
    }
    let days = local.div_euclid(86_400);
    let clock = local.rem_euclid(86_400) as u64;
    let hour = clock / 3_600;
    let min = (clock % 3_600) / 60;
    let sec = clock % 60;
    let (year, month, day) = civil_date(days);
    format!(
        "{day:02}.{month:02}.{:02} {hour:02}:{min:02}:{sec:02}",
        year.rem_euclid(100)
    )
}

fn unix_seconds(unix_ms: i64) -> Option<i64> {
    if unix_ms >= 1_000_000_000_000 {
        Some(unix_ms / 1000)
    } else if unix_ms >= 1_000_000_000 {
        Some(unix_ms)
    } else {
        None
    }
}

fn local_offset_secs(unix_ms: i64) -> i32 {
    let Some(secs) = unix_seconds(unix_ms) else {
        return 0;
    };
    let Ok(utc) = OffsetDateTime::from_unix_timestamp(secs) else {
        return 0;
    };
    UtcOffset::local_offset_at(utc)
        .map(|offset| offset.whole_seconds())
        .unwrap_or(0)
}

fn stamp_line(name: &str, stamp: &str) -> String {
    let name = name.trim();
    let stamp = stamp.trim();
    if name.is_empty() || stamp.is_empty() {
        return name.to_owned();
    }
    format!("{name}{SENDER_GAP}{stamp}")
}

fn history_header(name: &str, stamp: &str) -> String {
    let line = stamp_line(name, stamp);
    if !line.is_empty() {
        return line;
    }
    stamp.trim().to_owned()
}

async fn lookup_name(client: &Client, user_id: Option<i64>) -> String {
    let Some(user_id) = user_id else {
        return String::new();
    };
    for attempt in 0..2 {
        let name = client.user_name(user_id).await;
        if !name.is_empty() {
            return name;
        }
        if attempt == 0 {
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
    }
    String::new()
}

async fn forward_max(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    message: &Message,
    me: Option<i64>,
    history: bool,
    sent_media: &mut HashSet<SentMedia>,
) -> Result<(), String> {
    let Some(chat_id) = message.chat_id else {
        return Ok(());
    };
    let correlation_id = winrunner_events::flow_begin(chat_id, message.id);
    winrunner_events::emit_flow(
        "max.message.parsed",
        winrunner_events::FlowDirection::In,
        &format!("Decoded MAX message id={}", message.id),
        Some(&correlation_id),
        winrunner_events::FlowStatus::Ok,
        None,
    );
    let route_summary = format!(
        "Route to {} Telegram chat(s), mode={}",
        config.destinations().len(),
        match config.mode {
            Mode::Chat => "chat",
            Mode::Thread => "thread",
        }
    );
    winrunner_events::emit_flow(
        "bridge.route",
        winrunner_events::FlowDirection::Internal,
        &route_summary,
        Some(&correlation_id),
        winrunner_events::FlowStatus::Ok,
        None,
    );
    let sender = lookup_name(client, message.sender).await;
    let face = client.chat_face(chat_id).await;
    let system = message.control.is_some();
    let own = history && !system && me.is_some_and(|id| message.sender == Some(id));
    let forward_name = if system {
        None
    } else {
        forward_author(client, message).await
    };
    let stamp = message_stamp(message.time);
    let name = header_prefix(forward_name.as_deref(), own, face.group, chat_id, &sender);
    let bold_prefix = if history {
        history_header(&name, &stamp)
    } else {
        stamp_line(&name, &stamp)
    };
    let title = if chat_id == 0 {
        text::FAVORITES.to_owned()
    } else {
        face.label.clone()
    };
    let topic_sender = if own || system { "" } else { sender.as_str() };
    if history {
        if let Some(max_id) = message.reply_to {
            if !links.max.contains_key(&max_id) {
                bridge_note!("reply target {max_id} has no Telegram message");
            }
        }
    }
    let mut caption_used_text = false;
    let mut photo_urls = Vec::new();
    let trimmed: Message;
    let mut message = message;
    if !message.media.is_empty() {
        let label = topic_label(chat_id, &face, topic_sender);
        let topic_caption = if !bold_prefix.is_empty() {
            clip_caption(&join_name(&bold_prefix, &message.text))
        } else {
            media_caption(
                Mode::Thread,
                face.group && chat_id != 0,
                &sender,
                &title,
                &message.text,
                &stamp,
            )
        };
        let feed_caption = if !bold_prefix.is_empty() {
            clip_caption(&join_name(&bold_prefix, &message.text))
        } else {
            media_caption(Mode::Chat, false, &sender, &title, &message.text, &stamp)
        };
        let mut files = Vec::new();
        let mut deferred = None::<String>;
        let mut delivered_files = Vec::new();
        for (position, item) in message.media.iter().enumerate() {
            if let Media::Photo { url } = item {
                match download_photo(url).await {
                    Ok(bytes) => files.push((position, item, bytes)),
                    Err(err) => {
                        bridge_note!("photo left as a url: {err}");
                        photo_urls.push(url.clone());
                    }
                }
                continue;
            }
            match download_media(client, message, item).await {
                Ok(bytes) => files.push((position, item, bytes)),
                Err(err) => {
                    bridge_note!("media download failed: {err}");
                    if media_retryable(&err) {
                        deferred = Some(err);
                    }
                }
            }
        }
        if let Some(err) = deferred {
            if files.len() + photo_urls.len() < message.media.len() {
                return Err(format!("media deferred: {err}"));
            }
        }
        if !files.is_empty() {
            if label == "MAX" {
                bridge_note!("contact name is missing for chat {chat_id}");
            }
            let mut sent_any = false;
            for user_id in config.destinations() {
                let mut caption_left = true;
                for (position, item, bytes) in files.iter() {
                    let part = (*user_id, chat_id, message.id, *position);
                    if sent_media.contains(&part) {
                        caption_left = false;
                        sent_any = true;
                        if let Media::File { file_id, .. } = item {
                            delivered_files.push(*file_id);
                        }
                        continue;
                    }
                    let caption = if caption_left {
                        if config.mode == Mode::Thread {
                            topic_caption.as_str()
                        } else {
                            feed_caption.as_str()
                        }
                    } else {
                        ""
                    };
                    if let Err(err) = send_media(
                        http,
                        config,
                        client,
                        map,
                        links,
                        receipts,
                        topics,
                        *user_id,
                        chat_id,
                        message.id,
                        message.time,
                        message.reply_to,
                        &label,
                        caption,
                        &feed_caption,
                        item,
                        bytes,
                        history,
                        &bold_prefix,
                    )
                    .await
                    {
                        // A permanent error skips the file. A temporary one keeps the
                        // message queued.
                        if config.group.is_some() && telegram_temporary(&err) {
                            return Err(err);
                        }
                        bridge_note!("media send failed: {err}");
                        continue;
                    }
                    sent_media.insert(part);
                    caption_left = false;
                    sent_any = true;
                    if let Media::File { file_id, .. } = item {
                        delivered_files.push(*file_id);
                    }
                }
            }
            if !delivered_files.is_empty() {
                trimmed = without_file_cards(message, &delivered_files);
                message = &trimmed;
            }
            if sent_any || message.text.is_empty() {
                caption_used_text = sent_any && !message.text.trim().is_empty();
                if message.specials.is_empty() && photo_urls.is_empty() {
                    return Ok(());
                }
            }
        } else if message.text.is_empty() && message.specials.is_empty() && photo_urls.is_empty() {
            return Ok(());
        }
    }
    if !message.specials.is_empty() {
        let lead = if caption_used_text {
            ""
        } else {
            message.text.trim()
        };
        let lead = photo_fallback_body(lead, &photo_urls);
        let label = topic_label(chat_id, &face, topic_sender);
        return deliver_specials(
            config,
            http,
            client,
            map,
            links,
            receipts,
            topics,
            message,
            chat_id,
            &sender,
            &title,
            &bold_prefix,
            &label,
            &lead,
            history,
        )
        .await;
    }
    let body = if photo_urls.is_empty() {
        plain_body(message)
    } else {
        let lead = if caption_used_text {
            String::new()
        } else if !message.text.trim().is_empty() {
            message.text.trim().to_owned()
        } else {
            system_body(message).unwrap_or_default()
        };
        photo_fallback_body(&lead, &photo_urls)
    };
    match config.mode {
        Mode::Chat => {
            let heading = chat_heading(&sender, &title);
            if heading == "MAX" {
                bridge_note!("contact name is missing for chat {chat_id}");
            }
            let who = if !bold_prefix.is_empty() {
                bold_prefix.clone()
            } else {
                stamp_line(&heading, &stamp)
            };
            let text = clip(&format!("{who}\n\n{body}"), 4000);
            for user_id in config.destinations() {
                send_feed(
                    http,
                    config,
                    map,
                    links,
                    receipts,
                    *user_id,
                    &text,
                    chat_id,
                    message.id,
                    message.time,
                    &bold_prefix,
                    None,
                )
                .await?;
            }
        }
        Mode::Thread => {
            let label = topic_label(chat_id, &face, topic_sender);
            if label == "MAX" {
                bridge_note!("contact name is missing for chat {chat_id}");
            }
            let text = if !bold_prefix.is_empty() {
                clip(&join_name(&bold_prefix, &body), 4000)
            } else {
                clip(&body, 4000)
            };
            let reply_to = message
                .reply_to
                .and_then(|max_id| links.max.get(&max_id).copied());
            for user_id in config.destinations() {
                if let Err(err) = send_in_topic(
                    http,
                    config,
                    client,
                    topics,
                    links,
                    receipts,
                    *user_id,
                    chat_id,
                    message.id,
                    message.time,
                    &label,
                    &text,
                    reply_to,
                    &bold_prefix,
                    None,
                )
                .await
                {
                    // In a group, a send without a topic lands in General, where a
                    // reply can't reach MAX.
                    if history || config.group.is_some() {
                        return Err(err);
                    }
                    bridge_note!("topic send failed: {err}");
                    let fallback = if !bold_prefix.is_empty() {
                        clip(&join_name(&bold_prefix, &body), 4000)
                    } else {
                        let who = stamp_line(&chat_heading(&sender, &title), &stamp);
                        clip(&format!("{who}\n\n{body}"), 4000)
                    };
                    send_feed(
                        http,
                        config,
                        map,
                        links,
                        receipts,
                        *user_id,
                        &fallback,
                        chat_id,
                        message.id,
                        message.time,
                        &bold_prefix,
                        None,
                    )
                    .await?;
                }
            }
        }
    }
    Ok(())
}

/// The message without the cards of files that went to Telegram as documents.
fn without_file_cards(message: &Message, delivered: &[i64]) -> Message {
    let mut trimmed = message.clone();
    trimmed.specials.retain(|item| {
        !matches!(item, SpecialAttach::File { file_id: Some(id), .. } if delivered.contains(id))
    });
    trimmed
}

async fn deliver_specials(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    message: &Message,
    chat_id: i64,
    sender: &str,
    title: &str,
    bold_prefix: &str,
    label: &str,
    lead: &str,
    history: bool,
) -> Result<(), String> {
    for item in &message.specials {
        if let SpecialAttach::Unknown { raw } = item {
            record_untyped(chat_id, message.id, raw);
        }
    }
    let head = special_head(
        config.mode,
        bold_prefix,
        sender,
        title,
        &message_stamp(message.time),
    );
    if let Some(rich) = special_rich(&head, lead, &message.specials) {
        let plain = clip(&special_plain(&head, lead, &message.specials), 4000);
        relay_text(
            config,
            http,
            client,
            map,
            links,
            receipts,
            topics,
            message,
            chat_id,
            label,
            &plain,
            &head,
            Some(rich),
            history,
        )
        .await?;
    } else if !lead.is_empty() {
        let text = headed_text(config.mode, &head, lead);
        relay_text(
            config, http, client, map, links, receipts, topics, message, chat_id, label, &text,
            &head, None, history,
        )
        .await?;
    }
    let unknown = unknown_values(&message.specials);
    if unknown.is_empty() {
        return Ok(());
    }
    let json_text = clip(&unknown_text(&unknown), 4000);
    let shown = match config.mode {
        Mode::Chat if !head.is_empty() => clip(&format!("{head}\n\n{json_text}"), 4000),
        _ => json_text,
    };
    relay_text(
        config, http, client, map, links, receipts, topics, message, chat_id, label, &shown, "",
        None, history,
    )
    .await
}

async fn relay_text(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    message: &Message,
    chat_id: i64,
    label: &str,
    text: &str,
    bold_prefix: &str,
    rich: Option<Value>,
    history: bool,
) -> Result<(), String> {
    match config.mode {
        Mode::Chat => {
            if chat_heading_missing(bold_prefix) {
                bridge_note!("contact name is missing for chat {chat_id}");
            }
            for user_id in config.destinations() {
                send_feed(
                    http,
                    config,
                    map,
                    links,
                    receipts,
                    *user_id,
                    text,
                    chat_id,
                    message.id,
                    message.time,
                    bold_prefix,
                    rich.clone(),
                )
                .await?;
            }
        }
        Mode::Thread => {
            if label == "MAX" {
                bridge_note!("contact name is missing for chat {chat_id}");
            }
            let reply_to = message
                .reply_to
                .and_then(|max_id| links.max.get(&max_id).copied());
            for user_id in config.destinations() {
                if let Err(err) = send_in_topic(
                    http,
                    config,
                    client,
                    topics,
                    links,
                    receipts,
                    *user_id,
                    chat_id,
                    message.id,
                    message.time,
                    label,
                    text,
                    reply_to,
                    bold_prefix,
                    rich.clone(),
                )
                .await
                {
                    // In a group, a send without a topic lands in General, where a
                    // reply can't reach MAX.
                    if history || config.group.is_some() {
                        return Err(err);
                    }
                    bridge_note!("topic send failed: {err}");
                    send_feed(
                        http,
                        config,
                        map,
                        links,
                        receipts,
                        *user_id,
                        text,
                        chat_id,
                        message.id,
                        message.time,
                        bold_prefix,
                        rich.clone(),
                    )
                    .await?;
                }
            }
        }
    }
    Ok(())
}

fn chat_heading_missing(prefix: &str) -> bool {
    prefix == "MAX"
}

fn special_head(mode: Mode, bold_prefix: &str, sender: &str, title: &str, stamp: &str) -> String {
    if !bold_prefix.is_empty() {
        return bold_prefix.to_owned();
    }
    if mode == Mode::Chat {
        return stamp_line(&chat_heading(sender, title), stamp);
    }
    String::new()
}

fn headed_text(mode: Mode, head: &str, body: &str) -> String {
    match mode {
        Mode::Chat if !head.is_empty() => clip(&format!("{head}\n\n{body}"), 4000),
        Mode::Thread if !head.is_empty() => clip(&join_name(head, body), 4000),
        _ => clip(body, 4000),
    }
}

async fn send_feed(
    http: &mut Http,
    config: &Config,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    user_id: i64,
    text: &str,
    chat_id: i64,
    max_message: i64,
    max_time: i64,
    bold_prefix: &str,
    rich: Option<Value>,
) -> Result<(), String> {
    let message_id = send_text(http, config, user_id, None, None, text, bold_prefix, rich).await?;
    note_telegram_message(
        config,
        map,
        links,
        receipts,
        message_id,
        chat_id,
        max_message,
        max_time,
    );
    Ok(())
}

async fn send_in_topic(
    http: &mut Http,
    config: &Config,
    client: &mut Client,
    topics: &mut HashMap<String, Topic>,
    links: &mut Links,
    receipts: &mut Receipts,
    tg_user: i64,
    max_chat: i64,
    max_message: i64,
    max_time: i64,
    label: &str,
    text: &str,
    reply_to: Option<i64>,
    bold_prefix: &str,
    rich: Option<Value>,
) -> Result<(), String> {
    if let Some(private) = staging::stage_chat() {
        let sent = send_text(
            http,
            config,
            private,
            None,
            reply_to,
            text,
            bold_prefix,
            rich,
        )
        .await;
        staging::record(label, &sent);
        return sent.map(|_| ());
    }
    let name = topic_name(label);
    let key = topic_key(tg_user, max_chat);
    let thread_id =
        ensure_topic(http, config, client, topics, tg_user, max_chat, &key, &name).await?;
    let tg_message = match send_thread(
        http,
        config,
        tg_user,
        thread_id,
        text,
        reply_to,
        bold_prefix,
        rich.clone(),
    )
    .await
    {
        Ok(id) => id,
        Err(err) if thread_missing(&err) => {
            topics.remove(&key);
            config.store.save_topics(topics);
            let thread_id =
                ensure_topic(http, config, client, topics, tg_user, max_chat, &key, &name).await?;
            send_thread(
                http,
                config,
                tg_user,
                thread_id,
                text,
                reply_to,
                bold_prefix,
                rich,
            )
            .await?
        }
        Err(err) => return Err(err),
    };
    remember_link(links, tg_message, max_message);
    config.store.save_links(links);
    remember_inbound(
        receipts,
        &config.store,
        tg_message,
        max_chat,
        max_message,
        max_time,
    );
    Ok(())
}

async fn ensure_topic(
    http: &mut Http,
    config: &Config,
    client: &mut Client,
    topics: &mut HashMap<String, Topic>,
    tg_user: i64,
    max_chat: i64,
    key: &str,
    name: &str,
) -> Result<i64, String> {
    if let Some(topic) = topics.get(key).cloned() {
        if topic.name != name {
            match telegram(
                http,
                &config.token,
                "editForumTopic",
                json!({
                    "chat_id": tg_user,
                    "message_thread_id": topic.thread_id,
                    "name": name,
                }),
            )
            .await
            {
                Ok(_) => {
                    topics.insert(
                        key.to_owned(),
                        Topic {
                            thread_id: topic.thread_id,
                            name: name.to_owned(),
                            photo: topic.photo,
                        },
                    );
                    config.store.save_topics(topics);
                }
                Err(err) => bridge_note!("rename topic failed: {err}"),
            }
        }
        post_topic_photo(
            http,
            config,
            client,
            topics,
            tg_user,
            max_chat,
            key,
            topic.thread_id,
        )
        .await;
        return Ok(topic.thread_id);
    }
    let created = telegram(
        http,
        &config.token,
        "createForumTopic",
        json!({"chat_id": tg_user, "name": name}),
    )
    .await?;
    let thread_id = created
        .get("result")
        .and_then(|result| result.get("message_thread_id"))
        .and_then(Value::as_i64)
        .ok_or_else(|| "telegram createForumTopic did not return a topic".to_owned())?;
    topics.insert(
        key.to_owned(),
        Topic {
            thread_id,
            name: name.to_owned(),
            photo: false,
        },
    );
    config.store.save_topics(topics);
    post_topic_photo(
        http, config, client, topics, tg_user, max_chat, key, thread_id,
    )
    .await;
    Ok(thread_id)
}

async fn post_topic_photo(
    http: &Http,
    config: &Config,
    client: &mut Client,
    topics: &mut HashMap<String, Topic>,
    tg_user: i64,
    max_chat: i64,
    key: &str,
    thread_id: i64,
) {
    if topics.get(key).is_some_and(|topic| topic.photo) {
        return;
    }
    // A reload creates a new topic for the same chat, and it needs its own try.
    if !note_photo_try(&format!("{key}:{thread_id}")) {
        return;
    }
    let url = match client.chat_photo(max_chat).await {
        Ok(url) => url,
        Err(()) => {
            bridge_note!("topic photo failed");
            return;
        }
    };
    let Some(url) = url else {
        mark_topic_photo(config, topics, key);
        return;
    };
    let bytes = match download_public(&url).await {
        Ok(bytes) => bytes,
        Err(err) => {
            bridge_note!("topic photo failed: {err}");
            return;
        }
    };
    let mime = image_mime(&bytes);
    let fields = vec![
        ("chat_id".to_owned(), tg_user.to_string()),
        ("message_thread_id".to_owned(), thread_id.to_string()),
        // The photo only marks the topic, so it makes no sound.
        ("disable_notification".to_owned(), "true".to_owned()),
    ];
    if let Err(err) = telegram_file(
        http,
        &config.token,
        "sendPhoto",
        fields,
        "photo",
        image_name(mime),
        mime,
        &bytes,
    )
    .await
    {
        bridge_note!("topic photo failed: {err}");
        return;
    }
    mark_topic_photo(config, topics, key);
}

fn mark_topic_photo(config: &Config, topics: &mut HashMap<String, Topic>, key: &str) {
    if let Some(topic) = topics.get_mut(key) {
        topic.photo = true;
        config.store.save_topics(topics);
    }
}

fn note_photo_try(key: &str) -> bool {
    static TRIED: std::sync::OnceLock<std::sync::Mutex<HashSet<String>>> =
        std::sync::OnceLock::new();
    let tried = TRIED.get_or_init(|| std::sync::Mutex::new(HashSet::new()));
    let mut tried = tried.lock().unwrap_or_else(|err| err.into_inner());
    tried.insert(key.to_owned())
}

async fn send_thread(
    http: &mut Http,
    config: &Config,
    tg_user: i64,
    thread_id: i64,
    text: &str,
    reply_to: Option<i64>,
    bold_prefix: &str,
    rich: Option<Value>,
) -> Result<i64, String> {
    send_text(
        http,
        config,
        tg_user,
        Some(thread_id),
        reply_to,
        text,
        bold_prefix,
        rich,
    )
    .await
}

async fn send_text(
    http: &mut Http,
    config: &Config,
    tg_user: i64,
    thread_id: Option<i64>,
    reply_to: Option<i64>,
    text: &str,
    bold_prefix: &str,
    rich: Option<Value>,
) -> Result<i64, String> {
    let track_flow = winrunner_events::active_correlation_id().is_some();
    if track_flow {
        winrunner_events::flow_telegram_send_start();
    }
    let result = send_text_inner(
        http,
        config,
        tg_user,
        thread_id,
        reply_to,
        text,
        bold_prefix,
        rich,
    )
    .await;
    if track_flow {
        match &result {
            Ok(_) => winrunner_events::flow_telegram_send_done(),
            Err(err) => winrunner_events::flow_telegram_send_failed(err),
        }
    }
    result
}

async fn send_text_inner(
    http: &mut Http,
    config: &Config,
    tg_user: i64,
    thread_id: Option<i64>,
    reply_to: Option<i64>,
    text: &str,
    bold_prefix: &str,
    rich: Option<Value>,
) -> Result<i64, String> {
    if let Some(rich) = rich.or_else(|| named_rich(bold_prefix, text)) {
        let mut body = json!({
            "chat_id": tg_user,
            "rich_message": rich,
        });
        if let Some(thread_id) = thread_id {
            body["message_thread_id"] = json!(thread_id);
        }
        if let Some(reply_to) = reply_to {
            body["reply_parameters"] = reply_parameters(reply_to);
        }
        for attempt in 0..3 {
            match telegram(http, &config.token, "sendRichMessage", body.clone()).await {
                Ok(sent) => return telegram_message_id(&sent, "sendRichMessage"),
                Err(err) => {
                    if let Some(wait) = retry_after(&err) {
                        // In a group, the outbox waits, so the bridge keeps reading.
                        if attempt < 2 && config.group.is_none() {
                            bridge_sleep(
                                "telegram rate limit, sendRichMessage",
                                Duration::from_secs(wait.max(1)),
                                Some(&err),
                            )
                            .await;
                            continue;
                        }
                        return Err(err);
                    }
                    if attempt < 2 && telegram_connect_again(&err) {
                        bridge_note!("rich message failed, retrying: {err}");
                        beat();
                        continue;
                    }
                    bridge_note!("rich message failed: {err}");
                    break;
                }
            }
        }
    }
    let mut body = json!({"chat_id": tg_user, "text": text});
    if let Some(thread_id) = thread_id {
        body["message_thread_id"] = json!(thread_id);
    }
    if let Some(entities) = bold_prefix_entities(bold_prefix, text) {
        body["entities"] = entities;
    }
    if let Some(reply_to) = reply_to {
        body["reply_parameters"] = reply_parameters(reply_to);
    }
    let sent = telegram(http, &config.token, "sendMessage", body).await?;
    telegram_message_id(&sent, "sendMessage")
}

fn telegram_message_id(sent: &Value, method: &str) -> Result<i64, String> {
    sent.get("result")
        .and_then(|result| result.get("message_id"))
        .and_then(Value::as_i64)
        .ok_or_else(|| format!("telegram {method} did not return a message"))
}

async fn set_reaction(
    http: &Http,
    token: &str,
    chat_id: i64,
    message_id: i64,
    emoji: &str,
) -> Result<(), String> {
    telegram_with_retry(
        http,
        token,
        "setMessageReaction",
        json!({
            "chat_id": chat_id,
            "message_id": message_id,
            "reaction": [{"type": "emoji", "emoji": emoji}],
        }),
    )
    .await
}

async fn send_media(
    http: &mut Http,
    config: &Config,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    tg_user: i64,
    max_chat: i64,
    max_message: i64,
    max_time: i64,
    reply_to_max: Option<i64>,
    label: &str,
    caption: &str,
    feed_caption: &str,
    item: &Media,
    bytes: &[u8],
    history: bool,
    bold_prefix: &str,
) -> Result<(), String> {
    let track_flow = winrunner_events::active_correlation_id().is_some();
    if track_flow {
        winrunner_events::flow_telegram_send_start();
    }
    let result = send_media_inner(
        http,
        config,
        client,
        map,
        links,
        receipts,
        topics,
        tg_user,
        max_chat,
        max_message,
        max_time,
        reply_to_max,
        label,
        caption,
        feed_caption,
        item,
        bytes,
        history,
        bold_prefix,
    )
    .await;
    if track_flow {
        match &result {
            Ok(()) => winrunner_events::flow_telegram_send_done(),
            Err(err) => winrunner_events::flow_telegram_send_failed(err),
        }
    }
    result
}

async fn send_media_inner(
    http: &mut Http,
    config: &Config,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    tg_user: i64,
    max_chat: i64,
    max_message: i64,
    max_time: i64,
    reply_to_max: Option<i64>,
    label: &str,
    caption: &str,
    feed_caption: &str,
    item: &Media,
    bytes: &[u8],
    history: bool,
    bold_prefix: &str,
) -> Result<(), String> {
    let reply_to = reply_to_max.and_then(|max_id| links.max.get(&max_id).copied());
    if let Some(private) = staging::stage_chat() {
        let sent = send_telegram_media(
            http,
            config,
            private,
            None,
            reply_to,
            caption,
            item,
            bytes,
            bold_prefix,
        )
        .await;
        staging::record(label, &sent);
        return sent.map(|_| ());
    }
    let tg_id = match config.mode {
        Mode::Chat => {
            send_telegram_media(
                http,
                config,
                tg_user,
                None,
                None,
                caption,
                item,
                bytes,
                bold_prefix,
            )
            .await?
        }
        Mode::Thread => {
            match send_topic_media(
                http,
                config,
                client,
                topics,
                tg_user,
                max_chat,
                &label,
                reply_to,
                caption,
                item,
                bytes,
                bold_prefix,
            )
            .await
            {
                Ok(id) => id,
                // In a group, a send without a topic lands in General.
                Err(err) if history || config.group.is_some() => return Err(err),
                Err(err) => {
                    bridge_note!("topic send failed: {err}");
                    send_telegram_media(
                        http,
                        config,
                        tg_user,
                        None,
                        None,
                        feed_caption,
                        item,
                        bytes,
                        bold_prefix,
                    )
                    .await?
                }
            }
        }
    };
    note_telegram_message(
        config,
        map,
        links,
        receipts,
        tg_id,
        max_chat,
        max_message,
        max_time,
    );
    Ok(())
}

async fn send_topic_media(
    http: &mut Http,
    config: &Config,
    client: &mut Client,
    topics: &mut HashMap<String, Topic>,
    tg_user: i64,
    max_chat: i64,
    label: &str,
    reply_to: Option<i64>,
    caption: &str,
    item: &Media,
    bytes: &[u8],
    bold_prefix: &str,
) -> Result<i64, String> {
    let name = topic_name(label);
    let key = topic_key(tg_user, max_chat);
    let thread_id =
        ensure_topic(http, config, client, topics, tg_user, max_chat, &key, &name).await?;
    match send_telegram_media(
        http,
        config,
        tg_user,
        Some(thread_id),
        reply_to,
        caption,
        item,
        bytes,
        bold_prefix,
    )
    .await
    {
        Ok(id) => Ok(id),
        Err(err) if thread_missing(&err) => {
            topics.remove(&key);
            config.store.save_topics(topics);
            let thread_id =
                ensure_topic(http, config, client, topics, tg_user, max_chat, &key, &name).await?;
            send_telegram_media(
                http,
                config,
                tg_user,
                Some(thread_id),
                reply_to,
                caption,
                item,
                bytes,
                bold_prefix,
            )
            .await
        }
        Err(err) => Err(err),
    }
}

async fn send_telegram_media(
    http: &Http,
    config: &Config,
    tg_user: i64,
    thread_id: Option<i64>,
    reply_to: Option<i64>,
    caption: &str,
    item: &Media,
    bytes: &[u8],
    bold_prefix: &str,
) -> Result<i64, String> {
    let mut fields = vec![("chat_id".to_owned(), tg_user.to_string())];
    if let Some(thread_id) = thread_id {
        fields.push(("message_thread_id".to_owned(), thread_id.to_string()));
    }
    if let Some(reply_to) = reply_to {
        fields.push((
            "reply_parameters".to_owned(),
            reply_parameters(reply_to).to_string(),
        ));
    }
    if !caption.is_empty() {
        fields.push(("caption".to_owned(), caption.to_owned()));
        if let Some(entities) = bold_prefix_entities(bold_prefix, caption) {
            fields.push(("caption_entities".to_owned(), entities.to_string()));
        }
    }
    let sent = match item {
        Media::Photo { .. } => {
            let mime = image_mime(bytes);
            if mime == "image/gif" {
                telegram_file(
                    http,
                    &config.token,
                    "sendAnimation",
                    fields,
                    "animation",
                    "animation.gif",
                    mime,
                    bytes,
                )
                .await?
            } else {
                telegram_file(
                    http,
                    &config.token,
                    "sendPhoto",
                    fields,
                    "photo",
                    image_name(mime),
                    mime,
                    bytes,
                )
                .await?
            }
        }
        Media::Voice { .. } => {
            match telegram_file(
                http,
                &config.token,
                "sendVoice",
                fields.clone(),
                "voice",
                "voice.ogg",
                "audio/ogg",
                bytes,
            )
            .await
            {
                Ok(sent) => sent,
                Err(err) => {
                    bridge_note!("voice send failed: {err}");
                    send_voice_fallback(http, &config.token, fields, bytes, &err).await?
                }
            }
        }
        Media::File { name, .. } => {
            telegram_file(
                http,
                &config.token,
                "sendDocument",
                fields,
                "document",
                &clean_file_name(name),
                "application/octet-stream",
                bytes,
            )
            .await?
        }
        Media::Video { video_type, .. } => {
            // Round MAX clips (videoType=1) go out as Telegram video notes, which
            // Telegram shows as circles. Other clips, and a rejected video note,
            // use animation so they stay rectangular in TG.
            let mut round = None;
            if matches!(video_type, Some(1)) {
                match telegram_file(
                    http,
                    &config.token,
                    "sendVideoNote",
                    fields.clone(),
                    "video_note",
                    "video_note.mp4",
                    "video/mp4",
                    bytes,
                )
                .await
                {
                    Ok(sent) => round = Some(sent),
                    Err(err) => bridge_note!("video note send failed: {err}"),
                }
            }
            match round {
                Some(sent) => sent,
                None => match telegram_file(
                    http,
                    &config.token,
                    "sendAnimation",
                    fields.clone(),
                    "animation",
                    "animation.mp4",
                    "video/mp4",
                    bytes,
                )
                .await
                {
                    Ok(sent) => sent,
                    Err(err) => {
                        bridge_note!("animation send failed: {err}");
                        telegram_file(
                            http,
                            &config.token,
                            "sendVideo",
                            fields,
                            "video",
                            "video.mp4",
                            "video/mp4",
                            bytes,
                        )
                        .await?
                    }
                },
            }
        }
    };
    sent.get("result")
        .and_then(|result| result.get("message_id"))
        .and_then(Value::as_i64)
        .ok_or_else(|| "telegram send did not return a message".to_owned())
}

async fn send_voice_fallback(
    http: &Http,
    token: &str,
    fields: Vec<(String, String)>,
    bytes: &[u8],
    voice_error: &str,
) -> Result<Value, String> {
    if !voice_error.contains("VOICE_MESSAGES_FORBIDDEN") {
        match telegram_file(
            http,
            token,
            "sendAudio",
            fields.clone(),
            "audio",
            "voice.ogg",
            "audio/ogg",
            bytes,
        )
        .await
        {
            Ok(sent) => return Ok(sent),
            Err(err) => bridge_note!("audio send failed: {err}"),
        }
    }
    let wav = ogg_to_wav(bytes)?;
    match telegram_file(
        http,
        token,
        "sendAudio",
        fields.clone(),
        "audio",
        "voice.wav",
        "audio/wav",
        &wav,
    )
    .await
    {
        Ok(sent) => {
            bridge_note!("voice sent as audio");
            Ok(sent)
        }
        Err(err) => {
            bridge_note!("audio send failed: {err}");
            let sent = telegram_file(
                http,
                token,
                "sendDocument",
                fields,
                "document",
                "voice.wav",
                "audio/wav",
                &wav,
            )
            .await?;
            bridge_note!("voice sent as audio");
            Ok(sent)
        }
    }
}

struct MemorySource {
    cursor: std::io::Cursor<Vec<u8>>,
}

impl Read for MemorySource {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.cursor.read(buf)
    }
}

impl Seek for MemorySource {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.cursor.seek(pos)
    }
}

impl symphonia::core::io::MediaSource for MemorySource {
    fn is_seekable(&self) -> bool {
        true
    }

    fn byte_len(&self) -> Option<u64> {
        Some(self.cursor.get_ref().len() as u64)
    }
}

fn ogg_to_wav(bytes: &[u8]) -> Result<Vec<u8>, String> {
    let (rate, channels, pcm) = ogg_pcm(bytes)?;
    Ok(wav_bytes(rate, channels, &pcm))
}

fn ogg_pcm(bytes: &[u8]) -> Result<(u32, u16, Vec<i16>), String> {
    use symphonia::core::audio::SampleBuffer;
    use symphonia::core::codecs::DecoderOptions;
    use symphonia::core::formats::FormatOptions;
    use symphonia::core::io::MediaSourceStream;
    use symphonia::core::meta::MetadataOptions;
    use symphonia::core::probe::Hint;

    let source = MemorySource {
        cursor: std::io::Cursor::new(bytes.to_vec()),
    };
    let stream = MediaSourceStream::new(Box::new(source), Default::default());
    let mut hint = Hint::new();
    hint.with_extension("ogg");
    let probed = symphonia::default::get_probe()
        .format(
            &hint,
            stream,
            &FormatOptions::default(),
            &MetadataOptions::default(),
        )
        .map_err(|_| "voice convert failed".to_owned())?;
    let mut format = probed.format;
    let track = format
        .default_track()
        .ok_or_else(|| "voice convert failed".to_owned())?;
    let track_id = track.id;
    let mut codecs = symphonia::core::codecs::CodecRegistry::new();
    codecs.register_all::<symphonia_adapter_libopus::OpusDecoder>();
    let mut decoder = codecs
        .make(&track.codec_params, &DecoderOptions::default())
        .map_err(|_| "voice convert failed".to_owned())?;
    let mut pcm = Vec::<i16>::new();
    let mut rate = 48_000u32;
    let mut channels = 1u16;
    while let Ok(packet) = format.next_packet() {
        if packet.track_id() != track_id {
            continue;
        }
        let decoded = match decoder.decode(&packet) {
            Ok(decoded) => decoded,
            Err(_) => continue,
        };
        let spec = *decoded.spec();
        rate = spec.rate;
        channels = spec.channels.count() as u16;
        let mut samples = SampleBuffer::<i16>::new(decoded.capacity() as u64, spec);
        samples.copy_interleaved_ref(decoded);
        pcm.extend_from_slice(samples.samples());
    }
    if pcm.is_empty() || rate == 0 || channels == 0 {
        return Err("voice convert failed".to_owned());
    }
    Ok((rate, channels, pcm))
}

fn voice_wave(bytes: &[u8]) -> Vec<u8> {
    match ogg_pcm(bytes) {
        Ok((_, _, pcm)) => peak_wave(&pcm),
        Err(_) => vec![0; 80],
    }
}

fn peak_wave(pcm: &[i16]) -> Vec<u8> {
    let mut wave = vec![0u8; 80];
    if pcm.is_empty() {
        return wave;
    }
    let bucket = (pcm.len() / wave.len()).max(1);
    let mut levels = vec![0i32; wave.len()];
    let mut peak = 1i32;
    for (index, sample) in pcm.iter().enumerate() {
        let bar = (index / bucket).min(wave.len() - 1);
        let level = i32::from(sample.saturating_abs());
        if level > levels[bar] {
            levels[bar] = level;
        }
        if level > peak {
            peak = level;
        }
    }
    for (bar, level) in levels.iter().enumerate() {
        wave[bar] = ((*level * 127) / peak).clamp(0, 127) as u8;
    }
    wave
}

fn wav_bytes(rate: u32, channels: u16, pcm: &[i16]) -> Vec<u8> {
    let data_len = pcm.len() * 2;
    let mut out = Vec::with_capacity(44 + data_len);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&((36 + data_len) as u32).to_le_bytes());
    out.extend_from_slice(b"WAVEfmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&channels.to_le_bytes());
    out.extend_from_slice(&rate.to_le_bytes());
    out.extend_from_slice(&(rate * u32::from(channels) * 2).to_le_bytes());
    out.extend_from_slice(&(channels * 2).to_le_bytes());
    out.extend_from_slice(&16u16.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&(data_len as u32).to_le_bytes());
    for sample in pcm {
        out.extend_from_slice(&sample.to_le_bytes());
    }
    out
}

fn note_telegram_message(
    config: &Config,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    tg_id: i64,
    max_chat: i64,
    max_message: i64,
    time: i64,
) {
    if config.mode == Mode::Chat {
        map.insert(tg_id, max_chat);
        config.store.save_map(map);
    }
    remember_link(links, tg_id, max_message);
    config.store.save_links(links);
    remember_inbound(receipts, &config.store, tg_id, max_chat, max_message, time);
}

fn image_mime(bytes: &[u8]) -> &'static str {
    if bytes.starts_with(&[0x89, b'P', b'N', b'G']) {
        "image/png"
    } else if bytes.starts_with(b"GIF8") {
        "image/gif"
    } else if bytes.len() > 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        "image/webp"
    } else {
        "image/jpeg"
    }
}

fn image_name(mime: &str) -> &'static str {
    match mime {
        "image/png" => "image.png",
        "image/gif" => "image.gif",
        "image/webp" => "image.webp",
        _ => "image.jpg",
    }
}

fn thread_missing(err: &str) -> bool {
    err.to_ascii_lowercase()
        .contains("message thread not found")
}

fn chat_heading(sender: &str, title: &str) -> String {
    match (sender.is_empty(), title.is_empty()) {
        (false, false) if sender != title => format!("{sender} · {title}"),
        (false, _) => sender.to_owned(),
        (_, false) => title.to_owned(),
        _ => "MAX".to_owned(),
    }
}

fn topic_label(chat_id: i64, face: &ChatFace, sender: &str) -> String {
    if chat_id == 0 {
        return text::FAVORITES.to_owned();
    }
    if face.group {
        if face.label.is_empty() {
            "MAX".to_owned()
        } else {
            face.label.clone()
        }
    } else if !sender.is_empty() {
        sender.to_owned()
    } else if !face.label.is_empty() {
        face.label.clone()
    } else {
        "MAX".to_owned()
    }
}

fn named_rich(prefix: &str, text: &str) -> Option<Value> {
    if prefix.is_empty() {
        return None;
    }
    let body = if text == prefix {
        ""
    } else {
        text.strip_prefix(&format!("{prefix}\n\n"))?
    };
    let name = json!({"type": "bold", "text": bold_name(prefix)});
    let rest = &prefix[bold_name(prefix).len()..];
    let pad = clock_pad(if body.is_empty() {
        prefix
    } else {
        last_line(body)
    });
    let mut parts = Vec::new();
    if !bold_name(prefix).is_empty() {
        parts.push(name);
    }
    if !rest.is_empty() {
        parts.push(json!(rest));
    }
    if !body.is_empty() {
        parts.push(json!("\n\n"));
        parts.push(json!(body));
    }
    if !pad.is_empty() {
        parts.push(json!(pad));
    }
    Some(json!({"blocks": [{"type": "paragraph", "text": parts}]}))
}

fn last_line(text: &str) -> &str {
    text.rsplit('\n').next().unwrap_or(text)
}

fn clock_pad(line: &str) -> String {
    const ROOM: usize = 36;
    let width = line.chars().count();
    if width >= ROOM {
        String::new()
    } else {
        "\u{2800}".repeat(ROOM - width)
    }
}

fn join_name(name: &str, body: &str) -> String {
    let body = body.trim();
    if body.is_empty() {
        name.to_owned()
    } else {
        format!("{name}\n\n{body}")
    }
}

fn special_rich(prefix: &str, lead: &str, specials: &[SpecialAttach]) -> Option<Value> {
    let known: Vec<&SpecialAttach> = specials
        .iter()
        .filter(|item| is_known_special(item))
        .collect();
    if known.is_empty() {
        return None;
    }
    let mut blocks: Vec<Vec<Value>> = Vec::new();
    let lead = lead.trim();
    if !prefix.is_empty() || !lead.is_empty() {
        let mut parts = Vec::new();
        if !prefix.is_empty() {
            let name = bold_name(prefix);
            let rest = &prefix[name.len()..];
            if !name.is_empty() {
                parts.push(json!({"type": "bold", "text": name}));
            }
            if !rest.is_empty() {
                parts.push(json!(rest));
            }
        }
        if !lead.is_empty() {
            if !parts.is_empty() {
                parts.push(json!("\n\n"));
            }
            parts.push(json!(lead));
        }
        blocks.push(parts);
    }
    for item in &known {
        blocks.push(special_parts(item));
    }
    let anchor = known
        .iter()
        .rev()
        .find_map(|item| special_line(item))
        .map(|line| last_line(&line).to_owned())
        .filter(|line| !line.is_empty())
        .unwrap_or_else(|| {
            if !lead.is_empty() {
                last_line(lead).to_owned()
            } else {
                prefix.to_owned()
            }
        });
    let pad = clock_pad(&anchor);
    if !pad.is_empty() {
        if let Some(last) = blocks.last_mut() {
            last.push(json!(pad));
        }
    }
    let blocks: Vec<Value> = blocks
        .into_iter()
        .map(|text| json!({"type": "paragraph", "text": text}))
        .collect();
    Some(json!({"blocks": blocks}))
}

fn special_plain(prefix: &str, lead: &str, specials: &[SpecialAttach]) -> String {
    let mut parts = Vec::new();
    if !prefix.is_empty() {
        parts.push(prefix.to_owned());
    }
    let lead = lead.trim();
    if !lead.is_empty() {
        parts.push(lead.to_owned());
    }
    for item in specials {
        if let Some(line) = special_line(item) {
            parts.push(line);
        }
    }
    parts.join("\n\n")
}

fn special_parts(item: &SpecialAttach) -> Vec<Value> {
    match item {
        SpecialAttach::Contact { name, phone } => contact_parts(name, phone.as_deref()),
        other => vec![json!(special_line(other).unwrap_or_default())],
    }
}

fn contact_parts(name: &str, phone: Option<&str>) -> Vec<Value> {
    let label = if name.is_empty() {
        text::CONTACT_CARD.to_owned()
    } else {
        name.to_owned()
    };
    let mut parts = vec![json!({"type": "bold", "text": label})];
    if let Some(phone) = phone {
        let shown = format_phone(phone);
        if !shown.is_empty() {
            parts.push(json!("\n"));
            parts.push(json!(shown));
        }
    }
    parts
}

fn special_line(item: &SpecialAttach) -> Option<String> {
    match item {
        SpecialAttach::Contact { name, phone } => {
            let label = if name.is_empty() {
                text::CONTACT_CARD
            } else {
                name.as_str()
            };
            let mut line = label.to_owned();
            if let Some(phone) = phone {
                let shown = format_phone(phone);
                if !shown.is_empty() {
                    line.push('\n');
                    line.push_str(&shown);
                }
            }
            Some(line)
        }
        SpecialAttach::File { name, size, .. } => {
            let name = shown_file_name(name);
            let name = if name.is_empty() {
                text::FILE_CARD.to_owned()
            } else {
                name
            };
            if *size > 0 {
                Some(format!("{name}\n{}", file_size(*size)))
            } else {
                Some(name)
            }
        }
        SpecialAttach::Sticker { url } => {
            if url.is_empty() {
                Some(text::STICKER_CARD.to_owned())
            } else {
                Some(format!("{}\n{url}", text::STICKER_CARD))
            }
        }
        SpecialAttach::Share {
            url,
            title,
            description,
        } => {
            let mut lines = Vec::new();
            if !title.is_empty() {
                lines.push(title.clone());
            }
            if !description.is_empty() {
                lines.push(description.clone());
            }
            if !url.is_empty() {
                lines.push(url.clone());
            }
            if lines.is_empty() {
                lines.push(text::LINK_CARD.to_owned());
            }
            Some(lines.join("\n"))
        }
        SpecialAttach::Call {
            call_type,
            hangup,
            duration,
        } => {
            let mut parts = vec![call_kind(call_type.as_deref())];
            if let Some(hangup) = hangup {
                parts.push(call_hangup(hangup));
            }
            if let Some(duration) = duration {
                let clock = call_clock(*duration);
                if !clock.is_empty() {
                    parts.push(clock);
                }
            }
            Some(parts.join(" · "))
        }
        SpecialAttach::Poll { title, answers } => {
            let mut lines = Vec::new();
            if title.is_empty() {
                lines.push(text::POLL_CARD.to_owned());
            } else {
                lines.push(title.clone());
            }
            for answer in answers {
                lines.push(format!("• {answer}"));
            }
            Some(lines.join("\n"))
        }
        SpecialAttach::Keyboard { labels } => {
            if labels.is_empty() {
                Some(text::BUTTONS_CARD.to_owned())
            } else {
                Some(format!("{}\n{}", text::BUTTONS_CARD, labels.join(" · ")))
            }
        }
        SpecialAttach::Unknown { .. } => None,
    }
}

fn is_known_special(item: &SpecialAttach) -> bool {
    !matches!(item, SpecialAttach::Unknown { .. })
}

fn unknown_values(specials: &[SpecialAttach]) -> Vec<&Value> {
    specials
        .iter()
        .filter_map(|item| match item {
            SpecialAttach::Unknown { raw } => Some(raw),
            _ => None,
        })
        .collect()
}

fn unknown_text(items: &[&Value]) -> String {
    let value = if items.len() == 1 {
        items[0].clone()
    } else {
        Value::Array(items.iter().map(|item| (*item).clone()).collect())
    };
    serde_json::to_string_pretty(&value).unwrap_or_else(|_| value.to_string())
}

fn format_phone(raw: &str) -> String {
    let digits: String = raw.chars().filter(|ch| ch.is_ascii_digit()).collect();
    let national = if digits.len() == 11 && (digits.starts_with('7') || digits.starts_with('8')) {
        Some(&digits[1..])
    } else if digits.len() == 10 {
        Some(digits.as_str())
    } else {
        None
    };
    let Some(national) = national else {
        return raw.trim().to_owned();
    };
    format!(
        "8 ({}) {}-{}-{}",
        &national[0..3],
        &national[3..6],
        &national[6..8],
        &national[8..10]
    )
}

fn file_size(size: i64) -> String {
    const KB: i64 = 1024;
    const MB: i64 = 1024 * 1024;
    const GB: i64 = 1024 * 1024 * 1024;
    if size >= GB {
        format!("{} GB", size / GB)
    } else if size >= MB {
        format!("{} MB", size / MB)
    } else if size >= KB {
        format!("{} KB", size / KB)
    } else {
        format!("{size} B")
    }
}

fn call_kind(kind: Option<&str>) -> String {
    match kind {
        Some("AUDIO") => text::CALL_AUDIO.to_owned(),
        Some("VIDEO") => text::CALL_VIDEO.to_owned(),
        Some(other) if !other.is_empty() => other.to_owned(),
        _ => text::CALL_CARD.to_owned(),
    }
}

fn call_hangup(kind: &str) -> String {
    match kind {
        "MISSED" => text::CALL_MISSED.to_owned(),
        "REJECTED" => text::CALL_REJECTED.to_owned(),
        "CANCELED" => text::CALL_CANCELED.to_owned(),
        "HUNGUP" => text::CALL_HUNGUP.to_owned(),
        other => other.to_owned(),
    }
}

fn call_clock(duration: i64) -> String {
    if duration <= 0 {
        return String::new();
    }
    let secs = if duration >= 1000 {
        duration / 1000
    } else {
        duration
    };
    format!("{}:{:02}", secs / 60, secs % 60)
}

#[cfg(test)]
fn own_header(body: &str) -> String {
    let body = body.trim();
    if body.is_empty() {
        text::YOU.to_owned()
    } else {
        format!("{}\n\n{body}", text::YOU)
    }
}

fn bold_name(prefix: &str) -> &str {
    if let Some((name, _)) = prefix.split_once(SENDER_GAP) {
        return name;
    }
    if is_stamp(prefix.trim()) {
        return "";
    }
    prefix
}

fn is_stamp(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.len() != 17 {
        return false;
    }
    bytes.iter().enumerate().all(|(index, byte)| match index {
        2 | 5 => *byte == b'.',
        8 => *byte == b' ',
        11 | 14 => *byte == b':',
        _ => byte.is_ascii_digit(),
    })
}

/// Reply target for Telegram sends. If the target was deleted, Telegram sends the message
/// without the quote instead of failing with "message to be replied not found".
fn reply_parameters(reply_to: i64) -> Value {
    json!({"message_id": reply_to, "allow_sending_without_reply": true})
}

fn bold_prefix_entities(prefix: &str, text: &str) -> Option<Value> {
    if prefix.is_empty() {
        return None;
    }
    if text != prefix && !text.starts_with(&format!("{prefix}\n\n")) {
        return None;
    }
    let length = bold_name(prefix).encode_utf16().count();
    if length == 0 {
        return None;
    }
    Some(json!([{"type": "bold", "offset": 0, "length": length}]))
}

#[cfg(test)]
fn thread_text(group: bool, sender: &str, body: &str) -> String {
    if group && !sender.is_empty() {
        format!("{sender}\n\n{body}")
    } else {
        body.to_owned()
    }
}

fn topic_name(raw: &str) -> String {
    let name: String = raw.chars().take(128).collect();
    if name.is_empty() {
        "MAX".to_owned()
    } else {
        name
    }
}

fn topic_key(tg_user: i64, max_chat: i64) -> String {
    format!("{tg_user}:{max_chat}")
}

async fn download_media(
    client: &Client,
    message: &Message,
    item: &Media,
) -> Result<Vec<u8>, String> {
    match item {
        Media::Photo { url } => download_photo(url).await,
        Media::Voice { url, .. } => download_public(url).await,
        Media::Video {
            video_id,
            source_chat,
            source_message,
            ..
        } => {
            let kind = AttachUrl::Video(*video_id);
            let url = attach_url(client, message, *source_chat, *source_message, kind).await?;
            download_public(&url).await
        }
        Media::File {
            file_id,
            source_chat,
            source_message,
            ..
        } => {
            let kind = AttachUrl::File(*file_id);
            let url = attach_url(client, message, *source_chat, *source_message, kind).await?;
            download_public(&url).await
        }
    }
}

#[derive(Clone, Copy)]
enum AttachUrl {
    Video(i64),
    File(i64),
}

impl AttachUrl {
    fn action(self) -> &'static str {
        match self {
            AttachUrl::Video(_) => "video play",
            AttachUrl::File(_) => "file download",
        }
    }

    async fn fetch(
        self,
        client: &Client,
        chat_id: i64,
        message_id: i64,
    ) -> max_client::Result<String> {
        match self {
            AttachUrl::Video(id) => client.video_play_url(chat_id, message_id, id).await,
            AttachUrl::File(id) => client.file_download_url(chat_id, message_id, id).await,
        }
    }
}

/// Forwarded media is asked for on its source message first, then on the copy.
async fn attach_url(
    client: &Client,
    message: &Message,
    source_chat: Option<i64>,
    source_message: Option<i64>,
    kind: AttachUrl,
) -> Result<String, String> {
    let own_chat = message
        .chat_id
        .ok_or_else(|| format!("{} chat is missing", kind.action()))?;
    let chat_id = source_chat.unwrap_or(own_chat);
    let message_id = source_message.unwrap_or(message.id);
    match kind.fetch(client, chat_id, message_id).await {
        Ok(url) => Ok(url),
        Err(err) if chat_id != own_chat || message_id != message.id => kind
            .fetch(client, own_chat, message.id)
            .await
            .map_err(|fallback| {
                format!(
                    "{} failed: {err}; forward copy failed: {fallback}",
                    kind.action()
                )
            }),
        Err(err) => Err(err.to_string()),
    }
}

async fn download_photo(url: &str) -> Result<Vec<u8>, String> {
    let mut last = String::new();
    for attempt in 1..=PHOTO_DOWNLOAD_TRIES {
        beat();
        match download_public(url).await {
            Ok(bytes) => return Ok(bytes),
            Err(err) => {
                bridge_note!(
                    "photo download failed ({attempt}/{PHOTO_DOWNLOAD_TRIES}): {err}"
                );
                last = err;
                if attempt == PHOTO_DOWNLOAD_TRIES || !photo_download_again(&last) {
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
    Err(last)
}

fn photo_download_again(err: &str) -> bool {
    !err.contains("larger than 20 MB") && !err.contains("not https") && !err.contains("no IPv4")
}

fn photo_fallback_body(text: &str, urls: &[String]) -> String {
    let mut lines = Vec::new();
    let text = text.trim();
    if !text.is_empty() {
        lines.push(text.to_owned());
    }
    for url in urls {
        let url = url.trim();
        if !url.is_empty() {
            lines.push(url.to_owned());
        }
    }
    lines.join("\n\n")
}

fn media_caption(
    mode: Mode,
    group: bool,
    sender: &str,
    title: &str,
    text: &str,
    stamp: &str,
) -> String {
    let body = text.trim();
    match mode {
        Mode::Chat => {
            let who = stamp_line(&chat_heading(sender, title), stamp);
            if body.is_empty() {
                clip_caption(&who)
            } else {
                clip_caption(&format!("{who}\n\n{body}"))
            }
        }
        Mode::Thread => {
            if group && !sender.is_empty() {
                let who = stamp_line(sender, stamp);
                if body.is_empty() {
                    clip_caption(&who)
                } else {
                    clip_caption(&format!("{who}\n\n{body}"))
                }
            } else {
                clip_caption(body)
            }
        }
    }
}

fn clip_caption(text: &str) -> String {
    const LIMIT: usize = 1024;
    if text.chars().count() <= LIMIT {
        return text.to_owned();
    }
    let mut text: String = text.chars().take(LIMIT - 1).collect();
    text.push('…');
    text
}

fn clip(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_owned();
    }
    let mut text: String = text.chars().take(limit).collect();
    text.push_str("\n…");
    text
}

fn topic_chat(topics: &HashMap<String, Topic>, tg_user: i64, thread_id: i64) -> Option<i64> {
    topics.iter().find_map(|(key, topic)| {
        if topic.thread_id != thread_id {
            return None;
        }
        let (user, chat) = key.split_once(':')?;
        if user.parse::<i64>().ok()? != tg_user {
            return None;
        }
        chat.parse().ok()
    })
}

fn topic_reply_target(message: &TgMessage) -> Option<i64> {
    let reply = message.reply_to.as_ref()?;
    if reply.topic_created.is_some() {
        return None;
    }
    if message
        .thread_id
        .is_some_and(|thread| reply.message_id == thread)
    {
        return None;
    }
    Some(reply.message_id)
}

fn is_history_command(text: &str) -> bool {
    let text = text.trim().to_lowercase();
    text == "/history" || text.starts_with("/history@") || text == text::LOAD_HISTORY.to_lowercase()
}

fn is_reread_command(text: &str) -> bool {
    let text = text.trim().to_lowercase();
    text == "/reread" || text.starts_with("/reread@") || text == text::RELOAD_HISTORY.to_lowercase()
}

fn history_body(message: &Message) -> String {
    if !message.text.trim().is_empty() {
        return message.text.clone();
    }
    if let Some(body) = system_body(message) {
        return body;
    }
    if !message.media.is_empty() {
        return String::new();
    }
    if !message.specials.is_empty() {
        return String::new();
    }
    if message.status.as_deref() == Some("REMOVED") {
        text::DELETED.to_owned()
    } else {
        text::NOT_FORWARDED.to_owned()
    }
}

fn plain_body(message: &Message) -> String {
    if !message.text.trim().is_empty() {
        return message.text.clone();
    }
    if let Some(body) = system_body(message) {
        return body;
    }
    text::NO_TEXT.to_owned()
}

fn system_body(message: &Message) -> Option<String> {
    let control = message.control.as_ref()?;
    let title = control
        .title
        .as_deref()
        .map(str::trim)
        .filter(|title| !title.is_empty());
    match (control.event.as_deref(), title) {
        (Some("new"), Some(title)) => Some(text::chat_created(title)),
        _ => Some(control_line(control)),
    }
}

fn control_line(control: &max_client::ControlAttach) -> String {
    let mut parts = Vec::new();
    for value in [
        control.event.as_deref(),
        control.action.as_deref(),
        control.title.as_deref(),
    ] {
        if let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) {
            parts.push(value.to_owned());
        }
    }
    if parts.is_empty() {
        text::SYSTEM_EVENT.to_owned()
    } else {
        parts.join(" · ")
    }
}

fn needs_topic_rebuild(messages: &[Message], links: &Links) -> bool {
    let mut newest_linked: Option<(i64, i64)> = None;
    for message in messages {
        if !links.max.contains_key(&message.id) {
            continue;
        }
        let rank = (message.time, message.id);
        newest_linked = Some(match newest_linked {
            Some(best) if rank > best => rank,
            Some(best) => best,
            None => rank,
        });
    }
    let Some(newest_linked) = newest_linked else {
        return false;
    };
    messages.iter().any(|message| {
        !links.max.contains_key(&message.id) && (message.time, message.id) < newest_linked
    })
}

fn drop_chat_links(links: &mut Links, messages: &[Message]) {
    for message in messages {
        if let Some(tg_id) = links.max.remove(&message.id) {
            links.tg.remove(&tg_id);
        }
    }
}

fn retry_after(err: &str) -> Option<u64> {
    let lower = err.to_ascii_lowercase();
    let rest = lower.split("retry after ").nth(1)?;
    rest.split_whitespace().next()?.parse().ok()
}

#[cfg(test)]
fn history_should_retry(err: &str) -> bool {
    media_deferred(err) || retry_after(err).is_some()
}

async fn read_chat_history(client: &Client, chat_id: i64) -> Result<Vec<Message>, String> {
    let mut from = unix_ms();
    let mut all: Vec<Message> = Vec::new();
    let mut capped = true;
    bridge_note!("history fetch started for MAX chat {chat_id}");
    for page in 0..100 {
        let page_started = std::time::Instant::now();
        beat();
        let batch = client
            .fetch_history(chat_id, 40, from)
            .await
            .map_err(|err| err.to_string())?;
        let page_ms = page_started.elapsed().as_millis();
        if page_ms >= 15_000 {
            bridge_note!(
                "history fetch slow for chat {chat_id}: page {page} took {page_ms}ms"
            );
        } else if page > 0 && page % 10 == 0 {
            bridge_note!(
                "history fetch chat {chat_id}: page {page}, {} messages",
                all.len()
            );
        }
        if batch.is_empty() {
            capped = false;
            break;
        }
        let known: std::collections::HashSet<i64> = all.iter().map(|message| message.id).collect();
        let fresh = batch.iter().any(|message| !known.contains(&message.id));
        let oldest = batch
            .iter()
            .filter_map(|message| (message.time > 0).then_some(message.time))
            .min()
            .unwrap_or(from);
        all.extend(batch);
        if !fresh || oldest >= from {
            capped = false;
            break;
        }
        from = oldest;
    }
    if capped {
        bridge_note!("history stopped after 100 pages for chat {chat_id}");
    }
    all.sort_by_key(|message| (message.time, message.id));
    all.dedup_by(|left, right| left.id == right.id);
    stamp_history_chat(&mut all, chat_id);
    Ok(all)
}

fn stamp_history_chat(messages: &mut [Message], chat_id: i64) {
    for message in messages {
        if message.chat_id.is_none() {
            message.chat_id = Some(chat_id);
        }
    }
}

fn stray_command_topic(
    message: &TgMessage,
    topics: &HashMap<String, Topic>,
    tg_user: i64,
) -> Option<i64> {
    let thread_id = message.thread_id?;
    if thread_id <= 1 || topic_chat(topics, tg_user, thread_id).is_some() {
        return None;
    }
    Some(thread_id)
}

/// Deletes the stored topics of one Telegram chat, and returns how many there were.
async fn delete_owned_topics(
    config: &Config,
    http: &Http,
    topics: &mut HashMap<String, Topic>,
    tg_chat: i64,
) -> usize {
    let prefix = format!("{tg_chat}:");
    let owned: Vec<(String, i64)> = topics
        .iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .map(|(key, topic)| (key.clone(), topic.thread_id))
        .collect();
    bridge_note!(
        "clearing {} forum topics for telegram chat {tg_chat}",
        owned.len()
    );
    let mut deleted = 0;
    for (key, thread_id) in &owned {
        let mut result = delete_topic(http, config, tg_chat, *thread_id).await;
        if let Some(wait) = result.as_ref().err().and_then(|err| retry_after(err)) {
            bridge_sleep(
                "telegram rate limit, deleteForumTopic",
                Duration::from_secs(wait.max(1)),
                None,
            )
            .await;
            result = delete_topic(http, config, tg_chat, *thread_id).await;
        }
        if let Err(err) = result {
            bridge_note!("topic delete failed: {err}");
            // Any other error means that Telegram can't delete the topic at all.
            if telegram_temporary(&err) {
                continue;
            }
        }
        topics.remove(key);
        deleted += 1;
    }
    config.store.save_topics(topics);
    bridge_note!("deleted {deleted} forum topics");
    deleted
}

async fn wipe_bot_chat(
    config: &Config,
    http: &mut Http,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    tg_user: i64,
) {
    let deleted = delete_owned_topics(config, http, topics, tg_user).await;
    winrunner_events::emit_history(
        "history.wipe",
        &format!("Deleted {deleted} forum topics"),
        winrunner_events::FlowStatus::Ok,
        None,
    );
    let mut message_ids: Vec<i64> = links.tg.keys().copied().collect();
    message_ids.extend(map.keys().copied());
    message_ids.sort_unstable();
    message_ids.dedup();
    bridge_note!("reread: deleting {} bot messages", message_ids.len());
    let total = message_ids.len();
    let wipe_started = std::time::Instant::now();
    let mut last_progress = wipe_started;
    let mut done = 0;
    for chunk in message_ids.chunks(DELETE_BATCH) {
        beat();
        note_telegram();
        // deleteMessages skips ids that are already gone; fall back to one by one only
        // when the batch call itself fails.
        if telegram_with_retry(
            http,
            &config.token,
            "deleteMessages",
            json!({"chat_id": tg_user, "message_ids": chunk}),
        )
        .await
        .is_err()
        {
            for message_id in chunk {
                let _ = telegram_with_retry(
                    http,
                    &config.token,
                    "deleteMessage",
                    json!({"chat_id": tg_user, "message_id": message_id}),
                )
                .await;
            }
        }
        done += chunk.len();
        if done % 500 < DELETE_BATCH
            || done == total
            || last_progress.elapsed() >= Duration::from_secs(30)
        {
            bridge_note!(
                "reread: deleted {done}/{total} bot messages ({}s elapsed)",
                wipe_started.elapsed().as_secs()
            );
            winrunner_events::emit_history(
                "history.wipe",
                &format!("Deleted {done}/{total} bot messages"),
                winrunner_events::FlowStatus::Ok,
                Some(wipe_started.elapsed().as_millis() as u64),
            );
            last_progress = std::time::Instant::now();
        }
    }
    links.tg.clear();
    links.max.clear();
    config.store.save_links(links);
    receipts.out.retain(|_, item| item.tg_chat != tg_user);
    receipts.inbound.clear();
    receipts.pending_marks.clear();
    config.store.save_receipts(receipts);
    map.clear();
    config.store.save_map(map);
    bridge_note!("cleared topics and bot history");
}

/// Telegram's limit for one `deleteMessages` call.
const DELETE_BATCH: usize = 100;

/// Calls a method. Waits out up to two rate limits, and tries up to two more
/// Telegram addresses if the connection fails.
async fn telegram_with_retry(
    http: &Http,
    token: &str,
    method: &str,
    body: Value,
) -> Result<(), String> {
    let mut attempt = 0;
    let mut reconnects = 0;
    let mut fresh = None;
    loop {
        match telegram(fresh.as_ref().unwrap_or(http), token, method, body.clone()).await {
            Ok(_) => return Ok(()),
            Err(err) => {
                if let Some(wait) = retry_after(&err) {
                    // In a group, the outbox waits, so the bridge keeps reading.
                    let group = body["chat_id"].as_i64().is_some_and(|id| id < 0);
                    if attempt < 2 && !group {
                        attempt += 1;
                        bridge_sleep(
                            &format!("telegram rate limit, {method}"),
                            Duration::from_secs(wait.max(1)),
                            Some(&err),
                        )
                        .await;
                        continue;
                    }
                }
                // The request never reached Telegram, so it's safe to repeat.
                if err.contains("client error (Connect)") && reconnects < 2 {
                    reconnects += 1;
                    fresh = Some(telegram_http().await?);
                    continue;
                }
                return Err(err);
            }
        }
    }
}

async fn wipe_topic(
    config: &Config,
    http: &Http,
    client: &mut Client,
    links: &mut Links,
    topics: &mut HashMap<String, Topic>,
    seen: &mut HashMap<i64, Cursor>,
    tg_user: i64,
    chat_id: i64,
) -> Result<(), String> {
    bridge_note!("reread: clearing topic for MAX chat {chat_id}");
    let key = topic_key(tg_user, chat_id);
    if let Some(topic) = topics.remove(&key) {
        if let Err(err) = delete_topic(http, config, tg_user, topic.thread_id).await {
            topics.insert(key, topic);
            config.store.save_topics(topics);
            return Err(err);
        }
        config.store.save_topics(topics);
    }
    match read_chat_history(client, chat_id).await {
        Ok(history) => {
            drop_chat_links(links, &history);
            config.store.save_links(links);
        }
        Err(err) => bridge_note!("history links kept for chat {chat_id}: {err}"),
    }
    seen.remove(&chat_id);
    config.store.save_seen(seen);
    bridge_note!("cleared topic for chat {chat_id}");
    Ok(())
}

async fn delete_topic(
    http: &Http,
    config: &Config,
    tg_user: i64,
    thread_id: i64,
) -> Result<(), String> {
    telegram(
        http,
        &config.token,
        "deleteForumTopic",
        json!({
            "chat_id": tg_user,
            "message_thread_id": thread_id
        }),
    )
    .await
    .map(|_| ())
}

async fn open_history_topic(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    topics: &mut HashMap<String, Topic>,
    tg_user: i64,
    chat_id: i64,
    contact_name: &str,
) -> Result<(), String> {
    let mut face = client.chat_face(chat_id).await;
    if face.label.is_empty() && !contact_name.is_empty() {
        face.label = contact_name.to_owned();
    }
    let name = topic_name(&topic_label(chat_id, &face, ""));
    let key = topic_key(tg_user, chat_id);
    for attempt in 0..3 {
        match ensure_topic(http, config, client, topics, tg_user, chat_id, &key, &name).await {
            Ok(_) => return Ok(()),
            Err(err) => {
                if let Some(wait) = retry_after(&err) {
                    if attempt < 2 && config.group.is_none() {
                        bridge_sleep(
                            "telegram rate limit, createForumTopic",
                            Duration::from_secs(wait.max(1)),
                            Some(&err),
                        )
                        .await;
                        continue;
                    }
                }
                return Err(err);
            }
        }
    }
    Err("history topic was not created".into())
}

async fn load_topic_history(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    seen: &mut HashMap<i64, Cursor>,
    outbox: &mut Outbox,
    me: Option<i64>,
    tg_user: i64,
    chat_id: i64,
    fresh: bool,
) -> Result<(), String> {
    let history = read_chat_history(client, chat_id).await?;
    let mut rewrite = fresh;
    if !fresh && needs_topic_rebuild(&history, links) {
        let key = topic_key(tg_user, chat_id);
        if let Some(topic) = topics.remove(&key) {
            if let Err(err) = delete_topic(http, config, tg_user, topic.thread_id).await {
                topics.insert(key, topic);
                config.store.save_topics(topics);
                return Err(err);
            }
            config.store.save_topics(topics);
            drop_chat_links(links, &history);
            config.store.save_links(links);
            // In group mode, the first queued message creates the topic.
            if config.group.is_none() {
                open_history_topic(config, http, client, topics, tg_user, chat_id, "").await?;
                bridge_note!("topic recreated for chat {chat_id}");
            }
            rewrite = true;
        }
    }
    if let Some(me) = me {
        if history
            .iter()
            .any(|item| has_history_status(item, Some(me)))
        {
            let mark = peer_read_mark(client, chat_id, me).await;
            outbox.read_marks.insert(chat_id, mark);
        }
    }
    let mut owned = chat_queued(outbox, config.mode, chat_id);
    for (index, message) in history.iter().enumerate() {
        beat();
        if !rewrite && links.max.contains_key(&message.id) {
            if config.group.is_none() {
                history_status(config, http, links, receipts, outbox, message, me).await;
            } else if history.len() - index <= GROUP_HISTORY_STATUS_TAIL {
                outbox.waiting_statuses.push_back(message.clone());
            }
            continue;
        }
        let mut outgoing = message.clone();
        outgoing.text = history_body(message);
        enqueue_outbox(outbox, config.mode, outgoing, true);
        // A reload sends messages that you already got, so it makes no sound.
        if outbox.reread {
            outbox.history.insert((chat_id, message.id), true);
        }
        let queued = chat_queued(outbox, config.mode, chat_id);
        if queued > owned {
            owned = queued;
        }
    }
    if config.group.is_some() {
        bridge_note!("history queued {owned} messages for chat {chat_id}");
        return Ok(());
    }
    flush_outbox(
        config, http, client, map, links, receipts, topics, me, seen, outbox,
    )
    .await;
    let left = chat_queued(outbox, config.mode, chat_id);
    let wrote = owned.saturating_sub(left);
    if wrote > 0 {
        bridge_note!("history wrote {wrote} messages for chat {chat_id}");
    }
    if left > 0 {
        bridge_note!("history is waiting on an older message in chat {chat_id}");
    }
    Ok(())
}

fn chat_queued(outbox: &Outbox, mode: Mode, chat_id: i64) -> usize {
    let lane = outbox_lane(mode, chat_id);
    outbox
        .lanes
        .get(&lane)
        .map(|queue| {
            queue
                .iter()
                .filter(|message| message.chat_id == Some(chat_id))
                .count()
        })
        .unwrap_or(0)
}

fn history_chat_for_thread(
    topics: &HashMap<String, Topic>,
    tg_user: i64,
    thread_id: Option<i64>,
) -> Option<i64> {
    topic_chat(topics, tg_user, thread_id?)
}

fn history_chat_ids(
    known: &[i64],
    seen: &HashMap<i64, Cursor>,
    topics: &HashMap<String, Topic>,
    tg_user: i64,
) -> Vec<i64> {
    let mut ids = known.to_vec();
    for chat_id in seen.keys().copied() {
        if !ids.contains(&chat_id) {
            ids.push(chat_id);
        }
    }
    let prefix = format!("{tg_user}:");
    for key in topics.keys() {
        let Some(chat) = key.strip_prefix(&prefix) else {
            continue;
        };
        let Ok(chat_id) = chat.parse::<i64>() else {
            continue;
        };
        if !ids.contains(&chat_id) {
            ids.push(chat_id);
        }
    }
    ids.sort_unstable();
    ids
}

fn history_topic_ids(started: &[i64], quiet: &[i64]) -> Vec<i64> {
    let mut ids = started.to_vec();
    for chat_id in quiet {
        if !ids.contains(chat_id) {
            ids.push(*chat_id);
        }
    }
    ids.sort_unstable();
    ids
}

async fn load_all_history(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    seen: &mut HashMap<i64, Cursor>,
    outbox: &mut Outbox,
    me: Option<i64>,
    tg_user: i64,
) -> Result<(), String> {
    bridge_note!("history load started for telegram user {tg_user}");
    let known = client.chat_ids().await.map_err(|err| err.to_string())?;
    let started = history_chat_ids(&known, seen, topics, tg_user);
    let quiet = match client.quiet_dialog_ids().await {
        Ok(ids) => ids,
        Err(err) => {
            bridge_note!("contact list failed: {err}");
            Vec::new()
        }
    };
    let chats = history_topic_ids(&started, &quiet);
    bridge_note!("history found {} chats", started.len());
    bridge_note!(
        "history found {} contacts with no chat",
        chats.len().saturating_sub(started.len())
    );
    let mut ready = Vec::new();
    for chat_id in chats {
        let fresh = !topics.contains_key(&topic_key(tg_user, chat_id));
        if config.group.is_some() {
            // The outbox opens all topics before it sends history, at the group pace.
            // Opening them here would block the bridge.
            if fresh && outbox.wanted_topics.iter().all(|(chat, _)| *chat != chat_id) {
                outbox.wanted_topics.push((chat_id, String::new()));
            }
        } else if let Err(err) =
            open_history_topic(config, http, client, topics, tg_user, chat_id, "").await
        {
            bridge_note!("history topic failed for chat {chat_id}: {err}");
            continue;
        }
        ready.push((chat_id, fresh));
    }
    bridge_note!("history prepared {} chats", ready.len());
    let total = ready
        .iter()
        .filter(|(chat_id, _)| started.contains(chat_id))
        .count();
    winrunner_events::emit_history(
        "history.chats",
        &format!("Found {total} chats, prepared {} topics", ready.len()),
        winrunner_events::FlowStatus::Ok,
        None,
    );
    let mut index = 0;
    for (chat_id, fresh) in ready {
        if !started.contains(&chat_id) {
            continue;
        }
        index += 1;
        let chat_started = std::time::Instant::now();
        let loaded = load_topic_history(
            config, http, client, map, links, receipts, topics, seen, outbox, me, tg_user, chat_id,
            fresh,
        )
        .await;
        let elapsed = Some(chat_started.elapsed().as_millis() as u64);
        if config.group.is_some() {
            want_empty_topic(config, topics, outbox, tg_user, chat_id);
        }
        match loaded {
            Ok(()) => winrunner_events::emit_history(
                "history.chat",
                &format!("Loaded chat {index}/{total}"),
                winrunner_events::FlowStatus::Ok,
                elapsed,
            ),
            Err(err) => {
                bridge_note!("history load failed for chat {chat_id}: {err}");
                winrunner_events::emit_history(
                    "history.chat",
                    &format!("Chat {index}/{total} failed: {err}"),
                    winrunner_events::FlowStatus::Warn,
                    elapsed,
                );
            }
        }
    }
    Ok(())
}

/// Group mode: asks for the topic of a chat that has no queued message to open it.
fn want_empty_topic(
    config: &Config,
    topics: &HashMap<String, Topic>,
    outbox: &mut Outbox,
    group: i64,
    chat_id: i64,
) {
    if !topics.contains_key(&topic_key(group, chat_id))
        && chat_queued(outbox, config.mode, chat_id) == 0
        && outbox
            .wanted_topics
            .iter()
            .all(|(chat, _)| *chat != chat_id)
    {
        outbox.wanted_topics.push((chat_id, String::new()));
    }
}

async fn notify_main(http: &Http, config: &Config, text: &str) -> bool {
    if let Some(group) = config.group {
        if let Some(thread_id) = commands_topic(config) {
            let body = json!({"chat_id": group, "message_thread_id": thread_id, "text": text});
            if telegram(http, &config.token, "sendMessage", body)
                .await
                .is_ok()
            {
                return true;
            }
        }
    }
    notify_private(http, config, text).await
}

async fn notify_private(http: &Http, config: &Config, text: &str) -> bool {
    let mut sent = false;
    for user_id in &config.allowed {
        let body = json!({"chat_id": user_id, "text": text});
        if telegram(http, &config.token, "sendMessage", body)
            .await
            .is_ok()
        {
            sent = true;
        }
    }
    sent
}

async fn maybe_alert(http: &Http, config: &Config) {
    let count = ERRORS.load(Ordering::Relaxed);
    let Some(mark) = alert_mark(count) else {
        return;
    };
    if ERRORS_TOLD.load(Ordering::Relaxed) >= mark {
        return;
    }
    let text = format!("{} ({count})", text::ERROR_BUDGET);
    if notify_main(http, config, &text).await {
        ERRORS_TOLD.store(mark, Ordering::Relaxed);
    } else {
        console_alert(&format!("bridge errors {count}, telegram is not connected"));
    }
}

async fn post_status(
    http: &Http,
    config: &Config,
    tg_user: i64,
    thread_id: Option<i64>,
    text: &str,
) -> Result<(), String> {
    let mut body = json!({
        "chat_id": tg_user,
        "text": text,
    });
    // A group status with no topic goes to the bot commands topic, not to General.
    let thread_id = thread_id.or_else(|| {
        (config.group == Some(tg_user))
            .then(|| commands_topic(config))
            .flatten()
    });
    if let Some(thread_id) = thread_id {
        body["message_thread_id"] = json!(thread_id);
    }
    telegram(http, &config.token, "sendMessage", body)
        .await
        .map(|_| ())
}

/// When the last history load or reread finished, in unix seconds.
static HISTORY_DONE_AT: AtomicU64 = AtomicU64::new(0);

/// History requests that arrive this soon after a run were queued while it ran.
const HISTORY_REPEAT_SECS: u64 = 5;

fn history_just_finished(now: u64) -> bool {
    let done = HISTORY_DONE_AT.load(Ordering::Relaxed);
    done != 0 && now.saturating_sub(done) <= HISTORY_REPEAT_SECS
}

/// Runs a history load or reread. The bridge handles nothing else while it runs, so clicks
/// sent meanwhile arrive right after it ends: skip those instead of starting it all again.
async fn run_history(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    seen: &mut HashMap<i64, Cursor>,
    outbox: &mut Outbox,
    me: Option<i64>,
    tg_user: i64,
    status_thread: Option<i64>,
    reread: bool,
) -> Result<(), String> {
    if history_just_finished(unix_secs()) {
        bridge_note!("ignored a history request sent while the previous one was running");
        winrunner_events::emit_history(
            "history.skipped",
            "Ignored a repeat click sent during the previous run",
            winrunner_events::FlowStatus::Skipped,
            None,
        );
        return Ok(());
    }
    let what = if reread { "Reread" } else { "History load" };
    winrunner_events::emit_history(
        "history.start",
        &format!("{what} started"),
        winrunner_events::FlowStatus::Ok,
        None,
    );
    let started = std::time::Instant::now();
    let result = run_history_now(
        config, http, client, map, links, receipts, topics, seen, outbox, me, tg_user,
        status_thread, reread,
    )
    .await;
    HISTORY_DONE_AT.store(unix_secs(), Ordering::Relaxed);
    let elapsed = Some(started.elapsed().as_millis() as u64);
    match &result {
        Ok(()) => winrunner_events::emit_history(
            "history.done",
            &format!("{what} finished"),
            winrunner_events::FlowStatus::Ok,
            elapsed,
        ),
        Err(err) => winrunner_events::emit_history(
            "history.failed",
            &format!("{what} failed: {err}"),
            winrunner_events::FlowStatus::Error,
            elapsed,
        ),
    }
    result
}

async fn run_history_now(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    seen: &mut HashMap<i64, Cursor>,
    outbox: &mut Outbox,
    me: Option<i64>,
    tg_user: i64,
    status_thread: Option<i64>,
    reread: bool,
) -> Result<(), String> {
    if config.mode != Mode::Thread {
        let _ = telegram(
            http,
            &config.token,
            "sendMessage",
            json!({
                "chat_id": tg_user,
                "text": text::HISTORY_NEEDS_THREAD,
            }),
        )
        .await;
        return Ok(());
    }
    let chat_id = history_chat_for_thread(topics, tg_user, status_thread);
    if reread {
        bridge_note!(
            "reread history requested{}{}",
            chat_id
                .map(|id| format!(" for MAX chat {id}"))
                .unwrap_or_default(),
            status_thread
                .map(|thread| format!(" (status thread {thread})"))
                .unwrap_or_default(),
        );
    } else if chat_id.is_some() || status_thread.is_some() {
        bridge_note!(
            "history load requested for MAX chat {:?}",
            chat_id
        );
    } else {
        bridge_note!("history load requested for all chats");
    }
    if reread {
        staging::discard(config, http, outbox, chat_id).await;
        if let Some(chat_id) = chat_id {
            if let Err(err) =
                wipe_topic(config, http, client, links, topics, seen, tg_user, chat_id).await
            {
                bridge_note!("topic reread failed for chat {chat_id}: {err}");
                return Ok(());
            }
        } else {
            wipe_bot_chat(config, http, map, links, receipts, topics, tg_user).await;
        }
    }
    // After the wipe, which clears the outbox.
    outbox.reread = reread;
    if let Some(chat_id) = chat_id {
        let fresh = reread || !topics.contains_key(&topic_key(tg_user, chat_id));
        // In a group, the first queued message opens the topic.
        if config.group.is_none() {
            if let Err(err) =
                open_history_topic(config, http, client, topics, tg_user, chat_id, "").await
            {
                bridge_note!("history topic failed for chat {chat_id}: {err}");
                return Ok(());
            }
        }
        let thread_id = if reread {
            topics
                .get(&topic_key(tg_user, chat_id))
                .map(|topic| topic.thread_id)
        } else {
            status_thread
        };
        let loading = if reread {
            text::HISTORY_REREAD_TOPIC
        } else {
            text::HISTORY_LOADING_TOPIC
        };
        let done = if reread {
            text::HISTORY_REREAD_DONE_TOPIC
        } else {
            text::HISTORY_DONE_TOPIC
        };
        let _ = post_status(http, config, tg_user, thread_id, loading).await;
        if let Err(err) = load_topic_history(
            config, http, client, map, links, receipts, topics, seen, outbox, me, tg_user, chat_id,
            fresh,
        )
        .await
        {
            bridge_note!("history load failed for chat {chat_id}: {err}");
        }
        if config.group.is_some() {
            want_empty_topic(config, topics, outbox, tg_user, chat_id);
            outbox.done_notes.push(DoneNote {
                chat: Some(chat_id),
                text: done,
            });
            post_done_notes(config, http, topics, outbox).await;
        } else {
            let _ = post_status(http, config, tg_user, thread_id, done).await;
        }
        bridge_note!(
            "reread history finished for MAX chat {chat_id}{}",
            if reread { "" } else { " (incremental load)" }
        );
        return Ok(());
    }
    let _ = post_status(http, config, tg_user, None, text::HISTORY_LOADING).await;
    load_all_history(
        config, http, client, map, links, receipts, topics, seen, outbox, me, tg_user,
    )
    .await?;
    if config.group.is_some() {
        outbox.done_notes.push(DoneNote {
            chat: None,
            text: text::HISTORY_DONE,
        });
        post_done_notes(config, http, topics, outbox).await;
    } else {
        let _ = post_status(http, config, tg_user, None, text::HISTORY_DONE).await;
    }
    bridge_note!("history load finished for telegram user {tg_user}");
    Ok(())
}

/// Whether the bridge acts on an update from `sender` in `chat`: the private chat
/// with the sender, or the configured group.
fn accepts_chat(group: Option<i64>, chat: i64, sender: i64) -> bool {
    chat == sender || group == Some(chat)
}

async fn ask_cleanup(http: &Http, config: &Config, user_id: i64) {
    let body = json!({
        "chat_id": user_id,
        "text": text::DELETE_OLD_TOPICS_ASK,
        "reply_markup": {
            "inline_keyboard": [[
                {"text": text::YES, "callback_data": "cleanup_yes"},
                {"text": text::NO, "callback_data": "cleanup_no"}
            ]]
        }
    });
    if let Err(err) = telegram(http, &config.token, "sendMessage", body).await {
        bridge_note!("{err}");
    }
}

async fn handle_update(
    config: &Config,
    http: &mut Http,
    client: &mut Option<Client>,
    session_link: &watch::Sender<Option<SessionLink>>,
    link: &mut LinkState,
    map: &mut HashMap<i64, i64>,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    seen: &mut HashMap<i64, Cursor>,
    echoes: &mut HashSet<i64>,
    me: &mut Option<i64>,
    panels: &mut HashMap<i64, i64>,
    logout_asks: &mut HashMap<i64, i64>,
    outbox: &mut Outbox,
    update: &Update,
) -> Result<(), String> {
    if let Some(reaction) = &update.reaction {
        return handle_read_reaction(config, http, client, receipts, reaction).await;
    }
    if let Some(callback) = &update.callback {
        let action = callback.data.as_deref();
        let chat = callback
            .message
            .as_ref()
            .and_then(|message| message.chat.as_ref())
            .map(|chat| chat.id)
            .unwrap_or(callback.from.id);
        if !config.allowed.contains(&callback.from.id)
            || !accepts_chat(config.group, chat, callback.from.id)
        {
            let _ = telegram(
                http,
                &config.token,
                "answerCallbackQuery",
                json!({"callback_query_id": callback.id}),
            )
            .await;
            return Ok(());
        }
        let user_id = callback.from.id;
        let dest = config.group.unwrap_or(user_id);
        let status_thread = callback.message.as_ref().and_then(|message| {
            message
                .thread_id
                .filter(|thread| chat == dest && topic_chat(topics, dest, *thread).is_some())
        });
        if matches!(action, Some("history") | Some("reread"))
            && (!history_allowed(*link) || client.is_none())
        {
            let _ = telegram(
                http,
                &config.token,
                "answerCallbackQuery",
                json!({
                    "callback_query_id": callback.id,
                    "text": text::HISTORY_NOT_READY,
                    "show_alert": true,
                }),
            )
            .await;
            refuse_history(http, config, *link, panels, dest, status_thread).await;
            return Ok(());
        }
        let _ = telegram(
            http,
            &config.token,
            "answerCallbackQuery",
            json!({"callback_query_id": callback.id}),
        )
        .await;
        match action {
            Some("cleanup") | Some("cleanup_yes") | Some("cleanup_no") => {
                if config.group.is_none() || chat != user_id {
                    return Ok(());
                }
                if action == Some("cleanup") {
                    ask_cleanup(http, config, user_id).await;
                    return Ok(());
                }
                if let Some(message) = &callback.message {
                    let _ = telegram(
                        http,
                        &config.token,
                        "deleteMessage",
                        json!({"chat_id": user_id, "message_id": message.message_id}),
                    )
                    .await;
                }
                if action == Some("cleanup_yes") {
                    delete_owned_topics(config, http, topics, user_id).await;
                    sync_controls(http, config, *link, panels).await;
                }
                return Ok(());
            }
            Some("logout") => {
                if config.group.is_some() {
                    staging::discard(config, http, outbox, None).await;
                    outbox.clear_queued();
                }
                begin_logout(
                    config,
                    http,
                    client,
                    session_link,
                    link,
                    me,
                    panels,
                    logout_asks,
                    chat,
                )
                .await;
                return Ok(());
            }
            Some("logout_yes") => {
                wipe_bot_chat(config, http, map, links, receipts, topics, dest).await;
                seen.clear();
                config.store.save_seen(seen);
                close_logout_ask(http, config, logout_asks, chat).await;
                sync_controls(http, config, *link, panels).await;
                return Ok(());
            }
            Some("logout_no") => {
                close_logout_ask(http, config, logout_asks, chat).await;
                sync_controls(http, config, *link, panels).await;
                return Ok(());
            }
            Some("history") | Some("reread") => {}
            _ => return Ok(()),
        }
        let Some(active) = client.as_mut() else {
            refuse_history(http, config, *link, panels, dest, status_thread).await;
            return Ok(());
        };
        let reread = action == Some("reread");
        // Recreates the bot commands topic if someone deleted it.
        sync_group_panel(http, config, *link, panels).await;
        return run_history(
            config,
            http,
            active,
            map,
            links,
            receipts,
            topics,
            seen,
            outbox,
            *me,
            dest,
            status_thread,
            reread,
        )
        .await;
    }
    let Some(message) = &update.message else {
        return Ok(());
    };
    let Some(from) = message.from.as_ref().map(|user| user.id) else {
        return Ok(());
    };
    let Some(chat) = message.chat.as_ref().map(|chat| chat.id) else {
        return Ok(());
    };
    if message.pinned_message.is_some() && config.group == Some(chat) {
        // Removes the "pinned a message" line of the bridge's own pins.
        if Some(from) == bot_id(&config.token) {
            let _ = telegram(
                http,
                &config.token,
                "deleteMessage",
                json!({"chat_id": chat, "message_id": message.message_id}),
            )
            .await;
        }
        return Ok(());
    }
    if !config.allowed.contains(&from) {
        return Ok(());
    }
    if !accepts_chat(config.group, chat, from) {
        bridge_note!(
            "ignored a message from telegram group {chat}; set TELEGRAM_GROUP_ID to use it"
        );
        return Ok(());
    }
    let private = chat == from;
    // The chat that holds the topics.
    let dest = config.group.unwrap_or(from);
    let text = inbound_text(message);
    if is_cleanup_command(&text) {
        if config.group.is_some() && private && has_topics(topics, from) {
            ask_cleanup(http, config, from).await;
        }
        return Ok(());
    }
    if is_setup_command(&text) {
        if *link != LinkState::Off {
            return Ok(());
        }
        forget_session(&config.store);
        sync_controls(http, config, *link, panels).await;
        return Ok(());
    }
    if is_logout_command(&text) {
        if config.group.is_some() {
            staging::discard(config, http, outbox, None).await;
            outbox.clear_queued();
        }
        begin_logout(
            config,
            http,
            client,
            session_link,
            link,
            me,
            panels,
            logout_asks,
            chat,
        )
        .await;
        return Ok(());
    }
    if is_history_command(&text) || is_reread_command(&text) {
        let status_thread = message
            .thread_id
            .filter(|thread| chat == dest && topic_chat(topics, dest, *thread).is_some());
        if !history_allowed(*link) || client.is_none() {
            refuse_history(http, config, *link, panels, dest, status_thread).await;
            return Ok(());
        }
        let Some(active) = client.as_mut() else {
            refuse_history(http, config, *link, panels, dest, status_thread).await;
            return Ok(());
        };
        let reread = is_reread_command(&text);
        // In a group, an unknown topic can be the bot commands topic or one of yours.
        let stray = config
            .group
            .is_none()
            .then(|| stray_command_topic(message, topics, from))
            .flatten();
        sync_group_panel(http, config, *link, panels).await;
        if let Some(thread_id) = stray {
            if let Err(err) = delete_topic(http, config, from, thread_id).await {
                bridge_note!("history command topic delete failed: {err}");
            } else {
                bridge_note!("removed the history command topic");
            }
        }
        return run_history(
            config,
            http,
            active,
            map,
            links,
            receipts,
            topics,
            seen,
            outbox,
            *me,
            dest,
            status_thread,
            reread,
        )
        .await;
    }
    // In group mode, only the group reaches MAX.
    if config.group.is_some() && private {
        return Ok(());
    }
    if !history_allowed(*link) {
        return Ok(());
    }
    let Some(client) = client.as_mut() else {
        return Ok(());
    };
    let photo_id = largest_file_id(&message.photo);
    let voice = message
        .voice
        .as_ref()
        .filter(|voice| !voice.file_id.is_empty());
    let video_clip = inbound_video(message);
    if let Some((file_id, video_type)) = video_clip {
        let kind = if message.video_note.is_some() {
            "video_note"
        } else if message.animation.is_some() {
            "animation"
        } else {
            "video"
        };
        bridge_note!("tg media {kind} file={file_id} video_type={video_type:?}");
    }
    let document = if voice.is_none() && video_clip.is_none() {
        inbound_document(message)
    } else {
        None
    };
    if let Some(document) = document {
        bridge_note!(
            "tg media document file={} size={:?}",
            document.file_id,
            document.file_size
        );
    }
    if text.is_empty()
        && photo_id.is_none()
        && voice.is_none()
        && video_clip.is_none()
        && document.is_none()
    {
        return Ok(());
    }
    let (chat_id, reply_to) = if config.mode == Mode::Thread {
        let Some(thread_id) = message.thread_id else {
            return Ok(());
        };
        let Some(chat_id) = topic_chat(topics, dest, thread_id) else {
            return Ok(());
        };
        let reply_to = match topic_reply_target(message) {
            Some(tg_id) => match links.tg.get(&tg_id).copied() {
                Some(max_id) => Some(max_id),
                None => {
                    bridge_note!("reply target {tg_id} has no MAX message");
                    None
                }
            },
            None => None,
        };
        (chat_id, reply_to)
    } else {
        let Some(reply_id) = message.reply_to.as_ref().map(|reply| reply.message_id) else {
            let _ = telegram(
                http,
                &config.token,
                "sendMessage",
                json!({
                    "chat_id": from,
                    "text": "Reply to a MAX message to send the answer back."
                }),
            )
            .await;
            return Ok(());
        };
        let Some(chat_id) = map.get(&reply_id).copied() else {
            return Ok(());
        };
        (chat_id, None)
    };
    let voice_file = match voice {
        Some(voice) => match fetch_telegram_file(http, &config.token, &voice.file_id).await {
            Ok(bytes) => Some((bytes, voice.duration.saturating_mul(1000).max(1000))),
            Err(err) => {
                bridge_note!("voice download failed: {err}");
                None
            }
        },
        None => None,
    };
    let video_file = match video_clip {
        Some((file_id, video_type)) => {
            match fetch_telegram_file(http, &config.token, file_id).await {
                Ok(bytes) => Some((bytes, video_type)),
                Err(err) => {
                    bridge_note!("video download failed: {err}");
                    None
                }
            }
        }
        None => None,
    };
    let document_file = match document {
        Some(document) => match fetch_document(http, &config.token, document).await {
            Ok(bytes) => Some((bytes, document_name(document))),
            Err(err) => {
                bridge_note!("document download failed: {err}");
                let _ = post_status(
                    http,
                    config,
                    chat,
                    message.thread_id,
                    document_failure(&err),
                )
                .await;
                None
            }
        },
        None => None,
    };
    let attaches = incoming_attaches(http, client, &config.token, photo_id.as_deref()).await;
    if attaches.is_empty()
        && text.is_empty()
        && voice_file.is_none()
        && video_file.is_none()
        && document_file.is_none()
    {
        return Ok(());
    }
    let (sent, echo) = if let Some((bytes, duration_ms)) = voice_file {
        (
            send_voice_on_tcp(
                client,
                chat_id,
                &text,
                reply_to,
                &bytes,
                duration_ms,
                attaches,
            )
            .await,
            true,
        )
    } else if let Some((bytes, video_type)) = video_file {
        if video_type != Some(1) && bytes.starts_with(b"GIF8") {
            match upload_photo(client, &bytes).await {
                Ok(token) => {
                    let mut photos = attaches;
                    photos.push(Attach::Photo { token });
                    (
                        send_with_voice_retry(client, chat_id, &text, reply_to, photos).await,
                        true,
                    )
                }
                Err(err) => {
                    bridge_note!("gif photo upload failed: {err}");
                    let body = text.as_str();
                    (
                        send_video_on_tcp(
                            client,
                            chat_id,
                            body,
                            reply_to,
                            &bytes,
                            Some(0),
                            attaches,
                        )
                        .await,
                        true,
                    )
                }
            }
        } else {
            let body = if video_type == Some(1) {
                ""
            } else {
                text.as_str()
            };
            (
                send_video_on_tcp(
                    client, chat_id, body, reply_to, &bytes, video_type, attaches,
                )
                .await,
                true,
            )
        }
    } else if let Some((bytes, name)) = document_file {
        let sent =
            send_file_on_tcp(client, chat_id, &text, reply_to, &bytes, &name, attaches).await;
        if let Err(err) = &sent {
            bridge_note!("document send failed: {err}");
            let _ = post_status(http, config, chat, message.thread_id, document_failure(err)).await;
        }
        (sent, true)
    } else {
        (
            send_with_voice_retry(client, chat_id, &text, reply_to, attaches).await,
            false,
        )
    };
    let sent = match sent {
        Ok(sent) => {
            if echo {
                if let Some(max_id) = sent {
                    echoes.insert(max_id);
                }
            }
            sent
        }
        Err(err) if contact_error_kind(&err) == ContactErrorKind::Privacy => {
            bridge_note!("{err}");
            let _ = post_status(http, config, chat, message.thread_id, text::CONTACT_PRIVACY).await;
            return Ok(());
        }
        Err(err) => return Err(err),
    };
    if message.message_id != 0 {
        if let Some(max_id) = sent {
            remember_link(links, message.message_id, max_id);
            config.store.save_links(links);
            remember_outbound(
                receipts,
                &config.store,
                max_id,
                chat,
                message.message_id,
                chat_id,
                unix_ms(),
            );
            if let Err(err) =
                set_reaction(http, &config.token, chat, message.message_id, REACT_SENT).await
            {
                bridge_note!("reaction failed: {err}");
            }
        }
    }
    Ok(())
}

fn inbound_text(message: &TgMessage) -> String {
    let caption = message.caption.as_deref().unwrap_or("");
    if !caption.is_empty() {
        return caption.to_owned();
    }
    message.text.clone().unwrap_or_default()
}

fn inbound_video(message: &TgMessage) -> Option<(&str, Option<i64>)> {
    if let Some(note) = message
        .video_note
        .as_ref()
        .filter(|note| !note.file_id.is_empty())
    {
        return Some((note.file_id.as_str(), Some(1)));
    }
    if let Some(animation) = message
        .animation
        .as_ref()
        .filter(|animation| !animation.file_id.is_empty())
    {
        // Explicit 0: short square MP4 GIFs become circular notes without it.
        return Some((animation.file_id.as_str(), Some(0)));
    }
    message
        .video
        .as_ref()
        .filter(|video| !video.file_id.is_empty())
        .map(|video| (video.file_id.as_str(), Some(0)))
}

fn inbound_document(message: &TgMessage) -> Option<&TgDocument> {
    message
        .document
        .as_ref()
        .filter(|document| !document.file_id.is_empty())
}

async fn fetch_document(
    http: &Http,
    token: &str,
    document: &TgDocument,
) -> Result<Vec<u8>, String> {
    // The Bot API refuses getFile above 20 MB, so skip the round trip.
    if document.file_size.unwrap_or(0) > MAX_MEDIA_BYTES as u64 {
        return Err(media_size_error(MAX_MEDIA_BYTES + 1));
    }
    fetch_telegram_file(http, token, &document.file_id).await
}

/// File name for MAX: Telegram's name with header-breaking characters replaced.
fn document_name(document: &TgDocument) -> String {
    clean_file_name(document.file_name.as_deref().unwrap_or(""))
}

/// A file name that is safe inside a multipart header; "file" when empty.
fn clean_file_name(raw: &str) -> String {
    let name: String = shown_file_name(raw)
        .chars()
        .map(|ch| {
            if ch.is_control() || matches!(ch, '"' | '\\' | '/' | ';') {
                '_'
            } else {
                ch
            }
        })
        .collect();
    let name = name.trim();
    if name.is_empty() {
        "file".into()
    } else {
        name.to_owned()
    }
}

/// A file name as people should read it. Drops outer quotes, and decodes UTF-8
/// that MAX read as Latin-1: early uploads show up as "Ð\u{93}Ð¸...".
fn shown_file_name(raw: &str) -> String {
    let name = raw.trim().trim_matches('"').trim();
    let latin: Option<Vec<u8>> = name.chars().map(|ch| u8::try_from(ch).ok()).collect();
    match latin {
        Some(bytes) if !bytes.is_ascii() => {
            String::from_utf8(bytes).unwrap_or_else(|_| name.to_owned())
        }
        _ => name.to_owned(),
    }
}

fn document_failure(err: &str) -> &'static str {
    if err.contains("larger than 20 MB") || err.contains("too big") {
        text::FILE_TOO_LARGE
    } else {
        text::FILE_NOT_SENT
    }
}

fn largest_file_id(photos: &[PhotoSize]) -> Option<String> {
    photos
        .iter()
        .filter(|photo| !photo.file_id.is_empty())
        .max_by_key(|photo| {
            (
                photo.file_size.unwrap_or(0),
                photo.width.saturating_mul(photo.height),
            )
        })
        .map(|photo| photo.file_id.clone())
}

async fn incoming_attaches(
    http: &Http,
    client: &Client,
    token: &str,
    photo_id: Option<&str>,
) -> Vec<Attach> {
    let mut attaches = Vec::new();
    if let Some(file_id) = photo_id {
        match fetch_telegram_file(http, token, file_id).await {
            Ok(bytes) => match upload_photo(client, &bytes).await {
                Ok(token) => attaches.push(Attach::Photo { token }),
                Err(err) => bridge_note!("photo upload failed: {err}"),
            },
            Err(err) => bridge_note!("photo download failed: {err}"),
        }
    }
    attaches
}

fn start_telegram(
    token: &str,
    offset: i64,
) -> (
    watch::Sender<i64>,
    mpsc::Receiver<Result<Vec<Update>, String>>,
) {
    stop_telegram();
    let (offset_tx, offset_rx) = watch::channel(offset);
    let (poll_tx, poll_rx) = mpsc::channel(4);
    let token = token.to_owned();
    let supervisor = tokio::spawn(async move {
        telegram_supervisor(token, offset_rx, poll_tx).await;
    });
    {
        let mut slot = TELEGRAM_SUPERVISOR
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        *slot = Some(supervisor.abort_handle());
    }
    (offset_tx, poll_rx)
}

async fn telegram_supervisor(
    token: String,
    offset_rx: watch::Receiver<i64>,
    poll_tx: mpsc::Sender<Result<Vec<Update>, String>>,
) {
    loop {
        note_telegram();
        let task = tokio::spawn(telegram_poll_loop(
            token.clone(),
            offset_rx.clone(),
            poll_tx.clone(),
        ));
        {
            let mut slot = TELEGRAM_ABORT.lock().unwrap_or_else(|err| err.into_inner());
            if let Some(prev) = slot.take() {
                prev.abort();
            }
            *slot = Some(task.abort_handle());
        }
        match task.await {
            Ok(false) => return,
            Ok(true) => {
                record_error("telegram", "poll task stopped");
                note_telegram();
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(err) if err.is_cancelled() => {
                note_telegram();
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(_) => {
                record_error("telegram", "poll task panicked");
                note_telegram();
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

async fn telegram_poll_loop(
    token: String,
    mut offset_rx: watch::Receiver<i64>,
    poll_tx: mpsc::Sender<Result<Vec<Update>, String>>,
) -> bool {
    let mut http = loop {
        note_telegram();
        match telegram_http().await {
            Ok(http) => break http,
            Err(err) => {
                winrunner_events::set_telegram_connected(false);
                record_telegram_poll_error(&err);
                bridge_sleep("telegram HTTP client setup", Duration::from_secs(3), Some(&err))
                    .await;
                if poll_tx.send(Err(err)).await.is_err() {
                    return false;
                }
            }
        }
    };
    let mut failures: u32 = 0;
    let mut reported = false;
    loop {
        note_telegram();
        let offset = *offset_rx.borrow_and_update();
        let polled = poll_telegram(&http, &token, offset).await;
        let failed = polled.is_err();
        failures = if failed { failures.saturating_add(1) } else { 0 };
        let pause = polled
            .as_ref()
            .err()
            .map(|err| backoff_pause(error_pause(err), failures))
            .unwrap_or(0);
        let advanced = polled
            .as_ref()
            .ok()
            .is_some_and(|updates| !updates.is_empty());
        match &polled {
            Ok(_) => {
                winrunner_events::set_telegram_connected(true);
                if reported {
                    bridge_note!("telegram getUpdates recovered");
                    reported = false;
                }
            }
            Err(err) => {
                // A short network drop stays silent. The link gauge follows the same rule.
                let transient = poll_error_is_transient(err);
                if !transient || failures >= TELEGRAM_FAILURES_TO_REPORT {
                    winrunner_events::set_telegram_connected(false);
                }
                if !transient {
                    record_telegram_poll_error(err);
                    reported = true;
                } else if failures == TELEGRAM_FAILURES_TO_REPORT {
                    record_telegram_poll_error(&format!("{err} ({failures} failures in a row)"));
                    reported = true;
                }
            }
        }
        if poll_tx.send(polled).await.is_err() {
            return false;
        }
        if failed {
            tokio::time::sleep(Duration::from_secs(pause)).await;
            note_telegram();
            if let Ok(fresh) = telegram_http().await {
                http = fresh;
            }
            continue;
        }
        if advanced {
            loop {
                note_telegram();
                tokio::select! {
                    changed = offset_rx.changed() => {
                        if changed.is_err() {
                            return false;
                        }
                        break;
                    }
                    _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                }
            }
        }
    }
}

// Match the status text poll_telegram writes, not bare digits: the error text
// carries the request URL, and an offset such as 606502009 contains "502".
fn error_pause(err: &str) -> u64 {
    if let Some(wait) = retry_after(err) {
        wait
    } else if err.contains(TELEGRAM_CONFLICT) {
        30
    } else if err.contains("getUpdates returned 502") {
        5
    } else {
        3
    }
}

// A 4xx response or ok=false means Telegram rejected the request, so waiting for more
// failures tells nothing new. Network errors and 5xx responses often clear on the next poll.
fn poll_error_is_transient(err: &str) -> bool {
    !(err.contains("getUpdates returned 4") || err.contains("with ok=false"))
}

// Keeps Telegram's description and retry_after from a failed response.
fn poll_status_error(outcome: &str, body: &Value) -> String {
    let mut text = format!("telegram getUpdates returned {outcome}");
    if let Some(description) = body.get("description").and_then(Value::as_str) {
        text.push_str(": ");
        text.push_str(description);
    }
    let wait = body.pointer("/parameters/retry_after").and_then(Value::as_u64);
    if let Some(wait) = wait.filter(|_| retry_after(&text).is_none()) {
        text.push_str(&format!(": retry after {wait}"));
    }
    text
}

// Double the pause after each repeated failure, up to TELEGRAM_BACKOFF_MAX_SECS.
// The first retry keeps the base pause, and a successful poll resets the count.
fn backoff_pause(base: u64, failures: u32) -> u64 {
    let doublings = failures.saturating_sub(1).min(5);
    base.saturating_mul(1 << doublings)
        .min(TELEGRAM_BACKOFF_MAX_SECS.max(base))
}

async fn telegram_http() -> Result<Http, String> {
    let addrs = lookup_v4_all(TELEGRAM_HOST, 443)
        .await
        .map_err(|err| err.to_string())?;
    let index = TELEGRAM_ADDR.fetch_add(1, Ordering::Relaxed);
    let addr = addrs[index % addrs.len()];
    Http::builder()
        .resolve(TELEGRAM_HOST, addr)
        .connect_timeout(Duration::from_secs(TELEGRAM_CONNECT_SECS))
        .timeout(Duration::from_secs(TELEGRAM_CALL_SECS))
        .tcp_keepalive(Duration::from_secs(15))
        // A reused socket is reported as connection reset (os error 10054).
        .pool_max_idle_per_host(0)
        .http1_only()
        .build()
        .map_err(|err| err.to_string())
}

fn http_failure(err: reqwest::Error) -> String {
    let mut text = redact_telegram(&err.to_string());
    let mut source = std::error::Error::source(&err);
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = std::error::Error::source(cause);
    }
    text
}

fn redact_telegram(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("/bot") {
        let token_at = start + 4;
        out.push_str(&rest[..token_at]);
        let after = &rest[token_at..];
        let end = after.find('/').unwrap_or(after.len());
        if end == 0 {
            break;
        }
        out.push('…');
        rest = &after[end..];
    }
    out.push_str(rest);
    out
}

async fn poll_telegram(http: &Http, token: &str, offset: i64) -> Result<Vec<Update>, String> {
    note_telegram();
    beat();
    let url = format!("https://api.telegram.org/bot{token}/getUpdates");
    let allowed = serde_json::to_string(&["message", "callback_query", "message_reaction"])
        .unwrap_or_else(|_| "[]".into());
    let timeout = TELEGRAM_POLL_SECS.to_string();
    let response = http
        .get(url)
        .timeout(Duration::from_secs(TELEGRAM_POLL_LIMIT_SECS))
        .query(&[
            ("timeout", timeout.as_str()),
            ("offset", &offset.to_string()),
            ("allowed_updates", &allowed),
        ])
        .send()
        .await
        .map_err(http_failure)?;
    let status = response.status();
    // Check the status first: a 502 from a proxy has an HTML body, not JSON.
    if status.as_u16() == 409 {
        return Err(format!(
            "{TELEGRAM_CONFLICT}: another bridge is already polling this bot"
        ));
    }
    if !status.is_success() {
        // A proxy can answer with a non-JSON body. The status alone is enough then.
        let body: Value = response.json().await.unwrap_or_default();
        return Err(poll_status_error(&status.to_string(), &body));
    }
    let body: Value = response.json().await.map_err(http_failure)?;
    if body.get("ok").and_then(Value::as_bool) != Some(true) {
        return Err(poll_status_error(&format!("{status} with ok=false"), &body));
    }
    let updates = serde_json::from_value(body.get("result").cloned().unwrap_or(json!([])))
        .map_err(|err| err.to_string())?;
    Ok(updates)
}

async fn download_public(raw: &str) -> Result<Vec<u8>, String> {
    let url = reqwest::Url::parse(raw).map_err(|_| "media download failed".to_owned())?;
    if url.scheme() != "https" {
        return Err("media url is not https".into());
    }
    let host = url
        .host_str()
        .ok_or_else(|| "media download failed".to_owned())?;
    let port = url.port_or_known_default().unwrap_or(443);
    let http = public_http(host, port).await?;
    let response = http
        .get(url)
        .send()
        .await
        .map_err(|_| "media download failed".to_owned())?;
    if !response.status().is_success() {
        return Err(format!("media download failed: {}", response.status()));
    }
    read_limited(response).await
}

async fn public_http(host: &str, port: u16) -> Result<Http, String> {
    let addr = match lookup_v4(host, port).await {
        Ok(addr) => addr,
        Err(_) => match image_fallback(host, port) {
            Some(addr) => {
                bridge_note!("{host} is unreachable, using {addr}");
                addr
            }
            None => return Err("media host has no IPv4 address".into()),
        },
    };
    Http::builder()
        .resolve(host, SocketAddr::new(addr.ip(), port))
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|_| "media download failed".to_owned())
}

fn image_fallback(host: &str, port: u16) -> Option<SocketAddr> {
    if host.eq_ignore_ascii_case(IMAGE_HOST) {
        Some(SocketAddr::new(IMAGE_FALLBACK.into(), port))
    } else {
        None
    }
}

async fn read_limited(mut response: reqwest::Response) -> Result<Vec<u8>, String> {
    if response.content_length().unwrap_or(0) > MAX_MEDIA_BYTES as u64 {
        return Err("media is larger than 20 MB".into());
    }
    let mut out = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| "media download failed".to_owned())?
    {
        if out.len().saturating_add(chunk.len()) > MAX_MEDIA_BYTES {
            return Err("media is larger than 20 MB".into());
        }
        out.extend_from_slice(&chunk);
    }
    if out.is_empty() {
        return Err("media is empty".into());
    }
    Ok(out)
}

async fn fetch_telegram_file(http: &Http, token: &str, file_id: &str) -> Result<Vec<u8>, String> {
    let sent = telegram(http, token, "getFile", json!({"file_id": file_id})).await?;
    let path = sent
        .get("result")
        .and_then(|result| result.get("file_path"))
        .and_then(Value::as_str)
        .filter(|path| !path.is_empty())
        .ok_or_else(|| "telegram getFile did not return a file".to_owned())?;
    let url = format!("https://api.telegram.org/file/bot{token}/{path}");
    let response = http
        .get(url)
        .send()
        .await
        .map_err(|_| "media download failed".to_owned())?;
    if !response.status().is_success() {
        return Err(format!("media download failed: {}", response.status()));
    }
    read_limited(response).await
}

async fn upload_photo(client: &Client, bytes: &[u8]) -> Result<String, String> {
    if bytes.is_empty() || bytes.len() > MAX_MEDIA_BYTES {
        return Err(media_size_error(bytes.len()));
    }
    let url = client
        .photo_upload_url()
        .await
        .map_err(|_| "photo upload failed".to_owned())?;
    let photo_id = photo_id_from_url(&url);
    let mime = image_mime(bytes);
    let part = Part::bytes(bytes.to_vec())
        .file_name(image_name(mime))
        .mime_str(mime)
        .map_err(|_| "photo upload failed".to_owned())?;
    let response = post_https(&url, "photo upload failed", |builder| {
        builder.multipart(Form::new().part("file", part))
    })
    .await?;
    let body: Value = response
        .json()
        .await
        .map_err(|_| "photo upload failed".to_owned())?;
    let photos = body
        .get("photos")
        .and_then(Value::as_object)
        .ok_or_else(|| "photo upload did not return a token".to_owned())?;
    photos
        .get(photo_id.as_deref().unwrap_or(""))
        .or_else(|| photos.values().next())
        .and_then(|item| item.get("token"))
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| "photo upload did not return a token".to_owned())
}

fn photo_id_from_url(raw: &str) -> Option<String> {
    let url = reqwest::Url::parse(raw).ok()?;
    url.query_pairs()
        .find(|(key, _)| key == "photoIds")
        .map(|(_, value)| value.into_owned())
        .filter(|value| !value.is_empty())
}

async fn send_voice_on_tcp(
    client: &Client,
    chat_id: i64,
    text: &str,
    reply_to: Option<i64>,
    bytes: &[u8],
    duration_ms: i64,
    photos: Vec<Attach>,
) -> Result<Option<i64>, String> {
    let mut link = client.open_voice().await.map_err(|err| err.to_string())?;
    let ticket = link.ticket().await.map_err(|err| err.to_string())?;
    let (audio_id, token) = upload_voice(&ticket.url, ticket.audio_id, ticket.token, bytes).await?;
    let wave = voice_wave(bytes);
    link.finish(
        chat_id,
        text,
        reply_to,
        audio_id,
        &token,
        duration_ms,
        &wave,
        &photos,
    )
    .await
    .map(|stamp| stamp.map(|(id, _)| id))
    .map_err(|err| err.to_string())
}

async fn send_video_on_tcp(
    client: &Client,
    chat_id: i64,
    text: &str,
    reply_to: Option<i64>,
    bytes: &[u8],
    video_type: Option<i64>,
    photos: Vec<Attach>,
) -> Result<Option<i64>, String> {
    if video_type == Some(1) {
        return send_video_note_on_tcp(client, chat_id, reply_to, bytes, photos).await;
    }
    let started = std::time::Instant::now();
    bridge_note!("max video send note=false bytes={}", bytes.len());
    let mut link = client.open_voice().await.map_err(|err| err.to_string())?;
    bridge_note!(
        "video session open ms={}",
        started.elapsed().as_millis()
    );
    let ticket = link
        .ticket_video(false)
        .await
        .map_err(|err| err.to_string())?;
    let (video_id, token) = upload_video(&ticket.url, ticket.video_id, ticket.token, bytes).await?;
    bridge_note!(
        "video uploaded video_id={video_id} ms={}",
        started.elapsed().as_millis()
    );
    let ready = link
        .wait_video_ready(video_id, VIDEO_READY_WAIT)
        .await
        .map_err(|err| err.to_string())?;
    bridge_note!(
        "video ready={ready} video_id={video_id} ms={}",
        started.elapsed().as_millis()
    );
    let sent = match link
        .finish_video(chat_id, text, reply_to, video_id, &token, Some(0), None, &photos)
        .await
    {
        Err(err) if voice_rejected(&err) => {
            bridge_note!("video not ready yet, retrying: {err}");
            tokio::time::sleep(Duration::from_secs(3)).await;
            link.finish_video(chat_id, text, reply_to, video_id, &token, Some(0), None, &photos)
                .await
        }
        other => other,
    }
    .map(|stamp| stamp.map(|(id, _)| id))
    .map_err(|err| err.to_string())?;
    bridge_note!(
        "max video sent id={sent:?} note=false ms={}",
        started.elapsed().as_millis()
    );
    Ok(sent)
}

/// Video note path (mobile / max-account-api):
/// op 82 type=1/uploaderType=0 → OK-CDN POST → optional VIDEO_READY →
/// attach token + videoType:1 + thumbhash.
async fn send_video_note_on_tcp(
    client: &Client,
    chat_id: i64,
    reply_to: Option<i64>,
    bytes: &[u8],
    photos: Vec<Attach>,
) -> Result<Option<i64>, String> {
    let started = std::time::Instant::now();
    bridge_note!("max video_note send bytes={}", bytes.len());
    let mut link = client.open_voice().await.map_err(|err| err.to_string())?;
    bridge_note!(
        "video_note session open ms={}",
        started.elapsed().as_millis()
    );
    let ticket = link
        .ticket_video(true)
        .await
        .map_err(|err| err.to_string())?;
    let (video_id, token, thumbhash) =
        upload_video_note(&ticket.url, ticket.video_id, ticket.token, bytes).await?;
    bridge_note!(
        "video_note uploaded video_id={video_id} thumb={} ms={}",
        thumbhash.is_some(),
        started.elapsed().as_millis()
    );
    let ready = link
        .wait_video_ready(video_id, VIDEO_READY_WAIT)
        .await
        .map_err(|err| err.to_string())?;
    bridge_note!(
        "video_note ready={ready} video_id={video_id} ms={}",
        started.elapsed().as_millis()
    );
    let sent = match link
        .finish_video(chat_id, "", reply_to, video_id, &token, Some(1), thumbhash.as_deref(), &photos)
        .await
    {
        Err(err) if voice_rejected(&err) => {
            bridge_note!("video_note not ready yet, retrying: {err}");
            tokio::time::sleep(Duration::from_secs(3)).await;
            link.finish_video(chat_id, "", reply_to, video_id, &token, Some(1), thumbhash.as_deref(), &photos)
                .await
        }
        other => other,
    }
    .map(|stamp| stamp.map(|(id, _)| id))
    .map_err(|err| err.to_string())?;
    bridge_note!(
        "max video_note sent id={sent:?} ms={}",
        started.elapsed().as_millis()
    );
    Ok(sent)
}

/// File path (PyMax): op 87 → raw POST → NOTIF_ATTACH with fileId → FILE attach.
async fn send_file_on_tcp(
    client: &Client,
    chat_id: i64,
    text: &str,
    reply_to: Option<i64>,
    bytes: &[u8],
    name: &str,
    photos: Vec<Attach>,
) -> Result<Option<i64>, String> {
    let started = std::time::Instant::now();
    bridge_note!("max file send bytes={}", bytes.len());
    let mut link = client.open_voice().await.map_err(|err| err.to_string())?;
    let ticket = link.ticket_file().await.map_err(|err| err.to_string())?;
    let file_id = ticket.file_id;
    upload_file(&ticket.url, bytes, name).await?;
    bridge_note!(
        "file uploaded file_id={file_id} ms={}",
        started.elapsed().as_millis()
    );
    let ready = link
        .wait_video_ready(file_id, Duration::from_secs(15))
        .await
        .map_err(|err| err.to_string())?;
    bridge_note!(
        "file ready={ready} file_id={file_id} ms={}",
        started.elapsed().as_millis()
    );
    let sent = match link
        .finish_file(chat_id, text, reply_to, file_id, &photos)
        .await
    {
        Err(err) if voice_rejected(&err) => {
            bridge_note!("file not ready yet, retrying: {err}");
            tokio::time::sleep(Duration::from_secs(3)).await;
            link.finish_file(chat_id, text, reply_to, file_id, &photos)
                .await
        }
        other => other,
    }
    .map(|stamp| stamp.map(|(id, _)| id))
    .map_err(|err| err.to_string())?;
    bridge_note!(
        "max file sent id={sent:?} ms={}",
        started.elapsed().as_millis()
    );
    if sent.is_none() {
        bridge_note!("max file send reply {}", link.last_reply());
    }
    Ok(sent)
}

async fn upload_file(url: &str, bytes: &[u8], name: &str) -> Result<(), String> {
    if bytes.is_empty() || bytes.len() > MAX_MEDIA_BYTES {
        return Err(media_size_error(bytes.len()));
    }
    let len = bytes.len();
    bridge_note!("file upload bytes={len} place={}", upload_place(url));
    // Multipart like a browser (and PyMax): the server reads the raw UTF-8
    // name from the part. A bare Content-Disposition header is read as
    // Latin-1, which garbles Cyrillic names.
    let part = Part::bytes(bytes.to_vec())
        .file_name(name.to_owned())
        .mime_str("application/octet-stream")
        .map_err(|_| "file upload failed".to_owned())?;
    let response = post_https(url, "file upload failed", |builder| {
        builder.multipart(Form::new().percent_encode_noop().part("file", part))
    })
    .await?;
    let body = response
        .text()
        .await
        .map_err(|_| "file upload failed".to_owned())?;
    bridge_note!("file upload body {}", upload_body_note(&body));
    if let Some(err) = upload_error(&body) {
        return Err(err);
    }
    Ok(())
}

async fn upload_video(
    url: &str,
    video_id: i64,
    fallback_token: String,
    bytes: &[u8],
) -> Result<(i64, String), String> {
    if bytes.is_empty() || bytes.len() > MAX_MEDIA_BYTES {
        return Err(media_size_error(bytes.len()));
    }
    let len = bytes.len();
    bridge_note!(
        "video upload bytes={len} place={}",
        upload_place(url)
    );
    let body = bytes.to_vec();
    let range = content_range_header(len);
    // PyMax regular video: filename= + Content-Range + Content-Length.
    let file_name = format!("video-{len}.mp4");
    let response = post_https(url, "video upload failed", |builder| {
        builder
            .header(
                "Content-Disposition",
                format!("attachment; filename={file_name}"),
            )
            .header("Content-Range", range)
            .header("Content-Length", len.to_string())
            .header("Connection", "keep-alive")
            .body(body)
    })
    .await?;
    let body = response
        .text()
        .await
        .map_err(|_| "video upload failed".to_owned())?;
    let note = upload_body_note(&body);
    bridge_note!("video upload body {note}");
    if note.starts_with("len=") {
        let preview: String = body.chars().take(80).collect();
        bridge_note!("video upload raw {preview:?}");
    }
    if let Some(err) = upload_error(&body) {
        return Err(err);
    }
    let token = uploaded_token(&body).unwrap_or(fallback_token);
    Ok((video_id, token))
}

async fn upload_video_note(
    url: &str,
    video_id: i64,
    fallback_token: String,
    bytes: &[u8],
) -> Result<(i64, String, Option<Vec<u8>>), String> {
    if bytes.is_empty() || bytes.len() > MAX_MEDIA_BYTES {
        return Err(media_size_error(bytes.len()));
    }
    let len = bytes.len();
    bridge_note!(
        "video_note upload bytes={len} place={}",
        upload_place(url)
    );
    let body = bytes.to_vec();
    let range = content_range_header(len);
    // Mobile OK-CDN shape (ru.oneme.app): x-binary + fileName= + X-Uploading-Mode.
    // Filename is an opaque negative digit string, not a real .mp4 name.
    let sniff_name = format!("-{}", video_id.unsigned_abs() % 2_147_483_647);
    let response = post_https(url, "video_note upload failed", |builder| {
        builder
            .header(
                "Content-Type",
                "application/x-binary; charset=x-user-defined",
            )
            .header(
                "Content-Disposition",
                format!("attachment; fileName=\"{sniff_name}\""),
            )
            .header("Content-Range", range)
            .header("Content-Length", len.to_string())
            .header("X-Uploading-Mode", "parallel")
            .header("Connection", "keep-alive")
            .body(body)
    })
    .await?;
    let body = response
        .text()
        .await
        .map_err(|_| "video_note upload failed".to_owned())?;
    let note = upload_body_note(&body);
    bridge_note!("video_note upload body {note}");
    if note.starts_with("len=") {
        let preview: String = body.chars().take(80).collect();
        bridge_note!("video_note upload raw {preview:?}");
    }
    if let Some(err) = upload_error(&body) {
        let preview: String = body.chars().take(200).collect();
        bridge_note!("video_note upload error raw {preview}");
        return Err(err);
    }
    let token = uploaded_token(&body).unwrap_or(fallback_token);
    let thumbhash = upload_thumbhash(&body);
    Ok((video_id, token, thumbhash))
}

fn upload_thumbhash(body: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    let value: Value = serde_json::from_str(body.trim()).ok()?;
    let raw = value.get("thumbhash").and_then(Value::as_str)?;
    if raw.is_empty() {
        return None;
    }
    let mut padded = raw.to_owned();
    while padded.len() % 4 != 0 {
        padded.push('=');
    }
    base64::engine::general_purpose::STANDARD
        .decode(padded)
        .ok()
}

async fn upload_voice(
    url: &str,
    audio_id: i64,
    fallback_token: String,
    bytes: &[u8],
) -> Result<(i64, String), String> {
    if bytes.is_empty() || bytes.len() > MAX_MEDIA_BYTES {
        return Err(media_size_error(bytes.len()));
    }
    let ticket_url = url;
    let ticket_token = fallback_token;
    let len = bytes.len();
    bridge_note!(
        "voice upload bytes={len} ogg={} place={}",
        if bytes.starts_with(b"OggS") {
            "yes"
        } else {
            "no"
        },
        upload_place(ticket_url)
    );
    let body = bytes.to_vec();
    let range = content_range_header(len);
    let response = post_https(ticket_url, "voice upload failed", |builder| {
        builder
            .header(
                "User-Agent",
                "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36",
            )
            .header("Content-Disposition", "attachment; filename=voice.ogg")
            .header("Content-Type", "application/octet-stream")
            .header("Content-Length", len.to_string())
            .header("Content-Range", range)
            .header("Connection", "keep-alive")
            .body(body)
    })
    .await?;
    let body = response
        .text()
        .await
        .map_err(|_| "voice upload failed".to_owned())?;
    bridge_note!("voice upload body {}", upload_body_note(&body));
    if let Some(err) = upload_error(&body) {
        return Err(err);
    }
    let token = uploaded_token(&body).unwrap_or(ticket_token);
    Ok((audio_id, token))
}

async fn send_with_voice_retry(
    client: &Client,
    chat_id: i64,
    text: &str,
    reply_to: Option<i64>,
    attaches: Vec<Attach>,
) -> Result<Option<i64>, String> {
    match client
        .send_text(chat_id, text, reply_to, attaches.clone())
        .await
    {
        Ok(sent) => Ok(sent),
        Err(err) if voice_rejected(&err) => {
            if let Some(id) = voice_audio_id(&attaches) {
                let _ = client.wait_voice(id).await;
                return client
                    .send_text(chat_id, text, reply_to, attaches)
                    .await
                    .map_err(|err| err.to_string());
            }
            Err(err.to_string())
        }
        Err(err) => Err(err.to_string()),
    }
}

fn voice_audio_id(attaches: &[Attach]) -> Option<i64> {
    attaches.iter().find_map(|attach| match attach {
        Attach::Voice { audio_id, .. } => Some(*audio_id),
        Attach::Photo { .. } | Attach::Video { .. } => None,
    })
}

fn voice_rejected(err: &impl std::fmt::Display) -> bool {
    let text = err.to_string();
    text.contains("Invalid attachment") || text.contains("not.ready")
}

fn upload_error(body: &str) -> Option<String> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.starts_with('<') {
        return Some("upload rejected".into());
    }
    let value: Value = serde_json::from_str(trimmed).ok()?;
    let code = value
        .get("error_code")
        .or_else(|| value.get("errorCode"))
        .and_then(|item| {
            item.as_str()
                .map(str::to_owned)
                .or_else(|| item.as_i64().map(|n| n.to_string()))
        });
    let failed = value.get("error").is_some()
        || value.get("errorCode").is_some()
        || value.get("error_code").is_some();
    if !failed {
        return None;
    }
    let message = value
        .get("message")
        .or_else(|| value.get("error"))
        .and_then(Value::as_str)
        .filter(|text| {
            text.len() < 80
                && !text.contains('=')
                && !text.contains('/')
                && !text.contains('?')
                && !text.contains('&')
        });
    Some(match (code.as_deref(), message) {
        (Some(code), Some(text)) => format!("upload rejected: {code}: {text}"),
        (Some(code), None) => format!("upload rejected: {code}"),
        (None, Some(text)) => format!("upload rejected: {text}"),
        (None, None) => "upload rejected".into(),
    })
}

fn upload_place(url: &str) -> &'static str {
    let path = url.split('?').next().unwrap_or(url);
    if path.ends_with("/uploadAudio") {
        "audio"
    } else if path.ends_with("/uploadVideo") {
        "video"
    } else if url.contains("okcdn") {
        "cdn"
    } else {
        "other"
    }
}

fn content_range_header(len: usize) -> String {
    let end = len.saturating_sub(1);
    format!("bytes 0-{end}/{len}")
}

fn upload_body_note(body: &str) -> String {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return "empty".into();
    }
    let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
        return format!("len={}", trimmed.len());
    };
    let Some(object) = value.as_object() else {
        return format!("len={}", trimmed.len());
    };
    let keys = object.keys().cloned().collect::<Vec<_>>().join(",");
    if keys.is_empty() {
        "keys".into()
    } else {
        format!("keys={keys}")
    }
}

fn uploaded_token(body: &str) -> Option<String> {
    let value: Value = serde_json::from_str(body.trim()).ok()?;
    value
        .get("token")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .map(str::to_owned)
}

fn media_size_error(len: usize) -> String {
    if len == 0 {
        "media is empty".into()
    } else {
        "media is larger than 20 MB".into()
    }
}

async fn post_https(
    raw: &str,
    failure: &str,
    build: impl FnOnce(reqwest::RequestBuilder) -> reqwest::RequestBuilder,
) -> Result<reqwest::Response, String> {
    let url = reqwest::Url::parse(raw).map_err(|_| failure.to_owned())?;
    if url.scheme() != "https" {
        return Err("media url is not https".into());
    }
    let host = url.host_str().ok_or_else(|| failure.to_owned())?;
    let port = url.port_or_known_default().unwrap_or(443);
    let http = public_http(host, port)
        .await
        .map_err(|_| failure.to_owned())?;
    let response = build(http.post(url))
        .send()
        .await
        .map_err(|_| failure.to_owned())?;
    if !response.status().is_success() {
        return Err(format!("{failure}: {}", response.status()));
    }
    Ok(response)
}

async fn telegram_file(
    http: &Http,
    token: &str,
    method: &str,
    fields: Vec<(String, String)>,
    field: &str,
    filename: &str,
    mime: &str,
    bytes: &[u8],
) -> Result<Value, String> {
    let chat_id = fields
        .iter()
        .find(|(key, _)| key == "chat_id")
        .and_then(|(_, value)| value.parse().ok());
    let mut last = String::new();
    for attempt in 1..=2 {
        note_group_call(method, chat_id);
        let part = Part::bytes(bytes.to_vec())
            .file_name(filename.to_owned())
            .mime_str(mime)
            .map_err(|err| err.to_string())?;
        // Raw UTF-8 like a browser; the default percent-encoding shows as %D0%...
        let mut form = Form::new().percent_encode_noop();
        for (key, value) in &fields {
            form = form.text(key.clone(), value.clone());
        }
        if sends_silently(method) {
            form = form.text("disable_notification", "true");
        }
        form = form.part(field.to_owned(), part);
        let url = format!("https://api.telegram.org/bot{token}/{method}");
        beat();
        let mut request = std::pin::pin!(http
            .post(url)
            .multipart(form)
            .timeout(Duration::from_secs(TELEGRAM_FILE_SECS))
            .send());
        let sent = loop {
            tokio::select! {
                result = request.as_mut() => break result.map_err(http_failure),
                _ = tokio::time::sleep(Duration::from_secs(30)) => beat(),
            }
        };
        let response = match sent {
            Ok(response) => response,
            Err(err) if attempt == 1 && telegram_send_again(&err) => {
                bridge_note!("telegram {method} failed, retrying: {err}");
                last = err;
                continue;
            }
            Err(err) => return Err(err),
        };
        let status = response.status();
        let payload: Value = match response.json().await {
            Ok(payload) => payload,
            Err(err) => {
                let err = http_failure(err);
                if attempt == 1 && telegram_send_again(&err) {
                    bridge_note!("telegram {method} failed, retrying: {err}");
                    last = err;
                    continue;
                }
                return Err(err);
            }
        };
        if !status.is_success() || payload.get("ok").and_then(Value::as_bool) != Some(true) {
            let description = payload
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("request failed");
            return Err(format!(
                "telegram {method} returned {status}: {description}"
            ));
        }
        return Ok(payload);
    }
    Err(last)
}

fn telegram_send_again(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("forcibly closed")
        || lower.contains("connection reset")
        || lower.contains("broken pipe")
        || lower.contains("10054")
}

/// Whether the same call can succeed later.
fn telegram_temporary(err: &str) -> bool {
    retry_after(err).is_some() || telegram_connect_again(err) || telegram_send_again(err)
}

fn telegram_connect_again(err: &str) -> bool {
    err.to_ascii_lowercase().contains("(connect)")
}

async fn telegram(http: &Http, token: &str, method: &str, body: Value) -> Result<Value, String> {
    beat();
    note_group_call(method, body["chat_id"].as_i64());
    let mut body = body;
    if sends_silently(method) {
        body["disable_notification"] = Value::Bool(true);
    }
    let url = format!("https://api.telegram.org/bot{token}/{method}");
    let response = http
        .post(url)
        .json(&body)
        .send()
        .await
        .map_err(http_failure)?;
    let status = response.status();
    let payload: Value = response.json().await.map_err(http_failure)?;
    if !status.is_success() || payload.get("ok").and_then(Value::as_bool) != Some(true) {
        let description = payload
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("request failed");
        return Err(format!(
            "telegram {method} returned {status}: {description}"
        ));
    }
    Ok(payload)
}

#[derive(Debug, Deserialize)]
struct Update {
    update_id: i64,
    #[serde(default)]
    message: Option<TgMessage>,
    #[serde(default, rename = "callback_query")]
    callback: Option<CallbackQuery>,
    #[serde(default, rename = "message_reaction")]
    reaction: Option<MessageReactionUpdate>,
}

#[derive(Debug, Deserialize)]
struct MessageReactionUpdate {
    chat: TgChat,
    message_id: i64,
    user: Option<TgUser>,
    #[serde(default)]
    new_reaction: Vec<TgReaction>,
}

#[derive(Debug, Deserialize)]
struct TgChat {
    id: i64,
}

#[derive(Debug, Deserialize)]
struct TgReaction {
    #[serde(default, rename = "type")]
    kind: String,
    #[serde(default)]
    emoji: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CallbackQuery {
    id: String,
    from: TgUser,
    #[serde(default)]
    data: Option<String>,
    #[serde(default)]
    message: Option<TgMessage>,
}

#[derive(Debug, Deserialize)]
struct TgMessage {
    #[serde(default)]
    message_id: i64,
    #[serde(default)]
    from: Option<TgUser>,
    #[serde(default)]
    chat: Option<TgChat>,
    #[serde(default)]
    pinned_message: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    caption: Option<String>,
    #[serde(default)]
    photo: Vec<PhotoSize>,
    #[serde(default)]
    voice: Option<TgVoice>,
    #[serde(default)]
    video: Option<TgFile>,
    #[serde(default)]
    video_note: Option<TgFile>,
    #[serde(default)]
    animation: Option<TgFile>,
    #[serde(default)]
    document: Option<TgDocument>,
    #[serde(default, rename = "message_thread_id")]
    thread_id: Option<i64>,
    #[serde(default, rename = "reply_to_message")]
    reply_to: Option<Reply>,
}

#[derive(Debug, Deserialize)]
struct TgUser {
    id: i64,
}

#[derive(Debug, Deserialize)]
struct PhotoSize {
    file_id: String,
    #[serde(default)]
    width: i64,
    #[serde(default)]
    height: i64,
    #[serde(default)]
    file_size: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct TgVoice {
    file_id: String,
    #[serde(default)]
    duration: i64,
}

#[derive(Debug, Deserialize)]
struct TgFile {
    file_id: String,
}

#[derive(Debug, Deserialize)]
struct TgDocument {
    file_id: String,
    #[serde(default)]
    file_name: Option<String>,
    #[serde(default)]
    file_size: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct Reply {
    message_id: i64,
    #[serde(default, rename = "forum_topic_created")]
    topic_created: Option<Value>,
}

fn remember_link(links: &mut Links, tg_message: i64, max_message: i64) {
    links.tg.insert(tg_message, max_message);
    links.max.insert(max_message, tg_message);
}

fn remember_outbound(
    receipts: &mut Receipts,
    store: &Store,
    max_message: i64,
    tg_chat: i64,
    tg_message: i64,
    max_chat: i64,
    time: i64,
) {
    receipts.out.insert(
        max_message,
        OutReceipt {
            tg_chat,
            tg_message,
            max_chat,
            time,
            status: ReceiptStatus::Sent,
        },
    );
    store.save_receipts(receipts);
}

fn remember_inbound(
    receipts: &mut Receipts,
    store: &Store,
    tg_message: i64,
    max_chat: i64,
    max_message: i64,
    time: i64,
) {
    receipts.inbound.insert(
        tg_message,
        InReceipt {
            max_chat,
            max_message,
            time,
        },
    );
    store.save_receipts(receipts);
}

fn raise_out_status(receipt: &mut OutReceipt, next: ReceiptStatus) -> bool {
    if next <= receipt.status {
        return false;
    }
    receipt.status = next;
    true
}

fn status_emoji(status: ReceiptStatus) -> &'static str {
    match status {
        ReceiptStatus::Sent => REACT_SENT,
        ReceiptStatus::Arrived => REACT_ARRIVED,
        ReceiptStatus::Read => REACT_READ,
    }
}

fn pending_out_chats(receipts: &Receipts) -> Vec<i64> {
    let mut chats: Vec<i64> = receipts
        .out
        .values()
        .filter(|item| item.status < ReceiptStatus::Read)
        .map(|item| item.max_chat)
        .collect();
    chats.sort_unstable();
    chats.dedup();
    chats
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn poll_backoff_doubles_up_to_the_cap() {
        let steps: Vec<u64> = (1..=6).map(|n| backoff_pause(3, n)).collect();
        assert_eq!(steps, [3, 6, 12, 24, 30, 30]);
        assert_eq!(backoff_pause(30, 4), 30);
        assert_eq!(backoff_pause(5, 1), 5);
    }

    #[test]
    fn poll_pause_ignores_status_digits_in_url() {
        let connect = "error sending request for url (https://api.telegram.org/bot…/getUpdates?timeout=25&offset=606502009): tcp connect error: deadline has elapsed";
        assert_eq!(error_pause(connect), 3);
        let conflict_digits = "error sending request for url (https://api.telegram.org/bot…/getUpdates?offset=1409): timed out";
        assert_eq!(error_pause(conflict_digits), 3);
        assert_eq!(error_pause("telegram getUpdates returned 502 Bad Gateway"), 5);
        assert_eq!(
            error_pause(&format!("{TELEGRAM_CONFLICT}: another bridge is already polling this bot")),
            30
        );
    }

    #[test]
    fn poll_errors_from_the_network_or_the_server_are_transient() {
        let connect = "error sending request for url (https://api.telegram.org/bot…/getUpdates?offset=4): client error (Connect): operation timed out";
        assert!(poll_error_is_transient(connect));
        assert!(poll_error_is_transient("telegram getUpdates returned 502 Bad Gateway"));
        assert!(!poll_error_is_transient("telegram getUpdates returned 401 Unauthorized"));
        assert!(!poll_error_is_transient(TELEGRAM_CONFLICT));
        assert!(!poll_error_is_transient("telegram getUpdates returned 200 OK with ok=false"));
    }

    #[test]
    fn a_failed_poll_keeps_the_description_and_retry_after() {
        let body = json!({"description": "Too Many Requests: retry after 7", "parameters": {"retry_after": 7}});
        let err = poll_status_error("429 Too Many Requests", &body);
        assert_eq!(
            err,
            "telegram getUpdates returned 429 Too Many Requests: Too Many Requests: retry after 7"
        );
        assert_eq!(error_pause(&err), 7);
        let bare = json!({"parameters": {"retry_after": 45}});
        let err = poll_status_error("429 Too Many Requests", &bare);
        assert_eq!(backoff_pause(error_pause(&err), 3), 45);
        assert_eq!(
            poll_status_error("502 Bad Gateway", &Value::Null),
            "telegram getUpdates returned 502 Bad Gateway"
        );
    }

    #[test]
    fn a_forward_uses_the_original_sender_as_its_header() {
        assert_eq!(
            header_prefix(Some("Аня Н"), false, true, 9, "Петр"),
            format!("{}Аня Н", text::FORWARDED_BY)
        );
        assert_eq!(header_prefix(None, true, true, 9, "Петр"), text::YOU);
        assert_eq!(header_prefix(None, false, true, 9, "Петр"), "Петр");
        assert_eq!(header_prefix(None, false, false, 9, "Петр"), "");
        let stamp = stamped_at(1_794_573_748_227, 3 * 3_600);
        assert_eq!(stamp, "13.11.26 15:42:28");
        let line = stamp_line("Маня Н", &stamp);
        assert_eq!(line, format!("Маня Н{SENDER_GAP}{stamp}"));
        assert_eq!(bold_name(&line), "Маня Н");
        assert_eq!(bold_name(&stamp), "");
        assert_eq!(stamp_line("", &stamp), "");
        assert_eq!(stamped_at(0, 0), "");
        assert_eq!(stamped_at(100, 0), "");
        assert_eq!(history_header("Маня Н", &stamp), line);
        assert_eq!(history_header("", &stamp), "13.11.26 15:42:28");
        assert_eq!(history_header("ты", ""), "ты");
    }

    #[test]
    fn telegram_errors_hide_the_bot_token() {
        let raw = "error sending request for url (https://api.telegram.org/bot123:ABC/getUpdates?timeout=25)";
        let hidden = redact_telegram(raw);
        assert!(!hidden.contains("123:ABC"));
        assert!(hidden.contains("/bot…/getUpdates"));
        let line = error_line("2026-10-26T07:00:00Z", "telegram", raw);
        assert!(!line.contains("123:ABC"));
        assert!(line.starts_with("2026-10-26T07:00:00Z telegram "));
    }

    #[test]
    fn error_budget_starts_after_one_hundred() {
        assert_eq!(alert_mark(100), None);
        assert_eq!(alert_mark(101), Some(100));
        assert_eq!(alert_mark(250), Some(200));
    }

    #[test]
    fn error_stamp_uses_utc() {
        assert_eq!(error_stamp(0), "1970-01-01T00:00:00Z");
        assert_eq!(civil_date(0), (1970, 1, 1));
    }

    #[test]
    fn flood_wait_is_read_from_the_telegram_error() {
        let err = "telegram sendRichMessage returned 429 Too Many Requests: Too Many Requests: retry after 10";
        assert_eq!(retry_after(err), Some(10));
        assert_eq!(
            retry_after("telegram sendMessage returned 400 Bad Request"),
            None
        );
    }

    #[test]
    fn queued_history_clicks_are_skipped() {
        HISTORY_DONE_AT.store(1_000, Ordering::Relaxed);
        assert!(history_just_finished(1_000));
        assert!(history_just_finished(1_000 + HISTORY_REPEAT_SECS));
        assert!(!history_just_finished(1_000 + HISTORY_REPEAT_SECS + 1));
        HISTORY_DONE_AT.store(0, Ordering::Relaxed);
        assert!(!history_just_finished(5));
    }

    #[test]
    fn reply_survives_deleted_target() {
        let params = reply_parameters(42);
        assert_eq!(params["message_id"], 42);
        assert_eq!(params["allow_sending_without_reply"], true);
    }

    #[test]
    fn voice_upload_error_body_is_rejected() {
        assert!(upload_error("").is_none());
        assert_eq!(
            upload_error(r#"{"error":"bad file"}"#).as_deref(),
            Some("upload rejected: bad file")
        );
        assert_eq!(
            upload_error("<html>no</html>").as_deref(),
            Some("upload rejected")
        );
        assert!(upload_error(r#"{"token":"abc"}"#).is_none());
        assert_eq!(uploaded_token(r#"{"token":"abc"}"#).as_deref(), Some("abc"));
        assert!(voice_rejected(&"proto.payload: Invalid attachment"));
        assert!(!voice_rejected(&"photo upload failed"));
        assert_eq!(content_range_header(12), "bytes 0-11/12");
        assert_eq!(
            upload_place("https://au.oneme.ru/uploadAudio?cid=1"),
            "audio"
        );
        assert_eq!(upload_place("https://vu.okcdn.ru/upload?x=1"), "cdn");
        assert_eq!(upload_body_note(""), "empty");
        assert_eq!(upload_body_note(r#"{"token":"abc"}"#), "keys=token");
    }

    #[test]
    fn favorites_from_me_is_forwarded() {
        let favorites = Message {
            id: 1,
            chat_id: Some(0),
            sender: Some(5),
            text: "note".into(),
            status: None,
            cid: None,
            reply_to: None,
            forward: None,
            control: None,
            time: 0,
            media: Vec::new(),
            specials: Vec::new(),
        };
        let dialog = Message {
            id: 1,
            chat_id: Some(9),
            sender: Some(5),
            text: "note".into(),
            status: None,
            cid: None,
            reply_to: None,
            forward: None,
            control: None,
            time: 0,
            media: Vec::new(),
            specials: Vec::new(),
        };
        assert!(forward_message(&favorites, Some(5)));
        assert!(!forward_message(&dialog, Some(5)));
        assert!(forward_message(&dialog, Some(8)));
    }

    #[test]
    fn parses_one_allowed_id() {
        assert_eq!(parse_allowed_ids("158795336").unwrap(), vec![158795336]);
    }

    #[test]
    fn rejects_an_empty_allow_list() {
        assert!(parse_allowed_ids(" , ").is_err());
    }

    #[test]
    fn mode_defaults_to_chat_and_rejects_other_values() {
        assert_eq!(parse_mode("").unwrap(), Mode::Chat);
        assert_eq!(parse_mode("Chat").unwrap(), Mode::Chat);
        assert_eq!(parse_mode("Thread").unwrap(), Mode::Thread);
        assert!(!stalled(None));
        assert!(!stalled(Some(STALL_AFTER_SECS)));
        assert!(stalled(Some(STALL_AFTER_SECS + 1)));
        assert!(TELEGRAM_POLL_SECS > 0);
        assert!(TELEGRAM_POLL_LIMIT_SECS > TELEGRAM_POLL_SECS);
        assert!(TELEGRAM_CALL_SECS < TELEGRAM_POLL_LIMIT_SECS);
        assert!(parse_mode("Forum").is_err());
    }

    #[test]
    fn topic_name_stops_at_128_characters() {
        let long = "я".repeat(200);
        assert_eq!(topic_name(&long).chars().count(), 128);
        assert_eq!(topic_name(""), "MAX");
    }

    #[test]
    fn thread_text_keeps_the_sender_only_for_a_group() {
        assert_eq!(thread_text(false, "Маня Н", "привет"), "привет");
        assert_eq!(thread_text(true, "Маня Н", "привет"), "Маня Н\n\nпривет");
        let face = ChatFace {
            label: "Kitchen".into(),
            group: true,
        };
        assert_eq!(topic_label(4, &face, "Маня Н"), "Kitchen");
        let dialog = ChatFace {
            label: "Маня Н".into(),
            group: false,
        };
        assert_eq!(topic_label(4, &dialog, "Маня Н"), "Маня Н");
        assert_eq!(topic_label(0, &dialog, "я"), text::FAVORITES);
    }

    #[test]
    fn inbound_video_marks_gif_as_regular_not_note() {
        let gif = TgMessage {
            message_id: 1,
            from: None,
            chat: None,
            pinned_message: None,
            text: None,
            caption: None,
            photo: Vec::new(),
            voice: None,
            video: None,
            video_note: None,
            animation: Some(TgFile {
                file_id: "gif1".into(),
            }),
            document: None,
            thread_id: None,
            reply_to: None,
        };
        assert_eq!(inbound_video(&gif), Some(("gif1", Some(0))));
        let note = TgMessage {
            message_id: 2,
            from: None,
            chat: None,
            pinned_message: None,
            text: None,
            caption: None,
            photo: Vec::new(),
            voice: None,
            video: None,
            video_note: Some(TgFile {
                file_id: "note1".into(),
            }),
            animation: None,
            document: None,
            thread_id: None,
            reply_to: None,
        };
        assert_eq!(inbound_video(&note), Some(("note1", Some(1))));
    }

    #[test]
    fn document_name_keeps_unicode_and_drops_header_breakers() {
        let named = |name: Option<&str>| TgDocument {
            file_id: "doc".into(),
            file_name: name.map(str::to_owned),
            file_size: None,
        };
        assert_eq!(
            document_name(&named(Some("Отчёт 2026.pdf"))),
            "Отчёт 2026.pdf"
        );
        assert_eq!(
            document_name(&named(Some("a\"b;c/d\r\n.pdf"))),
            "a_b_c_d__.pdf"
        );
        assert_eq!(document_name(&named(Some("  "))), "file");
        assert_eq!(document_name(&named(None)), "file");
    }

    #[test]
    fn garbled_max_names_are_read_back_as_utf8() {
        let original = "Гимранова-A0-2.pdf";
        let garbled: String = original.bytes().map(char::from).collect();
        assert_eq!(shown_file_name(&format!("\"{garbled}\"")), original);
        assert_eq!(clean_file_name(&format!("\"{garbled}\"")), original);
        assert_eq!(shown_file_name("café.pdf"), "café.pdf");
        assert_eq!(shown_file_name("Отчёт.pdf"), "Отчёт.pdf");
        assert_eq!(shown_file_name("\"notes.pdf\""), "notes.pdf");
        assert_eq!(shown_file_name(""), "");
    }

    #[test]
    fn delivered_files_drop_only_their_cards() {
        let message = Message {
            id: 1,
            chat_id: Some(9),
            sender: Some(5),
            text: String::new(),
            status: None,
            cid: None,
            reply_to: None,
            forward: None,
            control: None,
            time: 1,
            media: Vec::new(),
            specials: vec![
                SpecialAttach::File {
                    name: "a.pdf".into(),
                    size: 1,
                    file_id: Some(7),
                },
                SpecialAttach::File {
                    name: "b.pdf".into(),
                    size: 1,
                    file_id: Some(8),
                },
                SpecialAttach::Sticker { url: String::new() },
            ],
        };
        let trimmed = without_file_cards(&message, &[7]);
        assert_eq!(trimmed.specials.len(), 2);
        assert!(matches!(
            &trimmed.specials[0],
            SpecialAttach::File {
                file_id: Some(8),
                ..
            }
        ));
    }

    #[test]
    fn document_failure_names_the_size_limit() {
        assert_eq!(
            document_failure("media is larger than 20 MB"),
            text::FILE_TOO_LARGE
        );
        assert_eq!(
            document_failure("telegram getFile failed: Bad Request: file is too big"),
            text::FILE_TOO_LARGE
        );
        assert_eq!(document_failure("file upload failed"), text::FILE_NOT_SENT);
    }

    #[test]
    fn a_topic_message_is_not_a_reply_to_itself() {
        let plain = TgMessage {
            message_id: 8,
            from: None,
            chat: None,
            pinned_message: None,
            text: None,
            caption: None,
            photo: Vec::new(),
            voice: None,
            video: None,
            video_note: None,
            animation: None,
            document: None,
            thread_id: Some(3),
            reply_to: None,
        };
        assert_eq!(topic_reply_target(&plain), None);
        let anchored = TgMessage {
            message_id: 8,
            from: None,
            chat: None,
            pinned_message: None,
            text: None,
            caption: None,
            photo: Vec::new(),
            voice: None,
            video: None,
            video_note: None,
            animation: None,
            document: None,
            thread_id: Some(3),
            reply_to: Some(Reply {
                message_id: 3,
                topic_created: None,
            }),
        };
        assert_eq!(topic_reply_target(&anchored), None);
        let opened = TgMessage {
            message_id: 8,
            from: None,
            chat: None,
            pinned_message: None,
            text: None,
            caption: None,
            photo: Vec::new(),
            voice: None,
            video: None,
            video_note: None,
            animation: None,
            document: None,
            thread_id: Some(3),
            reply_to: Some(Reply {
                message_id: 3,
                topic_created: Some(json!({"name": "Маня Н"})),
            }),
        };
        assert_eq!(topic_reply_target(&opened), None);
        let reply = TgMessage {
            message_id: 9,
            from: None,
            chat: None,
            pinned_message: None,
            text: None,
            caption: None,
            photo: Vec::new(),
            voice: None,
            video: None,
            video_note: None,
            animation: None,
            document: None,
            thread_id: Some(3),
            reply_to: Some(Reply {
                message_id: 8,
                topic_created: None,
            }),
        };
        assert_eq!(topic_reply_target(&reply), Some(8));
    }

    #[test]
    fn link_pairs_work_in_both_directions() {
        let mut links = Links::default();
        remember_link(&mut links, 8, 42);
        assert_eq!(links.tg.get(&8).copied(), Some(42));
        assert_eq!(links.max.get(&42).copied(), Some(8));
    }

    #[test]
    fn outbound_status_only_moves_forward() {
        let mut receipt = OutReceipt {
            tg_chat: 1,
            tg_message: 2,
            max_chat: 3,
            time: 10,
            status: ReceiptStatus::Sent,
        };
        assert!(raise_out_status(&mut receipt, ReceiptStatus::Arrived));
        assert_eq!(receipt.status, ReceiptStatus::Arrived);
        assert!(!raise_out_status(&mut receipt, ReceiptStatus::Sent));
        assert!(raise_out_status(&mut receipt, ReceiptStatus::Read));
        assert_eq!(status_emoji(receipt.status), REACT_READ);
    }

    #[test]
    fn pending_out_chats_skip_read_receipts() {
        let mut receipts = Receipts::default();
        receipts.out.insert(
            1,
            OutReceipt {
                tg_chat: 9,
                tg_message: 1,
                max_chat: 55,
                time: 10,
                status: ReceiptStatus::Sent,
            },
        );
        receipts.out.insert(
            2,
            OutReceipt {
                tg_chat: 9,
                tg_message: 2,
                max_chat: 55,
                time: 20,
                status: ReceiptStatus::Read,
            },
        );
        receipts.out.insert(
            3,
            OutReceipt {
                tg_chat: 9,
                tg_message: 3,
                max_chat: 77,
                time: 30,
                status: ReceiptStatus::Arrived,
            },
        );
        assert_eq!(pending_out_chats(&receipts), vec![55, 77]);
    }

    #[test]
    fn only_own_chat_messages_get_a_history_status() {
        let mut message = sample(1, 10);
        assert!(has_history_status(&message, Some(8)));
        assert!(!has_history_status(&message, Some(7)));
        assert!(!has_history_status(&message, None));
        message.chat_id = Some(0);
        assert!(!has_history_status(&message, Some(8)));
    }

    #[test]
    fn history_status_follows_the_read_mark_and_never_drops() {
        let unread = history_receipt(None, 1, 2, 3, 20, 10);
        assert_eq!(unread.status, ReceiptStatus::Sent);
        let read = history_receipt(None, 1, 2, 3, 10, 10);
        assert_eq!(read.status, ReceiptStatus::Read);
        let arrived = OutReceipt {
            status: ReceiptStatus::Arrived,
            ..unread
        };
        let kept = history_receipt(Some(&arrived), 1, 9, 3, 20, 10);
        assert_eq!(kept.status, ReceiptStatus::Arrived);
        assert_eq!(kept.tg_message, 9);
    }

    #[test]
    fn inbound_receipt_maps_tg_to_max() {
        let dir = std::env::temp_dir().join(format!(
            "bridge-receipts-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let store = Store::open(dir.join("max.db")).unwrap();
        let mut receipts = Receipts::default();
        remember_inbound(&mut receipts, &store, 8, 55, 42, 100);
        let loaded = store.load_receipts();
        assert_eq!(
            loaded.inbound.get(&8).map(|item| item.max_message),
            Some(42)
        );
        assert_eq!(loaded.inbound.get(&8).map(|item| item.max_chat), Some(55));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn topic_map_finds_the_max_chat() {
        let mut topics = HashMap::new();
        topics.insert(
            topic_key(158795336, 9),
            Topic {
                thread_id: 44,
                name: "Маня Н".into(),
                photo: false,
            },
        );
        assert_eq!(topic_chat(&topics, 158795336, 44), Some(9));
        assert_eq!(topic_chat(&topics, 1, 44), None);
        let loaded: Topic = serde_json::from_str(r#"{"thread_id":3,"name":"Маня Н"}"#).unwrap();
        assert!(!loaded.photo);
    }

    #[test]
    fn reads_env_lines() {
        let dir = std::env::temp_dir().join(format!(
            "bridge-env-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("max-bridge.env");
        fs::write(
            &path,
            "TELEGRAM_BOT_TOKEN=123:abc\nTELEGRAM_ALLOWED_USER_IDS=158795336\n",
        )
        .unwrap();
        let values = read_env_file(&path);
        assert_eq!(values.get("TELEGRAM_BOT_TOKEN").unwrap(), "123:abc");
        assert_eq!(
            values.get("TELEGRAM_ALLOWED_USER_IDS").unwrap(),
            "158795336"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn caption_keeps_the_message_text() {
        assert_eq!(
            media_caption(Mode::Thread, false, "Маня Н", "Маня Н", "", ""),
            ""
        );
        assert_eq!(
            media_caption(Mode::Thread, true, "Маня Н", "Семья", "", ""),
            "Маня Н"
        );
        let chat = media_caption(Mode::Chat, false, "Маня Н", "Маня Н", "", "");
        assert!(!chat.contains("(no text)"));
        assert!(chat.contains("Маня Н"));
        assert_eq!(
            media_caption(Mode::Thread, false, "Маня Н", "Маня Н", "привет", ""),
            "привет"
        );
        assert_eq!(
            media_caption(
                Mode::Thread,
                true,
                "Маня Н",
                "Семья",
                "привет",
                "13.11.26 15:42:28"
            ),
            format!("{}\n\nпривет", stamp_line("Маня Н", "13.11.26 15:42:28"))
        );
    }

    #[test]
    fn telegram_photo_and_voice_parse_without_text() {
        let photo: Update = serde_json::from_str(
            r#"{"update_id":1,"message":{"message_id":2,"from":{"id":158795336},"caption":"hi","photo":[{"file_id":"small","file_size":1,"width":10,"height":10},{"file_id":"large","file_size":9,"width":20,"height":20}]}}"#,
        )
        .unwrap();
        let message = photo.message.unwrap();
        assert_eq!(inbound_text(&message), "hi");
        assert_eq!(largest_file_id(&message.photo).as_deref(), Some("large"));
        let voice: Update = serde_json::from_str(
            r#"{"update_id":3,"message":{"message_id":4,"from":{"id":158795336},"voice":{"file_id":"v","duration":3},"message_thread_id":9}}"#,
        )
        .unwrap();
        let message = voice.message.unwrap();
        assert!(inbound_text(&message).is_empty());
        assert_eq!(message.voice.unwrap().duration.saturating_mul(1000), 3000);
        let text: Update = serde_json::from_str(
            r#"{"update_id":5,"message":{"message_id":6,"from":{"id":158795336},"text":"plain","message_thread_id":9}}"#,
        )
        .unwrap();
        assert_eq!(inbound_text(&text.message.unwrap()), "plain");
    }

    #[test]
    fn largest_photo_is_the_one_we_forward() {
        let photos = vec![
            PhotoSize {
                file_id: "small".into(),
                width: 90,
                height: 90,
                file_size: Some(100),
            },
            PhotoSize {
                file_id: "large".into(),
                width: 800,
                height: 600,
                file_size: Some(9000),
            },
        ];
        assert_eq!(largest_file_id(&photos).as_deref(), Some("large"));
    }

    #[test]
    fn voice_seconds_become_milliseconds() {
        let voice = TgVoice {
            file_id: "voice".into(),
            duration: 3,
        };
        assert_eq!(voice.duration.saturating_mul(1000), 3000);
    }

    fn sample(id: i64, time: i64) -> Message {
        Message {
            id,
            chat_id: Some(9),
            sender: Some(8),
            text: String::new(),
            status: None,
            cid: None,
            reply_to: None,
            forward: None,
            control: None,
            time,
            media: Vec::new(),
            specials: Vec::new(),
        }
    }

    #[test]
    fn missed_messages_follow_the_cursor() {
        let cursor = Cursor { time: 100, id: 1 };
        let missed = take_missed(
            vec![
                sample(1, 100),
                sample(2, 90),
                sample(4, 110),
                sample(3, 110),
            ],
            Some(cursor),
        );
        assert_eq!(
            missed.iter().map(|message| message.id).collect::<Vec<_>>(),
            vec![3, 4]
        );
        assert!(!is_unseen(&sample(1, 100), Some(cursor)));
        assert!(is_unseen(&sample(9, 0), Some(Cursor { time: 0, id: 4 })));
    }

    #[test]
    fn dropped_media_waits_for_a_live_max_socket() {
        assert!(media_retryable("MAX socket closed"));
        assert!(media_retryable("MAX connection is quiet"));
        assert!(!media_retryable("telegram rejected the file"));
        assert!(media_deferred("media deferred: MAX socket closed"));
        assert!(!media_deferred("media download failed: 404"));
        let mut pending = Vec::new();
        note_pending_media(&mut pending, &sample(9, 10));
        note_pending_media(&mut pending, &sample(9, 10));
        assert_eq!(pending.len(), 1);
        assert!(history_should_retry("media deferred: MAX socket closed"));
    }

    #[test]
    fn photo_url_follows_three_download_failures() {
        assert!(photo_download_again("media download failed"));
        assert!(photo_download_again("media download failed: 404"));
        assert!(!photo_download_again("media is larger than 20 MB"));
        assert!(!photo_download_again("media url is not https"));
        assert!(!photo_download_again("media host has no IPv4 address"));
        assert!(telegram_send_again(
            "connection error: An existing connection was forcibly closed by the remote host. (os error 10054)"
        ));
        assert!(!telegram_send_again(
            "telegram sendAnimation returned 400: Bad Request"
        ));
        assert!(telegram_connect_again(
            "client error (Connect): operation timed out"
        ));
        assert!(!telegram_connect_again("operation timed out"));
        assert_eq!(PHOTO_DOWNLOAD_TRIES, 3);
        let fallback = image_fallback("i.oneme.ru", 443).unwrap();
        assert_eq!(fallback.ip().to_string(), "155.212.205.252");
        assert_eq!(fallback.port(), 443);
        assert!(image_fallback("I.ONEME.RU", 8443).is_some());
        assert!(image_fallback("api.oneme.ru", 443).is_none());
        let url = "https://i.oneme.ru/i?r=photo".to_owned();
        assert_eq!(photo_fallback_body("", &[url.clone()]), url);
        assert_eq!(
            photo_fallback_body("Фото", &[url.clone()]),
            format!("Фото\n\n{url}")
        );
        assert_eq!(photo_fallback_body("  ", &[]), "");
    }

    #[test]
    fn first_cursor_is_the_newest_message() {
        let cursor = baseline_cursor(&[sample(2, 50), sample(5, 80), sample(4, 80)]).unwrap();
        assert_eq!(cursor.time, 80);
        assert_eq!(cursor.id, 5);
        assert!(baseline_cursor(&[]).is_none());
    }

    #[test]
    fn history_covers_every_known_contact() {
        let mut seen = HashMap::new();
        seen.insert(4, Cursor { time: 1, id: 1 });
        let mut topics = HashMap::new();
        topics.insert(
            topic_key(7, 9),
            Topic {
                thread_id: 3,
                name: "Маня Н".into(),
                photo: false,
            },
        );
        topics.insert(
            topic_key(8, 11),
            Topic {
                thread_id: 4,
                name: "Другой".into(),
                photo: false,
            },
        );
        assert_eq!(
            history_chat_ids(&[0, 2], &seen, &topics, 7),
            vec![0, 2, 4, 9]
        );
        assert_eq!(
            history_topic_ids(&[0, 2, 4, 9], &[9, 15]),
            vec![0, 2, 4, 9, 15]
        );
        let mut bare = sample(1, 10);
        bare.chat_id = None;
        let mut stamped = vec![bare];
        stamp_history_chat(&mut stamped, 9);
        assert_eq!(stamped[0].chat_id, Some(9));
        let command = TgMessage {
            message_id: 40,
            from: None,
            chat: None,
            pinned_message: None,
            text: Some("/history".into()),
            caption: None,
            photo: Vec::new(),
            voice: None,
            video: None,
            video_note: None,
            animation: None,
            document: None,
            thread_id: Some(40),
            reply_to: Some(Reply {
                message_id: 40,
                topic_created: Some(json!({"name": "/history"})),
            }),
        };
        assert_eq!(stray_command_topic(&command, &topics, 7), Some(40));
        let inside = TgMessage {
            message_id: 41,
            from: None,
            chat: None,
            pinned_message: None,
            text: Some("Загрузить историю".into()),
            caption: None,
            photo: Vec::new(),
            voice: None,
            video: None,
            video_note: None,
            animation: None,
            document: None,
            thread_id: Some(3),
            reply_to: None,
        };
        assert_eq!(stray_command_topic(&inside, &topics, 7), None);
        assert_eq!(history_chat_for_thread(&topics, 7, Some(3)), Some(9));
        assert_eq!(history_chat_for_thread(&topics, 7, Some(40)), None);
        assert_eq!(history_chat_for_thread(&topics, 7, None), None);
        assert!(is_reread_command(text::RELOAD_HISTORY));
        assert_eq!(
            history_chat_for_thread(&topics, 7, inside.thread_id),
            Some(9)
        );
    }

    #[test]
    fn history_command_stays_out_of_max() {
        assert!(is_history_command("/history"));
        assert!(is_history_command("/history@bridge_bot"));
        assert!(is_history_command(text::LOAD_HISTORY));
        assert!(!is_history_command("загрузить историю чата"));
        let update: Update = serde_json::from_str(
            r#"{"update_id":1,"callback_query":{"id":"c","from":{"id":7},"data":"history"}}"#,
        )
        .unwrap();
        assert_eq!(update.callback.unwrap().data.as_deref(), Some("history"));
    }

    #[test]
    fn earlier_message_rebuilds_the_topic() {
        let mut links = Links::default();
        remember_link(&mut links, 8, 20);
        assert!(needs_topic_rebuild(
            &[sample(10, 50), sample(20, 80)],
            &links
        ));
        assert!(!needs_topic_rebuild(
            &[sample(20, 80), sample(30, 90)],
            &links
        ));
        assert!(!needs_topic_rebuild(
            &[sample(10, 50), sample(20, 80)],
            &Links::default()
        ));
        drop_chat_links(&mut links, &[sample(20, 80)]);
        assert!(links.max.is_empty());
        assert!(links.tg.is_empty());
        remember_link(&mut links, 1, 10);
        remember_link(&mut links, 3, 30);
        assert!(needs_topic_rebuild(
            &[sample(10, 50), sample(20, 70), sample(30, 90)],
            &links
        ));
        remember_link(&mut links, 2, 20);
        assert!(!needs_topic_rebuild(
            &[
                sample(10, 50),
                sample(20, 70),
                sample(30, 90),
                sample(40, 100)
            ],
            &links
        ));
    }

    #[test]
    fn outbox_sends_in_time_order_and_retries_the_head() {
        let mut outbox = Outbox::default();
        enqueue_outbox(&mut outbox, Mode::Thread, sample(2, 30), false);
        enqueue_outbox(&mut outbox, Mode::Thread, sample(1, 10), false);
        enqueue_outbox(&mut outbox, Mode::Thread, sample(3, 20), false);
        let mut sent = Vec::new();
        while let Some((lane, _, id)) = due_head(&outbox, 0) {
            sent.push(id);
            pop_head(&mut outbox, lane, id);
        }
        assert_eq!(sent, vec![1, 3, 2]);

        let mut older = sample(2, 15);
        older.media.push(Media::Photo {
            url: "https://example.test/a.jpg".into(),
        });
        let newer = sample(4, 40);
        let mut held = Outbox::default();
        enqueue_outbox(&mut held, Mode::Thread, newer, false);
        enqueue_outbox(&mut held, Mode::Thread, older, false);
        assert!(outbox_has_older(&held, Mode::Thread, &sample(4, 40)));
        assert!(!outbox_has_older(&held, Mode::Thread, &sample(2, 15)));
        let mut now = 1_000u64;
        let mut tries = Vec::new();
        for _ in 0..8 {
            let Some((lane, _, id)) = due_head(&held, now) else {
                let delay = outbox_delay(&held, now).unwrap();
                assert!(delay >= 1);
                now += delay;
                continue;
            };
            tries.push(id);
            if tries.iter().filter(|item| **item == 2).count() <= 3 {
                let attempt = hold_head(&mut held, lane, "send failed", now);
                let seen = tries.iter().filter(|item| **item == 2).count() as u32;
                assert_eq!(attempt, ((seen - 1) % PHOTO_DOWNLOAD_TRIES) + 1);
            } else {
                break;
            }
        }
        assert_eq!(tries, vec![2, 2, 2, 2]);
        assert_eq!(head_pause_secs("retry after 10"), 10);
        assert_eq!(head_pause_secs("send failed"), 1);
        let (lane, _, _) = due_head(&held, now).unwrap();
        let tries = held.tries.get(&lane).copied();
        hold_head(&mut held, lane, "retry after 10", now);
        assert_eq!(held.tries.get(&lane).copied().unwrap_or(0), tries.unwrap_or(0));
        assert_eq!(held.wait_until.get(&lane).copied(), Some(now + 10));
        assert!(due_head(&held, now).is_none());
        assert_eq!(due_head(&held, now + 10).unwrap().2, 2);
    }

    #[test]
    fn outbox_keeps_other_chats_moving() {
        let mut outbox = Outbox::default();
        let mut first = sample(1, 10);
        first.chat_id = Some(1);
        let mut second = sample(2, 20);
        second.chat_id = Some(1);
        let mut other = sample(3, 15);
        other.chat_id = Some(2);
        enqueue_outbox(&mut outbox, Mode::Thread, second, false);
        enqueue_outbox(&mut outbox, Mode::Thread, first, false);
        enqueue_outbox(&mut outbox, Mode::Thread, other, false);
        let (lane, _, id) = due_head(&outbox, 50).unwrap();
        assert_eq!(id, 1);
        hold_head(&mut outbox, lane, "send failed", 50);
        let (_, chat, id) = due_head(&outbox, 50).unwrap();
        assert_eq!(chat, 2);
        assert_eq!(id, 3);

        let mut shared = Outbox::default();
        let mut late = sample(2, 40);
        late.chat_id = Some(1);
        let mut early = sample(1, 10);
        early.chat_id = Some(2);
        enqueue_outbox(&mut shared, Mode::Chat, late, false);
        enqueue_outbox(&mut shared, Mode::Chat, early, false);
        assert_eq!(shared.lanes.len(), 1);
        let mut ids = Vec::new();
        while let Some((lane, _, id)) = due_head(&shared, 0) {
            ids.push(id);
            pop_head(&mut shared, lane, id);
        }
        assert_eq!(ids, vec![1, 2]);
    }

    #[test]
    fn own_history_keeps_the_contact_topic_name() {
        assert_eq!(own_header(""), text::YOU);
        assert_eq!(own_header("привет"), format!("{}\n\nпривет", text::YOU));
        let rich = named_rich("Ната К", "Ната К\n\nтекст").unwrap();
        let parts = rich["blocks"][0]["text"].as_array().unwrap();
        let expected = json!([
            {"type": "bold", "text": "Ната К"},
            "\n\n",
            "текст"
        ]);
        assert_eq!(&parts[..3], expected.as_array().unwrap().as_slice());
        assert_eq!(parts[3].as_str().unwrap().chars().count(), 36 - 5);
        assert!(parts[3]
            .as_str()
            .unwrap()
            .chars()
            .all(|ch| ch == '\u{2800}'));
        let wide = "н".repeat(36);
        let long = named_rich("Ната К", &format!("Ната К\n\n{wide}")).unwrap();
        assert_eq!(long["blocks"][0]["text"].as_array().unwrap().len(), 3);
        assert_eq!(
            bold_prefix_entities("Ната К", "Ната К\n\nтекст"),
            Some(json!([{"type": "bold", "offset": 0, "length": 6}]))
        );
        let stamped = stamp_line("Ната К", "13.11.26 15:42:28");
        assert_eq!(
            bold_prefix_entities(&stamped, &format!("{stamped}\n\nтекст")),
            Some(json!([{"type": "bold", "offset": 0, "length": 6}]))
        );
        assert_eq!(
            bold_prefix_entities("13.11.26 15:42:28", "13.11.26 15:42:28"),
            None
        );
        assert_eq!(bold_prefix_entities("ты", "привет"), None);
        assert_eq!(named_rich("", "привет"), None);
        assert!(ogg_to_wav(b"not-audio").is_err());
        let mut pcm = vec![0i16; 160];
        pcm[0] = 32767;
        pcm[159] = -32767;
        let wave = peak_wave(&pcm);
        assert_eq!(wave.len(), 80);
        assert_eq!(wave[0], 127);
        assert_eq!(wave[79], 127);
        let wav = wav_bytes(8_000, 1, &[1, -1]);
        assert!(wav.starts_with(b"RIFF"));
        assert_eq!(&wav[8..12], b"WAVE");
        assert_eq!(wav.len(), 48);
        assert!(is_reread_command("/reread"));
        assert!(is_reread_command(text::RELOAD_HISTORY));
        assert!(!is_reread_command("/history"));
        let face = ChatFace {
            label: "Маня Н".into(),
            group: false,
        };
        assert_eq!(topic_label(9, &face, ""), "Маня Н");
        assert_eq!(topic_label(0, &face, ""), text::FAVORITES);
        let removed = Message {
            id: 1,
            chat_id: Some(9),
            sender: Some(5),
            text: "  ".into(),
            status: Some("REMOVED".into()),
            cid: None,
            reply_to: None,
            forward: None,
            control: None,
            time: 1,
            media: Vec::new(),
            specials: Vec::new(),
        };
        assert_eq!(history_body(&removed), text::DELETED);
        let file = Message {
            status: None,
            text: String::new(),
            ..removed
        };
        assert_eq!(history_body(&file), text::NOT_FORWARDED);
        assert_eq!(plain_body(&file), text::NO_TEXT);
        let created = Message {
            text: String::new(),
            control: Some(max_client::ControlAttach {
                event: Some("new".into()),
                action: None,
                title: Some("Систэрс".into()),
                chat_type: Some("CHAT".into()),
            }),
            ..file.clone()
        };
        assert_eq!(history_body(&created), text::chat_created("Систэрс"));
        assert!(system_body(&created).is_some());
        let contact = Message {
            text: String::new(),
            specials: vec![SpecialAttach::Contact {
                name: "Светлана".into(),
                phone: Some("79179158935".into()),
            }],
            ..file
        };
        assert_eq!(history_body(&contact), "");
    }

    #[test]
    fn contact_card_is_a_rich_message() {
        let rich = special_rich(
            "",
            "",
            &[SpecialAttach::Contact {
                name: "Светлана".into(),
                phone: Some("79179158935".into()),
            }],
        )
        .unwrap();
        let parts = rich["blocks"][0]["text"].as_array().unwrap();
        assert_eq!(parts[0]["type"], "bold");
        assert_eq!(parts[0]["text"], "Светлана");
        assert_eq!(parts[1], "\n");
        assert_eq!(parts[2], "8 (917) 915-89-35");
        assert_eq!(format_phone("8 (917) 915-89-35"), "8 (917) 915-89-35");
        assert_eq!(format_phone("+7 917 915-89-35"), "8 (917) 915-89-35");
    }

    #[test]
    fn unknown_special_is_plain_json() {
        let raw = json!({"_type": "WIDGET", "foo": 1});
        let specials = [SpecialAttach::Unknown { raw: raw.clone() }];
        assert!(special_rich("", "", &specials).is_none());
        assert_eq!(
            unknown_text(&unknown_values(&specials)),
            serde_json::to_string_pretty(&raw).unwrap()
        );
        let line = untyped_line(15, 9, 4, &raw);
        let logged: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(logged["time"], 15);
        assert_eq!(logged["chatId"], 9);
        assert_eq!(logged["messageId"], 4);
        assert_eq!(logged["attach"], raw);
        assert!(!line.contains(text::NO_TEXT));
    }

    #[test]
    fn panel_keeps_the_mini_app_button() {
        assert!(!history_allowed(LinkState::Off));
        assert!(!history_allowed(LinkState::Connecting));
        assert!(history_allowed(LinkState::Ready));
        assert!(text::HISTORY_NOT_READY.contains("MAX"));
        let off = panel_markup(LinkState::Off);
        assert_eq!(off["inline_keyboard"][0][0]["text"], text::SETUP);
        assert_eq!(
            off["inline_keyboard"][0][0]["web_app"]["url"],
            auth_http::MINI_APP_URL
        );
        assert!(off["inline_keyboard"][0][0].get("url").is_none());
        let connecting = panel_markup(LinkState::Connecting);
        assert_eq!(connecting["inline_keyboard"][0][0]["text"], text::SETUP);
        assert_eq!(
            connecting["inline_keyboard"][0][0]["web_app"]["url"],
            auth_http::MINI_APP_URL
        );
        let ready = panel_markup(LinkState::Ready);
        assert_eq!(ready["inline_keyboard"][0][0]["text"], text::ADD_CONTACT);
        assert_eq!(
            ready["inline_keyboard"][0][0]["web_app"]["url"],
            auth_http::MINI_APP_URL
        );
        assert!(ready["inline_keyboard"][0][0]
            .get("callback_data")
            .is_none());
        assert_eq!(ready["inline_keyboard"][1][0]["callback_data"], "history");
        assert_eq!(ready["inline_keyboard"][2][0]["callback_data"], "reread");
        assert_eq!(ready["inline_keyboard"][3][0]["callback_data"], "logout");
        assert_eq!(command_list(LinkState::Off)[0]["command"], "setup");
        assert_eq!(command_list(LinkState::Ready)[2]["command"], "logout");
        assert!(command_list(LinkState::Connecting)
            .as_array()
            .unwrap()
            .is_empty());
        assert!(is_setup_command("/setup"));
        assert!(is_setup_command("/setup@bridge"));
        assert!(is_setup_command(text::SETUP));
        assert!(is_logout_command("/logout"));
        assert!(is_logout_command(text::SIGN_OUT));
        assert!(!is_history_command("/setup"));
        assert!(!is_logout_command("/history"));
        assert!(!session_rejected("logged in"));
        assert!(session_rejected(
            "saved MAX session was rejected. Run the program again and sign in"
        ));
    }

    fn temp_config(group: Option<i64>) -> Config {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "bridge-group-{}-{}-{}",
            std::process::id(),
            unix_ms(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        Config {
            token: "77:test".to_owned(),
            allowed: vec![5, 6],
            mode: Mode::Thread,
            group,
            store: Arc::new(Store::open(dir.join("max.db")).unwrap()),
        }
    }

    pub(crate) fn sample_in(chat_id: i64, id: i64, time: i64) -> Message {
        Message {
            chat_id: Some(chat_id),
            ..sample(id, time)
        }
    }

    fn grouped_outbox() -> Outbox {
        Outbox {
            grouped: true,
            ..Outbox::default()
        }
    }

    #[test]
    fn only_the_newest_group_history_gets_a_status() {
        for grouped in [true, false] {
            let mut outbox = Outbox {
                grouped,
                ..Outbox::default()
            };
            let total = GROUP_HISTORY_STATUS_TAIL as i64 + 2;
            for id in 1..=total {
                enqueue_outbox(&mut outbox, Mode::Thread, sample_in(1, id, id), true);
            }
            // A live message doesn't count as history that is left.
            enqueue_outbox(&mut outbox, Mode::Thread, sample_in(1, 99, 99), false);
            let mut shown = Vec::new();
            for id in 1..=total {
                pop_head(&mut outbox, 1, id);
                if outbox.shows_history_status(1) {
                    shown.push(id);
                }
            }
            let expected: Vec<i64> = if grouped {
                (3..=total).collect()
            } else {
                (1..=total).collect()
            };
            assert_eq!(shown, expected);
        }
    }

    #[test]
    fn only_send_calls_of_a_silent_message_lose_the_sound() {
        assert!(!sends_silently("sendMessage"));
        SILENT.sync_scope(true, || {
            assert!(sends_silently("sendMessage"));
            assert!(!sends_silently("createForumTopic"));
        });
        SILENT.sync_scope(false, || assert!(!sends_silently("sendMessage")));
    }

    #[test]
    fn every_group_call_takes_a_history_slot() {
        let step = GROUP_HISTORY_PACE_SECS;
        assert_eq!(next_group_slot(0, 100), 100 + step);
        // A call during the wait adds its own slot.
        assert_eq!(next_group_slot(100 + step, 101), 100 + 2 * step);
    }

    #[test]
    fn history_statuses_wait_for_the_load_to_end() {
        let mut outbox = grouped_outbox();
        outbox.waiting_statuses.push_back(sample_in(1, 1, 10));
        enqueue_outbox(&mut outbox, Mode::Thread, sample_in(1, 2, 20), true);
        assert_eq!(outbox.after_load_ready_at(), None);
        pop_head(&mut outbox, 1, 2);
        outbox.history_after = 103;
        assert_eq!(outbox.after_load_ready_at(), Some(103));
        assert_eq!(outbox_delay(&outbox, 100), Some(3));
    }

    #[test]
    fn group_id_must_be_negative_and_needs_thread_mode() {
        assert_eq!(parse_group_id("", Mode::Chat), Ok(None));
        assert_eq!(
            parse_group_id(" -1001234567890 ", Mode::Thread),
            Ok(Some(-1001234567890))
        );
        assert!(parse_group_id("-100", Mode::Chat).is_err());
        assert!(parse_group_id("group", Mode::Thread).is_err());
        assert!(parse_group_id("100", Mode::Thread).is_err());
        assert!(parse_group_id("0", Mode::Thread).is_err());
    }

    #[test]
    fn a_group_replaces_the_private_chats_as_the_destination() {
        assert_eq!(temp_config(None).destinations(), [5, 6]);
        assert_eq!(temp_config(Some(-100)).destinations(), [-100]);
        assert_eq!(bot_id("77:test"), Some(77));
    }

    #[test]
    fn updates_come_from_the_private_chat_or_the_configured_group() {
        assert!(accepts_chat(None, 5, 5));
        assert!(!accepts_chat(None, -100, 5));
        assert!(accepts_chat(Some(-100), -100, 5));
        assert!(accepts_chat(Some(-100), 5, 5));
        assert!(!accepts_chat(Some(-100), -200, 5));
    }

    #[test]
    fn a_group_reply_in_a_topic_reaches_that_max_chat() {
        let mut topics = HashMap::new();
        topics.insert(
            topic_key(-100, 9),
            Topic {
                thread_id: 3,
                name: "Маня Н".into(),
                photo: false,
            },
        );
        assert_eq!(topic_chat(&topics, -100, 3), Some(9));
        assert_eq!(topic_chat(&topics, -100, 4), None);
        assert!(has_topics(&topics, -100));
        assert!(!has_topics(&topics, 5));
    }

    #[test]
    fn group_panels_have_no_mini_app_button() {
        for link in [LinkState::Off, LinkState::Connecting, LinkState::Ready] {
            assert!(!group_panel_markup(link).to_string().contains("web_app"));
        }
        assert_eq!(
            group_panel_markup(LinkState::Off)["inline_keyboard"],
            json!([])
        );
        let ready = group_panel_markup(LinkState::Ready);
        assert_eq!(ready["inline_keyboard"][0][0]["callback_data"], "history");
        assert_eq!(ready["inline_keyboard"][2][0]["callback_data"], "logout");
    }

    #[test]
    fn the_private_panel_offers_cleanup_only_with_old_topics() {
        let without = private_panel_markup(LinkState::Ready, true, false).to_string();
        assert!(without.contains("web_app") && !without.contains("history"));
        assert!(!without.contains("cleanup"));
        let with = private_panel_markup(LinkState::Ready, true, true).to_string();
        assert!(with.contains("cleanup"));
        assert_eq!(
            private_panel_markup(LinkState::Ready, false, false),
            panel_markup(LinkState::Ready)
        );
        assert!(is_cleanup_command("/cleanup@bridge"));
        assert!(!is_cleanup_command("cleanup"));
    }

    #[test]
    fn a_new_destination_clears_links_and_keeps_seen() {
        let config = temp_config(Some(-100));
        let store = &config.store;
        let mut seen = HashMap::new();
        seen.insert(9, Cursor { time: 1, id: 1 });
        store.save_seen(&seen);
        let mut map = HashMap::from([(1, 9)]);
        let mut links = Links::default();
        links.tg.insert(1, 2);
        links.max.insert(2, 1);
        let mut receipts = Receipts::default();
        remember_inbound(&mut receipts, store, 8, 9, 42, 100);
        assert!(reset_for_destination(
            store,
            config.group,
            &mut map,
            &mut links,
            &mut receipts
        ));
        assert!(map.is_empty() && links.tg.is_empty() && links.max.is_empty());
        assert!(store.load_receipts().inbound.is_empty());
        assert_eq!(store.load_seen().len(), 1);
        links.tg.insert(1, 2);
        assert!(!reset_for_destination(
            store,
            config.group,
            &mut map,
            &mut links,
            &mut receipts
        ));
        assert_eq!(links.tg.len(), 1);
        assert!(reset_for_destination(
            store,
            None,
            &mut map,
            &mut links,
            &mut receipts
        ));
    }

    #[test]
    fn a_missing_destination_setting_means_private_chats() {
        let config = temp_config(None);
        let mut links = Links::default();
        links.tg.insert(1, 2);
        assert!(!reset_for_destination(
            &config.store,
            None,
            &mut HashMap::new(),
            &mut links,
            &mut Receipts::default()
        ));
        assert_eq!(links.tg.len(), 1);
    }

    #[test]
    fn a_group_rate_limit_pauses_every_lane() {
        let limit = "telegram sendMessage returned 429: Too Many Requests: retry after 7";
        for grouped in [false, true] {
            let mut outbox = Outbox {
                grouped,
                ..Outbox::default()
            };
            enqueue_outbox(&mut outbox, Mode::Thread, sample_in(1, 1, 10), false);
            enqueue_outbox(&mut outbox, Mode::Thread, sample_in(2, 2, 20), false);
            hold_head(&mut outbox, 1, limit, 100);
            assert_eq!(due_lanes(&outbox, 100).is_empty(), grouped);
            assert_eq!(due_lanes(&outbox, 107).len(), 2);
            assert_eq!(
                outbox_delay(&outbox, 100),
                Some(if grouped { 7 } else { 0 })
            );
        }
    }

    #[test]
    fn group_mode_sends_live_messages_before_other_chats_history() {
        let mut outbox = grouped_outbox();
        enqueue_outbox(&mut outbox, Mode::Thread, sample_in(1, 1, 10), true);
        enqueue_outbox(&mut outbox, Mode::Thread, sample_in(2, 2, 90), false);
        // A live message in a loading chat waits for that chat's history.
        enqueue_outbox(&mut outbox, Mode::Thread, sample_in(3, 3, 20), true);
        enqueue_outbox(&mut outbox, Mode::Thread, sample_in(3, 4, 95), false);
        assert_eq!(due_lanes(&outbox, 100), [3, 2, 1]);
        outbox.history_after = 103;
        assert_eq!(due_lanes(&outbox, 100), [2]);
        assert_eq!(outbox_delay(&outbox, 100), Some(0));
        pop_head(&mut outbox, 2, 2);
        assert_eq!(outbox_delay(&outbox, 100), Some(3));
    }

    #[test]
    fn a_history_result_waits_for_the_queued_history() {
        let mut outbox = grouped_outbox();
        enqueue_outbox(&mut outbox, Mode::Thread, sample_in(1, 1, 10), true);
        outbox.wanted_topics.push((2, String::new()));
        for chat in [Some(1), None] {
            outbox.done_notes.push(DoneNote {
                chat,
                text: text::HISTORY_DONE,
            });
        }
        assert!(take_done_notes(&mut outbox).is_empty());
        pop_head(&mut outbox, 1, 1);
        assert_eq!(take_done_notes(&mut outbox).len(), 1);
        outbox.wanted_topics.clear();
        assert_eq!(take_done_notes(&mut outbox).len(), 1);
        outbox.clear_queued();
        assert!(outbox.grouped && !outbox_pending(&outbox));
    }

    #[test]
    fn group_gaps_name_what_is_missing() {
        let forum = json!({"is_forum": true});
        let admin = json!({
            "status": "administrator",
            "can_manage_topics": true,
            "can_delete_messages": true,
            "can_pin_messages": true
        });
        assert!(group_gaps(&forum, &admin).is_empty());
        assert_eq!(
            group_gaps(&json!({}), &json!({"status": "member"})),
            [text::GROUP_GAP_TOPICS, text::GROUP_GAP_ADMIN]
        );
        assert_eq!(
            group_gaps(
                &forum,
                &json!({"status": "administrator", "can_pin_messages": true})
            ),
            [text::GROUP_GAP_MANAGE_TOPICS, text::GROUP_GAP_DELETE]
        );
    }

    #[test]
    fn a_failing_group_lane_waits_longer_than_the_history_pace() {
        let mut outbox = grouped_outbox();
        hold_head(&mut outbox, 1, "media deferred: timed out", 100);
        assert!(outbox.wait_until[&1] > 100 + GROUP_HISTORY_PACE_SECS);
        assert_eq!(outbox.paused_until, 0);
    }

    #[test]
    fn a_sent_message_forgets_its_sent_media() {
        let mut outbox = grouped_outbox();
        enqueue_outbox(&mut outbox, Mode::Thread, sample_in(2, 2, 10), false);
        outbox.sent_media.insert((-100, 2, 2, 0));
        outbox.sent_media.insert((-100, 3, 2, 0));
        pop_head(&mut outbox, 2, 2);
        assert_eq!(outbox.sent_media, HashSet::from([(-100, 3, 2, 0)]));
    }

    #[test]
    fn telegram_temporary_errors_are_told_apart() {
        assert!(telegram_temporary("Too Many Requests: retry after 5"));
        assert!(telegram_temporary(
            "error sending request: client error (Connect)"
        ));
        assert!(!telegram_temporary("Bad Request: file is too big"));
    }
}
