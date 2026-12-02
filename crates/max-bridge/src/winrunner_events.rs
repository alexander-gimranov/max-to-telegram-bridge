//! WinRunner live log bus: NDJSON over a Windows named pipe when `WINRUNNER_EVENT_PIPE` is set.

use std::env;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, TrySendError, SyncSender};
use std::sync::OnceLock;
use std::thread;
use std::time::Duration;

use serde_json::json;

const QUEUE_CAP: usize = 512;
const CONNECT_PAUSE: Duration = Duration::from_millis(500);

static ENABLED: AtomicBool = AtomicBool::new(false);
static TX: OnceLock<SyncSender<String>> = OnceLock::new();
static DROP_WARN_AT: AtomicU64 = AtomicU64::new(0);
static DROPPED: AtomicU64 = AtomicU64::new(0);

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
    }
    #[cfg(not(windows))]
    {
        let _ = env::var("WINRUNNER_EVENT_PIPE");
    }
}

pub fn emit(level: &str, target: &str, msg: &str) {
    if !ENABLED.load(Ordering::Relaxed) {
        return;
    }
    let Some(tx) = TX.get() else {
        return;
    };
    let line = event_line(level, target, msg);
    match tx.try_send(line) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            DROPPED.fetch_add(1, Ordering::Relaxed);
        }
        Err(TrySendError::Disconnected(_)) => {}
    }
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn event_line(level: &str, target: &str, msg: &str) -> String {
    let ts = utc_rfc3339_ms();
    let mut value = json!({
        "ts": ts,
        "level": level,
        "msg": msg,
    });
    if !target.is_empty() {
        value["target"] = json!(target);
    }
    value.to_string()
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
    let warn = event_line(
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