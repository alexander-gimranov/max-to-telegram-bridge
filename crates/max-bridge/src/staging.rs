//! Staged history load in group mode. History messages go to the private chat
//! first, and `copyMessages` then moves them to their group topics in batches.
//! See `docs/history-staging-plan.md`.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::time::{Duration, Instant};

use max_client::{Client, Cursor, Links, Message, Receipts, Store, Topic};
use reqwest::Client as Http;
use serde_json::{json, Value};
use tokio::task::JoinHandle;

use super::*;

/// The most messages that one `copyMessages` request takes.
const COPY_LIMIT: usize = 100;
/// A lane that waits longer than this doesn't hold up the batch or other chats.
const LONG_WAIT_SECS: u64 = 5;
/// The meta key for the staged messages that the bridge must still delete.
const STAGED_SETTING: &str = "tg_staged";
/// How often the outbox checks a copy request that is in flight.
const COPY_POLL: Duration = Duration::from_millis(200);

tokio::task_local! {
    /// Set while a history message is sent to the private chat instead of the group.
    static STAGE: RefCell<Stage>;
}

/// What one staged send produced.
#[derive(Default)]
pub struct Stage {
    /// The private chat that receives the message.
    pub chat: i64,
    pub sent: Vec<i64>,
    /// The topic name of the MAX chat.
    pub label: String,
    /// The first send error, including an error that the caller skips.
    pub error: Option<String>,
}

/// The private chat to send to, if the current send is staged.
pub fn stage_chat() -> Option<i64> {
    STAGE.try_with(|stage| stage.borrow().chat).ok()
}

pub fn record(label: &str, sent: &Result<i64, String>) {
    let _ = STAGE.try_with(|stage| {
        let mut stage = stage.borrow_mut();
        stage.label = label.to_owned();
        match sent {
            Ok(id) => stage.sent.push(*id),
            Err(err) => {
                stage.error.get_or_insert_with(|| err.clone());
            }
        }
    });
}

/// Runs a send that goes to `chat` instead of the group.
pub async fn run_staged<T>(chat: i64, send: impl Future<Output = T>) -> (T, Stage) {
    let stage = Stage {
        chat,
        ..Stage::default()
    };
    STAGE
        .scope(RefCell::new(stage), async {
            let result = send.await;
            (result, STAGE.with(RefCell::take))
        })
        .await
}

pub struct Staged {
    pub message: Message,
    pub silent: bool,
    /// The messages in the private chat that make up this MAX message.
    pub ids: Vec<i64>,
}

pub struct Batch {
    pub chat: i64,
    pub label: String,
    pub items: Vec<Staged>,
}

impl Batch {
    fn len(&self) -> usize {
        self.items.iter().map(|item| item.ids.len()).sum()
    }

    fn contains(&self, max_message: i64) -> bool {
        self.items.iter().any(|item| item.message.id == max_message)
    }

    /// The staged message of each MAX message, for replies inside the batch.
    pub fn links(&self) -> Links {
        let mut links = Links::default();
        for item in &self.items {
            if let Some(id) = item.ids.last() {
                links.max.insert(item.message.id, *id);
            }
        }
        links
    }

    fn ids(&self) -> impl Iterator<Item = i64> + '_ {
        self.items.iter().flat_map(|item| item.ids.iter().copied())
    }
}

struct Copying {
    batch: Batch,
    /// `None` until the request starts, and between tries.
    task: Option<JoinHandle<Result<Vec<i64>, String>>>,
    retry_at: Option<Instant>,
    tries: u32,
}

#[derive(Default)]
pub struct Staging {
    /// The private chat for staged messages. `None` turns staging off.
    pub private: Option<i64>,
    pub open: Option<Batch>,
    copying: Option<Copying>,
    /// The MAX chat whose history is being staged.
    pub current: Option<i64>,
    /// The staged messages of a MAX message that isn't complete yet.
    pub partial: Vec<i64>,
    /// The MAX message that `partial` belongs to.
    partial_of: Option<(i64, i64)>,
    /// Staged messages that the bridge must delete.
    pub trash: Vec<i64>,
    /// MAX messages that go straight to the group.
    pub direct: HashSet<(i64, i64)>,
    pub next_send: Option<Instant>,
}

impl Staging {
    /// Drops every batch. The staged messages stay in `trash` until they're deleted.
    pub fn discarded(mut self) -> Staging {
        let mut trash = std::mem::take(&mut self.trash);
        trash.append(&mut self.partial);
        if let Some(batch) = self.open.take() {
            trash.extend(batch.ids());
        }
        if let Some(copying) = self.copying.take() {
            trash.extend(copying.batch.ids());
        }
        Staging {
            private: self.private,
            trash,
            ..Staging::default()
        }
    }

    pub fn holds(&self, chat: i64) -> bool {
        self.open.as_ref().is_some_and(|batch| batch.chat == chat)
            || self
                .copying
                .as_ref()
                .is_some_and(|copying| copying.batch.chat == chat)
    }

    fn batches(&self) -> impl Iterator<Item = &Batch> {
        self.open
            .iter()
            .chain(self.copying.iter().map(|copying| &copying.batch))
    }

    /// The staged MAX messages, which are no longer in a lane.
    pub fn staged(&self) -> impl Iterator<Item = &Message> {
        self.batches()
            .flat_map(|batch| batch.items.iter().map(|item| &item.message))
    }

    pub fn contains(&self, chat: i64, max_message: i64) -> bool {
        self.batches()
            .any(|batch| batch.chat == chat && batch.contains(max_message))
    }

    fn copying_contains(&self, chat: i64, max_message: i64) -> bool {
        self.copying.as_ref().is_some_and(|copying| {
            copying.batch.chat == chat && copying.batch.contains(max_message)
        })
    }

    /// Keeps the list of messages to delete, in case the bridge stops.
    fn persist(&self, store: &Store) {
        let Some(private) = self.private else {
            return;
        };
        let ids: Vec<String> = self
            .trash
            .iter()
            .chain(self.partial.iter())
            .copied()
            .chain(self.batches().flat_map(Batch::ids))
            .map(|id| id.to_string())
            .collect();
        let saved = if ids.is_empty() {
            String::new()
        } else {
            format!("{private}:{}", ids.join(","))
        };
        store.save_setting(STAGED_SETTING, &saved);
    }
}

fn parse_staged(saved: &str) -> Option<(i64, Vec<i64>)> {
    let (chat, ids) = saved.split_once(':')?;
    let ids = ids.split(',').filter_map(|id| id.parse().ok()).collect();
    Some((chat.parse().ok()?, ids))
}

/// What the outbox does with the head of a lane.
#[derive(Debug, PartialEq, Eq)]
pub enum Gate {
    /// Send it the usual way.
    Send,
    /// Send it to the private chat.
    Stage,
    /// Leave it until the batch or the pace allows.
    Wait,
}

/// Whether the outbox sends this message through the private chat.
pub fn stages(outbox: &Outbox, message: &Message) -> bool {
    outbox.staging.private.is_some()
        && outbox.is_history(message)
        && message
            .chat_id
            .is_some_and(|chat| !outbox.staging.direct.contains(&(chat, message.id)))
}

/// The most Telegram messages that a MAX message can become.
fn estimate(message: &Message) -> usize {
    message.media.len() + 1 + if message.specials.is_empty() { 0 } else { 2 }
}

fn long_wait(outbox: &Outbox, lane: i64, now: u64) -> bool {
    outbox.wait_until.get(&lane).copied().unwrap_or(0) > now + LONG_WAIT_SECS
}

/// Whether the open batch must be copied before anything else is staged.
fn should_close(outbox: &Outbox, now: u64) -> bool {
    let Some(batch) = &outbox.staging.open else {
        return false;
    };
    // Thread mode has one lane for each MAX chat.
    let Some(head) = outbox
        .lanes
        .get(&batch.chat)
        .and_then(|queue| queue.first())
    else {
        return true;
    };
    if !stages(outbox, head)
        || batch.len() + estimate(head) > COPY_LIMIT
        || long_wait(outbox, batch.chat, now)
    {
        return true;
    }
    // Another chat with a live message waits for history of its own.
    outbox.lanes.iter().any(|(lane, queue)| {
        *lane != batch.chat
            && !long_wait(outbox, *lane, now)
            && queue.first().is_some_and(|head| stages(outbox, head))
            && queue.iter().any(|item| !outbox.is_history(item))
    })
}

pub fn gate(outbox: &Outbox, lane: i64, head: &Message, now: u64) -> Gate {
    if outbox.staging.private.is_none() {
        return Gate::Send;
    }
    let Some(chat) = head.chat_id else {
        return Gate::Send;
    };
    let staging = &outbox.staging;
    if !stages(outbox, head) {
        // A chat's messages keep their order, so they wait for its batch.
        return if staging.holds(chat) {
            Gate::Wait
        } else {
            Gate::Send
        };
    }
    if let Some(batch) = &staging.open {
        if batch.chat != chat || should_close(outbox, now) {
            return Gate::Wait;
        }
    }
    // Finish one chat before the next, unless the next one has a live message.
    let history_only = outbox
        .lanes
        .get(&lane)
        .is_some_and(|queue| queue.iter().all(|item| outbox.is_history(item)));
    let current_waits = staging.current.is_some_and(|current| {
        current != chat
            && !long_wait(outbox, current, now)
            && outbox
                .lanes
                .get(&current)
                .and_then(|queue| queue.first())
                .is_some_and(|head| stages(outbox, head))
    });
    if history_only && current_waits {
        return Gate::Wait;
    }
    // The reply needs the group message of the copy that is in flight.
    if head
        .reply_to
        .is_some_and(|reply| staging.copying_contains(chat, reply))
    {
        return Gate::Wait;
    }
    if staging.next_send.is_some_and(|next| next > Instant::now()) {
        return Gate::Wait;
    }
    Gate::Stage
}

/// How long until the staging has work. `None` if it has none that a timer starts.
pub fn wake(outbox: &Outbox, now: u64) -> Option<Duration> {
    let staging = &outbox.staging;
    staging.private?;
    if !staging.trash.is_empty() {
        return Some(Duration::ZERO);
    }
    let instant = Instant::now();
    let mut waits = Vec::new();
    match &staging.copying {
        Some(copying) => match (&copying.task, copying.retry_at) {
            (Some(task), _) if task.is_finished() => waits.push(Duration::ZERO),
            (Some(_), _) => waits.push(COPY_POLL),
            (None, retry_at) => waits
                .push(retry_at.map_or(Duration::ZERO, |at| at.saturating_duration_since(instant))),
        },
        None => {
            if should_close(outbox, now) {
                waits.push(Duration::ZERO);
            }
        }
    }
    if let Some(next) = staging.next_send.filter(|next| *next > instant) {
        if outbox
            .lanes
            .values()
            .any(|queue| queue.first().is_some_and(|head| stages(outbox, head)))
        {
            waits.push(next - instant);
        }
    }
    waits.into_iter().min()
}

/// Sends one history message to the private chat and adds it to the open batch.
/// An error leaves the message at the head of its lane.
pub async fn stage(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    map: &mut HashMap<i64, i64>,
    links: &Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    me: Option<i64>,
    outbox: &mut Outbox,
    lane: i64,
    head: &Message,
) -> Result<bool, String> {
    let (Some(private), Some(chat)) = (outbox.staging.private, head.chat_id) else {
        return Ok(false);
    };
    let silent = outbox.history.get(&(chat, head.id)) == Some(&true);
    let mut batch_links = outbox
        .staging
        .open
        .as_ref()
        .map(Batch::links)
        .unwrap_or_default();
    if let Some(reply) = head.reply_to {
        // The original is already in the group, so the reply goes straight there.
        if !batch_links.max.contains_key(&reply) && links.max.contains_key(&reply) {
            outbox.staging.direct.insert((chat, head.id));
            return Ok(false);
        }
    }
    if outbox.staging.partial_of != Some((chat, head.id)) {
        let stale = std::mem::take(&mut outbox.staging.partial);
        outbox.staging.trash.extend(stale);
        outbox.staging.partial_of = Some((chat, head.id));
    }
    outbox.staging.current = Some(chat);
    let started = Instant::now();
    let (sent, stage) = run_staged(
        private,
        SILENT.scope(
            true,
            forward_max(
                config,
                http,
                client,
                map,
                &mut batch_links,
                receipts,
                topics,
                head,
                me,
                true,
                &mut outbox.sent_media,
            ),
        ),
    )
    .await;
    winrunner_events::flow_clear();
    let seconds = stage.sent.len().max(1) as u64;
    outbox.staging.next_send = Some(started + Duration::from_secs(seconds));
    outbox.staging.partial.extend(stage.sent);
    outbox.staging.persist(&config.store);

    let error = stage.error.or_else(|| sent.as_ref().err().cloned());
    if let Some(err) = error {
        if private_chat_unusable(&err) {
            bridge_note!("history staging is off, the private chat doesn't accept messages: {err}");
            give_up(outbox, chat, head.id);
            outbox.staging.private = None;
            return Ok(false);
        }
        if let Some(wait) = retry_after(&err) {
            outbox.staging.next_send = Some(Instant::now() + Duration::from_secs(wait.max(1)));
            bridge_log_line_level("warn", &format!("history staging paused {wait}s"));
            return Ok(false);
        }
        // The direct send skips what Telegram refuses, as it did before staging. A
        // network error keeps the message queued.
        if !telegram_temporary(&err) && (sent.is_ok() || refused(&err)) {
            bridge_note!("history message goes straight to the group: {err}");
            give_up(outbox, chat, head.id);
            return Ok(false);
        }
    }
    sent?;

    let ids = std::mem::take(&mut outbox.staging.partial);
    outbox.staging.partial_of = None;
    let batch = outbox.staging.open.get_or_insert_with(|| Batch {
        chat,
        label: String::new(),
        items: Vec::new(),
    });
    if !stage.label.is_empty() {
        batch.label = stage.label;
    }
    batch.items.push(Staged {
        message: head.clone(),
        silent,
        ids,
    });
    pop_head(outbox, lane, head.id);
    outbox.staging.persist(&config.store);
    Ok(true)
}

/// Drops what was staged for a message, so that it goes straight to the group.
fn give_up(outbox: &mut Outbox, chat: i64, max_message: i64) {
    let partial = std::mem::take(&mut outbox.staging.partial);
    outbox.staging.trash.extend(partial);
    outbox.staging.partial_of = None;
    outbox.staging.direct.insert((chat, max_message));
    outbox
        .sent_media
        .retain(|(_, sent_chat, message, _)| (*sent_chat, *message) != (chat, max_message));
}

/// Whether Telegram answered and refused the call.
fn refused(err: &str) -> bool {
    err.contains(" returned 4") && retry_after(err).is_none()
}

fn private_chat_unusable(err: &str) -> bool {
    let err = err.to_ascii_lowercase();
    err.contains("chat not found")
        || err.contains("bot was blocked")
        || err.contains("bot can't initiate")
        || err.contains("user is deactivated")
}

/// Deletes staged messages, finishes a copy request, and starts the next one.
/// Returns `true` if it moved something forward.
pub async fn settle(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    links: &mut Links,
    receipts: &mut Receipts,
    topics: &mut HashMap<String, Topic>,
    seen: &mut HashMap<i64, Cursor>,
    outbox: &mut Outbox,
) -> bool {
    let (Some(private), Some(group)) = (outbox.staging.private, config.group) else {
        return false;
    };
    let mut progressed = false;
    if !outbox.staging.trash.is_empty() {
        let trash = std::mem::take(&mut outbox.staging.trash);
        delete(config, http, private, &trash).await;
        outbox.staging.persist(&config.store);
        progressed = true;
    }
    if outbox
        .staging
        .copying
        .as_ref()
        .and_then(|copying| copying.task.as_ref())
        .is_some_and(|task| task.is_finished())
    {
        let Some(mut copying) = outbox.staging.copying.take() else {
            return progressed;
        };
        let result = match copying.task.take() {
            Some(task) => task
                .await
                .unwrap_or_else(|err| Err(format!("copy task failed: {err}"))),
            None => return progressed,
        };
        progressed = true;
        match result {
            Ok(copies) if copies.len() == copying.batch.len() => {
                complete(
                    config,
                    links,
                    receipts,
                    seen,
                    outbox,
                    copying.batch,
                    &copies,
                );
                delete_trash(config, http, private, outbox).await;
            }
            Ok(copies) => {
                bridge_note!(
                    "copyMessages copied {} of {} messages; sending them straight to the group",
                    copies.len(),
                    copying.batch.len()
                );
                delete(config, http, group, &copies).await;
                requeue(outbox, copying.batch);
            }
            Err(err) if retry_after(&err).is_some() => {
                let wait = retry_after(&err).unwrap_or(1).max(1);
                bridge_log_line_level("warn", &format!("history copy paused {wait}s"));
                copying.retry_at = Some(Instant::now() + Duration::from_secs(wait));
                outbox.staging.copying = Some(copying);
            }
            Err(err) if thread_missing(&err) || !refused(&err) => {
                bridge_note!("history copy failed, retrying: {}", redact_telegram(&err));
                if thread_missing(&err) {
                    topics.remove(&topic_key(group, copying.batch.chat));
                    config.store.save_topics(topics);
                }
                copying.tries += 1;
                let wait = u64::from(copying.tries).saturating_mul(2).min(60);
                copying.retry_at = Some(Instant::now() + Duration::from_secs(wait));
                outbox.staging.copying = Some(copying);
            }
            Err(err) => {
                bridge_note!("history copy failed: {}", redact_telegram(&err));
                requeue(outbox, copying.batch);
            }
        }
    }

    if outbox.staging.copying.is_none() && should_close(outbox, unix_secs()) {
        if let Some(batch) = outbox.staging.open.take() {
            progressed = true;
            if batch.len() == 0 {
                complete(config, links, receipts, seen, outbox, batch, &[]);
            } else {
                outbox.staging.copying = Some(Copying {
                    batch,
                    task: None,
                    retry_at: None,
                    tries: 0,
                });
            }
        }
    }

    progressed |= start_copy(config, http, client, topics, outbox, private, group).await;
    progressed
}

async fn start_copy(
    config: &Config,
    http: &mut Http,
    client: &mut Client,
    topics: &mut HashMap<String, Topic>,
    outbox: &mut Outbox,
    private: i64,
    group: i64,
) -> bool {
    let Some(copying) = outbox.staging.copying.as_mut() else {
        return false;
    };
    if copying.task.is_some() || copying.retry_at.is_some_and(|at| at > Instant::now()) {
        return false;
    }
    let name = topic_name(&copying.batch.label);
    let key = topic_key(group, copying.batch.chat);
    let thread_id = match ensure_topic(
        http,
        config,
        client,
        topics,
        group,
        copying.batch.chat,
        &key,
        &name,
    )
    .await
    {
        Ok(thread_id) => thread_id,
        Err(err) => {
            bridge_note!("topic failed for chat {}: {err}", copying.batch.chat);
            let wait = retry_after(&err).unwrap_or(GROUP_HISTORY_PACE_SECS).max(1);
            copying.retry_at = Some(Instant::now() + Duration::from_secs(wait));
            return false;
        }
    };
    let mut ids: Vec<i64> = copying.batch.ids().collect();
    ids.sort_unstable();
    let body = json!({
        "chat_id": group,
        "from_chat_id": private,
        "message_thread_id": thread_id,
        "disable_notification": copying.batch.items.iter().all(|item| item.silent),
    });
    let http = http.clone();
    let token = config.token.clone();
    copying.retry_at = None;
    copying.task = Some(tokio::spawn(async move {
        copy_messages(&http, &token, body, &ids).await
    }));
    true
}

/// Copies up to `COPY_LIMIT` messages at a time, which one batch normally fits.
async fn copy_messages(
    http: &Http,
    token: &str,
    mut body: Value,
    ids: &[i64],
) -> Result<Vec<i64>, String> {
    let mut copies = Vec::with_capacity(ids.len());
    for chunk in ids.chunks(COPY_LIMIT) {
        body["message_ids"] = json!(chunk);
        let sent = telegram(http, token, "copyMessages", body.clone()).await?;
        let result = sent
            .get("result")
            .and_then(Value::as_array)
            .ok_or_else(|| "telegram copyMessages did not return messages".to_owned())?;
        copies.extend(
            result
                .iter()
                .filter_map(|item| item.get("message_id").and_then(Value::as_i64)),
        );
    }
    Ok(copies)
}

/// Saves the links of a copied batch, and finishes its MAX messages.
pub fn complete(
    config: &Config,
    links: &mut Links,
    receipts: &mut Receipts,
    seen: &mut HashMap<i64, Cursor>,
    outbox: &mut Outbox,
    batch: Batch,
    copies: &[i64],
) {
    // `copyMessages` returns the copies in the order of the sorted source messages.
    let mut sources: Vec<i64> = batch.ids().collect();
    sources.sort_unstable();
    let copy_of: HashMap<i64, i64> = sources.into_iter().zip(copies.iter().copied()).collect();
    let queued = outbox.lanes.get(&batch.chat).map_or(0, |queue| {
        queue.iter().filter(|item| outbox.is_history(item)).count()
    });
    let total = batch.items.len();
    for (index, item) in batch.items.into_iter().enumerate() {
        let message = item.message;
        for id in &item.ids {
            if let Some(copy) = copy_of.get(id) {
                remember_link(links, *copy, message.id);
                remember_inbound(
                    receipts,
                    &config.store,
                    *copy,
                    batch.chat,
                    message.id,
                    message.time,
                );
            }
        }
        outbox.staging.trash.extend(item.ids);
        let correlation_id = winrunner_events::correlation_id(batch.chat, message.id);
        winrunner_events::emit_flow(
            "max.ack",
            winrunner_events::FlowDirection::Out,
            "MAX message handled",
            Some(&correlation_id),
            winrunner_events::FlowStatus::Ok,
            None,
        );
        winrunner_events::note_message_forwarded();
        mark_seen(seen, &config.store, &message);
        if queued + (total - index - 1) < GROUP_HISTORY_STATUS_TAIL {
            outbox.waiting_statuses.push_back(message);
        }
    }
    config.store.save_links(links);
}

/// Returns a batch that couldn't be copied to its lane, to be sent straight to the
/// group. The open batch of the same chat follows it, to keep the order.
pub fn requeue(outbox: &mut Outbox, batch: Batch) {
    let chat = batch.chat;
    let mut items = batch.items;
    if outbox
        .staging
        .open
        .as_ref()
        .is_some_and(|open| open.chat == chat)
    {
        if let Some(open) = outbox.staging.open.take() {
            items.extend(open.items);
        }
    }
    for item in items {
        let id = item.message.id;
        outbox.staging.trash.extend(item.ids);
        outbox.staging.direct.insert((chat, id));
        outbox
            .sent_media
            .retain(|(_, sent_chat, message, _)| (*sent_chat, *message) != (chat, id));
        enqueue_outbox(outbox, Mode::Thread, item.message, true);
        outbox.history.insert((chat, id), item.silent);
    }
}

async fn delete(config: &Config, http: &Http, chat: i64, ids: &[i64]) {
    for chunk in ids.chunks(DELETE_BATCH) {
        let body = json!({"chat_id": chat, "message_ids": chunk});
        if let Err(err) = telegram_with_retry(http, &config.token, "deleteMessages", body).await {
            bridge_note!(
                "staged messages stay in the chat: {}",
                redact_telegram(&err)
            );
        }
    }
}

async fn delete_trash(config: &Config, http: &Http, private: i64, outbox: &mut Outbox) {
    let trash = std::mem::take(&mut outbox.staging.trash);
    delete(config, http, private, &trash).await;
    outbox.staging.persist(&config.store);
}

/// Drops the staged history of `chat`, or all of it, before the chat is wiped or the
/// queue is cleared.
pub async fn discard(config: &Config, http: &Http, outbox: &mut Outbox, chat: Option<i64>) {
    let (Some(private), Some(group)) = (outbox.staging.private, config.group) else {
        return;
    };
    let dropped = |of: i64| !chat.is_some_and(|chat| chat != of);
    let staging = &mut outbox.staging;
    if let Some(mut copying) = staging
        .copying
        .take_if(|copying| dropped(copying.batch.chat))
    {
        // The copies have no links yet, so nothing else would delete them.
        if let Some(task) = copying.task.take() {
            if let Ok(Ok(copies)) = task.await {
                delete(config, http, group, &copies).await;
            }
        }
        staging.trash.extend(copying.batch.ids());
    }
    if let Some(batch) = staging.open.take_if(|batch| dropped(batch.chat)) {
        staging.trash.extend(batch.ids());
    }
    if staging.partial_of.is_some_and(|(of, _)| dropped(of)) {
        staging.trash.append(&mut staging.partial);
        staging.partial_of = None;
    }
    staging.direct.retain(|(of, _)| !dropped(*of));
    outbox.sent_media.retain(|(_, of, _, _)| !dropped(*of));
    delete_trash(config, http, private, outbox).await;
}

/// Deletes the messages that a stopped bridge left in the private chat.
pub async fn delete_leftovers(config: &Config, http: &Http) {
    let Some((chat, ids)) = config
        .store
        .load_setting(STAGED_SETTING)
        .as_deref()
        .and_then(parse_staged)
    else {
        return;
    };
    bridge_note!("deleting {} staged history messages", ids.len());
    delete(config, http, chat, &ids).await;
    config.store.save_setting(STAGED_SETTING, "");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(chat: i64, id: i64, reply_to: Option<i64>) -> Message {
        let mut message = crate::tests::sample_in(chat, id, id);
        message.reply_to = reply_to;
        message
    }

    fn outbox(messages: &[(i64, i64, Option<i64>)]) -> Outbox {
        let mut outbox = Outbox {
            grouped: true,
            ..Outbox::default()
        };
        outbox.staging.private = Some(7);
        for (chat, id, reply_to) in messages {
            enqueue_outbox(
                &mut outbox,
                Mode::Thread,
                message(*chat, *id, *reply_to),
                true,
            );
        }
        outbox
    }

    fn batch(chat: i64, ids: &[i64]) -> Batch {
        Batch {
            chat,
            label: "Chat".to_owned(),
            items: ids
                .iter()
                .map(|id| Staged {
                    message: message(chat, *id, None),
                    silent: false,
                    ids: vec![1000 + *id],
                })
                .collect(),
        }
    }

    fn head_gate(outbox: &Outbox, chat: i64) -> Gate {
        gate(outbox, chat, &outbox.lanes[&chat][0], 100)
    }

    #[test]
    fn batch_closes_at_the_copy_limit() {
        let mut outbox = outbox(&[(1, 500, None)]);
        outbox.staging.open = Some(batch(1, &(1..100).collect::<Vec<_>>()));
        assert_eq!(head_gate(&outbox, 1), Gate::Stage);
        assert!(!should_close(&outbox, 100));
        outbox.staging.open = Some(batch(1, &(1..101).collect::<Vec<_>>()));
        assert!(should_close(&outbox, 100));
        assert_eq!(head_gate(&outbox, 1), Gate::Wait);
        assert_eq!(wake(&outbox, 100), Some(Duration::ZERO));
    }

    #[test]
    fn batch_closes_when_the_chat_has_no_more_history() {
        let mut outbox = outbox(&[]);
        outbox.staging.open = Some(batch(1, &[1]));
        assert!(should_close(&outbox, 100));
    }

    #[test]
    fn reply_waits_for_the_copy_of_its_original() {
        let mut outbox = outbox(&[(1, 5, Some(2))]);
        outbox.staging.copying = Some(Copying {
            batch: batch(1, &[2]),
            task: None,
            retry_at: None,
            tries: 0,
        });
        assert_eq!(head_gate(&outbox, 1), Gate::Wait);
        outbox.lanes.get_mut(&1).unwrap()[0].reply_to = None;
        assert_eq!(head_gate(&outbox, 1), Gate::Stage);
    }

    #[test]
    fn reply_inside_a_batch_points_at_the_staged_original() {
        assert_eq!(batch(1, &[2, 3]).links().max.get(&2), Some(&1002));
    }

    #[test]
    fn live_message_waits_for_the_batch_of_its_chat_only() {
        let mut outbox = outbox(&[]);
        outbox.staging.open = Some(batch(1, &[1]));
        enqueue_outbox(&mut outbox, Mode::Thread, message(1, 9, None), false);
        enqueue_outbox(&mut outbox, Mode::Thread, message(2, 8, None), false);
        assert_eq!(head_gate(&outbox, 1), Gate::Wait);
        assert_eq!(head_gate(&outbox, 2), Gate::Send);
        assert!(should_close(&outbox, 100));
    }

    #[test]
    fn one_chat_is_staged_before_the_next() {
        let mut outbox = outbox(&[(1, 5, None), (2, 3, None)]);
        outbox.staging.current = Some(1);
        assert_eq!(head_gate(&outbox, 1), Gate::Stage);
        assert_eq!(head_gate(&outbox, 2), Gate::Wait);
    }

    #[test]
    fn staged_messages_still_count_as_queued() {
        let mut outbox = outbox(&[]);
        outbox.staging.open = Some(batch(1, &[1]));
        assert!(outbox.history_pending(Some(1)));
        assert!(outbox_pending(&outbox));
        assert!(outbox_has_older(
            &outbox,
            Mode::Thread,
            &message(1, 9, None)
        ));
        enqueue_outbox(&mut outbox, Mode::Thread, message(1, 1, None), true);
        assert!(outbox.lanes.values().all(Vec::is_empty));
    }

    #[test]
    fn skipped_copy_sends_the_batch_straight_to_the_group_in_order() {
        let mut outbox = outbox(&[(1, 9, None)]);
        outbox.staging.open = Some(batch(1, &[3]));
        requeue(&mut outbox, batch(1, &[1, 2]));
        let ids: Vec<i64> = outbox.lanes[&1].iter().map(|item| item.id).collect();
        assert_eq!(ids, [1, 2, 3, 9]);
        assert_eq!(head_gate(&outbox, 1), Gate::Send);
        assert_eq!(outbox.staging.trash, [1001, 1002, 1003]);
    }

    #[test]
    fn discarding_keeps_every_staged_message_for_deletion() {
        let mut outbox = outbox(&[]);
        outbox.staging.open = Some(batch(1, &[1]));
        outbox.staging.partial = vec![5];
        outbox.clear_queued();
        assert_eq!(outbox.staging.trash, [5, 1001]);
        assert_eq!(outbox.staging.private, Some(7));
        assert!(outbox.staging.open.is_none());
    }

    #[test]
    fn saved_staged_messages_are_read_back() {
        assert_eq!(parse_staged("7:1,2"), Some((7, vec![1, 2])));
        assert_eq!(parse_staged(""), None);
    }
}
