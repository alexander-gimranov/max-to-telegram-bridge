# Plan: load group history by copying from the private chat

In group mode, the bridge sends history straight to the group, one message every 3 seconds. This plan sends history to your private chat with the bot first, at one message per second. It then copies each batch into its group topic with one `copyMessages` request.

The plan covers only history loads in group mode. Live messages, private chat mode, and messages from Telegram to MAX don't change.

## What the tests show

The test script sent 100 text messages to 4 topics. It didn't use the bridge code.

| Flow | Time for 100 messages | Rate limits |
| --- | --- | --- |
| Send all, and then copy each topic | 156 s | 0 |
| Copy each topic while the next one is sent | 106 s | 0 |

For the 780 messages of the last full reload, the current pace needs at least 39 minutes. Staging needs about 13 minutes: in a later test run, 800 messages took 809 s.

A copy keeps the reply link when the reply and its original are in the same request. You confirmed this in the Telegram app.

## Flow

The bridge stages one chat while it copies the previous one. Only one copy request runs at a time, so topics fill in order.

```mermaid
sequenceDiagram
    participant B as Bridge
    participant P as Private chat
    participant G as Group topic
    B->>G: Create all topics
    loop Each message of chat 1
        B->>P: Send silently, and save the staged ID
    end
    par Copy chat 1
        B->>G: copyMessages
        G-->>B: New message IDs
        B->>B: Save links
        B->>P: deleteMessages
    and Stage chat 2
        B->>P: Send silently, and save the staged ID
    end
```

## Batch rules

- A batch holds messages of one chat, in time order, and at most 100 Telegram messages.
- One MAX message can become several Telegram messages. All of them stay in the same batch.
- If a reply and its original are in the same batch, the staged reply points to the staged original.
- If the original is already in the group, the bridge closes the batch. It then sends the reply straight to the group with `reply_parameters`.
- Live messages of a chat wait until the history of that chat is copied. Live messages of other chats go first, as they do now.

## Failures

| Case | Action |
| --- | --- |
| `copyMessages` returns fewer IDs than the bridge sent | Telegram skipped messages, and the answer doesn't say which. Delete the copies, and send that batch straight to the group. |
| Telegram returns `retry_after` | Wait, and then repeat the request. Keep the staged messages. |
| The bridge stops before a copy | At the next start, delete the saved staged messages. The history load sends them again. |
| The bridge stops after a copy, before it saves the links | One batch can appear twice in its topic. |
| Reload, logout, or cleanup during a load | Delete the staged messages before the queue is cleared. |

Telegram can delete a bot message only for 48 hours. A staged message that is older stays in the private chat.

## Code changes

The bridge implements this plan. The batching, copying, and recovery code is in `crates/max-bridge/src/staging.rs`, and `main.rs` calls it.

1. Give the send path a destination: the group topic, or the private chat. `forward_max`, `relay_text`, `send_in_topic`, and the media senders use it, so no send code is duplicated.
2. For a staged send, collect the Telegram and MAX message IDs instead of calling `remember_link` and `remember_inbound`.
3. Add a batch to `Outbox`. Pace staging apart from the 3-second group pace. Send one message at a time, and start the next one when the previous send has finished and 1 second has passed since it started.
4. Run the copy request in its own task. On the next outbox pass, save the links with the group IDs, delete the staged messages, and queue the status reactions.
5. Save the staged IDs with `save_setting`, so a restart can delete them.
6. Set `disable_notification` on the copy request when the load is a reload.
7. Add tests for the batch limits, the reply rules, the order of live messages, and the skipped-message case.

## Check results

The test script ran these checks.

| Check | Result |
| --- | --- |
| Copy messages sent with `sendRichMessage` | 2 of 2 copied, and 640 of 640 in the large run. |
| Copy photos, an album, a voice message, a video, and a file | 6 of 6 copied. |
| Copy 800 messages (640 rich, 80 photos, and 80 files) in batches of 100 | 800 of 800 copied in 809 s, with no rate limits. Each copy request took 1.1–1.6 s. |
| Keep the originals, and copy a reply in a later request | Both copied. Whether the reply link survives isn't confirmed, so the rule for such replies stays. |

The large run used one connection for all requests, and it logged no network errors. It didn't include albums, voice messages, or videos.

## What you notice

Staged messages appear in your private chat with the bot, silently, and disappear after each copy.

## Out of scope

- The slow connections to Telegram. The bridge already reuses connections, but it still logs connection timeouts.
- Private chat mode.
