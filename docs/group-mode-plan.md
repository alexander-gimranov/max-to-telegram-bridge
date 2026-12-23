# Group mode plan

Group mode puts the topic for each MAX chat in a private Telegram forum group instead of the private chat with the bot. In the group, you can select the **List** topic layout.

## Scope

- Add an optional `TELEGRAM_GROUP_ID` variable. When it isn't set, the bridge behaves as it does now.
- Group mode requires `MODE=Thread`. If `MODE` is `Chat`, the bridge stops at startup with an error.
- One bridge serves one group.
- A bot commands topic in the group holds commands, history buttons, history status, and error alerts.
- The private chat keeps sign-in and the mini app buttons. Telegram allows mini app buttons only in private chats.

## Design

### Destination

The code uses the allowed user IDs both as the people who can use the bot and as the chats that receive messages. Split the two:

- `config.allowed` stays the list of people who can use the bot, and the list of private chats for controls and alerts.
- A new `config.destinations()` returns the group ID in group mode, and the allowed user IDs otherwise.

Use `destinations()` for forwarded messages, media, topics, history loads, and contact topics. `track_history_status` currently takes `config.allowed.last()`, so it must use the destination too.

The `tg_user:max_chat` topic key works unchanged with the group ID.

### Bot commands topic

In group mode, the bridge creates one **Bot commands** topic in the group:

- It posts and pins a group panel there. `panel_markup` can't be reused, because every state includes a mini app button, and Telegram refuses those in groups. Add a `group_panel_markup`:
  - Signed in: **Load history**, **Reload history**, and **Sign out**. These are callback buttons, so they work in a group.
  - Not signed in or connecting: text that tells you to sign in from the private chat, with no buttons.
- **Add contact** stays on the private panel only.
- When you select **Sign out** on the group panel, the **Yes** and **No** question appears in this topic.
- Commands, history status, and error alerts go to this topic. If the group can't be reached, alerts go to the private chat.
- Messages in this topic never go to MAX.
- **Reload history** keeps this topic. If someone deletes it, the bridge creates it again.

Save its thread ID in the `meta` table, not in `topics`, because the bridge treats each `topics` entry as a MAX chat. Add the topic name to `text.rs` in both languages.

The bridge stores the panel message and the sign-out confirmation per user ID. Add an entry for the group, and update the group panel and the private panels together.

Pinning the panel or a contact photo adds a "pinned a message" line in a group. If the bot receives these service messages for its own pins, delete them. Otherwise, leave the lines. This isn't verified.

### Topics the bridge doesn't own

- When a history command arrives in a topic that the bridge doesn't know, `stray_command_topic` deletes that topic. In group mode, turn this off. Otherwise, a command deletes the **Bot commands** topic or a topic that you created.
- The bridge ignores messages in the **General** topic and in topics that it didn't create.
- When a topic send fails, `forward_max` posts the message to the chat without a topic. In a group, that is the **General** topic, where you can't reply to MAX. In group mode, return the error so that the message stays in the outbox.

### Incoming updates

- Add `chat` to `TgMessage`. The bridge doesn't currently read the chat of a message.
- Without a group ID, accept a message only from a private chat, where the chat ID equals the sender ID. Today, the bridge matches a group's topic ID against the private chat topics. A matching number sends the message to a MAX contact, and a history command deletes the group topic. Make this change first, because the setup tells you to write in the group before you set the group ID.
- Accept a group message only when the chat is the configured group and the sender is in `TELEGRAM_ALLOWED_USER_IDS`.
- Apply the same chat rules to button presses, with the chat of the message that holds the button.
- `handle_read_reaction` must check that the reaction comes from the destination chat, because message IDs repeat between chats.
- Look up topics, set reactions, and post status messages with the chat ID, not the sender ID. `handle_update` uses the sender ID for all of these.
- In group mode, don't forward private chat messages to MAX.
- For `/history` and `/reread`: in a contact topic, act on that MAX chat. In the **Bot commands** topic or the private chat, act on all chats in the group.
- For **Sign out** with message deletion, delete the topics in the group.
- Register the history commands for the group with `setMyCommands`.

### Switching between private chat and group

Telegram message IDs are unique only inside one chat, but the `links_tg` and `receipts_inbound` tables are keyed by message ID alone. Stale rows cause wrong reply targets. They also make a history load skip messages that the group doesn't have.

1. Save the destination in the `meta` table.
2. When the destination changes at startup, clear message links, inbound receipts, pending read marks, and the chat map.

Keep the MAX session and the `seen` cursors. The old topics in the private chat stay in Telegram.

The stored topics of an earlier destination also remain. If you switch back to that destination, run **Reload history**, because **Load history** can write duplicates into the old topics.

### Delete the old private chat topics

In group mode, add a `/cleanup` command that deletes the topics the bridge created in the private chat:

- The command works only in the private chat and only when `TELEGRAM_GROUP_ID` is set. Without a group ID, the bridge ignores it, because the private chat topics are in use.
- Register it with `setMyCommands` for the private chat, and add a **Delete old topics** button to the private panel. Show both only while stored topics exist for that user.
- Before it deletes, the bridge asks for confirmation with **Yes** and **No**, as **Sign out** does. Telegram can't restore a deleted topic.
- It deletes each stored topic with the `{user_id}:` key prefix, and then removes those rows from `topics`. Deleting a topic also deletes its messages.
- It doesn't change message links, receipts, or the group.

`wipe_bot_chat` already deletes topics by key prefix. Move that loop into a function, and call it from both places.

Limit: the bridge clears message links when the destination changes, so `/cleanup` can't delete bot messages that are outside topics. Delete those by hand.

### Rate limit

Telegram limits a bot to [20 messages per minute in a group](https://core.telegram.org/bots/faq#my-bot-is-hitting-limits-how-do-i-avoid-this). A history load of 1,000 messages takes at least 50 minutes.

**Load history** and **Reload history** work as they do now, with all messages:

- **Load history** writes only what isn't loaded yet.
- **Reload history** deletes the topics and writes everything again, so it always takes the full time.

The current code blocks during a history run:

- `run_history` returns only after it sends everything that it can. Until then, the bridge reads no MAX messages and sends none of your replies.
- Each send waits out a rate limit in place, up to two times, before it fails.

In a group, this blocks the bridge for the whole load. Change the history run in group mode as follows:

1. The history run reads the MAX history, queues the messages in the outbox, and returns. It doesn't send them, and it doesn't open the topics. `load_all_history` currently opens every topic first, and each topic also sends and pins a contact photo. With 100 contacts, that blocks the bridge for at least 5 minutes.
2. The outbox creates a topic when it sends the first message for that chat, as `send_in_topic` already does. For contacts with no messages, the history run queues a "create topic" item.
3. The main loop already sends due messages on each pass, but `flush_outbox` sends everything that is due before it returns. Give it a message budget for each call, so that the loop reads MAX and Telegram between calls.
4. Pace history at one message every 3 seconds, which matches the group limit. Live messages don't wait for the pace.
5. In group mode, a send doesn't wait in place for a rate limit. It returns the error, and the outbox pauses all lanes, because all lanes share the group limit.
6. The outbox sends live messages before history messages of other chats. It currently sends the oldest message first. A live message in a chat that is still loading waits for that chat's history.
7. The bridge posts the "history loaded" status after the queued history is sent, not when the history run returns.

Topic and message deletion during **Reload history** still blocks. Deletion uses batches of 100 messages, so it takes much less time than the sends.

The outbox is in memory. If the bridge restarts during a load, run **Load history** again to write the remaining messages.

If this change is too large for the first version, the alternative is to accept the block and document it.

## Settings

### Bridge

`Config` in `crates/max-bridge/src/main.rs` is the settings model. Add a `group: Option<i64>` field:

- `Config::load` reads `TELEGRAM_GROUP_ID` from the environment first, and then from `var/bridge.env`, as it does for `MODE`.
- An empty value means no group.
- A new `parse_group_id` rejects a value that isn't a number or isn't negative. Group IDs are negative.
- If a group is set and `MODE` isn't `Thread`, `Config::load` returns an error.

At startup in group mode, check the group with `getChat` and `getChatMember`. If topics are off, or the bot lacks **Manage topics**, **Delete messages**, or **Pin messages**, send an alert to the private chat that names what is missing.

Add the variable to the configuration tables in `README.md` and `README.ru.md`.

### WinRunner

WinRunner is a separate repository at `C:\W\win-runner`. It stores settings as key and value pairs for each slot, so the storage and the bus need no changes. Change these files:

- `win_runner_ui/lib/status/settings_dialog.dart`: add `_FieldDef('TELEGRAM_GROUP_ID', placeholder: '-1001234567890')` to slot `0` in `forSlot`, after `MODE`. Don't mark it `numeric`, because the stepper control doesn't suit an ID.
- `win_runner_ui/lib/host/host_demo.dart`: add the key to the bridge demo values.
- `rust/winrunner_core/src/runtime_env.rs`: remove unset keys from the env file.

The last change is required. When you clear a field in the settings dialog, WinRunner removes the key from its own store, but `merge_env_file` only replaces and adds lines. The `TELEGRAM_GROUP_ID` line stays in `var/bridge.env`, the bridge reads it as a fallback, and group mode stays on. Pass the unset keys to `sync_env_file`, and delete their lines. `sync_env_file` returns early when the value list is empty, so it must still run when only unset keys remain.

Add a test in `runtime_env.rs` that an unset key is removed from the file and that other lines stay.

Not checked: whether the settings dialog warns when the group ID is set and `MODE` is `Chat`. The bridge reports this error at startup, so a warning in the dialog is optional.

## Telegram setup

Add these steps to `README.md` and `README.ru.md`:

1. Create a private group with only yourself in it.
2. Turn on **Topics**, and select **List**.
3. Add the bot as an admin with **Manage topics**, **Delete messages**, and **Pin messages**. Keep **Remain anonymous** off for yourself.
4. Send a message in the group. The bridge logs the group ID.
5. Set `TELEGRAM_GROUP_ID` in the WinRunner settings dialog or in `var/bridge.env`, and restart the bridge.

Get the ID after you turn on topics, because converting a basic group to a supergroup changes the ID.

## Implementation order

1. Add `chat` to `TgMessage`, and ignore every chat that isn't the private chat. Log group IDs from allowed users.
2. Parse `TELEGRAM_GROUP_ID`, add `destinations()`, and add the startup check. Route outgoing messages and history loads to the destination.
3. Handle incoming group messages, commands, buttons, and reactions. Turn off stray topic deletion and the send without a topic.
4. Add the **Bot commands** topic and the group panel.
5. Reset stored links when the destination changes, and add the `/cleanup` command.
6. Make the history run queue its messages, and apply the rate limit handling.
7. Update both README files.
8. In the WinRunner repository, add the settings field and remove unset keys from the env file.

## Tests

- The configuration rejects a group ID in `Chat` mode, a value that isn't a number, and a positive value.
- Without a group ID, destinations equal the allowed user IDs.
- Messages from another group, or from a sender who isn't allowed, are ignored.
- A topic reply in the group reaches the correct MAX chat.
- A destination change clears links and keeps `seen`.
- A rate limit error pauses every lane in group mode.
- In group mode, a live message goes before queued history of another chat.
- In group mode, a history command in an unknown topic doesn't delete the topic.
- In group mode, a failed topic send keeps the message in the outbox.
- Messages in the **General** topic and the **Bot commands** topic don't go to MAX.
- In group mode, a history run returns with its messages still queued.
- `/cleanup` is ignored without a group ID and in the group.
- `/cleanup` removes only the sender's private chat topics and keeps the group topics.
- Without a group ID, a message or history command from a group is ignored.
- The group panel has no mini app button in any state.
- `flush_outbox` stops at its message budget.
- In group mode, a history run opens no topics.

Then test by hand in a real group:

- Text, reply, photo, voice message, document, and the 👀 reaction.
- `/history` and `/reread`, in a contact topic and in the **Bot commands** topic.
- The group panel buttons, including **Sign out** with **Yes** and **No**.
- `/cleanup` in the private chat.
- A live message during a history load.
- A bridge restart during a history load, followed by **Load history**.

## Not verified

- Telegram documents `message_thread_id` for forum groups but says nothing about its value in the General topic. Check it in a real group.
- Telegram doesn't document the admin right that `setMessageReaction` needs. The admin role is expected to be enough.
- Whether the bot receives the "pinned a message" service message for its own pins.
- Whether one message every 3 seconds avoids rate limit errors in practice. Telegram documents the limit but not how it counts media.
- The `/setup` and `/logout` commands accept the `@botname` suffix. Check that typing them in the group doesn't change the session unexpectedly.
