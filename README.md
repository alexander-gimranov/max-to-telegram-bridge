[Русский](README.ru.md)

# MAX to Telegram bridge

The bridge copies messages between a MAX account and a Telegram bot. It runs on your computer. The sign-in page stays on that computer.

## Requirements

- Rust and Cargo, on the stable channel
- A Telegram bot token
- The Telegram user id of each person who can use the bot
- The WinRunner sources next to this repository, at `../win-runner`. The bridge builds against `win-runner/rust/winrunner_bus`, so the bus settings always match the WinRunner host.

## Build

Bot labels and the sign-in page use one language, chosen when you build. Set `LANGUAGE` to `en` or `ru`. The build stops when `LANGUAGE` is missing or has another value.

PowerShell:

```powershell
$env:LANGUAGE = "en"
cargo build -p max-bridge --release
```

bash:

```bash
LANGUAGE=ru cargo build -p max-bridge --release
```

The program file is `target/release/max-bridge`. On Windows it is `target\release\max-bridge.exe`.

`LANGUAGE=en` selects English labels. `LANGUAGE=ru` selects Russian labels. This covers bot buttons, command descriptions, status text, and the sign-in page. Log lines stay in English.

Set the same value before `cargo test`. After you change `LANGUAGE`, Cargo rebuilds the bridge.

## Configuration

Before you start the program, create `var/bridge.env`. Git ignores `var/`. Do not publish that directory. It holds the MAX session.

```
TELEGRAM_BOT_TOKEN=123456:replace-me
TELEGRAM_ALLOWED_USER_IDS=123456789
MODE=Thread
```

The bridge reads these variables from the environment or from `var/bridge.env`. When both are set, the environment value is used.

| Variable | Required | Description |
| --- | --- | --- |
| `TELEGRAM_BOT_TOKEN` | Yes | Token from BotFather. |
| `TELEGRAM_ALLOWED_USER_IDS` | Yes | Comma-separated Telegram user ids that can use the bot. |
| `MODE` | No | `Chat` or `Thread`. The default is `Chat`. |
| `TELEGRAM_GROUP_ID` | No | ID of a forum group that receives the MAX chats, such as `-1001234567890`. Requires `MODE=Thread`. |

Optional path variables: `MAX_VAR`, `MAX_ENV_PATH`, `MAX_SESSION_PATH`, `MAX_MAP_PATH`, `MAX_LINKS_PATH`, `MAX_RECEIPTS_PATH`, `MAX_TOPICS_PATH`, `MAX_OFFSET_PATH`, `MAX_SEEN_PATH`.

## Logs

By default the bridge writes under `var/` next to the executable (or under `MAX_VAR` when set). On a clean start, after the single-instance lock is taken, the bridge rotates the previous run into `*.prev` files unless `BRIDGE_LOG_TRUNCATE=1` is set.

| File | Content |
| --- | --- |
| `var/bridge.log` | Operator lines (`bridge: listening`, MAX session, reconnect, catch-up). Also copied to stderr with flush after each line when WinRunner or `Start-Process` redirects stderr. |
| `var/errors.log` | Telegram and MAX failures with a UTC timestamp (not every operational line). A network error or 5xx response from `getUpdates` appears only after 3 failures in a row. |
| `var/bridge.log.prev`, `var/errors.log.prev` | Previous run after rotation. |

Optional: `BRIDGE_LOG_FILE` overrides the operator log path. `MAX_VAR` sets the directory for `bridge.log`, `errors.log`, session data, and locks when paths are not set individually.

When WinRunner starts the bridge, it sets `WINRUNNER_BUS=iceoryx2` and `WINRUNNER_SLOT=max-bridge`. The bridge then mirrors operator lines, errors, gauges, and flow events to the host over iceoryx2 pub/sub as UTF-8 NDJSON without changing file or stderr logging. Optional `WINRUNNER_WAIT_CONFIG=1` or the `--wait-config` flag blocks startup until the host sends a `config_snapshot`. Without `WINRUNNER_BUS`, manual runs behave as before (files and stderr only).

After you rebuild against a changed `winrunner_bus`, stop WinRunner and the bridge, and then run `win-runner\scripts\clear-iceoryx2.ps1` once. Old iceoryx2 services keep their old settings until you clear them.

## Sign in

1. Start the program.
2. Open the bot in Telegram.
3. Select the mini app button: **Set up** when MAX is not signed in, or **Add contact** when the session is live. You can also send `/setup`.
4. Enter the phone number, then the code from the MAX call.
5. When MAX asks for a cloud password, enter it.

The mini app runs on this computer at `https://127.0.0.1:5002/app`. Without a live MAX session it shows sign-in; with a live session it shows add-contact. A browser fallback for sign-in stays at `http://127.0.0.1:5001`. The labels in this section match `LANGUAGE=en`.

PowerShell:

```powershell
$env:LANGUAGE = "en"
cargo run -p max-bridge --release
```

bash:

```bash
LANGUAGE=ru cargo run -p max-bridge --release
```

`cargo run` passes `LANGUAGE` to the compiler. A binary you already built keeps the language from that build.

## Modes

`Chat` copies every MAX chat into one Telegram chat. The contact name is placed above the message.

`Thread` creates a Telegram topic for each MAX chat. Replies stay in that topic. History commands work only in this mode.

In `Thread` mode the bot keeps a mini app button at all times: **Set up** without a live MAX session, **Add contact** when the session is live. After MAX is connected it also shows:

- **Load history** (`/history`) writes chats that are not loaded yet.
- **Reload history** (`/reread`) deletes the topics and loads them again. The reloaded messages arrive without a sound.
- **Sign out** (`/logout`) drops the MAX session, then asks whether to delete the loaded messages.

The MAX favorites chat is copied under the label **Favorites** or **Избранное**, matching `LANGUAGE`. Live messages that you send from another MAX client are copied only in that chat. A history load includes your own messages and starts them with **you** or **ты**.

When both services provide the file, photos, voice messages, and videos are copied in both directions.

## Group mode

By default, the chat topics are tabs in your private chat with the bot. In group mode, they're a list in your own Telegram group.

To set up group mode:

1. Create a private Telegram group with only you in it.
2. In the group settings, turn on **Topics**, and then select the **List** layout.
3. Add the bot as an admin with the **Manage topics**, **Delete messages**, and **Pin messages** rights. Keep **Remain anonymous** turned off for yourself.
4. Start the bridge without `TELEGRAM_GROUP_ID`, send a message in the group, and copy the group ID from `var/bridge.log`. Get the ID after you turn on topics, because that change can give the group another ID.
5. Set `TELEGRAM_GROUP_ID` in the WinRunner settings or in `var/bridge.env`, and then restart the bridge.

In group mode:

- The **Bot commands** topic has a pinned panel with the history and sign-out buttons. It also receives history status and error messages. Messages that you send there don't go to MAX.
- To sign in or add a contact, use the private chat with the bot. Telegram doesn't allow mini app buttons in groups.
- Only messages from the group go to MAX.
- Everyone in the group can read your MAX messages. Only users in `TELEGRAM_ALLOWED_USER_IDS` can send through the bot.
- History loads at about one message a second. The bridge sends it to your private chat with the bot first, silently, and then copies it into the topics in batches of up to 100 messages. The copies in the private chat disappear after each batch. A reply to a message that is already in a topic goes straight to the group, which allows about 20 messages a minute. The bridge creates the topics first, and posts each contact's photo as the first message in its topic. New messages go ahead of the history of other chats.
- To delete the topics that are left in the private chat, send `/cleanup` there or select **Delete old topics**.

When you set, change, or remove `TELEGRAM_GROUP_ID`, the bridge clears its links between Telegram and MAX messages. The MAX session stays. To copy old messages to the new place, select **Reload history**.

## Message status

Telegram bots cannot show native delivery ticks. The bridge uses reactions on your outbound messages:

- ⚡ — MAX accepted the message (`sent`)
- 👍 — delivered to the peer (`arrived`)
- 👀 — the peer read it in MAX (`read`)

On an inbound message from MAX, add the 👀 reaction in Telegram to mark that message read in MAX. The bridge does not mark MAX messages read automatically when it forwards them.

A history load adds ⚡ or 👀 to your own messages, including copies from earlier loads. The bridge can't read past deliveries from MAX, so a loaded message can't show 👍 unless the bridge saved that status before. Messages in saved messages get no status. In group mode, only the last 10 messages of each topic get a status, and the bridge adds it after all queued history is in the topics.

After a MAX reconnect, the bridge refreshes pending outbound statuses from chat read watermarks and retries any queued mark-read actions.

Optional path: `MAX_RECEIPTS_PATH` (default `var/receipts.json`).

## Project layout

- `crates/max-client` is the MAX client.
- `crates/max-bridge` is the Telegram bot and the sign-in page.

## License

Non-commercial use is allowed. You can change the source code only in this repository, by opening a pull request. The English text is in [LICENSE](LICENSE). The Russian text is in [LICENSE.ru.md](LICENSE.ru.md).
