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
- **Reload history** (`/reread`) deletes the topics and loads them again.
- **Sign out** (`/logout`) drops the MAX session, then asks whether to delete the loaded messages.

The MAX favorites chat is copied under the label **Favorites** or **Избранное**, matching `LANGUAGE`. Live messages that you send from another MAX client are copied only in that chat. A history load includes your own messages and starts them with **you** or **ты**.

When both services provide the file, photos, voice messages, and videos are copied in both directions.

## Message status

Telegram bots cannot show native delivery ticks. The bridge uses reactions on your outbound messages:

- ⚡ — MAX accepted the message (`sent`)
- 👍 — delivered to the peer (`arrived`)
- 👀 — the peer read it in MAX (`read`)

On an inbound message from MAX, add the 👀 reaction in Telegram to mark that message read in MAX. The bridge does not mark MAX messages read automatically when it forwards them.

A history load adds ⚡ or 👀 to your own messages, including copies from earlier loads. The bridge can't read past deliveries from MAX, so a loaded message can't show 👍 unless the bridge saved that status before. Messages in saved messages get no status.

After a MAX reconnect, the bridge refreshes pending outbound statuses from chat read watermarks and retries any queued mark-read actions.

Optional path: `MAX_RECEIPTS_PATH` (default `var/receipts.json`).

## Project layout

- `crates/max-client` is the MAX client.
- `crates/max-bridge` is the Telegram bot and the sign-in page.

## License

Non-commercial use is allowed. You can change the source code only in this repository, by opening a pull request. The English text is in [LICENSE](LICENSE). The Russian text is in [LICENSE.ru.md](LICENSE.ru.md).
