# R3 Discord Communication Plane

This document specifies Requirements `R3-F1` through `R3-F14` for the outbound Discord Gateway v10 bridge enabling bidirectional task direction, `GUILD_FORUM` thread tracking, rate-limit coalescing, screenshot delivery, and security controls.

## R3-F1 to R3-F5: Discord Gateway v10 & GUILD_FORUM Thread Topology

The control bridge runs an outbound WebSocket client (`wss://gateway.discord.gg/?v=10&encoding=json`) discovered via `GET /gateway/bot` (`R3-F1`) [1](https://discord.com/developers/docs/events/gateway). It processes `Opcode 10 Hello` jittered heartbeats (`Opcode 1 Heartbeat`, `Opcode 11 Heartbeat ACK`) and halts immediately without blind reconnect loops on fatal close codes `4004` (auth failed), `4013` (invalid intent), and `4014` (disallowed privileged intent) [2](https://discord.com/developers/docs/topics/opcodes-and-status-codes). Privileged intents (`R3-F2`) combine `GUILDS | GUILD_MESSAGES | GUILD_MESSAGE_REACTIONS | MESSAGE_CONTENT` (`1<<15`), requiring the Developer Portal toggle so message `content` is non-empty. Session continuity (`R3-F3`) uses `Opcode 6 Resume` (`session_id`, `seq`), scales via `shards` at `>= 2,500` guilds using `max_concurrency` stagger, and respects the `120` sends / `60s` per-shard Gateway send limit [1](https://discord.com/developers/docs/events/gateway).

**Gateway Bot vs HTTP Interactions (`R3-F4`)**: We select an outbound Gateway Bot over HTTP-only Interactions because Gateway WSS operates behind NAT/firewalls without exposing a public HTTPS endpoint and natively receives `MESSAGE_CREATE`, `MESSAGE_REACTION_ADD`, and `THREAD_*` events required for conversational steering [3](https://discord.com/developers/docs/interactions/receiving-and-responding).

Each task maps 1:1 to a `GUILD_FORUM` (`type: 15`) post (`R3-F5`) titled `[<task_id>] <short_title>` (`1-100` chars, matching `IC-4`), configured with `<= 20` `available_tags`, `<= 5` `applied_tags` (`queued`, `spec`, `running`, `verifying`, `pr-open`, `blocked`, `done`), `auto_archive_duration`, and active thread pruning to stay well below the `~1,000` active guild thread cap (distinct from the `500` channel limit) [4](https://discord.com/developers/docs/topics/threads).

```mermaid
sequenceDiagram
    autonumber
    actor User as Discord User
    participant GW as Discord Gateway v10
    participant Bot as Discord Bridge Bot
    participant Bus as Redis Streams
    participant Sandbox as Task Container

    User->>GW: Slash /task or thread reply
    GW->>Bot: INTERACTION_CREATE
    Bot-->>GW: Callback Type 5 ACK (<3s)
    Bot->>Bus: XADD discord:inbound:task_id
    Bus->>Sandbox: Execute TDD + Playwright screenshot
    Sandbox-->>Bot: PNG <=20 MiB in /workspace/.artifacts/screenshots
    Bot->>GW: PATCH @original multipart/form-data (files[0])
```

## R3-F6 to R3-F11: Interactions, Thread Ingestion & Rate-Limit Coalescing

Human direction (`R3-F6`) uses five guild-scoped slash commands (`/task`, `/steer`, `/approve`, `/abort`, `/status`, within Discord's `100` command / `25` options-choices limits) [5](https://discord.com/developers/docs/interactions/application-commands). Every interaction (`R3-F7`) acknowledges within `< 3s` via Callback Type `5` (`DEFERRED_CHANNEL_MESSAGE_WITH_SOURCE`) or Type `6` (`DEFERRED_MESSAGE_UPDATE`), edits `@original` or sends followups during the `15 min` interaction token window, and seamlessly falls back to Bot `POST /channels/{thread_id}/messages` once `15 min` expires [3](https://discord.com/developers/docs/interactions/receiving-and-responding). Rich controls (`R3-F8`) use Buttons (`Type 2`), Selects (`Types 3/5-8`), Modals (`Type 9`), and `IS_COMPONENTS_V2` (`1<<15`, max `40` components, `4000` `TextDisplay` chars, enforcing V2 immutability and no legacy `content`/`embeds`). Conversational followups (`R3-F9`) filter `MESSAGE_CREATE` by active task thread ID with `!author.bot` and map `MESSAGE_REACTION_ADD` shortcuts onto `discord:inbound:<task_id>`.

Outbound publishing (`R3-F10`, `R3-F11`) consumes `discord:outbound:<task_id>`, enforces the global `50 req/s` ceiling, parses `X-RateLimit-Bucket`, `X-RateLimit-Remaining`, and `X-RateLimit-Reset-After` headers dynamically, coalesces status edits (`>= 1500ms`), and protects against the `10,000 / 10 min` invalid-request Cloudflare IP ban [6](https://discord.com/developers/docs/topics/rate-limits). Payloads enforce `2000` (`content`), `4096` (embed `description`), `6000` (total embed), and `4000` (`TextDisplay`) character caps, automatically truncating overflow into `.diff` or `.log` file attachments [7](https://discord.com/developers/docs/resources/message).

## R3-F12 to R3-F14: Screenshot Upload, Container Bridge & Security

Visual proofs captured inside containers (`/workspace/.artifacts/screenshots/<step>.png` via Playwright, `Xvfb`, or `freeze`/`asciinema`+`agg`) are resized/compressed if needed to stay `<= 20 MiB` (`R3-F13`, `IC-2`, `IC-4`) and uploaded via `multipart/form-data` (`payload_json` + `files[0..9]`) using `attachment://<filename>` inline references (`R3-F12`) [8](https://discord.com/developers/docs/reference) [9](https://playwright.dev/docs/docker). While boosted guilds raise caps to `50 MiB`/`100 MiB`, the bridge strictly targets Discord's `20 MiB` default upload limit and retains existing `attachments` metadata during v10 message edits [8](https://discord.com/developers/docs/reference).

Security (`R3-F14`) enforces guild/user/role RBAC allowlisting, injects `"allowed_mentions": {"parse": []}` on every LLM-generated payload to prevent `@everyone`/`@here` abuse, strips control tokens from untrusted Discord input before forwarding to `swarm`, and vaults bot tokens strictly outside container images and logs [7](https://discord.com/developers/docs/resources/message).

```json
{
  "content": "Task task_20261205_a1b2c3 stage-1 screenshot",
  "allowed_mentions": {"parse": []}
}
```

## Cited Sources

- [1] Discord Gateway v10 Events: https://discord.com/developers/docs/events/gateway
- [2] Discord Gateway Opcodes & Close Codes: https://discord.com/developers/docs/topics/opcodes-and-status-codes
- [3] Discord Receiving & Responding to Interactions: https://discord.com/developers/docs/interactions/receiving-and-responding
- [4] Discord Threads Documentation: https://discord.com/developers/docs/topics/threads
- [5] Discord Application Commands: https://discord.com/developers/docs/interactions/application-commands
- [6] Discord Rate Limits: https://discord.com/developers/docs/topics/rate-limits
- [7] Discord Message Resource: https://discord.com/developers/docs/resources/message
- [8] Discord API Reference (Uploading Files / 20 MiB): https://discord.com/developers/docs/reference
- [9] Playwright Docker Guide: https://playwright.dev/docs/docker
