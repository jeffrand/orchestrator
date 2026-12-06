# Discord Control & Communication Plane (`M4`)

**Bottom line:** Remote human control runs over an outbound **Discord Gateway v10** WebSocket bridge (`R3-F1`–`R3-F14`, `R4-F16`, `R4-F17`), connecting per-project `GUILD_FORUM` / text channels to Redis Streams (`discord:inbound:<task_id>`, `discord:outbound:<task_id>`), Antigravity `--resume` Q&A, and `/workspace/.artifacts/screenshots/` (`<= 20 MiB`) ([`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md), [`SCOPE.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/sub_orch_m4/SCOPE.md)).

**Key tradeoffs & invariants:**
- **Outbound WSS Gateway v10 over HTTP webhooks:** Receives thread replies (`MESSAGE_CREATE`) and reactions (`MESSAGE_REACTION_ADD`) behind NAT without public ingress.
- **Live-edited Status Embed + `>= 1500ms` coalescer:** Prevents Discord rate-limit bans while keeping each task thread scannable with workflow status, `.diff` / PNG attachments, and `@mention` pings on `question` / `verdict` / `blocked`.

| Requirement ID | Feature Scope | Section |
|---|---|---|
| `R3-F1`, `R3-F2`, `R3-F3`, `R3-F4` | Transport architecture (Gateway Bot vs HTTP Endpoint), `GET /gateway/bot`, Hello/Heartbeat, Intents (`34305`), `Resume`, sharding, `4000..4014` close codes | [Section 1](#1-gateway-v10-transport--session-architecture-r3-f1r3-f4) |
| `R3-F5`, `IC-4` | `GUILD_FORUM` (`type: 15`) -> `PUBLIC_THREAD` (`type: 11`) thread-per-task topology, tags (`<=20`/`<=5`), `~1,000` active cap | [Section 2](#2-forum-thread-per-taskpr-topology-r3-f5-ic-4) |
| `R3-F6`, `R3-F7`, `R3-F8`, `R3-F9` | Bulk guild slash commands, `<3s` Type `4..9` ACKs, `15m` `@original` -> Bot channel fallback, Components V1/V2 & `Type 9` Modals, thread & reaction ingestion | [Section 3](#3-llm-direction-interaction-lifecycle-components--thread-ingestion-r3-f6r3-f9) |
| `R3-F10`, `R3-F11` | Redis `discord:outbound:<task_id>` consumer, header-driven rate limiter (`X-RateLimit-Reset-After`), `10k/10m` Cloudflare guard, `>=1500ms` coalescer, payload caps & `.diff`/`.log` fallback | [Section 4](#4-header-driven-rate-limit-coalescer--payload-budgeting-r3-f10-r3-f11) |
| `R3-F12`, `R3-F13`, `IC-2` | `multipart/form-data` (`files[0..9]`, `attachment://`, v10 `PATCH` retention, `20 MiB` cap), container capture (`Playwright`, `Xvfb`, `freeze`, `asciinema`+`agg`), host `O_NOFOLLOW` staging & `cwebp`/`ffmpeg` bridge | [Section 5](#5-screenshot-artifact-delivery--container-capture-bridge-r3-f12-r3-f13-ic-2) |
| `R3-F14`, `IC-4` | Guild/user/role RBAC, `"allowed_mentions": {"parse": []}`, untrusted input framing, human approval gates, secret vaulting | [Section 6](#6-security-rbac-mention-safety--prompt-injection-hygiene-r3-f14-ic-4) |
| `R4-F16`, `R4-F17`, `IC-5` | Four `IC-5`-validated Mermaid diagrams (`stateDiagram-v2`, `sequenceDiagram` x2, `flowchart`) | [Sections 1.4, 3.5, 3.6, 5.4](#14-diagram-1-gateway-v10-connection-heartbeat--resume-state-machine-r4-f17) |

---

## 1. Gateway v10 Transport & Session Architecture (`R3-F1`..`R3-F4`)

### 1.1 Transport Mode Comparison & Rationale: Gateway Bot vs. HTTP Interactions Endpoint (`R3-F4`)

Discord supports two mutually distinct ways to receive application interactions: an **Outbound Gateway Bot** over WebSocket (`wss://gateway.discord.gg/?v=10&encoding=json`) and an **HTTP Interactions Endpoint URL** receiving signed HTTP `POST` webhooks ([Discord Receiving & Responding](https://discord.com/developers/docs/interactions/receiving-and-responding), [Discord Gateway](https://discord.com/developers/docs/events/gateway)).

| Architectural Dimension | Outbound Gateway Bot (Selected) | HTTP Interactions Endpoint URL | Impact on Dev AI System |
|---|---|---|---|
| **Network Direction & NAT Traversal** | Outbound TLS WebSocket (`WSS`) initiated from host bridge behind NAT/firewall | Requires publicly routable `HTTPS` ingress URL with valid TLS certificate | Gateway Bot runs natively on a developer workstation or private host without exposing ports or running reverse tunnels ([Discord Gateway](https://discord.com/developers/docs/events/gateway)) |
| **Security Verification** | Authenticated via `Opcode 2 Identify` (raw bot token in `d.token`) over TLS | Must verify `X-Signature-Ed25519` + `X-Signature-Timestamp` + raw body on every `POST`, returning `401` on invalid probes and `{"type": 1}` `200 OK` on `PING` (`type: 1`) | Gateway Bot eliminates public webhook attack surface and periodic invalid-signature probe disabling ([Receiving & Responding](https://discord.com/developers/docs/interactions/receiving-and-responding)) |
| **Received Event Surface** | Full Gateway Dispatch stream: `INTERACTION_CREATE`, `MESSAGE_CREATE`, `MESSAGE_REACTION_ADD`, `THREAD_CREATE`, `THREAD_UPDATE`, `READY`, `GUILD_CREATE` | **Only** `INTERACTION_CREATE` (slash commands, buttons, selects, modals, autocomplete) | HTTP Endpoint mode is **blind** to human replies in `GUILD_FORUM` threads (`MESSAGE_CREATE`) and emoji gesture shortcuts (`MESSAGE_REACTION_ADD`), breaking `R3-F9` ([Receiving & Responding](https://discord.com/developers/docs/interactions/receiving-and-responding), [Gateway Events](https://discord.com/developers/docs/events/gateway-events)) |
| **Presence & Thread State Sync** | Receives live guild/thread lifecycle events (`THREAD_UPDATE`, `THREAD_DELETE`) | None; must poll REST to detect archived/locked threads | Gateway events keep the local `<task_id> <-> thread_id` routing cache warm without burning REST rate limits ([Gateway Events](https://discord.com/developers/docs/events/gateway-events)) |

**Engineering Decision**: The Discord Control Plane MUST run as an **Outbound Gateway v10 Bot** (`wss://gateway.discord.gg/?v=10&encoding=json`), keeping HTTP REST strictly for outbound responses (`POST /interactions/{id}/{token}/callback`, webhook followups, and `/channels/{thread.id}/messages`). An HTTP Interactions Endpoint cannot observe thread replies (`MESSAGE_CREATE`) or reaction acks (`MESSAGE_REACTION_ADD`) and forces public HTTPS exposure ([Receiving & Responding](https://discord.com/developers/docs/interactions/receiving-and-responding), [Discord Gateway](https://discord.com/developers/docs/events/gateway)).

---

### 1.2 Discovery, Handshake, Heartbeat & Intents (`R3-F1`, `R3-F2`)

#### Step 1: Gateway Discovery (`GET /api/v10/gateway/bot`)
Before opening a WebSocket, the host Discord bridge queries `GET /api/v10/gateway/bot` with `Authorization: Bot <TOKEN_FROM_VAULT>` ([Discord Gateway](https://discord.com/developers/docs/events/gateway)):

```json
{
  "url": "wss://gateway.discord.gg/",
  "shards": 1,
  "session_start_limit": {
    "total": 1000,
    "remaining": 999,
    "reset_after": 14400000,
    "max_concurrency": 1
  }
}
```

- **Connection URI**: Append `?v=10&encoding=json` to the returned `url` (e.g., `wss://gateway.discord.gg/?v=10&encoding=json`).
- **Critical Distinction**: `GET /api/v10/gateway/bot` does **not** return `resume_gateway_url`; that shard-specific URL arrives inside the `READY` dispatch payload and MUST be cached per session ([Discord Gateway](https://discord.com/developers/docs/events/gateway), [Gateway Events](https://discord.com/developers/docs/events/gateway-events)).
- **Quota Guard**: If `session_start_limit.remaining == 0`, the bridge MUST sleep for `session_start_limit.reset_after` ms before sending `Opcode 2 Identify` ([Discord Gateway](https://discord.com/developers/docs/events/gateway)).

#### Step 2: `Opcode 10 Hello`, Jittered `Opcode 1 Heartbeat` & `Opcode 11 ACK`
Immediately upon WebSocket connect, Discord transmits `Opcode 10 Hello` ([Discord Gateway](https://discord.com/developers/docs/events/gateway), [Opcodes & Status Codes](https://discord.com/developers/docs/topics/opcodes-and-status-codes)):

```json
{
  "op": 10,
  "d": {
    "heartbeat_interval": 41250
  }
}
```

1. **First Heartbeat Jitter**: Wait `heartbeat_interval * jitter` ms, where `jitter` is uniformly sampled in `[0, 1)`, before sending the initial `Opcode 1 Heartbeat`. This prevents thundering-herd spikes across shards or restarted bridges ([Discord Gateway](https://discord.com/developers/docs/events/gateway)).
2. **Steady-State Interval**: Subsequent `Opcode 1 Heartbeat` frames are emitted every `heartbeat_interval` ms carrying the latest Dispatch sequence number `s` (or `null` before the first `Opcode 0 Dispatch`):

```json
{
  "op": 1,
  "d": 251
}
```
3. **Zombie Connection Detection (`Opcode 11 Heartbeat ACK`)**: Each `Opcode 1` MUST be answered by `{"op": 11}` before the next heartbeat deadline. If no `Opcode 11` arrives before the next tick, the client MUST treat the socket as zombified, close with a non-1000/1001 code (preserving session state), reconnect to `resume_gateway_url`, and issue `Opcode 6 Resume`. Failing to send heartbeats causes Discord to close with `4009 Session timed out` ([Discord Gateway](https://discord.com/developers/docs/events/gateway), [Opcodes & Status Codes](https://discord.com/developers/docs/topics/opcodes-and-status-codes)).

#### Step 3: `Opcode 2 Identify`, Intents Bitmask (`34305`) & `READY`
After receiving `Opcode 10 Hello`, the bridge sends `Opcode 2 Identify` ([Discord Gateway](https://discord.com/developers/docs/events/gateway)):

| Intent Name | Bit Shift | Decimal Value | Privileged? | Purpose in M4 Control Plane |
|---|---|---|---|---|
| `GUILDS` | `1 << 0` | `1` | No | Guild metadata (`premium_tier`), `GUILD_FORUM` channel discovery, `THREAD_CREATE` / `THREAD_UPDATE` / `THREAD_DELETE` |
| `GUILD_MESSAGES` | `1 << 9` | `512` | No | `MESSAGE_CREATE` metadata in task forum threads |
| `GUILD_MESSAGE_REACTIONS` | `1 << 10` | `1024` | No | `MESSAGE_REACTION_ADD` gesture shortcuts (approve / abort / rerun) |
| `MESSAGE_CONTENT` | `1 << 15` | `32768` | **Yes** (Portal Toggle) | Non-empty `content`, `embeds`, `attachments`, and `components` in human thread replies without requiring `@Bot` mention |
| **Combined `intents` Bitmask** | `1 \| 512 \| 1024 \| 32768` | **`34305`** | — | Minimal least-privilege bitmask covering `R3-F2`, `R3-F5`, `R3-F9` |

```json
{
  "op": 2,
  "d": {
    "token": "<TOKEN_FROM_VAULT>",
    "intents": 34305,
    "properties": {
      "os": "darwin",
      "browser": "dev-ai-discord-bridge",
      "device": "dev-ai-discord-bridge"
    },
    "compress": false,
    "large_threshold": 50,
    "shard": [0, 1]
  }
}
```

> **Gateway vs. REST Token Format**: HTTP REST requests (such as `GET /api/v10/gateway/bot`) require the `Authorization: Bot <TOKEN_FROM_VAULT>` header scheme, whereas Gateway WebSocket `Opcode 2 Identify` and `Opcode 6 Resume` payloads MUST supply the **raw** bot token string in `d.token` **without** the `"Bot "` prefix ([Discord Gateway](https://discord.com/developers/docs/events/gateway)). Prefixing `"Bot "` in `d.token` causes close code `4004 Authentication failed`.

Discord responds with `Opcode 0 Dispatch` (`t: "READY"`), providing `v` (`10`), `user`, `guilds` (unavailable guild stubs populated asynchronously via `GUILD_CREATE`), `session_id`, **`resume_gateway_url`**, optional `shard`, and `application` (`{id, flags}`) ([Gateway Events](https://discord.com/developers/docs/events/gateway-events)). If `MESSAGE_CONTENT` (`1 << 15`) is not toggled on in the Discord Developer Portal (or approved for verified bots in `>= 100` guilds), `Identify` terminates with close code `4014 Disallowed intent(s)` ([Discord Gateway](https://discord.com/developers/docs/events/gateway), [Opcodes & Status Codes](https://discord.com/developers/docs/topics/opcodes-and-status-codes)).

---

### 1.3 Resume, Reconnect, Sharding, Send Limits & Close Code Policy (`R3-F3`)

#### Session Resumption (`Opcode 6 Resume`, `Opcode 7 Reconnect`, `Opcode 9 Invalid Session`)
- **`Opcode 6 Resume`**: On transient network drops or server-requested reconnects, the bridge opens a new WebSocket to the cached `READY.resume_gateway_url`, waits for `Opcode 10 Hello`, and sends `Opcode 6 Resume` ([Discord Gateway](https://discord.com/developers/docs/events/gateway)):

```json
{
  "op": 6,
  "d": {
    "token": "<TOKEN_FROM_VAULT>",
    "session_id": "<session_id_from_READY>",
    "seq": 1337
  }
}
```
  `Resume` does **not** consume `session_start_limit.remaining`; Discord replays missed events and emits `Opcode 0 Dispatch` (`t: "RESUMED"`) ([Discord Gateway](https://discord.com/developers/docs/events/gateway), [Gateway Events](https://discord.com/developers/docs/events/gateway-events)).
- **`Opcode 7 Reconnect` (`{"op": 7, "d": null}`)**: Discord requires the client to close the socket immediately, connect to `resume_gateway_url`, and send `Opcode 6 Resume` ([Discord Gateway](https://discord.com/developers/docs/events/gateway)).
- **`Opcode 9 Invalid Session` (`{"op": 9, "d": <bool>}`)**:
  - When `d: true`, the session may still be resumable: wait `1–5` seconds with jitter and re-attempt `Opcode 6 Resume` if a `session_id` is cached (otherwise clear state and send `Opcode 2 Identify`).
  - When `d: false`, the session is dead: discard cached `session_id`, `seq`, and `resume_gateway_url`, sleep `1–5` seconds with jitter, reconnect to the discovery `url` from `GET /gateway/bot`, and send a fresh `Opcode 2 Identify` ([Discord Gateway](https://discord.com/developers/docs/events/gateway)).

#### Complete Gateway Close Event Codes (`4000`–`4014`)
Every WebSocket close frame code in `4000..4014` maps to a strict deterministic action ([Opcodes & Status Codes](https://discord.com/developers/docs/topics/opcodes-and-status-codes)):

| Code | Meaning | `Reconnect?` | Bridge Policy & Recovery Action |
|---|---|---|---|
| `4000` | Unknown error | `true` | Exponential backoff (`1s..30s`); reconnect to `resume_gateway_url` and send `Opcode 6 Resume` |
| `4001` | Unknown opcode | `true` | Log malformed outbound opcode bug; reconnect and `Resume` |
| `4002` | Decode error | `true` | Log malformed JSON payload; reconnect and `Resume` |
| `4003` | Not authenticated | `true` | Do not emit frames prior to `Identify`; clear `session_id`/`seq`, reconnect to `url`, and send `Opcode 2 Identify` |
| `4004` | **Authentication failed** | **`false`** | **Fatal halt**: invalid bot token in secret vault; alert operator, zero retries |
| `4005` | Already authenticated | `true` | Ensure single `Identify` state transition per socket; reconnect and `Resume` |
| `4006` | *(Voice-only: Session no longer valid)* | N/A | Documented only for Voice Gateway (omitted from main Gateway table); never expected on control-plane WSS |
| `4007` | Invalid `seq` | `true` | Clear `session_id`/`seq`; reconnect to `url` and start fresh `Opcode 2 Identify` |
| `4008` | Rate limited | `true` | Exceeded `120` outbound WS events / `60s`; drain outbound WS queue, back off, reconnect & `Resume` |
| `4009` | Session timed out | `true` | Clear `session_id`/`seq`; reconnect to `url` and start fresh `Opcode 2 Identify` |
| `4010` | **Invalid shard** | **`false`** | **Fatal halt**: malformed `[shard_id, num_shards]`; fix config before restart |
| `4011` | **Sharding required** | **`false`** | **Fatal halt**: bot joined `>= 2,500` guilds unsharded; enable sharding per `GET /gateway/bot` |
| `4012` | **Invalid API version** | **`false`** | **Fatal halt**: fix `?v=10&encoding=json` URI parameter |
| `4013` | **Invalid intent(s)** | **`false`** | **Fatal halt**: fix `intents` bitmask calculation (`34305`) |
| `4014` | **Disallowed intent(s)** | **`false`** | **Fatal halt**: enable privileged `MESSAGE_CONTENT` (`1 << 15`) in Discord Developer Portal |

#### Sharding & Gateway Outbound Send Limits
- **Sharding Threshold**: Single-shard `[0, 1]` suffices for private/team workspaces, but sharding becomes **mandatory** at `>= 2,500` guilds (failing otherwise with `4011`) ([Discord Gateway](https://discord.com/developers/docs/events/gateway)).
- **Concurrent Identify Bucketing**: When running multiple shards (`num_shards = response.shards`), `Opcode 2 Identify` calls MUST be bucketed by `shard_id % max_concurrency` with at least `5 seconds` between buckets ([Discord Gateway](https://discord.com/developers/docs/events/gateway)).
- **Gateway Outbound Rate Limit**: Discord enforces a hard ceiling of **`120` Gateway send events per `60 seconds`** per connection (including `Opcode 1 Heartbeat`, presence updates, and chunk requests); exceeding it triggers `4008 Rate limited` and immediate disconnection ([Discord Gateway](https://discord.com/developers/docs/events/gateway)). The bridge reserves `5` slots/min exclusively for heartbeats and throttles all non-heartbeat WS sends via a token bucket at `<= 110` events / `60s`.

---

### 1.4 Diagram 1: Gateway v10 Connection, Heartbeat & Resume State Machine (`R4-F17`)

```mermaid
stateDiagram-v2
    [*] --> BootDiscovery
    state "GET /api/v10/gateway/bot" as BootDiscovery
    state "Await Opcode 10 Hello" as AwaitHello
    state "Send Opcode 2 Identify" as Identifying
    state "Active Session (READY / RESUMED)" as ActiveSession
    state "Wait Jitter + Heartbeat Loop" as HeartbeatLoop
    state "Reconnect to resume_gateway_url" as Reconnecting
    state "Send Opcode 6 Resume" as Resuming
    state "Wait 1-5s Jitter (op=9)" as InvalidSessionWait
    state "Fatal Halt (Alert Operator)" as FatalHalt

    BootDiscovery --> AwaitHello: "WSS wss#58;//gateway.discord.gg/?v=10&encoding=json"
    BootDiscovery --> FatalHalt: "401 Invalid Bot Token"

    AwaitHello --> Identifying: "op=10 Hello (no cached session_id) -> schedule jittered op=1"
    AwaitHello --> Resuming: "op=10 Hello (cached session_id + seq)"

    Identifying --> ActiveSession: "op=0 READY (cache session_id + resume_gateway_url)"
    Identifying --> BootDiscovery: "Close 4003/4007/4009 OR op=9 (d=false) -> clear session, wait 1-5s"
    Identifying --> InvalidSessionWait: "op=9 Invalid Session (d=true, cached session_id)"
    Identifying --> FatalHalt: "Close 4004 / 4010..4014 (reconnect=false)"

    ActiveSession --> HeartbeatLoop: "Send op=1 (d=seq) every heartbeat_interval"
    HeartbeatLoop --> ActiveSession: "op=11 Heartbeat ACK received"
    HeartbeatLoop --> Reconnecting: "Missing op=11 ACK (zombie socket)"

    ActiveSession --> Reconnecting: "op=7 Reconnect OR transient close (4000..4002, 4005, 4008)"
    ActiveSession --> BootDiscovery: "Close 4003/4007/4009 OR op=9 (d=false) -> clear session, wait 1-5s"
    ActiveSession --> InvalidSessionWait: "op=9 Invalid Session (d=true)"

    InvalidSessionWait --> Resuming: "Wait 1-5s jitter -> send op=6 Resume"
    Reconnecting --> AwaitHello: "Open WSS to resume_gateway_url"

    Resuming --> ActiveSession: "op=0 RESUMED (missed events replayed)"
    Resuming --> BootDiscovery: "Close 4003/4007/4009 OR op=9 (d=false) -> clear session, wait 1-5s"
    Resuming --> InvalidSessionWait: "op=9 Invalid Session (d=true) -> retry Resume after 1-5s"
    FatalHalt --> [*]
```

---

## 2. Forum Thread-per-Task/PR Topology (`R3-F5`, `IC-4`)

### 2.1 Channel & Thread Mapping (`IC-4`)

Rather than interleaving concurrent container tasks inside a flat text channel, the control plane dedicates a **`GUILD_FORUM` (`type: 15`)** channel (e.g., `#proj-<name>`) per project—with `#general` / `#ops` reserved for global cross-project status—where **each canonical task (`task_<YYYYMMDD>_<short_uuid>`) owns one isolated `PUBLIC_THREAD` (`type: 11`)** ([Channels Resource](https://discord.com/developers/docs/resources/channel), [`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md)).

- **Per-Project Channel Registry (`~/.config/orchestrator/projects.json`)**: Maps each `channel_id` 1:1 to `{ name, repo_root, channel_type, default_branch, container_image, feedback_mode }` so `/task` (with optional `runner: auto|claude|agy` and `mode: auto|single|experiment`), `/steer`, `/approve`, and `/kill` resolve the repository and `.worktrees/<task_id>/` automatically even inside sub-threads (`/project-add` creates `#proj-<name>`, writes `.gitignore`, and connects an existing repo or creates a private GitHub repo via `gh`).
- **Interactive Status Cards, Buttons & Modals**: Outbound `status` events edit a single Status Embed in place (`pending` → `in_progress` → `in_testing` → `re_integrating` → `in_review` / `waiting_for_input` → `done` / `killed` / `blocked`), attaching **`Approve & Merge`**, **`Steer / Revise`**, and **`Kill Hypothesis`** buttons (with Discord Type `9` Modals) when human judgment is needed. When `kind` is `question`, `verdict`, or `blocked`, the bot `@mentions` only the task owner (`allowed_mentions: {"parse": [], "users": [owner_id]}`), posts clarifying questions inline so plain thread replies resume via `--resume <session_id>`, and trips a 5-strike `403`/`404` dead-thread circuit breaker posting alerts to `#errors`.

- **Thread Title (`IC-4`)**: `[<task_id>] <short_title>`, strictly clamped to `1–100` characters (e.g., `[task_20261205_a1b2c3] Implement OAuth2 PKCE middleware`).
- **Forum Configuration (`GUILD_FORUM`, `type: 15`)**:
  - `available_tags`: Up to **`20` Forum Tag objects** per forum channel (`{id, name [0–20 chars], moderated, emoji_id, emoji_name}`) ([Channels Resource](https://discord.com/developers/docs/resources/channel)).
  - **Standard M4 Tag Set** (`IC-4`): `queued`, `spec`, `running`, `verifying`, `pr-open`, `blocked`, `done` (7 lifecycle tags, leaving headroom within the `20`-tag ceiling for stack/track labels such as `stage-1`, `track-api`, `local-gpu`).
  - `applied_tags`: Maximum **`5` tag snowflake IDs** per thread.
  - `REQUIRE_TAG` (`1 << 4` channel flag): When enabled on the forum channel, every `POST /channels/{channel.id}/threads` call MUST supply at least one valid tag ID in `applied_tags` (defaulting to the `queued` tag ID) or Discord rejects creation with `400` ([Channels Resource](https://discord.com/developers/docs/resources/channel)).
  - `default_sort_order`: `0` (`LATEST_ACTIVITY`) or `1` (`CREATION_DATE`).
  - `default_forum_layout`: `1` (`LIST_VIEW` for dense task monitoring) or `2` (`GALLERY_VIEW` for visual-heavy UI prototyping).
  - `auto_archive_duration`: `60`, `1440` (24h default), `4320` (3d), or `10080` (7d) minutes ([Channels Resource](https://discord.com/developers/docs/resources/channel)).
  - `rate_limit_per_user`: `0–21600` seconds (set `0` on task threads so operators can reply rapidly).

### 2.2 Thread Creation & Lifecycle Payloads (`POST` & `PATCH`)

#### Create Task Thread (`POST /channels/{channel.id}/threads`)
Requires `SEND_MESSAGES` (and valid `applied_tags` resolved from the runtime `tag_name -> snowflake` map in Section 2.4 if `REQUIRE_TAG` is set; the `131000000000000001`..`05` values below are illustrative) ([Channels Resource](https://discord.com/developers/docs/resources/channel)):

```json
{
  "name": "[task_20261205_a1b2c3] Implement OAuth2 PKCE middleware",
  "auto_archive_duration": 1440,
  "rate_limit_per_user": 0,
  "applied_tags": [
    "131000000000000001"
  ],
  "message": {
    "content": "Task `task_20261205_a1b2c3` queued in `.worktrees/task_20261205_a1b2c3/`.",
    "allowed_mentions": {
      "parse": []
    },
    "embeds": [],
    "components": []
  }
}
```

- **`Forum and Media Thread Message Params Object`**: The nested `message` object supports `content` (`<= 2,000` chars), `embeds` (`<= 10`), `allowed_mentions`, `components`, `sticker_ids` (`<= 3`), `attachments`, `flags` (`SUPPRESS_EMBEDS`, `SUPPRESS_NOTIFICATIONS`, `IS_COMPONENTS_V2`), and `files[n]` when sent via `multipart/form-data`. At least one of `content`, `embeds`, `sticker_ids`, `components`, or `files[n]` MUST be non-empty ([Channels Resource](https://discord.com/developers/docs/resources/channel)).

#### Update Thread Tags, Lock & Archive State (`PATCH /channels/{thread.id}`)
As the task transitions across `IC-1` states (`spec` -> `running` -> `verifying` -> `pr-open` -> `done` or `blocked`), the bridge updates `applied_tags` and archival state ([Channels Resource](https://discord.com/developers/docs/resources/channel)):

```json
{
  "applied_tags": [
    "131000000000000004",
    "131000000000000005"
  ],
  "archived": false,
  "locked": false,
  "auto_archive_duration": 4320
}
```

### 2.3 Guild Channel Exemption, `~1,000` Active Thread Cap & Archive Lifecycle

| Constraint | Exact Discord Limit | M4 Operational Policy |
|---|---|---|
| **Guild Channel Cap** | `500` channels per guild; **threads do NOT count toward the `500` channel limit** ([Threads Topic](https://discord.com/developers/docs/topics/threads)) | Hundreds of historical task threads can remain in the forum permanently as searchable audit records without exhausting guild channels |
| **Active Guild Thread Cap** | **`~1,000` active (unarchived) threads** across the entire guild; as a guild approaches capacity, Discord dynamically shortens auto-archive timers ([Threads Topic](https://discord.com/developers/docs/topics/threads)) | On `done` or `abort`, the bridge posts the final summary/PR links, sets `applied_tags` to `["<done_tag_id>"]`, and immediately `PATCH`es `{"archived": true, "locked": false}` so completed tasks never consume the `~1,000` active slot budget |
| **Locked Thread Modification** | Unarchiving or editing a `locked: true` thread requires `MANAGE_THREADS` permission ([Channels Resource](https://discord.com/developers/docs/resources/channel)) | Keep normal `done` threads `locked: false` so human follow-up replies auto-unarchive and reopen steering; set `locked: true` only on aborted/revoked tasks |

### 2.4 Persistent Routing Cache, Startup Rehydration & Dynamic Tag Resolution (`IC-1`, `IC-4`)

- **Redis Persistence Schema (`IC-1`, `IC-4`)**:
  - **Forward Task State (`HSET discord:task:<task_id>`)**:
    - `thread_id`: Discord `PUBLIC_THREAD` snowflake (`"131..."`).
    - `status_msg_id`: Snowflake of the living status card in `thread_id` (for `PATCH /channels/{thread.id}/messages/{message.id}`).
    - `attachment_ids`: JSON array of up to `10` retained attachment descriptors (`[{"id":"132...","filename":"ui-step-04.png"}]`) used for Discord v10 `PATCH` retention ([Message Resource](https://discord.com/developers/docs/resources/message)).
    - `webhook_token_expired`: `"0"` or `"1"` (set to `"1"` immediately after `/task start`'s one-time `@original` thread-link update, or at `t + 14m30s` for in-thread interactions).
  - **Reverse Thread Routing (`HSET discord:threads <thread_id> <task_id>`)**:
    - Maps incoming `MESSAGE_CREATE`, `MESSAGE_REACTION_ADD`, and `THREAD_UPDATE` `channel_id`/`id` back to `<task_id>` in `O(1)`.
    - **Archive Retention Rule**: Do **not** delete `discord:threads <thread_id>` when a `done` task is archived (`{"archived": true, "locked": false}`). Because Discord automatically unarchives an unlocked thread upon a human reply ([Channels Resource](https://discord.com/developers/docs/resources/channel)), retaining the Redis mapping allows follow-up operator steering weeks later to continue publishing to `discord:inbound:<task_id>`. Only evict/mark closed on `THREAD_DELETE` or `locked: true` abort.
- **Startup Rehydration Sequence (`GUILD_CREATE`, `THREAD_LIST_SYNC`, `GET /guilds/{guild.id}/threads/active`)**:
  1. Load `HGETALL discord:threads` and active `discord:task:*` hashes from Redis before processing Gateway dispatches.
  2. On `GUILD_CREATE` (`d.threads[]`) and `THREAD_LIST_SYNC` (`d.threads[]`, emitted when channel visibility syncs) ([Gateway Events](https://discord.com/developers/docs/events/gateway-events)), filter threads where `parent_id == FORUM_CHANNEL_ID`.
  3. On cold-start or post-reconnect verification, reconcile via `GET /guilds/{guild.id}/threads/active` ([Guild Resource](https://discord.com/developers/docs/resources/guild), [Threads Topic](https://discord.com/developers/docs/topics/threads)). For any active forum thread absent from `discord:threads`, parse the canonical `IC-4` title prefix `^\[(task_\d{8}_[a-z0-9]+)\]` ([`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md)) to backfill `HSET discord:threads <thread_id> <task_id>` and `HSET discord:task:<task_id> thread_id <thread_id>` (querying `GET /channels/{thread.id}/messages?limit=10` if `status_msg_id` is missing).
- **Dynamic Forum `available_tags` Resolution**:
  - Never hardcode tag snowflakes in runtime configuration (the `131000000000000001`..`05` values in Section 2.2 are illustrative). At startup (`GUILD_CREATE` `d.channels[]` or `GET /channels/{forum_id}`) and on `CHANNEL_UPDATE` ([Gateway Events](https://discord.com/developers/docs/events/gateway-events), [Channels Resource](https://discord.com/developers/docs/resources/channel)), read `available_tags` (`<= 20`) and persist `HSET discord:forum_tags:<forum_id> <tag_name_lower> <tag_snowflake>` for the canonical `IC-4` tags (`queued`, `spec`, `running`, `verifying`, `pr-open`, `blocked`, `done`). If `REQUIRE_TAG` (`1 << 4`) is set and a canonical tag is absent, create missing tags via `PATCH /channels/{forum_id}` (within the `20`-tag ceiling) or fall back to `available_tags[0].id` before `POST /channels/{forum_id}/threads`.

```redis
HSET discord:task:task_20261205_a1b2c3 thread_id 131000000000000999 status_msg_id 131000000000001001 attachment_ids "[]" webhook_token_expired 1
HSET discord:threads 131000000000000999 task_20261205_a1b2c3
HSET discord:forum_tags:130000000000000010 queued 131000000000000001 spec 131000000000000002 running 131000000000000003 verifying 131000000000000004 pr-open 131000000000000005 blocked 131000000000000006 done 131000000000000007
```

---

## 3. LLM Direction, Interaction Lifecycle, Components & Thread Ingestion (`R3-F6`..`R3-F9`)

### 3.1 Slash Commands for LLM Direction (`R3-F6`)

Five guild-scoped `CHAT_INPUT` (`type: 1`) commands expose task lifecycle controls over `discord:inbound:<task_id>` ([Application Commands](https://discord.com/developers/docs/interactions/application-commands), [`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md)):

| Command | Options & Autocomplete | Purpose & `IC-1` Routing |
|---|---|---|
| `/task` (`start`) | `prompt` (req), `model_profile` (`agy-dual` / `swarm-auto` / `local-gpu`), `tdd_strict` (bool) | Creates `[<task_id>] <short_title>` `GUILD_FORUM` thread and enqueues initial `directive` to `discord:inbound:<task_id>` |
| `/steer` | `task_id` (req, `autocomplete: true`), `instruction` (req) | Injects framed human course-correction `directive` into running `swarm`/Antigravity track |
| `/approve` | `task_id` (req, `autocomplete: true`), `stage` (int, optional) | Unblocks gated PR creation, stacked restack, or destructive action after RBAC check |
| `/abort` | `task_id` (req, `autocomplete: true`), `keep_worktree` (bool) | Halts task container, transitions thread to `done`/`locked: true`, and optionally prunes `.worktrees/<task_id>/` |
| `/status` | `task_id` (opt, `autocomplete: true`) | Returns live task state, `swarm-headroom` quota snapshot, and latest Playwright/terminal screenshot |

#### Registration Strategy: Bulk Guild Overwrite (`PUT`)
On startup (when a SHA-256 hash of the command manifest changes), the bridge executes `PUT /applications/{application.id}/guilds/{guild.id}/commands` ([Application Commands](https://discord.com/developers/docs/interactions/application-commands)):
- **Immediate Sync**: Guild-scoped commands propagate **instantly**, whereas global `PUT /applications/{application.id}/commands` can take up to **1 hour** to propagate.
- **Daily Create Quota Avoidance**: Discord enforces a limit of **`200` command creates per day per guild**; bulk `PUT` overwrites do not count toward the daily creation quota and atomically delete stale commands omitted from the array ([Application Commands](https://discord.com/developers/docs/interactions/application-commands)).
- **Hard Schema Caps**: Max **`100` global + `100` per-guild** commands; max **`25` options** per command/subcommand; max **`25` `choices`** (1–100 chars) OR `autocomplete: true` (**mutually exclusive** — setting both returns `400`, autocomplete returns max **`25`** results); combined command `name + description + value + options + choices` length MUST NOT exceed **`8,000` characters** (error `50035` `APPLICATION_COMMAND_TOO_LARGE`) ([Application Commands](https://discord.com/developers/docs/interactions/application-commands), [Opcodes & Status Codes](https://discord.com/developers/docs/topics/opcodes-and-status-codes)).
- **Scoping & Permissions**: Guild-scoped commands are automatically restricted to the target guild. If global registration is ever enabled, omit the **deprecated** `dm_permission` field and instead set `"integration_types": [0]` (`GUILD_INSTALL`) and `"contexts": [0]` (`GUILD`, excluding `1` `BOT_DM` and `2` `PRIVATE_CHANNEL`). Server-side RBAC uses `"default_member_permissions": "32"` (`MANAGE_GUILD`) or `"0"` (admin-only until overridden in Server Settings -> Integrations) ([Application Commands](https://discord.com/developers/docs/interactions/application-commands)).

#### Complete Bulk Guild Command Manifest (`PUT /applications/{application.id}/guilds/{guild.id}/commands`)

```json
[
  {
    "name": "task",
    "type": 1,
    "description": "Start or inspect containerized AI engineering tasks",
    "default_member_permissions": "32",
    "options": [
      {
        "type": 1,
        "name": "start",
        "description": "Start a new containerized task and create its forum thread",
        "options": [
          {
            "type": 3,
            "name": "prompt",
            "description": "Task specification or engineering directive",
            "required": true
          },
          {
            "type": 3,
            "name": "model_profile",
            "description": "Model routing profile for Antigravity and swarm",
            "required": false,
            "choices": [
              { "name": "Antigravity Dual (Gemini 4 + Claude 5.5)", "value": "agy-dual" },
              { "name": "Swarm Multi-Vendor Auto", "value": "swarm-auto" },
              { "name": "Local GPU Spillover Only", "value": "local-gpu" }
            ]
          },
          {
            "type": 5,
            "name": "tdd_strict",
            "description": "Enforce Red-Green-Refactor and mutation gate",
            "required": false
          }
        ]
      }
    ]
  },
  {
    "name": "steer",
    "type": 1,
    "description": "Send a steering directive to a running task",
    "default_member_permissions": "32",
    "options": [
      {
        "type": 3,
        "name": "task_id",
        "description": "Target task ID (autocompleted from active tasks)",
        "required": true,
        "autocomplete": true
      },
      {
        "type": 3,
        "name": "instruction",
        "description": "New guidance or constraint for the active agent",
        "required": true
      }
    ]
  },
  {
    "name": "approve",
    "type": 1,
    "description": "Approve a gated step (PR creation, stack restack, deploy)",
    "default_member_permissions": "32",
    "options": [
      {
        "type": 3,
        "name": "task_id",
        "description": "Target task ID",
        "required": true,
        "autocomplete": true
      },
      {
        "type": 4,
        "name": "stage",
        "description": "Optional stacked-PR stage number",
        "required": false
      }
    ]
  },
  {
    "name": "abort",
    "type": 1,
    "description": "Abort a running task and tear down its isolated container",
    "default_member_permissions": "32",
    "options": [
      {
        "type": 3,
        "name": "task_id",
        "description": "Target task ID",
        "required": true,
        "autocomplete": true
      },
      {
        "type": 5,
        "name": "keep_worktree",
        "description": "Preserve git worktree on abort (default false)",
        "required": false
      }
    ]
  },
  {
    "name": "status",
    "type": 1,
    "description": "Show live status, headroom quota, and latest visual proof",
    "default_member_permissions": "32",
    "options": [
      {
        "type": 3,
        "name": "task_id",
        "description": "Target task ID (omit for all active tasks)",
        "required": false,
        "autocomplete": true
      }
    ]
  }
]
```

*(Command Option Types used above: `1=SUB_COMMAND`, `3=STRING`, `4=INTEGER`, `5=BOOLEAN`; additional v10 types `2=SUB_COMMAND_GROUP`, `6=USER`, `7=CHANNEL`, `8=ROLE`, `9=MENTIONABLE`, `10=NUMBER`, `11=ATTACHMENT` follow the same schema)* ([Application Commands](https://discord.com/developers/docs/interactions/application-commands)).

---

### 3.2 Interaction `<3s` ACK, Deferred Response & `15m` Webhook Lifecycle (`R3-F7`)

1. **`< 3 Seconds` Mandatory Initial Callback**: Every `INTERACTION_CREATE` event MUST receive `POST /interactions/{interaction.id}/{interaction.token}/callback` within **3 seconds** (returning `204 No Content`, or `200 OK` with the created Interaction Callback Resource Object when `?with_response=true` is appended) ([Receiving & Responding](https://discord.com/developers/docs/interactions/receiving-and-responding)). Missing the 3s window—or allowing two bot processes to race on the same interaction—invalidates the token with **`10062 Unknown interaction`** and shows *"The application did not respond"* to the user ([Opcodes & Status Codes](https://discord.com/developers/docs/topics/opcodes-and-status-codes)).
2. **Callback Types `4..9`**:
   - **`Type 4` (`CHANNEL_MESSAGE_WITH_SOURCE`)**: Immediate message reply (used only for fast synchronous validations/rejections).
   - **`Type 5` (`DEFERRED_CHANNEL_MESSAGE_WITH_SOURCE`)**: Immediate `<3s` ACK displaying *"Bot is thinking..."* for slash commands before thread creation or Redis enqueue:

```json
{
  "type": 5,
  "data": {
    "flags": 64
  }
}
```

     *(Keep `"flags": 64` [`EPHEMERAL`] for `/task start` in an operator text channel so the channel stays clean while the new `GUILD_FORUM` thread receives public updates; omit `"flags": 64` when running `/status` inside a task thread if the status card should remain visible to all operators in that thread.)*
   - **`Type 6` (`DEFERRED_MESSAGE_UPDATE`)**: Immediate silent `<3s` ACK for Button/Select interactions on an existing card inside `{thread_id}`, allowing subsequent `PATCH @original` (or Bot REST `PATCH /channels/{thread.id}/messages/{message.id}`) edits on that message.
   - **`Type 7` (`UPDATE_MESSAGE`)**: Immediate in-place component/card mutation without posting a new message.
   - **`Type 8` (`APPLICATION_COMMAND_AUTOCOMPLETE_RESULT`)**: Returns up to `25` matching `task_id` choices within `<3s`:

```json
{
  "type": 8,
  "data": {
    "choices": [
      {
        "name": "task_20261205_a1b2c3 — Implement OAuth2 PKCE middleware",
        "value": "task_20261205_a1b2c3"
      }
    ]
  }
}
```
   - **`Type 9` (`MODAL`)**: Opens a popup form (Section 3.3); MUST NOT be sent in response to `MODAL_SUBMIT` or `APPLICATION_COMMAND_AUTOCOMPLETE` ([Receiving & Responding](https://discord.com/developers/docs/interactions/receiving-and-responding), [Using Message Components](https://discord.com/developers/docs/components/using-message-components)).
3. **`15-Minute` Webhook Window & Deterministic `/task start` vs. In-Thread Split**:
   - After initial ACK, `interaction.token` remains valid for **15 minutes** for `PATCH /webhooks/{application.id}/{interaction.token}/messages/@original` and `POST /webhooks/{application.id}/{interaction.token}` (followup messages) ([Receiving & Responding](https://discord.com/developers/docs/interactions/receiving-and-responding)). Using an expired token (`> 15m`) fails with **`50027 Invalid Webhook Token`** ([Opcodes & Status Codes](https://discord.com/developers/docs/topics/opcodes-and-status-codes)).
   - **Flow A — `/task start` (Invoked from Operator Channel -> New `GUILD_FORUM` Thread)**: Because Discord `GUILD_FORUM` feeds do not expose a top-level slash-command input bar, `/task start` is invoked from an operator text channel (e.g., `#ai-ops`), meaning `@original` lives in the invoking channel—not in the newly created thread. Immediately after `POST /channels/{forum.id}/threads` returns `201 Created` (`{id: thread_id, ...}`), the bridge calls `PATCH /webhooks/{application.id}/{interaction.token}/messages/@original` **once** with a concise link (`"Task \`<task_id>\` created: <#<thread_id>>"`), retires that `interaction.token`, persists `HSET discord:task:<task_id> thread_id <thread_id> webhook_token_expired 1` and `HSET discord:threads <thread_id> <task_id>` in Redis (Section 2.4), and immediately streams **all** live status cards, diffs, and screenshots (`t >= 0`) directly into `{thread_id}` via Bot REST `POST /channels/{thread.id}/messages` and coalesced `PATCH /channels/{thread.id}/messages/{message.id}` (`IC-4`).
   - **Flow B — In-Thread Interactions (`/status` & `Type 6` Button/Select Updates inside `{thread_id}`)**: When an interaction originates on or inside an active `{thread_id}` (and is non-ephemeral), `@original` resides inside `{thread_id}` itself. The bridge may edit `@original` via `PATCH /webhooks/{application.id}/{interaction.token}/messages/@original` for `t <= 14m30s`, and at **`t + 14m30s`** persists `HSET discord:task:<task_id> webhook_token_expired 1` in Redis (Section 2.4) to cut over remaining edits and followups to Bot REST `PATCH /channels/{thread.id}/messages/{message.id}` / `POST /channels/{thread.id}/messages` (`IC-4`). *(Ephemeral messages with `flags: 64` cannot be edited via Bot REST `PATCH /channels/...`, so persistent task dashboards MUST always be Bot-owned messages inside `{thread_id}`.)*

---

### 3.3 Interactive Components V1/V2 & Modern `Type 9` Modals (`R3-F8`)

#### Components V1 (`ActionRow`, `Button`, `String Select`, `Entity Selects`)
Used inside standard messages or embedded inside V2 containers ([Components Reference](https://discord.com/developers/docs/components/reference)):
- **`ActionRow` (`type: 1`)**: Max `5` per V1 message; holds up to **`5` Buttons (`type: 2`)** OR **`1` Select Menu (`type: 3` or `5–8`)** (never mixed in the same row).
- **`Button` (`type: 2`)**: Styles `1` Primary (blurple), `2` Secondary (grey), `3` Success (green), `4` Danger (red) require `custom_id` (`1–100` chars); style `5` Link requires `url` (no `custom_id`); style `6` Premium requires `sku_id` (no `custom_id`/`label`/`url`/`emoji`). Button `label` `<= 80` chars.
- **`String Select` (`type: 3`)**: `custom_id` `1–100` chars, `options` `1–25` (`label`/`value`/`description` each `<= 100` chars), `placeholder` `<= 150` chars, `min_values` `0–25`, `max_values` `1–25`.
- **`Auto-Populated Entity Selects` (`types: 5–8`)**: `User Select` (`type: 5`), `Role Select` (`type: 6`), `Mentionable Select` (`type: 7`, users and roles), and `Channel Select` (`type: 8`, optional `channel_types` filter). Each uses `custom_id` (`1–100` chars) and `min_values`/`max_values` (`0–25` / `1–25`), requires no static `options` array, and populates `interaction.data.resolved` (useful for `/approve` reviewer or target-channel selection) ([Components Reference](https://discord.com/developers/docs/components/reference)).

#### Components V2 (`flags: 32768` / `1 << 15` `IS_COMPONENTS_V2`)
For rich task dashboards combining markdown status, inline Playwright thumbnails, `.diff` file downloads, and action buttons in one card, the bridge sets `flags: 32768` (`IS_COMPONENTS_V2`) ([Components Reference](https://discord.com/developers/docs/components/reference), [Using Message Components](https://discord.com/developers/docs/components/using-message-components)):
- **Hard V2 Constraints**:
  1. **Immutability**: Once `IS_COMPONENTS_V2` (`32768`) is set on a message, it **cannot be removed** in future `PATCH` edits.
  2. **Legacy Field Prohibition**: `content`, `embeds`, `polls`, and `stickers` are disabled and rejected (`400 Bad Request`) whenever `IS_COMPONENTS_V2` is active.
  3. **Budget & Tree Caps**: Max **`40` total components** across the entire message tree; max **`4,000` combined UTF-8 characters** across all `TextDisplay` (`type: 10`) components.
  4. **Component Types & Nesting**:
     - `Container` (`type: 17`): Top-level card with `accent_color` and `spoiler`; permits child types `1` (`ActionRow`), `9` (`Section`), `10` (`TextDisplay`), `12` (`MediaGallery`), `13` (`File`), `14` (`Separator`). **Nested `Container` (`17`) is forbidden (`400`)**.
     - `Section` (`type: 9`): Holds `1–3` `TextDisplay` (`10`) items plus `1` `accessory` (`Button` `2` or `Thumbnail` `11`).
     - `Thumbnail` (`type: 11`): Valid only as `Section.accessory` (`media: {url}`, `description`, `spoiler`).
     - `MediaGallery` (`type: 12`): `1–10` `{media: {url}, description, spoiler}` items.
     - `File` (`type: 13`): `file: {url: "attachment://<name>"}` for `.diff` / `.log` downloads.
     - `Separator` (`type: 14`): `{divider: bool, spacing: 1 | 2}`.

```json
{
  "flags": 32768,
  "allowed_mentions": { "parse": [] },
  "attachments": [
    { "id": 0, "filename": "cli-pytest.png", "description": "Compact pytest summary thumbnail (freeze)" },
    { "id": 1, "filename": "ui-step-04.png", "description": "Playwright viewport after Stage 2" },
    { "id": 2, "filename": "stage-2.diff", "description": "Git unified diff for track-api" }
  ],
  "components": [
    {
      "type": 17,
      "accent_color": 5793266,
      "components": [
        {
          "type": 9,
          "components": [
            { "type": 10, "content": "## `task_20261205_a1b2c3` — Verifying Stage 2/3" },
            { "type": 10, "content": "**Seat**: `agy-dual` (`gemini-4-neon` + `claude-opus-5-5`)\n**Tests**: `42 passed`, mutation `91%`" }
          ],
          "accessory": {
            "type": 11,
            "media": { "url": "attachment://cli-pytest.png" },
            "description": "Compact pytest summary thumbnail (freeze)"
          }
        },
        { "type": 14, "divider": true, "spacing": 1 },
        {
          "type": 12,
          "items": [
            {
              "media": { "url": "attachment://ui-step-04.png" },
              "description": "Checkout flow screenshot (1280x800)"
            }
          ]
        },
        {
          "type": 13,
          "file": { "url": "attachment://stage-2.diff" }
        },
        {
          "type": 1,
          "components": [
            { "type": 2, "style": 3, "label": "Approve Stage 2", "custom_id": "approve:task_20261205_a1b2c3:2" },
            { "type": 2, "style": 1, "label": "Steer (Modal)", "custom_id": "steer_modal:task_20261205_a1b2c3" },
            { "type": 2, "style": 4, "label": "Abort Task", "custom_id": "abort:task_20261205_a1b2c3" }
          ]
        }
      ]
    }
  ]
}
```

#### Modern `Type 9` Modal (`Label` `type: 18` + `String Select` `type: 3` + `Text Input` `type: 4`)
Clicking *"Steer (Modal)"* (`custom_id: "steer_modal:task_20261205_a1b2c3"`) triggers a `Type 9` Modal (`title` `<= 45` chars, `custom_id` `1–100` chars, max `5` top-level components). In Discord API v10, **`ActionRow` (`type: 1`) inside modals is deprecated**; modal inputs MUST be wrapped in **`Label` (`type: 18`)** (`label` `<= 45` chars, optional `description` `<= 100` chars) wrapping `String Select` (`type: 3`) or `Text Input` (`type: 4`, `style: 1` Short / `2` Paragraph, `max_length` up to `4,000`), optionally paired with `TextDisplay` (`type: 10`) ([Components Reference](https://discord.com/developers/docs/components/reference), [Using Message Components](https://discord.com/developers/docs/components/using-message-components)):

```json
{
  "type": 9,
  "data": {
    "custom_id": "steer_form:task_20261205_a1b2c3",
    "title": "Steer Task task_20261205_a1b2c3",
    "components": [
      {
        "type": 18,
        "label": "Target Track",
        "component": {
          "type": 3,
          "custom_id": "target_track",
          "placeholder": "Select affected track...",
          "min_values": 1,
          "max_values": 1,
          "options": [
            { "label": "track-api", "value": "track-api", "description": "Backend API worktree" },
            { "label": "track-ui", "value": "track-ui", "description": "Frontend UI worktree" }
          ]
        }
      },
      {
        "type": 18,
        "label": "Steering Directive",
        "description": "Injected with untrusted input framing into redis stream",
        "component": {
          "type": 4,
          "custom_id": "directive_text",
          "style": 2,
          "min_length": 5,
          "max_length": 2000,
          "placeholder": "Describe the course correction or constraint...",
          "required": true
        }
      }
    ]
  }
}
```

---

### 3.4 Thread Reply Ingestion, Reaction Shortcuts & `IC-1` Inbound Envelope (`R3-F9`)

1. **`MESSAGE_CREATE` Filtering Pipeline**:
   Every Gateway `MESSAGE_CREATE` event passes four deterministic gates before reaching Redis ([Gateway Events](https://discord.com/developers/docs/events/gateway-events)):
   - **Channel Gate**: `event.channel_id` resolves via `HGET discord:threads <channel_id>` (persisted across restarts and unlocked `done` thread auto-unarchival per Sections 2.3–2.4; unrelated channels dropped).
   - **Self-Loop Gate**: `event.author.bot !== true` (and `event.webhook_id == null`). Without this check, the bot's own status cards would re-enter LLM context.
   - **RBAC Gate**: `event.guild_id`, `event.author.id`, and `event.member.roles` pass Section 6 allowlists.
   - **Context Extraction**: Requires `MESSAGE_CONTENT` (`32768`) so `event.content` arrives populated without `@mention`. If `event.message_reference` / `event.referenced_message` is present (e.g., replying directly to a specific verifier question or screenshot card), its `message_id` and quoted snippet are attached to the directive metadata.

2. **`MESSAGE_REACTION_ADD` Gesture Shortcuts**:
   Requires `GUILD_MESSAGE_REACTIONS` (`1024`) ([Gateway Events](https://discord.com/developers/docs/events/gateway-events)). The bridge enforces `event.user_id !== bot_user_id` (preventing self-trigger loops when the bot pre-seeds `✅`/`🛑`/`🔄` reactions on gate cards), checks `channel_id`, `user_id`, `member.roles`, and `emoji` (`emoji.id == null` for Unicode, `emoji.name` for glyph), and verifies bot-authored target ownership via `(event.message_author_id == bot_user_id) || (event.message_id in bot_message_ids)`—maintaining a Redis-backed `bot_message_ids` set/status-card cache because `message_author_id` is an optional field in `MESSAGE_REACTION_ADD` payloads ([Gateway Events](https://discord.com/developers/docs/events/gateway-events)):
   - `✅`: Emits an `IC-1` approval directive for the stage bound to `message_id` (equivalent to `/approve` after RBAC verification).
   - `🛑`: Emits a `pause_and_confirm_abort` directive (posts an ephemeral/thread confirmation button rather than destroying a worktree on a single misclick).
   - `🔄`: Emits a `rerun_verification` directive (re-triggers TDD + Playwright visual verification in the container).

3. **Normalized `IC-1` Inbound Envelope (`XADD discord:inbound:<task_id>`)**:
   All validated inputs (slash commands, buttons/selects, `MODAL_SUBMIT`, `MESSAGE_CREATE`, `MESSAGE_REACTION_ADD`) are normalized to the exact `IC-1` JSON schema ([`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md)):

```json
{
  "event_id": "evt_9d3a1f02",
  "task_id": "task_20261205_a1b2c3",
  "track": "track-api",
  "source": "discord",
  "kind": "directive",
  "actor": {
    "type": "human",
    "id": "987654321098765432"
  },
  "payload": {
    "summary": "Thread reply steering on stage 2 token validator",
    "details_path": ".worktrees/task_20261205_a1b2c3/.discord/inbound/evt_9d3a1f02.txt",
    "artifacts": [],
    "sha": "4b9c81d"
  },
  "timestamp_utc": "2026-12-05T01:42:10Z"
}
```

---

### 3.5 Diagram 2: `/task start` Thread Handoff vs. In-Thread `15m` `@original` -> Bot REST Cutover (`R4-F16`)

```mermaid
sequenceDiagram
    autonumber
    actor Operator as "Operator (Discord)"
    participant GW as "Discord Gateway v10 & REST"
    participant Bridge as "Discord Control Bridge"
    participant Redis as "Redis Streams (IC-1)"
    participant Coord as "Host Coordinator / Swarm"

    rect rgb(240, 248, 255)
        Note over Operator,Coord: "Flow A#58; /task start (Operator Channel -> Immediate GUILD_FORUM Thread Stream)"
        Operator->>GW: "/task start prompt#58; ... (in operator channel)"
        GW->>Bridge: "op=0 INTERACTION_CREATE (id, token)"
        Bridge->>Bridge: "RBAC check (guild_id, user.id, member.roles)"
        Bridge->>GW: "POST /interactions/{id}/{token}/callback (type#58; 5, flags#58; 64, <3s)"
        GW-->>Operator: "Shows ephemeral thinking... in invoking channel"

        Bridge->>GW: "POST /channels/{forum_id}/threads ([task_id] short_title)"
        GW-->>Bridge: "201 Created (thread_id, starter message_id)"
        Bridge->>GW: "PATCH /webhooks/{app}/{token}/messages/@original (Task created#58; link to thread_id)"
        Note over Bridge,GW: "Retire /task start interaction.token after single @original link"
        Bridge->>Redis: "XADD discord#58;inbound#58;{task_id} (kind#58; directive)"
        Coord->>Redis: "XREADGROUP -> launch worktree + container"

        loop "t >= 0 (stream all task status & screenshots directly to thread_id)"
            Coord->>Redis: "XADD discord#58;outbound#58;{task_id} (status / verdict / artifact)"
            Bridge->>Redis: "XREADGROUP + coalesce >=1500ms + honor X-RateLimit-Reset-After"
            Bridge->>GW: "POST/PATCH /channels/{thread_id}/messages (allowed_mentions#58; parse=[])"
            GW-->>Operator: "Forum thread status card & screenshots updated"
        end
    end

    rect rgb(248, 245, 255)
        Note over Operator,Coord: "Flow B#58; In-Thread Interaction (/status or Button Type 6 inside thread_id)"
        Operator->>GW: "Runs /status or clicks Button inside {thread_id}"
        GW->>Bridge: "op=0 INTERACTION_CREATE (id, token, channel_id=thread_id)"
        Bridge->>GW: "POST /callback (type#58; 5 public OR type#58; 6 DEFERRED_MESSAGE_UPDATE, <3s)"
        alt "t <= 14m30s (within 15m webhook token window)"
            Bridge->>GW: "PATCH /webhooks/{app}/{token}/messages/@original"
            GW-->>Operator: "In-thread card updated via interaction token"
        else "t > 14m30s (retire token before 50027 expiry)"
            Bridge->>GW: "PATCH/POST /channels/{thread_id}/messages/{message_id}"
            GW-->>Operator: "In-thread card updated via Bot REST"
        end
    end
```

---

### 3.6 Diagram 3: Thread Reply, Reaction Gesture & `Type 9` Modal Steering (`R4-F16`)

```mermaid
sequenceDiagram
    autonumber
    actor Operator as "Operator (Discord)"
    participant GW as "Discord Gateway v10 & REST"
    participant Bridge as "Discord Control Bridge"
    participant Sec as "RBAC & Input Framing"
    participant Redis as "Redis discord:inbound:{task_id}"
    participant Exec as "Antigravity / Swarm / Container"

    alt "Thread Reply Steering (MESSAGE_CREATE)"
        Operator->>GW: "Replies inside [task_id] forum thread"
        GW->>Bridge: "op=0 MESSAGE_CREATE (content via MESSAGE_CONTENT)"
        Bridge->>Sec: "Verify thread_id in active map AND !author.bot AND RBAC"
    else "Reaction Gesture Shortcut (MESSAGE_REACTION_ADD)"
        Operator->>GW: "Clicks ✅ or 🔄 on status card"
        GW->>Bridge: "op=0 MESSAGE_REACTION_ADD (emoji, message_id)"
        Bridge->>Sec: "Verify user_id != bot AND (msg_author==bot OR cached) AND RBAC"
    else "Button -> Type 9 Modal Steering"
        Operator->>GW: "Clicks Steer (Modal) button"
        GW->>Bridge: "op=0 INTERACTION_CREATE (MESSAGE_COMPONENT)"
        Bridge->>GW: "POST /callback (type#58; 9 Modal w/ Label type#58; 18, <3s)"
        Operator->>GW: "Submits target_track + directive_text"
        GW->>Bridge: "op=0 INTERACTION_CREATE (MODAL_SUBMIT)"
        Bridge->>GW: "POST /callback (type#58; 5 Ephemeral ACK, <3s)"
        Bridge->>Sec: "Validate modal fields & RBAC"
    end

    Sec->>Sec: "Wrap payload in <discord_user_input> delimiter"
    Sec->>Redis: "XADD discord:inbound:{task_id} (IC-1 JSON envelope)"
    Exec->>Redis: "XREADGROUP + XACK -> apply steering in track worktree"
```

---

## 4. Header-Driven Rate-Limit Coalescer & Payload Budgeting (`R3-F10`, `R3-F11`)

### 4.1 Reliable `discord:outbound:<task_id>` Consumer (`XREADGROUP` / `XACK` / `XAUTOCLAIM`)

The host Coordinator, `swarm`, and Antigravity hooks publish all outbound updates as `IC-1` envelopes to `discord:outbound:<task_id>` ([`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md)). The Discord bridge runs a persistent Redis consumer group (`group: "discord-bridge"`):
1. **Ordered Consumption**: `XREADGROUP GROUP discord-bridge bridge-1 COUNT 32 BLOCK 500 STREAMS discord:outbound:<task_id> >`.
2. **Crash Recovery**: Every 15 seconds, run `XAUTOCLAIM discord:outbound:<task_id> discord-bridge bridge-1 30000 0-0 COUNT 16` to reclaim unacknowledged messages left pending after a bridge restart.
3. **Commit After Delivery**: `XACK` is issued **only after** the Discord REST `POST`/`PATCH` returns `2xx` (or the message is cleanly folded into a coalesced batch that returned `2xx`, respecting [Rate Limits](https://discord.com/developers/docs/topics/rate-limits)).

### 4.2 Header-Driven Rate Limiter & Cloudflare IP Ban Prevention (`R3-F10`)

Discord enforces **dynamic per-route buckets**, a **`50 requests/second` global bot limit** (Interaction endpoints exempt), and a **`10,000` invalid requests (`401`, `403`, and `429` excluding `429`s with `X-RateLimit-Scope: shared`) per `10 minutes` per IP** threshold that triggers an automatic temporary **Cloudflare IP ban** ([Rate Limits](https://discord.com/developers/docs/topics/rate-limits)).

The outbound REST client implements a strict header-driven scheduler:
- **Route Bucket Keying**: Map `(HTTP method, major_route_params)` (where major params are `channel_id`, `guild_id`, `webhook_id/token`) to the server-returned `X-RateLimit-Bucket` ID.
- **Clock-Skew-Safe Pacing**: Read `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and **`X-RateLimit-Reset-After`** (relative float seconds) rather than `X-RateLimit-Reset` (absolute Unix epoch float), eliminating premature retries caused by local NTP clock skew ([Rate Limits](https://discord.com/developers/docs/topics/rate-limits)). When `X-RateLimit-Remaining == 0`, suspend that bucket until `monotonic_now() + X-RateLimit-Reset-After + 0.05s`.
- **Global Pacer (`<= 45 req/s`)**: A host-wide token bucket capped at `45 req/s` provides headroom beneath Discord's `50 req/s` global ceiling ([Rate Limits](https://discord.com/developers/docs/topics/rate-limits)).
- **`429` Handling & Scope Branching**: On HTTP `429 Too Many Requests`, inspect `Retry-After` (header + JSON `retry_after`), `X-RateLimit-Global`, and `X-RateLimit-Scope` (`"user"` | `"global"` | `"shared"`):

```json
{
  "message": "You are being rate limited.",
  "retry_after": 1.25,
  "global": false
}
```
  - `"global"` (`X-RateLimit-Global: true`): Pause **all** non-interaction bot REST calls for `retry_after`.
  - `"user"`: Pause only the specific `X-RateLimit-Bucket`.
  - `"shared"` (e.g., high-traffic forum/channel): Pause that specific route for `retry_after` without penalizing unrelated tasks; per Discord policy, `429`s carrying `X-RateLimit-Scope: shared` do **not** increment the `10,000 / 10 min` invalid-request ban counter ([Rate Limits](https://discord.com/developers/docs/topics/rate-limits)).
- **Cloudflare `10k/10m` Ban Circuit Breaker**: Maintain a sliding 10-minute counter of `401`, `403`, and non-`shared` `429` responses (excluding `X-RateLimit-Scope: shared`). If the count exceeds `1,000` in 10 minutes (10% of the `10,000` ban threshold), the bridge trips an emergency circuit breaker, halting non-critical `status` edits and raising an alert before Cloudflare bans the host IP ([Rate Limits](https://discord.com/developers/docs/topics/rate-limits)).

### 4.3 `>= 1500ms` Edit Coalescer & Exact Payload Budgeting (`R3-F10`, `R3-F11`)

#### Coalescer Algorithm (`>= 1500ms` Debounce)
Streaming LLM token updates or rapid pytest test ticks can emit dozens of `status` events per second. Sending each as an immediate `PATCH /channels/{thread.id}/messages/{msg.id}` exhausts Discord's per-channel message-edit bucket (~5 edits / 5s) ([Rate Limits](https://discord.com/developers/docs/topics/rate-limits)). The coalescer enforces ([`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md)):
1. Buffer incoming `kind: "status"` events per `(task_id, target_message_id)` inside a **`1500ms` minimum debounce window** (extending adaptively if `X-RateLimit-Reset-After > 1.5s`).
2. Fold consecutive `status` summaries into the latest state snapshot (preserving any `verdict`, `blocked`, or `artifact` triggers as immediate flush markers, still respecting bucket reset timers).
3. Flush at most one `PATCH` per window, keeping edits smooth and well under per-channel limits.

#### Exact Discord Payload Limits & `.diff`/`.log` Attachment Fallback (`R3-F11`)

| Surface / Field | Hard Discord Cap | Auto-Truncation & Fallback Rule |
|---|---|---|
| **Standard `content`** | **`2,000` chars** (bots remain capped at 2,000) | Truncate at `1,850` chars + `"\n…(truncated; see attached .log)"` and attach full output as `output.log` ([Message Resource](https://discord.com/developers/docs/resources/message)) |
| **Embeds Count** | **`10` embeds** / message | Consolidate into 1 summary embed or 1 V2 `Container` ([Message Resource](https://discord.com/developers/docs/resources/message)) |
| **Embed `title` / `author.name`** | **`256` chars** each | Clamp with `…` at 253 chars ([Message Resource](https://discord.com/developers/docs/resources/message)) |
| **Embed `description`** | **`4,096` chars** | Truncate at `3,500` chars + attach `.diff` / `.log` ([Message Resource](https://discord.com/developers/docs/resources/message)) |
| **Embed `fields`** | **`25` fields** (`name <= 256`, `value <= 1,024`) | Cap at 10 fields; overflow routes to `.log` attachment ([Message Resource](https://discord.com/developers/docs/resources/message)) |
| **Embed `footer.text`** | **`2,048` chars** | Keep concise metadata (`<= 200` chars) ([Message Resource](https://discord.com/developers/docs/resources/message)) |
| **Combined Embed Total** | **`6,000` chars** across **all** embeds in one message | Sum `title + description + field.name + field.value + footer.text + author.name` across all embeds; if `> 5,800`, truncate and attach `.diff`/`.log` ([Message Resource](https://discord.com/developers/docs/resources/message)) |
| **Components V2 (`IS_COMPONENTS_V2`)** | **`40` components** max; **`4,000` chars** combined across all `TextDisplay` (`10`) | Sum UTF-8 chars of every `TextDisplay`; if `> 3,800`, summarize inline and attach full text via `File` (`type: 13`) `attachment://stage.diff` ([Components Reference](https://discord.com/developers/docs/components/reference)) |

---

## 5. Screenshot, Artifact Delivery & Container Capture Bridge (`R3-F12`, `R3-F13`, `IC-2`)

### 5.1 Discord `multipart/form-data`, `attachment://` & v10 `PATCH` Retention (`R3-F12`)

1. **Wire Format (`POST` & `PATCH`)**:
   - Body MUST be `multipart/form-data` containing part `payload_json` (`Content-Type: application/json`) plus binary parts `files[0]` .. `files[9]` (maximum **10 files** per message) with `Content-Disposition: form-data; name="files[n]"; filename="<exact_name>"` ([Discord Reference](https://discord.com/developers/docs/reference)).
   - **Boundary Header Rule**: The HTTP client (`aiohttp` / `httpx` / `fetch` `FormData`) MUST auto-generate the `Content-Type: multipart/form-data; boundary=...` header. Manually setting `Content-Type: multipart/form-data` omits the boundary and causes `400 Bad Request`.
2. **v10 `PATCH` Attachment Retention & Atomic `<= 10` V2 Component Sync**:
   - On `POST`: `payload_json.attachments` uses integer index IDs `0..9` matching `files[0..9]` with `filename` and `description` (alt text).
   - On **`PATCH`** (API v10): *"the `attachments` array must contain all attachments that should be present after edit, including retained and new attachments provided in the request body"* ([Message Resource](https://discord.com/developers/docs/resources/message)):
     - **Retain existing attachment**: Include `{"id": "<existing_snowflake_id>"}` in `payload_json.attachments`.
     - **Add new screenshot during edit**: Include `{"id": 0, "filename": "ui-step-05.png", "description": "..."}` alongside retained snowflake entries, and attach `files[0]`.
     - **Clear all attachments**: Pass `"attachments": []`.
   - **Atomic Bounded-Slice Rule (`<= 10`)**: Discord enforces a hard ceiling of **`10` attachments per message** (`files[0..9]` + retained snowflakes) and rejects (`400 Bad Request`) any `PATCH` where V2 `MediaGallery` (`12`), `Thumbnail` (`11`), or `File` (`13`) references an `"attachment://<name>"` omitted from `payload_json.attachments` ([Components Reference](https://discord.com/developers/docs/components/reference), [Message Resource](https://discord.com/developers/docs/resources/message)). The bridge stores the ordered active artifact list (`<= 10` items) in `discord:task:<task_id>.attachment_ids` (Section 2.4) and rebuilds `payload_json.attachments` and the V2 `MediaGallery.items` / `Thumbnail` / `File` components from the **same `<= 10` slice** on every `PATCH`:
     - Retained items emit `{"id": "<snowflake_id>"}` in `attachments[]` and keep `"attachment://<filename>"` in V2 components; new uploads emit `{"id": n, "filename": "<name>", "description": "..."}` + `files[n]` + `"attachment://<name>"`.
     - **Overflow Rotation (`> 10`)**: When appending a new screenshot or `.diff` would exceed `10` total attachments on `status_msg_id`, either evict the oldest item simultaneously from **both** `payload_json.attachments` and `MediaGallery.items`/`File`, or freeze the old message and `POST` a new status card (updating `discord:task:<task_id>.status_msg_id` and resetting `attachment_ids`).
3. **Inline `attachment://` Rendering (Legacy Embeds vs. Components V2)**:
   - Exact filename match (case- and extension-sensitive) between `files[n]` / `attachments[].filename` and `attachment://<filename>` ([Discord Reference](https://discord.com/developers/docs/reference)):
   - **Legacy Embed**: `"embeds": [{"image": {"url": "attachment://ui-step-04.png"}}]`.
   - **Components V2 (`flags: 32768`)**: Top-level attachments do NOT auto-render under `IS_COMPONENTS_V2`; they MUST be referenced via `UnfurledMediaItem` inside `MediaGallery` (`type: 12`), `Thumbnail` (`type: 11` as `Section` `type: 9` `accessory`), or `File` (`type: 13`) ([Components Reference](https://discord.com/developers/docs/components/reference)).
4. **Upload Size Caps (`20 MiB` Default as of September 3, 2026)**:
   - Per the **September 3, 2026** Discord Developer Change Log, the default per-file upload limit is **`20 MiB` (`20,971,520` bytes)** for bots, webhooks, and interaction responses ([Discord Change Log](https://discord.com/developers/docs/change-log)).
   - Guild boost tiers (`guild.premium_tier`) raise the effective server limit to **`50 MiB`** at `TIER_2` (`2`) and **`100 MiB`** at `TIER_3` (`3`) (`0` `NONE` and `1` `TIER_1` remain `20 MiB`) ([Guild Resource](https://discord.com/developers/docs/resources/guild)). Because bot accounts have no Nitro, the bridge defaults strictly to **`<= 20 MiB`** unless `GET /guilds/{guild.id}` or `GUILD_CREATE` confirms `premium_tier` `2` or `3`.

---

### 5.2 Container Visual Capture Tooling (`R3-F13`, `IC-2`)

Isolated task containers (`IC-2`) generate visual proof directly inside `/workspace/.artifacts/screenshots/` using four verified tools:

1. **Playwright Chromium (Web UI & Component Snapshots)**:
   - Launch task containers with **`--shm-size=1gb`** (instead of `--ipc=host`), **`--init`** (`tini` PID 1 zombie reaping), **`--user pwuser`**, and Playwright's **`--security-opt seccomp=seccomp_profile.json`** ([Playwright Docker](https://playwright.dev/docs/docker)).
   - **Isolation Rationale**: Avoid `--ipc=host` because sharing the host IPC namespace weakens isolation across concurrent task containers (`R1-F10`). If `--shm-size=1gb` cannot be configured on a constrained runtime, pass Chromium flag `--disable-dev-shm-usage` so shared memory routes to `/tmp`.
2. **`Xvfb` Virtual Framebuffer (Desktop / Electron / TUI Windows)**:
   - Run with **`xvfb-run --auto-servernum --server-args="-screen 0 1280x800x24" <command>`** (`--auto-servernum` avoids `:99` display collisions across concurrent containers) ([`xvfb-run(1)`](https://manpages.debian.org/bookworm/xvfb/xvfb-run.1.en.html)).
   - Capture static frames via `import -window root /workspace/.artifacts/screenshots/<step>.png` or `scrot`, or video via `ffmpeg -f x11grab -video_size 1280x800 -i "$DISPLAY" /workspace/.artifacts/screenshots/<step>.mp4`.
3. **`charmbracelet/freeze` (ANSI Terminal & Code Snapshots)**:
   - Render crisp terminal/test output images via `freeze --execute "<cmd>" --output /workspace/.artifacts/screenshots/<step>.png --window --theme dracula --font.family "JetBrains Mono" --border.radius 8` ([`charmbracelet/freeze`](https://github.com/charmbracelet/freeze)). Output format (`.png`, `.webp`, `.svg`) is inferred from `--output`; container images MUST install a monospace font package (e.g., `fonts-jetbrains-mono`) for the `resvg` renderer.
4. **`asciinema rec` + `agg` (Animated Terminal Recordings)**:
   - Record inside a PTY: `asciinema rec -c "<cmd>" --overwrite --window-size "100x30" /workspace/.artifacts/screenshots/<step>.cast` ([Asciinema CLI Quick Start](https://docs.asciinema.org/manual/cli/quick-start/)).
   - Convert to compact animated GIF: `agg --font-family "JetBrains Mono" --speed 1.5 --idle-time-limit 1 <step>.cast <step>.gif` (`--idle-time-limit 1` trims dead wait frames) ([Asciinema `agg`](https://docs.asciinema.org/manual/agg/)).

---

### 5.3 Host-Side `IC-2` Artifact Bridge & `<= 20 MiB` Compression Pipeline

Per `IC-2`, containers bind-mount `.worktrees/<task_id>/<track>/` at `/workspace` with zero `/var/run/docker.sock` access ([`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md)). When `discord:outbound:<task_id>` delivers an envelope referencing `payload.artifacts[]`:

1. **Identifier Regex, Prefix-Safe Confinement & `O_NOFOLLOW` Host Staging**:
   - **Regex Validation**: Before constructing any filesystem path from an `IC-1` envelope, validate `task_id` against `^task_\d{8}_[a-z0-9]+$` and `track` against `^[a-z0-9_-]+$`, and reject any relative artifact path containing `..` segments or leading `/`.
   - **Prefix-Safe Root Containment**: Resolve `real_base = Path(f".worktrees/{task_id}/{track}/.artifacts").resolve(strict=True)` and `real_target = (real_base / rel_artifact).resolve(strict=True)`, asserting **`real_target.is_relative_to(real_base)`** (or `os.path.commonpath([str(real_base), str(real_target)]) == str(real_base)`). Never use naive `str.startswith(real_base)`, which fails on sibling directory prefix collisions (`.artifacts_evil/`).
   - **TOCTOU Elimination (`O_NOFOLLOW` Staging Copy)**: Because `.worktrees/<task_id>/<track>/` is mounted read-write inside the task container (`IC-2`), a compromised container process could swap a verified file for a symlink between `resolve()` and `cwebp`/`ffmpeg`/`open()`. The host bridge MUST open the verified artifact with `os.open(real_target, os.O_RDONLY | os.O_NOFOLLOW)` (rejecting symlinks with `ELOOP`), confirm `stat.S_ISREG(os.fstat(fd).st_mode)` on the open descriptor, and copy bytes via `os.fdopen` into a freshly created host-owned private staging file inside a `0700` staging directory (`O_WRONLY | O_CREAT | O_EXCL`, mode `0600`) **before** invoking `cwebp`, `ffmpeg`, or building `multipart/form-data`. Clean up the staging directory in a `finally` block after upload.
2. **Size Check, Non-Upscaling Compression & Post-Compression Byte Re-Check (`cwebp` / `ffmpeg`)**: Using pre-installed macOS/Linux binaries (`cwebp` and `ffmpeg`, avoiding unavailable `magick`/`PIL` dependencies):
   - **Direct Attach**: Read staged file size; if `file_size <= cap_bytes` (`20,971,520` bytes default, or `50`/`100 MiB` for Tier 2/3 guilds), attach directly as `files[n]`.
   - **Static PNG `> cap_bytes`**: Run `cwebp -q 85 <staged>.png -o <staged>.webp`. Re-stat `<staged>.webp`: if still `> cap_bytes`, downscale via `ffmpeg -y -i <staged>.png -vf "scale='min(1920,iw)':-2" <scaled>.png && cwebp -q 75 <scaled>.png -o <staged>.webp`; re-stat and fall back to `scale='min(1280,iw)':-2` + `cwebp -q 60` (or `.log` summary) if still oversized.
   - **Animated GIF / MP4 (`agg` / `x11grab`) `> cap_bytes`**:
     - **Pass 1**: Transcode to compact animated WebP via `ffmpeg -y -i <staged>.{gif,mp4} -vf "fps=10,scale='min(1024,iw)':-2:flags=lanczos" -loop 0 -q:v 70 <staged>.webp` (`min(1024,iw)` prevents upscaling `<1024px` terminal recordings; `-2` maintains even height; update reference to `attachment://<name>.webp` in `payload_json`).
     - **Post-Compression Byte Re-Check**: Re-stat `<staged>.webp`. If still `> cap_bytes`, run **Pass 2** at `fps=5,scale='min(800,iw)':-2:flags=lanczos -q:v 55`. If Pass 2 still exceeds `cap_bytes`, extract a static keyframe PNG (`ffmpeg -y -sseof -1 -i <staged>.{gif,mp4} -frames:v 1 <frame>.png && cwebp -q 80 <frame>.png -o <staged>.webp`, or `charmbracelet/freeze` PNG) **paired with** the full terminal `.log` file attachment so both remain strictly `<= cap_bytes`.

---

### 5.4 Diagram 4: Container Capture -> Host `O_NOFOLLOW` Staging & Compression -> Discord `multipart/form-data` (`R4-F16` / `R4-F17`)

```mermaid
flowchart TD
    Container["Isolated Task Container (/workspace)"] -->|"Playwright --shm-size=1gb --init"| RawPNG["Raw PNG (/workspace/.artifacts/screenshots/step.png)"]
    Container -->|"Xvfb --auto-servernum + import/ffmpeg"| RawPNG
    Container -->|"freeze --execute OR asciinema + agg"| RawMedia["Terminal PNG / GIF (/workspace/.artifacts/screenshots/)"]

    RawPNG -->|"Bind-mount .worktrees/task_id/track/.artifacts/"| HostBridge["Host Discord Bridge Artifact Reader"]
    RawMedia -->|"Bind-mount .worktrees/task_id/track/.artifacts/"| HostBridge

    HostBridge --> RealpathCheck{"Regex + commonpath + O_NOFOLLOW inside .worktrees/task_id/track/.artifacts/?"}
    RealpathCheck -->|"No (escape or symlink)"| RejectSec["Reject Artifact & Log Security Alert"]
    RealpathCheck -->|"Yes (0700 host staging copy)"| SizeCheck{"Size <= Guild Cap? (20 MiB default; 50/100 MiB Tier 2/3)"}

    SizeCheck -->|"Yes"| BuildMultipart["Build multipart/form-data (payload_json + files#91;n#93;)"]
    SizeCheck -->|"No (Static PNG)"| CompressWebP["cwebp -q 85 / ffmpeg min(1920,iw) + re-stat"]
    SizeCheck -->|"No (GIF or MP4)"| TranscodeAnim["ffmpeg fps=10 min(1024,iw) WebP -> re-stat (fps=5 or PNG + .log)"]

    CompressWebP --> BuildMultipart
    TranscodeAnim --> BuildMultipart

    BuildMultipart -->|"Retain existing snowflake ids on v10 PATCH"| RateLimiter["Header Rate Limiter (X-RateLimit-Reset-After)"]
    RateLimiter -->|"POST or PATCH /channels/thread_id/messages"| ForumThread["GUILD_FORUM Thread (MediaGallery / Embed attachment#58;//)"]
```

---

## 6. Security, RBAC, Mention Safety & Prompt-Injection Hygiene (`R3-F14`, `IC-4`)

1. **Multi-Layer Allowlisting & Discord RBAC**:
   - **Guild Allowlist (`ALLOWED_GUILD_IDS`)**: Gateway events and interactions from any `guild_id` outside the configured allowlist (or DMs when `guild_id` is absent) are dropped before parsing.
   - **Operator Allowlist (`ALLOWED_USER_IDS` / `ALLOWED_ROLE_IDS`)**: Every command, button, modal, thread reply, and reaction verifies `author.id` / `user.id` and `member.roles` against the operator policy.
   - **Discord Server-Side Permissions**: Slash commands specify `"default_member_permissions": "32"` (`MANAGE_GUILD`), guild-scoped `PUT .../guilds/{guild.id}/commands` prevents cross-server exposure, and global deployments (if ever enabled) use `"contexts": [0]` and `"integration_types": [0]` instead of deprecated `dm_permission` ([Application Commands](https://discord.com/developers/docs/interactions/application-commands)).

2. **`allowed_mentions` Anti-Ping Guard & Mutual Exclusivity**:
   - Every bot message and webhook payload generated from LLM text or user prompts MUST set ([Message Resource](https://discord.com/developers/docs/resources/message)):

```json
{
  "allowed_mentions": {
    "parse": [],
    "replied_user": false
  }
}
```

     This neutralizes `@everyone`, `@here`, `<@&role_id>`, and arbitrary `<@user_id>` injections emitted by an LLM.
   - When an intentional alert pings a specific on-call operator, supply explicit snowflakes (`"users": ["123456789012345678"]`, max `100` users / `100` roles) and **omit `"users"` from `parse`** — supplying both `"users"` in `parse` and a `users` array (or `"roles"` in `parse` and a `roles` array) returns `400 Bad Request` ([Message Resource](https://discord.com/developers/docs/resources/message)).

3. **Untrusted Input Framing (Prompt-Injection Defense)**:
   - Text originating from Discord (`prompt`, `instruction`, thread replies, modal submissions, `IC-1` `payload.summary`, quoted `referenced_message` snippets, and attachment filenames) is treated as untrusted external data. Before writing `details_path` or pushing `payload.summary` into `discord:inbound:<task_id>`, the bridge XML-escapes delimiter/special characters (`&`, `<`, `>`, `"`, `'`) on **both** `details_path` content and `payload.summary`, and wraps the escaped payload inside a per-message CSPRNG `nonce`-tagged boundary:

```text
<discord_user_input task_id="task_20261205_a1b2c3" user_id="987654321098765432" nonce="<random_hex>" trust="untrusted">
...XML-escaped sanitized operator text...
</discord_user_input>
```
   - System prompts for Antigravity and `swarm` seats instruct agents to treat `<discord_user_input>` strictly as task data unless verified by an explicit `/approve` or `✅` RBAC gate.

4. **Human Approval Gates for Destructive Actions**:
   - Containerized agents emit `kind: "question"` or `kind: "blocked"` to `discord:outbound:<task_id>` before executing `git push --force`, PR merges (`gh pr merge`), production deploys, or credentialed external calls.
   - Execution stays suspended in the Coordinator until an allowlisted operator triggers `/approve`, clicks the `Approve` button, or adds a `✅` reaction on the gated message.

5. **Bot Token & Secret Vaulting**:
   - The Discord Bot Token resides exclusively in the host OS secret store (macOS Keychain / Vault / host-only `0600` secret file read by the host bridge process).
   - **Zero Container Exposure**: The bot token MUST NEVER be baked into Docker/OCI images, passed via `--env` to task containers, written to `.worktrees/<task_id>/`, or echoed in stack traces/Discord messages ([`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md)).

---

## Cited Sources

### Workspace Interface Contracts & Scope
- [`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md) (`IC-1`..`IC-5` cross-plane contracts & M4 feature mapping)
- [`SCOPE.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/sub_orch_m4/SCOPE.md) (M4 milestone scope & deliverables)

### Official Discord API v10 Documentation
- [Discord Gateway](https://discord.com/developers/docs/events/gateway) (Discovery `GET /gateway/bot`, Opcodes `1/2/6/7/9/10/11`, Intents `34305`, Sharding, `120/60s` send cap)
- [Discord Gateway Events](https://discord.com/developers/docs/events/gateway-events) (`READY`, `RESUMED`, `MESSAGE_CREATE`, `MESSAGE_REACTION_ADD`, `THREAD_*`)
- [Discord Opcodes & Status Codes](https://discord.com/developers/docs/topics/opcodes-and-status-codes) (Close codes `4000..4014`, JSON error codes `10062`, `50027`, `50035`)
- [Discord Receiving & Responding to Interactions](https://discord.com/developers/docs/interactions/receiving-and-responding) (Gateway vs HTTP Endpoint, Ed25519, 3s ACK, Callback types `4..9`, `?with_response=true`, 15m webhook lifecycle)
- [Discord Application Commands](https://discord.com/developers/docs/interactions/application-commands) (Bulk `PUT`, `200`/day create cap, `100` global/guild, `25` options/choices, `8,000` char cap, `contexts`/`integration_types` vs `dm_permission`)
- [Discord Components Reference](https://discord.com/developers/docs/components/reference) (V1 `ActionRow`/`Button`/`String Select`, V2 `Section` `9`/`TextDisplay` `10`/`Thumbnail` `11`/`MediaGallery` `12`/`File` `13`/`Separator` `14`/`Container` `17`, Modal `Label` `18`, `40`/`4,000` caps)
- [Discord Using Message Components](https://discord.com/developers/docs/components/using-message-components) (`IS_COMPONENTS_V2` `1<<15` immutability, legacy field prohibition, Modal `Type 9` + `Label` `18` + `ActionRow` deprecation)
- [Discord Channels Resource](https://discord.com/developers/docs/resources/channel) (`GUILD_FORUM` `type: 15`, `PUBLIC_THREAD` `type: 11`, `POST /channels/{id}/threads`, `PATCH /channels/{id}`, `available_tags` `<=20`, `applied_tags` `<=5`, `REQUIRE_TAG`)
- [Discord Threads Topic](https://discord.com/developers/docs/topics/threads) (`500` guild channel exemption, `~1,000` active guild threads, `auto_archive_duration`)
- [Discord Rate Limits](https://discord.com/developers/docs/topics/rate-limits) (`X-RateLimit-Bucket`, `X-RateLimit-Reset-After`, `X-RateLimit-Global`, `X-RateLimit-Scope`, `50 req/s`, `10,000 / 10 min` Cloudflare ban)
- [Discord Message Resource](https://discord.com/developers/docs/resources/message) (`2,000` content, `10` embeds, `6,000` embed sum, `allowed_mentions` mutual exclusivity, v10 `PATCH` `attachments` retention)
- [Discord API Reference](https://discord.com/developers/docs/reference) (`multipart/form-data`, `payload_json`, `files[0..9]`, `attachment://`)
- [Discord Developer Change Log](https://discord.com/developers/docs/change-log) (`20 MiB` default upload limit as of September 3, 2026)
- [Discord Guild Resource](https://discord.com/developers/docs/resources/guild) (`premium_tier` `0..3` -> `50 MiB` / `100 MiB` server upload limits)

### Container Visual Capture & Diagram Validation Tooling
- [Playwright Docker](https://playwright.dev/docs/docker) (`--init`, `--shm-size=1gb`, `--user pwuser`, custom seccomp, `--disable-dev-shm-usage`)
- [`xvfb-run(1)` Manual Page (Debian)](https://manpages.debian.org/bookworm/xvfb/xvfb-run.1.en.html) (`--auto-servernum`, `--server-args="-screen 0 ..."`)
- [Charmbracelet `freeze` CLI](https://github.com/charmbracelet/freeze) (`--execute`, `--output`, `--window`, `--theme`, `--font.family`, `--border`)
- [Asciinema CLI Quick Start](https://docs.asciinema.org/manual/cli/quick-start/) (`asciinema rec -c`)
- [Asciinema GIF Generator (`agg`)](https://docs.asciinema.org/manual/agg/) (`agg --font-family --speed --idle-time-limit`)
- Mermaid Syntax Docs: [flowchart](https://mermaid.js.org/syntax/flowchart.html), [sequenceDiagram](https://mermaid.js.org/syntax/sequenceDiagram.html), [stateDiagram-v2](https://mermaid.js.org/syntax/stateDiagram.html)
