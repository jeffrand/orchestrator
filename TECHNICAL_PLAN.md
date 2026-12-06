# Dev AI System Master Technical Plan (`TECHNICAL_PLAN.md`)

## 1. Executive Summary & Four-Plane Architecture

**Bottom line:** Untrusted AI execution, multi-model routing, spec-driven delivery, and Discord remote control are isolated into four decoupled planes bound by five strict contracts (**`IC-1`**–**`IC-5`**). Host orchestration runs outside macOS Seatbelt ([`git-worktree(1)`](https://git-scm.com/docs/git-worktree), [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/), [Discord Gateway](https://discord.com/developers/docs/events/gateway), [Antigravity Models](https://antigravity.google/docs/models/), [LiteLLM Router](https://docs.litellm.ai/docs/router/api_reference/configuration)), while all untrusted builds, TDD, and Playwright captures run inside hardened `--network=none` / Squid-proxied containers ([Docker Engine Security](https://docs.docker.com/engine/security/)).

**Key architectural tradeoffs & risks:**
- **Host-only control plane (`IC-2`, `IC-3`):** Required because `swarm spawn` aborts inside macOS Seatbelt (exit `4`). *Risk:* host bugs affect the coordinator; *mitigation:* zero untrusted code/tests run on the bare host.
- **Outbound WSS Gateway v10 over HTTP Interactions (`IC-4`):** Enables thread-reply steering and reaction acks behind NAT without public ingress. *Risk:* single-process WSS drop; *mitigation:* `Resume` + `>= 1500ms` coalescer + Redis Streams durability (`IC-1`).
- **Two-phase container network isolation (`IC-2`):** Dependency install runs via Squid allowlist, then tests/Playwright run with `--network=none`. *Risk:* slower cold builds; *mitigation:* cached base images and BuildKit secrets.

The four planes communicate exclusively through **`IC-1`** through **`IC-5`**:

| Plane | Core Responsibilities | Primary Module |
|---|---|---|
| **Plane 1 — Workflow, Spec & Delivery** | `<2s` inner-loop HMR/sync, `proto/<slug>` worktrees, Spec Kit + OpenSpec delta specs, OpenAPI/AsyncAPI/JSON Schema/Gherkin contracts, Redis Streams swarm rooms, stacked PRs (`--update-refs`), GitHub Merge Queue | [01 — Workflows & Swarm](docs/01-workflows-and-swarm.md#2-fast-inner-loop-hot-reload--live-sync-r1-f1) |
| **Plane 2 — Isolation, TDD & Visual Proof** | `devcontainer.json`, multi-stage `Dockerfile`, `--network=none` + Squid egress proxy, BuildKit/tmpfs secrets, zero host docker socket, macOS Seatbelt separation, programmatic Red-Green-Refactor, `mutmut`/StrykerJS, Playwright/`Xvfb`/`freeze`/`agg` | [02 — Containers & TDD](docs/02-containers-and-tdd.md#2-reproducible-developer-environments-r1-f9) |
| **Plane 3 — Antigravity & Multi-Model Harness** | Native Gemini 4 & Claude 5.5, `Orchestrator`, `agy -p` (`stream-json`), `agy acp`, Python SDK (`LiteRTAgentConfig`, `LocalOpenAIAgentConfig`), MCP, `hooks.json`, ToS Section 6 compliance, `swarm` + `swarm-headroom`, LiteLLM/Bifrost + OpenRouter + OTel/Langfuse | [03 — Antigravity & Multi-Model](docs/03-antigravity-multimodel.md#2-layer-1-google-antigravity-harness--native-multi-model-capabilities-r2-f1r2-f9) |
| **Plane 4 — Discord Control & Screenshot Plane** | Outbound WSS Gateway v10 (`MESSAGE_CONTENT`), `GUILD_FORUM` (`type: 15`) thread-per-task, slash commands (`/task`, `/steer`, `/approve`, `/abort`, `/status`), `<3s` ACK / `15m` `@original`, Components V1/V2 & Modals, `>= 1500ms` coalescer, `20 MiB` `multipart/form-data` uploads, RBAC & prompt hygiene | [04 — Discord Control Plane](docs/04-discord-control-plane.md#1-gateway-v10-transport--session-architecture-r3-f1r3-f4) |

---

## 2. System Topology & End-to-End Execution Diagrams (`R4-F15`–`R4-F19`)

The diagrams below follow Mermaid v12 `--strict-ic5` rules per the [Mermaid C4Context](https://mermaid.js.org/syntax/c4.html), [Mermaid architecture-beta](https://mermaid.js.org/syntax/architecture.html), [Mermaid sequenceDiagram](https://mermaid.js.org/syntax/sequenceDiagram.html), and [Mermaid flowchart](https://mermaid.js.org/syntax/flowchart.html) specifications, complementing the 15 plane-specific diagrams (`flowchart`, `stateDiagram-v2`, `gitGraph`, `sequenceDiagram`) in `docs/01`–`docs/04`.

### 2.1 System-Wide C4 Context (`C4Context`, `R4-F19`)

```mermaid
C4Context
    title Dev AI System Context (Control, Harness, Workflow and Isolation Planes)

    Person(dev, "Developer / Operator", "Issues /task, /steer, /approve, /abort and reviews screenshots in Discord")

    Enterprise_Boundary(eb_host, "Seatbelt-Free Host and Isolated Sandboxes") {
        System_Boundary(sb_ctrl, "Plane 4 and Plane 3 Control Spine") {
            System(discord_bridge, "Discord Gateway Bridge", "WSS v10, GUILD_FORUM threads, >=1500ms rate-limit coalescer")
            SystemQueue(redis_bus, "Redis Streams Bus", "swarm:stream:<room_id>, discord:inbound:<task_id>, discord:outbound:<task_id>")
            System(coord, "Swarm Coordinator", "OpenSpec gates, swarm-headroom router, lock:spawn, 1:2-4 verifier ratio")
        }
        System_Boundary(sb_exec, "Antigravity Harness, Multi-Provider Seats and Container Isolation") {
            System(agy_harness, "Antigravity Harness", "Native Gemini 4 and Claude 5.5, Orchestrator, agy -p, agy acp, Python SDK")
            System(sidecar, "Sidecar LLM Gateway", "LiteLLM or Bifrost + OpenRouter + local GPU + OTel / Langfuse")
            System(container, "Isolated Task Sandbox", ".worktrees/<task_id>/<track>/, TDD, mutmut/Stryker, Playwright <= 20 MiB")
        }
    }

    System_Ext(discord_api, "Discord API v10", "Gateway WSS and REST multipart/form-data (20 MiB default upload limit)")
    System_Ext(github_api, "GitHub Stacked PRs and Merge Queue", "Stack-aware CI gating, pull_request and merge_group triggers")

    Rel(dev, discord_api, "Directs tasks and approves PRs", "Discord UI / Slash Commands")
    Rel(discord_api, discord_bridge, "Delivers Gateway events and interactions", "WSS v10")
    BiRel(discord_bridge, redis_bus, "Consumes outbound / publishes inbound", "Redis Streams")
    BiRel(coord, redis_bus, "Dispatches tracks and reads verdicts", "XREAD / XREADGROUP / XADD")
    Rel(coord, agy_harness, "Invokes unmodified CLI/SDK", "agy -p / agy acp")
    Rel(agy_harness, sidecar, "Routes OpenAI-compatible seats and local GPUs", "LoopbackAuthBridge HTTP")
    Rel(coord, container, "Executes TDD, static, mutation and capture gates", "Docker / Kata / Firecracker")
    Rel(coord, github_api, "Parks worktrees, restacks via --update-refs, and pushes stacked PRs", "Git / GH CLI")

    UpdateLayoutConfig($c4ShapeInRow="3", $c4BoundaryInRow="2")
```

### 2.2 Multi-Plane Infrastructure & Isolation Boundary Topology (`architecture-beta`, `R4-F19`)

The infrastructure boundary places the Coordinator, Discord Bridge, Redis Streams, Antigravity CLI, Sidecar Gateway, and Squid Egress Proxy on the Seatbelt-free host control plane ([`swarm` architecture](https://redis.io/docs/latest/develop/data-types/streams/)), while untrusted code execution and headless Playwright browser rendering run inside `--network=none` or Squid-allowlisted containers ([Docker Engine security](https://docs.docker.com/engine/security/) and [Playwright Docker](https://playwright.dev/docs/docker)).

```mermaid
architecture-beta
    group external_net(cloud)[External APIs and Developer Edge]
    group host_plane(server)[Seatbelt-Free Host Control Plane]
    group sandbox_plane(disk)[Container Isolation and TDD Sandbox]

    service discord_api(internet)[Discord Gateway v10 and REST] in external_net
    service github_mq(internet)[GitHub Stacked PRs and Merge Queue] in external_net

    service bridge(server)[Discord Bridge and Coalescer] in host_plane
    service redis(database)[Redis Streams Bus] in host_plane
    service coord(server)[Swarm Coordinator and Headroom] in host_plane
    service agy(server)[Antigravity Harness agy CLI and SDK] in host_plane
    service sidecar(cloud)[LiteLLM or Bifrost Sidecar Gateway] in host_plane
    service egress_proxy(server)[Squid Egress Proxy internal_net] in host_plane

    service container_exec(disk)[Task Container .worktrees mount] in sandbox_plane
    service playwright_vis(disk)[Playwright Chromium and Freeze Capture] in sandbox_plane

    junction j_bus in host_plane

    discord_api:R <--> L:bridge
    bridge:B -- T:j_bus
    j_bus:R <--> L:redis
    j_bus:B -- T:coord
    coord:R --> L:agy
    agy:R --> L:sidecar
    coord:B --> T:container_exec
    container_exec:R --> L:egress_proxy
    container_exec:B --> T:playwright_vis
    coord:T --> B:github_mq
```

### 2.3 End-to-End Chronological Execution Sequence (`sequenceDiagram`, `R4-F16`)

This chronological flow integrates [Discord Interactions](https://discord.com/developers/docs/interactions/receiving-and-responding), [Redis Streams Consumer Groups](https://redis.io/docs/latest/develop/data-types/streams/), [Antigravity headless CLI](https://antigravity.google/docs/cli/headless/), [Playwright screenshots](https://playwright.dev/docs/screenshots), and [GitHub Merge Queue](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-a-pull-request-with-a-merge-queue).

```mermaid
sequenceDiagram
    autonumber
    actor Dev as Developer (Discord)
    participant DiscordAPI as Discord API v10
    participant Bridge as Discord Gateway Bridge
    participant RedisBus as Redis Streams + Pub/Sub
    participant Coord as Host Coordinator & Experiment Engine
    participant Workers as Parallel Tracks (Claude Code & Antigravity + agent-mcp)
    participant Verifier as Container Verifier & Blind Judge
    participant UI as Mission Control (SSE + Web)
    participant GitHub as GitHub Draft PR / Merge

    Dev->>DiscordAPI: /task prompt:"..." mode:experiment (or /steer in #feedback)
    DiscordAPI->>Bridge: INTERACTION_CREATE (WSS v10)
    Bridge-->>DiscordAPI: Type 5 Deferred ACK (< 3s) + Create Semantic Thread
    Bridge->>RedisBus: XADD discord:inbound:<slug>-<hex> + PUBLISH orchestrator:events
    UI-->>Dev: SSE pushes new task to Left Rail & Topological DAG
    Coord->>RedisBus: Acquire per-task Lock + Inject .orchestrator/learnings.md
    par Competing Tracks (track-a & track-b)
        Coord->>Workers: claude -p --mcp-config (track-a) & agy -p (track-b)
        Workers->>RedisBus: MCP declare_hypothesis / ask_human / publish_proof
    end
    alt Agent calls ask_human or #feedback Turn 1
        RedisBus-->>Bridge: kind=question -> @mention user inline in thread
        Dev->>DiscordAPI: Inline thread reply (no /steer needed)
        DiscordAPI->>Bridge: MESSAGE_CREATE -> Coordinator --resume session_id
    end
    Coord->>Verifier: run_container_verification (--network=none or secret-scrubbed host)
    Verifier->>Verifier: judge_competing_tracks() Blind Scorecard -> SHIP A / KILL B
    Verifier->>Coord: Teardown loser worktree + append lesson to .orchestrator/learnings.md
    Coord->>GitHub: Ensure .gitignore + Push winner + gh pr create --draft
    Coord->>RedisBus: XADD verdict (Eval Scorecard + Screenshots + Draft PR URL)
    RedisBus-->>UI: SSE live-updates Trace, Visual Proof & Eval Gate
    RedisBus-->>Bridge: Edit Status Embed + Action Buttons [Approve] [Steer] [Kill]
    alt Human clicks [Steer / Revise] after PR comments
        Dev->>DiscordAPI: Click Steer -> Type 9 Modal -> Pull <github_review_input>
    else Human clicks [Kill Hypothesis]
        Dev->>DiscordAPI: Click Kill -> Close PR + Remove worktree + Bank lesson
    else Human clicks [Approve & Merge]
        Dev->>DiscordAPI: Click Approve -> gh pr ready + gh pr merge --squash -> done
    end
```

### 2.4 End-to-End Delivery, Routing & Failover Decision Flow (`flowchart`, `R4-F15`)

```mermaid
flowchart TD
    StartNode(["Discord /task or Thread Reply"]) --> Ack["Bridge: <3s Type 5 ACK + GUILD_FORUM Thread"]
    Ack --> Ingest["XADD discord:inbound:<task_id> -> OpenSpec Delta + Contract Freeze"]
    Ingest --> ProtoCheck{"Prototype Spike Needed?"}
    ProtoCheck -->|"Yes"| ProtoWT["git worktree add proto/<slug> + Vite/Tilt/mirrord (<2s HMR)"]
    ProtoWT --> SpecGate{"Human /approve on Spec & Contracts?"}
    ProtoCheck -->|"No"| SpecGate
    SpecGate -->|"Revisions Requested"| Ingest
    SpecGate -->|"Approved"| Headroom{"swarm-headroom + Band Router"}
    Headroom -->|"Native Gemini 4 / Claude 5.5"| AgyExec["Antigravity (agy -p / Orchestrator / SDK)"]
    Headroom -->|"Multi-Vendor / Quota Spillover"| SeatExec["Swarm Seats (claude / codex / omp / local GPU via isolate.py)"]
    SeatExec --> QuotaCheck{"Quota Exhausted or Rate-Limited?"}
    QuotaCheck -->|"Failover Triggered"| SidecarGW["Sidecar Gateway (LiteLLM / Bifrost -> OpenRouter)"]
    QuotaCheck -->|"Healthy"| SandboxRun["Isolated Container (.worktrees/<task_id>/<track>/, --network=none)"]
    SidecarGW --> SandboxRun
    AgyExec --> SandboxRun
    SandboxRun --> TddGate{"Red -> Green -> Static -> Mutation (mutmut >=80% / Stryker >=60%) -> Playwright"}
    TddGate -->|"Check Failed"| CrossVerify["Cross-Vendor Verifier (verifier_vendor_penalty: 40)"]
    CrossVerify --> Headroom
    TddGate -->|"Passed (Artifacts <= 20 MiB)"| PublishProof["Coalescer (>=1500ms) -> Discord multipart/form-data"]
    PublishProof --> ApprovePR{"/approve Stacked PR?"}
    ApprovePR -->|"Revisions"| Headroom
    ApprovePR -->|"Approved"| ParkWT["Detach/Park Linked Worktrees -> git rebase --update-refs"]
    ParkWT --> EndNode(["GitHub Stack-Aware Merge Queue -> Archive Thread"])
```

---

## 3. Cross-Plane Interface Contracts (`IC-1`–`IC-5`)

All four planes bind strictly to these five contracts defined in `PROJECT.md` and enforced across `docs/01`–`docs/04`.

### 3.1 `IC-1`: Task & Event Envelope (Discord ↔ Coordinator ↔ `swarm` ↔ Containers)

- **Canonical Task ID**: `task_<YYYYMMDD>_<short_uuid>` (e.g., `task_20261205_a1b2c3`), propagated unchanged from Discord thread creation through Redis Streams, Git worktree paths, container labels, and OTel/Langfuse trace metadata.
- **Redis Stream Key Naming** ([Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/)):
  - Swarm room stream: `swarm:stream:<room_id>` (plus `swarm:cursor:<room>:<agent>` and `swarm:lock:spawn:<room>` in [`store.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py)).
  - Discord outbound queue: `discord:outbound:<task_id>` (consumed via `XREADGROUP` + `XAUTOCLAIM` + `XACK` by the Discord rate-limit coalescer).
  - Discord inbound queue: `discord:inbound:<task_id>` (populated from validated `/task`, `/steer`, `/approve`, `/abort`, `/status` commands, `Type 9` modals, thread replies, and reaction shortcuts).
- **Normalized JSON Envelope** (validated against Draft 2020-12 [JSON Schema](https://json-schema.org/specification) and [AsyncAPI 3.1.0](https://www.asyncapi.com/docs/reference/specification/v3.1.0)):

```json
{
  "event_id": "evt_uuid",
  "task_id": "task_20261205_a1b2c3",
  "track": "track-api",
  "source": "discord|swarm|container|antigravity",
  "kind": "directive|status|verdict|question|blocked|artifact",
  "actor": {
    "type": "human|agent",
    "id": "discord_uid|seat_id",
    "model": "optional_model_slug"
  },
  "payload": {
    "summary": "Track API Green + mutation score 88%",
    "details_path": ".worktrees/task_20261205_a1b2c3/track-api/.artifacts/reports/track-api.json",
    "artifacts": [".worktrees/task_20261205_a1b2c3/track-api/.artifacts/screenshots/step1.png"],
    "sha": "optional_git_sha"
  },
  "timestamp_utc": "2026-12-05T01:30:00Z"
}
```

- **Path Normalization Rule (`IC-1` ↔ `IC-2` ↔ `IC-4`)**: Container tools write visual proof inside `/workspace/.artifacts/screenshots/<step>.png` (`IC-2`). Before publishing an `IC-1` envelope to `discord:outbound:<task_id>`, the Host Coordinator normalizes container-internal `/workspace/.artifacts/screenshots/<step>.png` paths to host-relative `.worktrees/<task_id>/<track>/.artifacts/screenshots/<step>.png` (zero leading `/` and zero `..` segments), passing [`docs/04` §5.3](docs/04-discord-control-plane.md#53-host-side-ic-2-artifact-bridge---20-mib-compression-pipeline)'s path-traversal validator prior to `O_NOFOLLOW` staging.

### 3.2 `IC-2`: Worktree, Container & Stacked-PR Ownership

- **Host Git Worktree Path**: `.worktrees/<task_id>/<track>/` on branch `swarm/<task_id>/<track>`, managed via [`git-worktree(1)`](https://git-scm.com/docs/git-worktree) with `extensions.worktreeConfig = true` and deterministic port slots (`APP_PORT=8000+SLOT`).
- **Container Mount & Secret Hygiene**: Exactly one track worktree mounts at `/workspace` inside the container, with `/workspace/.git` masked read-only against `/dev/null` (or a `0444` empty file on macOS VirtioFS). Host `/var/run/docker.sock` is **never** mounted (preventing trivial root daemon escape per [Docker Engine security](https://docs.docker.com/engine/security/)); build secrets use BuildKit `--mount=type=secret` ([Docker BuildKit secrets](https://docs.docker.com/build/building/secrets/)) and runtime secrets use mode `0700` tmpfs deleted prior to `exec`.
- **Visual Artifact Staging**: Containerized Playwright/X11/terminal tools write visual proof to `/workspace/.artifacts/screenshots/<step>.png`, which the Host Coordinator normalizes to host-relative `.worktrees/<task_id>/<track>/.artifacts/screenshots/<step>.png` (no leading `/`) in `IC-1` `payload.artifacts[]` and verifies `<= 20 MiB` via `O_NOFOLLOW` host staging before Discord upload.
- **Stacked-PR Restack Rule**: Per [`git-rebase(1)`](https://git-scm.com/docs/git-rebase), `git rebase --update-refs` skips branches checked out in linked worktrees. Before running `git rebase --update-refs` (or `git-spice` with `spice.repoSync.detachWorktrees true`), the coordinator MUST detach or park all active `.worktrees/<task_id>/<track>/` branches onto detached `HEAD` and restack inside a single dedicated restack worktree.

### 3.3 `IC-3`: Antigravity Harness ↔ Multi-Provider Seat Contract

- **Host Seatbelt Separation**: On macOS, the Coordinator and `swarm spawn` MUST execute outside macOS `Seatbelt` so `sandbox_check()` passes without hitting exit code `4` (verified in [`spawn.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) and [`docs/03` §1.4](docs/03-antigravity-multimodel.md#14-ic-3-conformance-macos-seatbelt-separation--tos-boundary)).
- **Unmodified Antigravity Dispatch & ToS Section 6 Compliance**: Native Gemini 4 (`neon`, `carbon`, `hydrogen`, `argon`) and Claude 5.5 (`sonnet-5-5`, `opus-5-5`) tasks invoke unmodified `agy -p --output-format stream-json`, `agy acp`, `/run-workflow`, or the Python SDK (`LiteRTAgentConfig`, `LocalOpenAIAgentConfig`). Per [Antigravity FAQ / Terms of Service](https://antigravity.google/docs/faq/), the system performs zero OAuth token extraction and never wraps `agy` as a raw HTTP LLM proxy.
- **Multi-Vendor `swarm` Seats & Routing**: Non-Antigravity providers (`claude`, `codex`, `omp` via LiteLLM/Bifrost/OpenRouter, `cmd`, and `local: true` GPU servers) join `swarm:stream:<room_id>` as sibling seats governed by role intelligence bands (`24-40` simple, `41-55` worker, `56-62` deep/verifier), `pareto_weight: 30`, `verifier_vendor_penalty: 40` (enforcing cross-vendor verification), `failover: true`, and `isolate.py` credential scrubbing.

### 3.4 `IC-4`: Discord Thread & Artifact Publishing Contract

- **Thread-per-Task Topology**: Each task maps 1:1 to one `PUBLIC_THREAD` inside a `GUILD_FORUM` (`type: 15`) channel ([Discord Channels Resource](https://discord.com/developers/docs/resources/channel)), titled `[<task_id>] <short_title>` (`<= 100` chars) with `<= 5` status tags (`queued`, `spec`, `running`, `verifying`, `pr-open`, `blocked`, `done`). Completed threads archive (`archived: true, locked: false`) to stay below the `~1,000` active guild thread ceiling.
- **Interaction & Rate-Limit Semantics**: Slash/button/modal interactions ACK within `<3s` (Callback Type `5` or `6` per [Discord Receiving & Responding](https://discord.com/developers/docs/interactions/receiving-and-responding)), edit `@original` up to `15m`, and seamlessly cut over to Bot REST (`POST`/`PATCH /channels/{thread_id}/messages`) with `>= 1500ms` coalescing driven by `X-RateLimit-Reset-After`.
- **Payload Caps, Mentions & Media**: Every LLM-derived message enforces `"allowed_mentions": {"parse": []}` ([Discord Message Resource](https://discord.com/developers/docs/resources/message)); text obeys `2,000` (`content`), `4,096`/`6,000` (embeds), and `4,000` (Components V2 `TextDisplay`) caps with `.diff`/`.log` attachment overflow; screenshots upload via `multipart/form-data` `files[0..9]` + `attachment://<filename>` obeying the **September 3, 2026** **`20 MiB`** default upload cap ([Discord Change Log](https://discord.com/developers/docs/change-log)).

### 3.5 `IC-5`: Mermaid Diagram & Citation Formatting Contract

- **Allowed Diagram Types**: Only `flowchart`, `sequenceDiagram`, `stateDiagram-v2`, `gitGraph`, `architecture-beta`, and `C4Context` are permitted (`tests/validate_diagrams.mjs --strict-ic5`, backed by [`mermaid.js.org`](https://mermaid.js.org/syntax/flowchart.html) and [`jsdom`](https://github.com/jsdom/jsdom)).
- **Mandatory Hygiene**: Labels containing spaces, parentheses, brackets, or colons are quoted (`#quot;` / `#35;` escaped); lowercase `end` is never used as a node/state/participant ID; `---o`/`---x` collisions are avoided; `gitGraph` slash branches are quoted; `architecture-beta` omits edge labels and direct group-ID edges; `sequenceDiagram` avoids reserved participant IDs and unescaped `;`.
- **Citation Traceability**: Every technical claim about external tools resolves inline to `## Cited Sources` and [`docs/05-research-bibliography.md`](docs/05-research-bibliography.md#research-bibliography) using verified live `HTTP 200` URLs or on-disk local paths.

---

## 4. Cross-Plane Integration Architecture

### 4.1 Plane 1 Synthesis: Rapid Iteration, SDD, Swarm & Stacked PRs (`R1-F1`–`R1-F8`)

Inner-loop prototyping targets sub-2s edit-to-running feedback across three tiers ([Vite Server Options](https://vite.dev/config/server-options), [Tilt](https://docs.tilt.dev/), [Skaffold File Sync](https://skaffold.dev/docs/filesync/), [mirrord Configuration](https://metalbear.com/mirrord/docs/config)): Vite native-ESM HMR (`50–300ms`, `usePolling` for bind mounts), Tilt `Live Update` / Skaffold file-sync (`0.5–2.0s`), and `mirrord` with session-scoped `http_filter` (`steal`) inside `proto/<slug>` ephemeral worktrees ([`docs/01` §2–§3](docs/01-workflows-and-swarm.md#2-fast-inner-loop-hot-reload--live-sync-r1-f1)).

Once promoted from prototype to production delivery, [GitHub Spec Kit](https://github.com/github/spec-kit) (`constitution -> specify -> plan -> tasks -> implement`) converges requirements before [OpenSpec](https://openspec.dev/docs) freezes delta specs (`openspec/changes/<task_id>/`) and executable contracts ([OpenAPI 3.1.0](https://spec.openapis.org/oas/v3.1.0.html), [AsyncAPI 3.1.0](https://www.asyncapi.com/docs/reference/specification/v3.1.0), [JSON Schema Draft 2020-12](https://json-schema.org/specification), [Gherkin](https://cucumber.io/docs/gherkin/reference/)) into `contracts.sha256` upon Discord `/approve` ([`docs/01` §4–§5](docs/01-workflows-and-swarm.md#4-structured-sdd-lifecycle--delta-specs-r1-f3)). Execution fans out across `2–6` file-disjoint worktrees coordinated over Redis Streams (`swarm:stream:<room_id>`, `PRESENCE_TTL=90s`, `1:2–4` verifier ratio, `swarm room roll` >1500 posts/24h) before parking linked worktrees for single-worktree `git rebase --update-refs` ([`git-spice`](https://abhinav.github.io/git-spice/)) into the [GitHub stack-aware Merge Queue](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-stacked-pull-requests) (`+50%` batch buffer, cascading ejection) ([`docs/01` §6–§7](docs/01-workflows-and-swarm.md#7-stacked-branches-cascading-rebase-stack-aware-ci--merge-queue-r1-f7-r1-f8)).

### 4.2 Plane 2 Synthesis: Containers, Micro-VMs, TDD & Visual Capture (`R1-F9`–`R1-F12`)

Developer and CI environments standardize on [Development Containers](https://containers.dev/implementors/spec/) (`devcontainer.json` with ordered lifecycle hooks `initializeCommand` through `postAttachCommand`) backed by a multi-stage `Dockerfile` pinning `uv`, Python `3.13.2`, Node `23.7.0`, Playwright Chromium, `mutmut`, StrykerJS, `freeze`, `asciinema`, and `agg` ([`docs/02` §2](docs/02-containers-and-tdd.md#2-reproducible-developer-environments-r1-f9)).

Concurrent task sandboxing enforces strict resource and network isolation ([Docker Resource Constraints](https://docs.docker.com/engine/containers/resource_constraints/), [Docker Networking](https://docs.docker.com/engine/network/)): Phase A executes tests under `--cpus=2.0 --memory=4g --pids-limit=256 --read-only --cap-drop=ALL --security-opt=no-new-privileges:true --network=none`, while Phase B uses an `internal: true` Compose bridge routed solely through an allowlisted Squid CONNECT proxy. On macOS dev hosts, Docker Desktop ECI, [OrbStack](https://orbstack.dev/docs), or [`apple/container`](https://github.com/apple/container) (`Virtualization.framework`, bumped from default 2 CPU/2 GiB to 8 CPU/16 GiB) provide VM boundaries; Linux CI uses [Sysbox](https://github.com/nestybox/sysbox), [Kata Containers](https://katacontainers.io/) (`virtio-fs` for `.worktrees/`), or [AWS Firecracker](https://firecracker-microvm.github.io/) micro-VMs (`<=125ms` boot, `<5 MiB` overhead) ([`docs/02` §3](docs/02-containers-and-tdd.md#3-concurrent-task-sandboxing-quotas-network--secrets-r1-f10)).

Quality gating enforces programmatic Red-phase proof (`pytest` exit `1` + JUnit XML `failures > 0`, `vitest run --reporter=json` `numFailedTests > 0`) locked with SHA-256 test manifests before Green implementation, followed by `ruff`/`mypy --strict`/`eslint --max-warnings 0`/`tsc --noEmit`, incremental [`mutmut`](https://mutmut.readthedocs.io/en/latest/) (`>=80%` score) / [`StrykerJS`](https://stryker-mutator.io/docs/stryker-js/configuration/) mutation gates, and containerized [Playwright](https://playwright.dev/docs/docker) (`--shm-size=1gb`, `--init`, `16,384 px` ceiling guard), [`xvfb-run`](https://manpages.debian.org/bookworm/xvfb/xvfb-run.1.en.html), [`freeze`](https://github.com/charmbracelet/freeze), and [`asciinema` + `agg`](https://docs.asciinema.org/manual/agg/) writing `<= 20 MiB` artifacts ([`docs/02` §4–§5](docs/02-containers-and-tdd.md#4-enforced-red-green-refactor-tdd-static-analysis--mutation-gates-r1-f11)).

### 4.3 Plane 3 Synthesis: Antigravity Harness, Multi-Model `swarm` & Sidecar Gateway (`R2-F1`–`R2-F14`)

Plane 3 operates across three layered tiers ([`docs/03` §1](docs/03-antigravity-multimodel.md#1-cross-plane-architecture--interface-contracts-ic-1-ic-2-ic-3)):

1. **Layer 1 (Google Antigravity Harness)**: Native [Antigravity Models](https://antigravity.google/docs/models/) (`gemini-4-neon/carbon/hydrogen/argon`, `claude-sonnet-5-5`, `claude-opus-5-5`) with `Orchestrator` dual-model planning/execution (locked to Carbon High + Hydrogen High under Enterprise ADC), headless [`agy -p`](https://antigravity.google/docs/cli/headless/) (`stream-json`, exit codes `0/1/2`), [`agy acp`](https://antigravity.google/docs/cli/acp/) IDE integration, Python SDK ([`LiteRTAgentConfig` / `LocalOpenAIAgentConfig`](https://antigravity.google/docs/sdk/local-models/) with loopback auth bridge mitigating Issue `#127`), lazy-cached [MCP](https://antigravity.google/docs/mcp/) (`stdio` + Streamable HTTP), and [`hooks.json`](https://antigravity.google/docs/hooks/) policy enforcement using active canonical tool matchers (`read_file`, `run_command`, `call_mcp_tool`).
2. **Layer 2 (`swarm` + `swarm-headroom`)**: Orchestrates all 5 unmodified seat adapters (`claude`, `codex`, `omp`, `agy`, `cmd`), respecting `agy`'s `SNAPSHOT_LIMIT=60_000` / `AGY_ARGV_LIMIT=120_000` boundary ([`worker.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py)), deterministic 9-step selection with `pareto_weight: 30` and `verifier_vendor_penalty: 40`, zero-token quota meters (`claude -p /usage`, `codex app-server`, `agy -p /quota`), `local: true` GPU spillover with [`isolate.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py) key scrubbing, `failover: true` (`3600s` cooldown), and cold-cache rotation (`cold_minutes: 60`, skipped for `codex`/`agy`) ([`docs/03` §3](docs/03-antigravity-multimodel.md#3-layer-2-swarm--swarm-headroom-multi-vendor-control-plane-r2-f10r2-f13)).
3. **Layer 3 (Sidecar Gateway & Observability)**: Routes OpenAI-compatible workloads (`omp`, `cmd`, SDK) via [LiteLLM](https://docs.litellm.ai/docs/router/api_reference/configuration) (`allowed_fails: 3`, `cooldown_time: 30`, `fallbacks`) or [Bifrost](https://github.com/maximhq/bifrost) + [OpenRouter](https://openrouter.ai/docs/guides/routing/model-fallbacks) (`402`/`403`/`429` provider selection), exporting unified [OpenTelemetry GenAI](https://opentelemetry.io/docs/specs/semconv/registry/attributes/gen-ai/) spans (`task.execute`, `agy.session`, `swarm.seat.turn`, `chat <model>`) to [Langfuse](https://langfuse.com/integrations/native/opentelemetry) ([`docs/03` §4](docs/03-antigravity-multimodel.md#4-layer-3-sidecar-llm-gateway--unified-observability-r2-f14)).

### 4.4 Plane 4 Synthesis: Discord Gateway v10, Forum Threads & Visual Delivery (`R3-F1`–`R3-F14`)

An outbound-only [Discord Gateway v10](https://discord.com/developers/docs/events/gateway) WebSocket bridge (`wss://gateway.discord.gg/?v=10&encoding=json`) eliminates inbound HTTPS exposure behind NAT while receiving `INTERACTION_CREATE`, `MESSAGE_CREATE` (requiring `MESSAGE_CONTENT` `1<<15` in intents mask `34305`), `MESSAGE_REACTION_ADD`, and `THREAD_*` events (`Opcode 10 Hello` -> jittered `Opcode 1 Heartbeat` -> `Opcode 6 Resume`, sharding at `>=2,500` guilds, `<=110` outbound sends/`60s`) ([`docs/04` §1](docs/04-discord-control-plane.md#1-gateway-v10-transport--session-architecture-r3-f1r3-f4)).

Each task creates a `GUILD_FORUM` (`type: 15`) post with bulk guild-registered slash commands (`/task`, `/steer`, `/approve`, `/abort`, `/status`), Components V1/V2 (`IS_COMPONENTS_V2` `1<<15`, `40` components / `4,000` `TextDisplay` chars), and `Type 9` Modals (`Label` `type: 18`), obeying `<3s` Type `5`/`6` ACK, `15m` `@original` cutover, dynamic `X-RateLimit-Bucket` + `>=1500ms` edit coalescing (guarding against the `10,000 / 10m` Cloudflare IP ban per [Discord Rate Limits](https://discord.com/developers/docs/topics/rate-limits)), `multipart/form-data` `files[0..9]` + `attachment://` (`<= 20 MiB` via WebP/PNG/GIF compression), and strict guild/user/role RBAC + prompt-injection nonce framing ([`docs/04` §2–§6](docs/04-discord-control-plane.md#4-header-driven-rate-limit-coalescer--payload-budgeting-r3-f10-r3-f11)).

---

## 5. Master Deployment & Bootstrap Runbook

The bootstrap sequence brings up all four planes on a Seatbelt-free macOS developer workstation or Linux CI runner without exposing host secrets or container sockets ([Docker Compose](https://docs.docker.com/reference/compose-file/networks/), [`@devcontainers/cli`](https://github.com/devcontainers/cli), [Antigravity CLI Reference](https://antigravity.google/docs/cli/reference/), [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/)).

### 5.1 Step 1 — Host Control Plane Prerequisites (macOS Dev & Linux CI)

Verify host runtimes outside macOS `Seatbelt` (`sandbox_check()` must allow spawning child processes without exit `4`), start Redis 7.2+ with AOF persistence, and verify `agy` and `swarm` authentication ([Antigravity CLI Reference](https://antigravity.google/docs/cli/reference/), [`spawn.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py)):

```bash
# 1. Confirm Seatbelt-free shell & required CLIs
git --version && node -v && python3 --version && uv --version
agy --version && swarm --help >/dev/null

# 2. Start durable Redis Streams bus (loopback-only on host)
redis-server --bind 127.0.0.1 --port 6379 --appendonly yes --daemonize yes
redis-cli PING

# 3. Verify Antigravity auth (OAuth / GEMINI_API_KEY / Enterprise ADC) without token extraction
agy -p "/quota" --output-format text --print-timeout 15s

# 4. Initialize Discord consumer group on outbound stream (example task_20261205_a1b2c3)
redis-cli XGROUP CREATE discord:outbound:task_20261205_a1b2c3 discord-bridge $ MKSTREAM 2>/dev/null || true
```

### 5.2 Step 2 — Sidecar LLM Gateway, Observability & Container Runtime

Launch the LiteLLM sidecar (`127.0.0.1:4000` with `litellm_config.yaml`; or Bifrost on `127.0.0.1:8080` with `config.json`) plus `LoopbackAuthBridge` (`127.0.0.1:4001 -> 4000`, host-only per [`docs/03` §4.2](docs/03-antigravity-multimodel.md#42-sidecar-gateway-litellm-proxy--openrouter-fallback-r2-f14)) with [OpenTelemetry](https://docs.litellm.ai/docs/observability/opentelemetry_v2) + [Langfuse](https://langfuse.com/integrations/native/opentelemetry) OTLP/HTTP exports ([`docs/03` §4.4](docs/03-antigravity-multimodel.md#44-unified-opentelemetry-genai--langfuse-otlphttp-schema)), build the hardened [Dev Container](https://containers.dev/implementors/spec/) toolchain image with [Docker BuildKit Secrets](https://docs.docker.com/build/building/secrets/), and bring up the isolated per-track runtime for either **macOS host** ([`apple/container`](https://github.com/apple/container) / Docker Desktop / OrbStack + Seatbelt `sandbox_check` guard in [`spawn.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py)) or **Linux CI** ([`Sysbox`](https://github.com/nestybox/sysbox) / [`Kata Containers`](https://katacontainers.io/) `virtio-fs` + [Docker Compose](https://docs.docker.com/reference/compose-file/networks/) Phase A/B per [`docs/02` §3.1–3.4](docs/02-containers-and-tdd.md#31-single-worktree-bind-mount--git-pointer-protection)):

```bash
# 1. Start Sidecar Gateway (:4000) + LoopbackAuthBridge (127.0.0.1:4001 -> 4000) + OTel -> Langfuse
export LITELLM_OTEL_V2=true
export LITELLM_OTEL_LANGFUSE_SPAN_SCOPE=llm_only
export OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=span_only
export OTEL_EXPORTER_OTLP_ENDPOINT="https://cloud.langfuse.com/api/public/otel"
export OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Basic $(printf '%s' "${LANGFUSE_PUBLIC_KEY}:${LANGFUSE_SECRET_KEY}" | base64 | tr -d '\n'),x-langfuse-ingestion-version=4"
export LITELLM_HOST="127.0.0.1"
export LITELLM_PORT="4000"
export LITELLM_VIRTUAL_KEY="${LITELLM_VIRTUAL_KEY:?must be a budget-capped virtual key}"
export AGY_LOOPBACK_GATEWAY_URL="http://127.0.0.1:4001/v1"
litellm --config litellm_config.yaml --host 127.0.0.1 --port 4000 &
# Run LoopbackAuthBridge script from docs/03 §4.2 (env-configured only via LITELLM_HOST/PORT/VIRTUAL_KEY; binds 127.0.0.1:4001)
python3 loopback_auth_bridge.py &

# 2. Build pinned Dev Container / Task Sandbox image (public devcontainer or private-registry target)
docker buildx build --target devcontainer -t dev-ai-sandbox:pinned -f .devcontainer/Dockerfile .
# Optional private PyPI wheel build (BuildKit secret mount, zero secret layers):
# docker buildx build --target private-registry --secret id=pypi_token,src="${HOME}/.config/dev-ai/pypi.token" -t dev-ai-sandbox:pinned -f .devcontainer/Dockerfile .

# 3. Provision per-task track worktree
TASK_ID="task_20261205_a1b2c3"
TRACK="track-api"
git worktree add --lock --reason "swarm:${TASK_ID}" -b "swarm/${TASK_ID}/${TRACK}" ".worktrees/${TASK_ID}/${TRACK}" main

# 4A. macOS Host Bootstrap (Seatbelt sandbox_check guard, VirtioFS .empty-git sentinel, apple/container + Dev Container)
python3 -c 'import ctypes, os, sys; sys.exit(4 if (sys.platform == "darwin" and ctypes.CDLL("/usr/lib/libSystem.B.dylib").sandbox_check(os.getpid(), None, 0) != 0) else 0)'
install -m 0444 /dev/null .worktrees/.empty-git
# If using apple/container Virtualization.framework (raise builder VM from 2 CPU/2 GiB):
# container builder start --cpus 8 --memory 16g
devcontainer up --workspace-folder ".worktrees/${TASK_ID}/${TRACK}" --id-label "task=${TASK_ID}" --id-label "track=${TRACK}"

# 4B. Linux CI Bootstrap (Phase A --network=none + Phase B --internal Squid Compose under Sysbox or Kata virtio-fs)
# Phase A (untrusted unit/static/mutation tests; pass --runtime=sysbox-runc or --runtime=io.containerd.kata.v2):
# docker run --rm -i --init --runtime=sysbox-runc --cpus=2.0 --memory=4g --pids-limit=256 --read-only \
#   --cap-drop=ALL --security-opt=no-new-privileges:true --network=none \
#   --tmpfs /tmp:rw,noexec,nosuid,size=512m -e HOME=/tmp -e UV_CACHE_DIR=/tmp/uv-cache \
#   --mount "type=bind,source=$(pwd)/.worktrees/${TASK_ID}/${TRACK},target=/workspace" \
#   --mount "type=bind,source=/dev/null,target=/workspace/.git,readonly" dev-ai-sandbox:pinned uv run --no-sync --offline pytest -q
# Phase B (fresh container on internal_net + Squid egress proxy; Kata uses Cloud Hypervisor/QEMU virtio-fs):
# WT_DIR="$(pwd)/.worktrees/${TASK_ID}/${TRACK}" docker compose -f .devcontainer/compose.yaml up -d egress-proxy task-runner
```

### 5.3 Step 3 — Start Discord Bridge, Swarm Coordinator & E2E Validation

Initialize the `discord:inbound:<task_id>` consumer group (`"bridge-workers"`) on [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/), register guild slash commands via bulk `PUT` per `GUILD_ID` in `ALLOWED_GUILD_IDS` and start the host Gateway v10 bridge ([`docs/04` §1.2, §3.1](docs/04-discord-control-plane.md#1-gateway-v10-transport--session-architecture-r3-f1r3-f4)), initialize the `swarm` coordinator, track worker, and cross-vendor verifier seats ([`docs/01` §6.4](docs/01-workflows-and-swarm.md#64-verified-swarm-010-operational-runbook)), and validate all Markdown, citation, and Mermaid v12 deliverables via [`tests/run_e2e.sh`](tests/run_e2e.sh), [`tests/validate_diagrams.mjs`](tests/validate_diagrams.mjs), and [`tests/check_completeness_and_citations.py`](tests/check_completeness_and_citations.py) ([Discord Application Commands](https://discord.com/developers/docs/interactions/application-commands), [`jsdom`](https://github.com/jsdom/jsdom)):

```bash
# 1. Initialize inbound consumer group ("bridge-workers") & register guild slash commands (docs/01 §6.2, docs/04 §3.1)
R="task_20261205_a1b2c3"
redis-cli XGROUP CREATE "discord:inbound:${R}" "bridge-workers" '$' MKSTREAM 2>/dev/null || true
# Bulk guild command overwrite per GUILD_ID in ALLOWED_GUILD_IDS (re-run on manifest SHA-256 change):
for GUILD_ID in ${ALLOWED_GUILD_IDS//,/ }; do
  curl -fsS -X PUT "https://discord.com/api/v10/applications/${DISCORD_APP_ID}/guilds/${GUILD_ID}/commands" \
    -H "Authorization: Bot ${DISCORD_BOT_TOKEN}" -H "Content-Type: application/json" \
    --data-binary @discord-commands.json >/dev/null
done
# Launch host-side Discord Gateway v10 bridge per docs/04 §1.2, §2.4, §4.1:
#   GET /api/v10/gateway/bot -> WSS ?v=10&encoding=json (intents: 34305) -> XREADGROUP GROUP discord-bridge

# 2. Initialize Swarm Coordinator room & spawn disjoint track workers + cross-vendor verifier
swarm --room "$R" title "OAuth login + UI proof"
swarm --room "$R" join --as coordinator --role coordinator --harness claude --model claude-sonnet-5-5
swarm spawn --room "$R" --as track-api --role worker --group workers --track "Auth API" \
  --workspace ".worktrees/${R}/track-api" --brief "briefs/track-api.md"
swarm spawn --room "$R" --as verifier-1 --role verifier --track "Auth API" \
  --workspace ".worktrees/${R}/track-api" --base main --brief "briefs/verifier.md"

# 3. Validate all Mermaid v12 diagrams (--strict-ic5) and full E2E suite (Tiers 1-4)
node tests/validate_diagrams.mjs --root . --strict-ic5 --require-nonempty --timeout-ms 120000
python3 tests/check_completeness_and_citations.py --root . --json
bash tests/run_e2e.sh --self-test
bash tests/run_e2e.sh
```

---

## 6. Cross-Plane Failure Modes & Security Matrix

The table below consolidates critical failure modes, security boundaries, and deterministic mitigations across all four planes ([Antigravity ToS](https://antigravity.google/docs/faq/), [Discord Rate Limits](https://discord.com/developers/docs/topics/rate-limits), [Docker Engine Security](https://docs.docker.com/engine/security/), [`git-rebase(1)`](https://git-scm.com/docs/git-rebase), [`swarm` `isolate.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py)):

| Plane / Domain | Failure Mode or Threat Vector | Trigger / Boundary | Deterministic Mitigation & Recovery |
|---|---|---|---|
| **Discord Rate Limits & Ban** | Cloudflare `10,000 / 10 min` invalid-request IP ban or `429` burst storms | Unthrottled `PATCH` progress edits or `401`/`403`/`429` loops | Parse `X-RateLimit-Bucket` & `X-RateLimit-Reset-After + 0.05s`; debounce `status` edits `>= 1500ms`; global pacer `<= 45 req/s`; trip circuit breaker at `1,000` non-shared `4xx` / `10m` |
| **Discord Interaction Expiry** | `10062 Unknown Interaction` or `50027 Invalid Webhook Token` | Initial ACK `> 3s` or followup `> 15m` | Immediate Type `5`/`6` ACK (`< 3s`); retire `/task` token after `@original` thread link; cut over in-thread edits to Bot REST at `t = 14m30s` |
| **Discord Prompt Injection & Ping Abuse** | `@everyone`/`@here` mass ping or instruction hijacking via thread reply | Unsanitized LLM output or untrusted human text | Enforce `"allowed_mentions": {"parse": [], "replied_user": false}`; XML-escape and wrap inbound text in CSPRNG-nonce `<discord_user_input trust="untrusted">` tags; require `/approve` before destructive merges |
| **macOS Seatbelt Nested Spawn** | `swarm spawn` exits with code `4` | Running Coordinator inside sandboxed `Seatbelt` profile | Run Coordinator + `swarm spawn` outside Seatbelt (`sandbox_check()` clean) and pass `SWARM_BASE` explicitly |
| **Container Escape & Secrets** | Root privilege escalation or baked credential leakage | Mounting `/var/run/docker.sock` or `ENV` secrets in `Dockerfile` | Never mount `/var/run/docker.sock`; bind-mask `/workspace/.git` via `/dev/null`; `--network=none` + Squid egress; BuildKit `--mount=type=secret`; mode `0700` runtime tmpfs deleted before `exec` |
| **Antigravity ToS & Quota Exhaustion** | Account suspension or `/swarm` silent pause | OAuth token scraping, proxy-wrapping `agy`, or `agy` quota exhaustion | Invoke unmodified `agy -p`/`agy acp`/SDK only; configure `swarm-headroom` (`failover: true`, `3600s` cooldown) + LiteLLM/Bifrost/OpenRouter + `isolate.py`-scrubbed local GPU spillover |
| **Worktree Rebase & `agy` Argv Caps** | Stacked branches silently skipped on rebase; `agy` prompt truncation | Running `git rebase --update-refs` while branches live in `.worktrees/` or exceeding `60_000` / `120_000` limits | Detach/park all linked worktrees to `HEAD` before single-worktree `--update-refs`; route read-only verifiers (`writes: false`) cleanly within `SNAPSHOT_LIMIT=60_000` & `AGY_ARGV_LIMIT=120_000` |
| **Visual Capture Limits** | Chromium `/dev/shm` crash, `16,384 px` Skia cap, or `> 20 MiB` Discord `413` | Missing `--shm-size=1gb`, tall full-page DOM, or huge GIF/PNG | Run Playwright with `--shm-size=1gb --disable-dev-shm-usage --init`; clip viewports `> 16,384 px`; host `O_NOFOLLOW` staging + `cwebp`/`ffmpeg` compression strictly `<= 20 MiB` |

---

## 7. Planned Extensions & Backlog (Visual Execution UI)

The core 4-plane system already provides terminal visualization (`swarm board`), Discord `GUILD_FORUM` status cards + screenshots, and Langfuse OTel trace waterfalls. The following two visual extensions are scoped as the next backlog items, plugging directly into the existing **`IC-1`** Redis Streams event bus without modifying worker, container, or Discord contracts:

### 7.1 Mission Control Dashboard, Topological DAG & SSE Stream (`web_dashboard.py`)
- **Architecture**: Host-side **Mission Control Service** (`orchestrator dashboard`, `src/orchestrator/web_dashboard.py`) backed by pooled Redis connections, materialized `discord:task_meta:<tid>` hashes, and **Redis Pub/Sub (`orchestrator:events`) → Server-Sent Events (`/api/events`)** ([Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/)) for sub-second updates without full-page flicker. Exposed per project at `/`, `/projects/<name>`, and `/tasks/<task_id>` via `cloudflared` (`ORCHESTRATOR_DASHBOARD_URL`).
- **Master-Detail & Three Views**:
  1. **Mission Control Split View**: Compact left task rail (`Active`, `Needs Decision`, `Shipped / Killed`) paired with a right-hand **Dependency DAG** and tabbed inspector (`Live Trace` with phase-grouped reads + XSS-safe Markdown, `Visual Proof` serving `O_NOFOLLOW` screenshots via `/api/artifacts/<tid>/<file>`, and `Eval & Ship/Kill Gate` displaying Track A vs. Track B comparative scorecards).
  2. **Left-to-Right Topological Dependency DAG (`SVG`)**: Topological depth layout for `parent_task_id`, `depends_on` edges, and active tracks (`in_progress` animated flow dashed edges), covering lifecycle stages `pending` → `in_progress` → `in_testing` → `re_integrating` → `in_review` → `waiting_for_input` → `done` / `killed` / `blocked`.
  3. **Chronological Timeline & Run Inspector**: Full `IC-1` event stream plus `/tasks/<task_id>` filtering (`All Steps` / `Responses` / `Tools`), outcome hero (PR link, runner, cost, duration, inline screenshots), and deep-links to [Langfuse OTel traces](https://langfuse.com/integrations/native/opentelemetry).
- **Agent-to-Orchestrator MCP & Experiment Engine (`agent_mcp.py`, `experiment.py`)**: Workers run either `agy` or **Claude Code** (`claude -p --output-format stream-json --mcp-config ...`) with stdio MCP tools (`declare_hypothesis`, `ask_human`, `publish_proof`, `propose_verdict`, `orchestrator://learnings`). In `experiment` mode, `plan_task_tracks()` spawns competing tracks (`track-a` vs. `track-b`), `run_container_verification()` verifies tests in `--network=none` containers (or secret-scrubbed host fallback), and `judge_competing_tracks()` executes a Blind Verifier to ship the winner, tear down the loser, and append lessons to `.orchestrator/learnings.md`.

### 7.2 Antigravity Sidecar Widget (MCP App)
- **Architecture**: Packaged as an **Antigravity MCP App** (`src/orchestrator/mcp_app.py`, [Antigravity MCP](https://antigravity.google/docs/mcp/), [`mcp-app-development`](/Users/jeff/.gemini/antigravity/builtin/skills/mcp-app-development/SKILL.md)) serving a dedicated 360px single-column card layout (`MCP_SIDECAR_HTML`) from `ui://swarm-monitor/app.html` (`text/html;profile=mcp-app`) wired to `app_get_swarm_state` and `window.parent.postMessage`.

---

## Cited Sources

### Verified Local Code & Specification Paths
- `/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md`
- `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py`
- `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py`
- `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py`
- `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py`
- `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py`
- `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/headroom.py`
- `/Users/jeff/.gemini/config/skills/swarm/SKILL.md`
- `/Users/jeff/.gemini/config/skills/swarm-headroom/SKILL.md`

### Verified External Documentation (HTTP 200)
- [https://vite.dev/config/server-options](https://vite.dev/config/server-options)
- [https://docs.tilt.dev/](https://docs.tilt.dev/)
- [https://skaffold.dev/docs/filesync/](https://skaffold.dev/docs/filesync/)
- [https://metalbear.com/mirrord/docs/config](https://metalbear.com/mirrord/docs/config)
- [https://git-scm.com/docs/git-worktree](https://git-scm.com/docs/git-worktree)
- [https://git-scm.com/docs/git-rebase](https://git-scm.com/docs/git-rebase)
- [https://github.com/github/spec-kit](https://github.com/github/spec-kit)
- [https://openspec.dev/docs](https://openspec.dev/docs)
- [https://spec.openapis.org/oas/v3.1.0.html](https://spec.openapis.org/oas/v3.1.0.html)
- [https://www.asyncapi.com/docs/reference/specification/v3.1.0](https://www.asyncapi.com/docs/reference/specification/v3.1.0)
- [https://json-schema.org/specification](https://json-schema.org/specification)
- [https://cucumber.io/docs/gherkin/reference/](https://cucumber.io/docs/gherkin/reference/)
- [https://redis.io/docs/latest/develop/data-types/streams/](https://redis.io/docs/latest/develop/data-types/streams/)
- [https://abhinav.github.io/git-spice/](https://abhinav.github.io/git-spice/)
- [https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-stacked-pull-requests](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-stacked-pull-requests)
- [https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-a-pull-request-with-a-merge-queue](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-a-pull-request-with-a-merge-queue)
- [https://containers.dev/implementors/spec/](https://containers.dev/implementors/spec/)
- [https://github.com/devcontainers/cli](https://github.com/devcontainers/cli)
- [https://docs.docker.com/engine/security/](https://docs.docker.com/engine/security/)
- [https://docs.docker.com/engine/containers/resource_constraints/](https://docs.docker.com/engine/containers/resource_constraints/)
- [https://docs.docker.com/build/building/secrets/](https://docs.docker.com/build/building/secrets/)
- [https://docs.docker.com/engine/network/](https://docs.docker.com/engine/network/)
- [https://docs.docker.com/reference/compose-file/networks/](https://docs.docker.com/reference/compose-file/networks/)
- [https://github.com/nestybox/sysbox](https://github.com/nestybox/sysbox)
- [https://katacontainers.io/](https://katacontainers.io/)
- [https://firecracker-microvm.github.io/](https://firecracker-microvm.github.io/)
- [https://orbstack.dev/docs](https://orbstack.dev/docs)
- [https://github.com/apple/container](https://github.com/apple/container)
- [https://mutmut.readthedocs.io/en/latest/](https://mutmut.readthedocs.io/en/latest/)
- [https://stryker-mutator.io/docs/stryker-js/configuration/](https://stryker-mutator.io/docs/stryker-js/configuration/)
- [https://playwright.dev/docs/docker](https://playwright.dev/docs/docker)
- [https://playwright.dev/docs/screenshots](https://playwright.dev/docs/screenshots)
- [https://manpages.debian.org/bookworm/xvfb/xvfb-run.1.en.html](https://manpages.debian.org/bookworm/xvfb/xvfb-run.1.en.html)
- [https://github.com/charmbracelet/freeze](https://github.com/charmbracelet/freeze)
- [https://docs.asciinema.org/manual/agg/](https://docs.asciinema.org/manual/agg/)
- [https://antigravity.google/docs/models/](https://antigravity.google/docs/models/)
- [https://antigravity.google/docs/cli/headless/](https://antigravity.google/docs/cli/headless/)
- [https://antigravity.google/docs/cli/acp/](https://antigravity.google/docs/cli/acp/)
- [https://antigravity.google/docs/cli/reference/](https://antigravity.google/docs/cli/reference/)
- [https://antigravity.google/docs/sdk/local-models/](https://antigravity.google/docs/sdk/local-models/)
- [https://antigravity.google/docs/mcp/](https://antigravity.google/docs/mcp/)
- [https://antigravity.google/docs/hooks/](https://antigravity.google/docs/hooks/)
- [https://antigravity.google/docs/faq/](https://antigravity.google/docs/faq/)
- [https://docs.litellm.ai/docs/router/api_reference/configuration](https://docs.litellm.ai/docs/router/api_reference/configuration)
- [https://docs.litellm.ai/docs/observability/opentelemetry_v2](https://docs.litellm.ai/docs/observability/opentelemetry_v2)
- [https://github.com/maximhq/bifrost](https://github.com/maximhq/bifrost)
- [https://openrouter.ai/docs/guides/routing/model-fallbacks](https://openrouter.ai/docs/guides/routing/model-fallbacks)
- [https://opentelemetry.io/docs/specs/semconv/registry/attributes/gen-ai/](https://opentelemetry.io/docs/specs/semconv/registry/attributes/gen-ai/)
- [https://langfuse.com/integrations/native/opentelemetry](https://langfuse.com/integrations/native/opentelemetry)
- [https://discord.com/developers/docs/events/gateway](https://discord.com/developers/docs/events/gateway)
- [https://discord.com/developers/docs/interactions/receiving-and-responding](https://discord.com/developers/docs/interactions/receiving-and-responding)
- [https://discord.com/developers/docs/interactions/application-commands](https://discord.com/developers/docs/interactions/application-commands)
- [https://discord.com/developers/docs/resources/channel](https://discord.com/developers/docs/resources/channel)
- [https://discord.com/developers/docs/resources/message](https://discord.com/developers/docs/resources/message)
- [https://discord.com/developers/docs/topics/rate-limits](https://discord.com/developers/docs/topics/rate-limits)
- [https://discord.com/developers/docs/change-log](https://discord.com/developers/docs/change-log)
- [https://mermaid.js.org/syntax/flowchart.html](https://mermaid.js.org/syntax/flowchart.html)
- [https://mermaid.js.org/syntax/sequenceDiagram.html](https://mermaid.js.org/syntax/sequenceDiagram.html)
- [https://mermaid.js.org/syntax/architecture.html](https://mermaid.js.org/syntax/architecture.html)
- [https://mermaid.js.org/syntax/c4.html](https://mermaid.js.org/syntax/c4.html)
- [https://github.com/jsdom/jsdom](https://github.com/jsdom/jsdom)
