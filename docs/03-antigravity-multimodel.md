# Antigravity Harness, Multi-Model Orchestration & Observability (`M3`)

**Bottom line:** **Google Antigravity** (`agy -p` / `agy acp` / Python SDK) serves as the primary developer harness and interactive reviewer, paired with **`agent-swarm` + `swarm-headroom`** for multi-vendor CLI routing, a **Sidecar LLM Gateway** (**LiteLLM** / **Bifrost** + **OpenRouter**) for OpenAI-compatible fallback, and **OpenTelemetry + Langfuse** for 4-plane tracing (`R2-F1`–`R2-F14`, `R4-F15`, `R4-F16`).

**Key tradeoffs & invariants:**
- **Strict ToS Section 6 & Seatbelt separation (`IC-3`):** Native Antigravity runs unmodified via `agy -p` / `agy acp`; third-party seats (`claude`, `codex`, `omp`) route through `swarm-headroom` without spoofing native quotas.
- **Zero-token headroom probing + cold-cache rotation:** `swarm-headroom` scores seat capacity before spawning, trading ~1s probe overhead to avoid mid-task rate-limit stalls.

| Requirement ID | Feature Scope | Section |
|---|---|---|
| `IC-1`, `IC-2`, `IC-3` | Three-layer decoupling, Redis-to-JSON envelope, worktree & Seatbelt/ToS contracts | [Section 1](#1-cross-plane-architecture--interface-contracts-ic-1-ic-2-ic-3) |
| `R2-F1` | Native Gemini 4/3.x & Claude 5.5 model catalog, thinking levels, 512K Neon window, `#878`/`#1432`/`#1245` clamp | [Section 2.1](#21-native-model-catalog-thinking-levels--compaction-clamp-r2-f1) |
| `R2-F2` | Native `Orchestrator` dual-model mode, 2x verify auto-handoff, Enterprise lock | [Section 2.2](#22-native-orchestrator-dual-model-mode-r2-f2) |
| `R2-F3` | Python SDK (`LocalAgentConfig`, `LiteRTAgentConfig`, `LocalOpenAIAgentConfig` + `#127`/`#158`/`#272`) | [Section 2.3](#23-antigravity-python-sdk-r2-f3) |
| `R2-F4` | `agy -p` headless CLI, `stream-json` NDJSON schemas, exit codes, cumulative counters | [Section 2.4](#24-headless-cli-agy--p--stream-json-r2-f4) |
| `R2-F5` | `agy acp` JSON-RPC v1 stdio server & editor integration matrix | [Section 2.5](#25-agent-client-protocol-agy-acp-r2-f5) |
| `R2-F6` | Native subagents (`.agents/agents/*.md`), `/swarm`, `/run-workflow`, `/teamwork` | [Section 2.6](#26-native-multi-agent-orchestration-r2-f6) |
| `R2-F7` | `mcp_config.json` (`stdio` & Streamable HTTP), lazy schema caching, PKCE/ADC, `ui://` | [Section 2.7](#27-model-context-protocol-mcp-config--lazy-loading-r2-f7) |
| `R2-F8` | `hooks.json` lifecycle gates, active canonical tool names, bloat & loop guards | [Section 2.8](#28-lifecycle-hooks-hooksjson-r2-f8) |
| `R2-F9` | Multi-tier auth, GCP/Enterprise PSC TLS DNS, 5h/weekly meters, ToS Section 6 boundary | [Section 2.9](#29-multi-tier-auth-billing-quotas--tos-section-6-r2-f9) |
| `R2-F10` | `swarm` config & 5 seat adapters (`claude`, `codex`, `omp`, `agy`, `cmd`) | [Section 3.1](#31-swarm-configuration--5-seat-adapters-r2-f10) |
| `R2-F11` | 9-step deterministic seat selection pipeline, intelligence bands, Pareto & vendor docks | [Section 3.2](#32-9-step-seat-selection-pipeline-r2-f11) |
| `R2-F12` | `swarm-headroom` zero-token meters, `failover: true`, local GPU spillover & `isolate.py` | [Section 3.3](#33-swarm-headroom-meters-failover--local-gpu-spillover-r2-f12) |
| `R2-F13` | Cold-cache rotation, autocompact budgets & mail coalescing | [Section 3.4](#34-cold-cache-rotation-compaction--mail-coalescing-r2-f13) |
| `R2-F14` | Sidecar gateway (`litellm_config.yaml`, Bifrost `config.json`, OpenRouter) & OTel/Langfuse | [Section 4](#4-layer-3-sidecar-llm-gateway--unified-observability-r2-f14) |
| `R4-F15`, `R4-F16` | Four `IC-5`-validated Mermaid execution diagrams (`flowchart` & `sequenceDiagram`) | [Diagram 1 (§1.5)](#15-diagram-1-three-layer-antigravity-swarm-gateway--otellangfuse-topology), [Diagram 2 (§2.10)](#210-diagram-2-agy--p-stream-json-hooksjson-policy--lazy-mcp-flow), [Diagram 3 (§3.5)](#35-diagram-3-model-per-role-routing-headroom-spillover--failover-flow), [Diagram 4 (§4.5)](#45-diagram-4-cross-vendor-execution-verification-fallback--unified-trace-flow) |

---

## 1. Cross-Plane Architecture & Interface Contracts (`IC-1`, `IC-2`, `IC-3`)

### 1.1 Why Three Decoupled Layers?

Google Antigravity natively unifies Google Gemini (`gemini-4-*`, `gemini-3.*`) and Anthropic Claude (`claude-opus-5-5`, `claude-sonnet-5-5`) with rich IDE/Artifact review, Browser QA, MCP, lifecycle hooks, dual-model Orchestrator mode, and on-device LiteRT execution ([Models Docs](https://antigravity.google/docs/models/), [Local Models SDK](https://antigravity.google/docs/sdk/local-models/)). However, direct inspection of official Antigravity constraints reveals four hard boundaries that a single-harness architecture cannot cross alone:

1. **No native OpenAI GPT/Codex models** exist in the Antigravity App/CLI catalog ([Models Docs](https://antigravity.google/docs/models/)).
2. **No BYOK or custom API endpoints** are supported in Antigravity App/CLI plans ([Plans Docs](https://antigravity.google/docs/plans/)).
3. **No automatic cross-vendor failover or local GPU spillover** exists in Antigravity's built-in `/swarm` mode—workers pause on quota exhaustion without auto-retry ([Antigravity Swarm Docs](https://antigravity.google/docs/swarm/)).
4. **Strict ToS Section 6 boundaries** forbid extracting Antigravity OAuth tokens for third-party tools or wrapping `agy` as a raw inference proxy, while explicitly permitting unmodified `agy -p` and `agy acp` invocations ([Antigravity FAQ](https://antigravity.google/docs/faq/), [`setup.md`](/Users/jeff/.gemini/antigravity/scratch/swarm/docs/setup.md)).

To deliver genuine multi-vendor orchestration, cross-vendor verification, quota-aware failover, local GPU spillover, and unified tracing without violating Antigravity ToS, the orchestration plane is split into **three decoupled layers**:

| Layer | Components | Core Responsibilities | Hard Boundaries |
|---|---|---|---|
| **Layer 1: Antigravity Native Harness** | Antigravity App / IDE, `agy -p`, `agy acp`, `google-antigravity` Python SDK, `/run-workflow`, `hooks.json`, `mcp_config.json` | Developer control plane, Artifact/Browser QA, Gemini 4 + Claude 5.5 execution, `Orchestrator` dual-model runs, LiteRT local inference, policy/telemetry hooks | Invoked strictly via unmodified CLI/ACP/SDK/workflows; never OAuth-scraped or proxy-wrapped ([FAQ](https://antigravity.google/docs/faq/)) |
| **Layer 2: Multi-Vendor Control Plane** | `swarm` (`agent-swarm`) + `swarm-headroom` + Redis Streams | Coordinates unmodified `claude`, `codex`, `omp`, `agy`, and `cmd` seats across disjoint Git worktrees with intelligence bands, Pareto cost docking, cross-vendor verifier penalties (`40`), zero-token quota meters, `failover: true`, and `isolate.py` local spillover | `agy` excluded from `local: true`; coordinator + `swarm spawn` must run outside macOS Seatbelt ([`config.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py), [`spawn.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py)) |
| **Layer 3: Sidecar Gateway & Observability** | LiteLLM Proxy or Bifrost + OpenRouter + OTel Collector / Langfuse OTLP | Unified OpenAI-compatible routing (`cooldown_time`, `fallbacks`, `context_window_fallbacks`) for `omp`, `cmd`, custom-endpoint `claude`/`codex`, MCP tools, and SDK `LocalOpenAIAgentConfig` (via `127.0.0.1` loopback auth bridge); 4-plane OTel + Langfuse `/api/public/otel/v1/traces` | Never consumes scraped Antigravity OAuth; isolated from `local: true` seat telemetry by `isolate.py` ([LiteLLM OTel v2](https://docs.litellm.ai/docs/observability/opentelemetry_v2), [`isolate.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py)) |

### 1.2 `IC-1` Conformance: Task ID, Redis Streams & Envelope Translation

Every task in the system is keyed by a canonical ID `task_<YYYYMMDD>_<short_uuid>` (e.g., `task_20261205_a1b2c3`), mapped 1:1 to a `swarm` room `<room_id>` ([`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md)). Inspection of [`store.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py) (`lines 21, 132–174, 338–352`) confirms `swarm`'s native Redis schema uses `$SWARM_KEY_PREFIX` (default `"swarm"`) for `swarm:stream:<room_id>`, `swarm:cursor:<room_id>:<agent>`, `swarm:presence:<room_id>:<agent>` (`PRESENCE_TTL = 90` s), `swarm:member:<room_id>:<agent>`, `swarm:groups:<room_id>:<agent>`, `swarm:meta:<room_id>`, `swarm:notes:<room_id>:<agent>`, `swarm:moved:<room_id>`, `swarm:lock:spawn:<room_id>`, and `swarm:lock:pool:<pool>`.

Because `swarm`'s native Redis stream entries store `{from, to, topic, reply_to, kind, body, [done_report, cc, sha, status]}` ([`store.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py) `lines 338–352`), the host Coordinator/Bridge translates between `swarm:stream:<room_id>` + `swarm:member:<room_id>:<agent>` (`track`, `harness`, `model`) and the cross-plane `IC-1` JSON envelope pushed to `discord:outbound:<task_id>` or consumed from `discord:inbound:<task_id>`:

| `IC-1` Envelope Field | Source in `swarm` / Antigravity | Concrete Mapping Rule |
|---|---|---|
| `event_id` | Redis Stream Entry ID or generated UUID | `"evt_" + stream_id.replace("-", "_")` (or `uuid4` hex8 for hook events) |
| `task_id` | Room metadata / CLI arg | Canonical `task_<YYYYMMDD>_<short_uuid>` mapped 1:1 to `<room_id>` |
| `track` | `swarm:member:<room_id>:<agent>` (`track` field) | Disjoint track name (e.g., `"track-api"`, `"track-ui"`); `"coordinator"` if room-wide |
| `source` | Origin plane | `"swarm"` for Redis stream posts; `"antigravity"` for `agy -p` / `hooks.json` events |
| `kind` | `swarm send --kind` (`msg\|fyi\|ack\|verdict\|done\|auto\|echo\|system`, plus `question` in [`cli.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/cli.py)), `swarm:member` `state`/`failure_kind` (`blocked` via `RECORD_FAILURE` in [`store.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py)), or hook event | `verdict` -> `"verdict"`; `question` -> `"question"`; member `state == "blocked"` / `failure_kind` -> `"blocked"`; `fyi`/`ack`/`msg`/`auto`/`echo`/`system` -> `"status"`; Discord directive -> `"directive"` |
| `actor` | `swarm:member:<room_id>:<agent>` (`harness`, `model`) + `from` | `{"type": "agent", "id": "<from>", "model": "<model_slug>"}` |
| `payload` | `body`, `sha`, `done_report`, `.artifacts/` paths | `summary` from first 200 chars of `body`; full body path in `details_path`; `sha` from `entry["sha"]` |
| `timestamp_utc` | Redis Stream ID epoch ms or `hooks.json` clock | ISO-8601 UTC (`2026-12-05T01:45:00Z`) |

Example normalized `IC-1` JSON envelope emitted when an Antigravity verifier (`agy-verifier-1`, `gemini-4-neon-high`) posts a cross-vendor verdict on `track-api`:

```json
{
  "event_id": "evt_1764899100123_0",
  "task_id": "task_20261205_a1b2c3",
  "track": "track-api",
  "source": "swarm",
  "kind": "verdict",
  "actor": {
    "type": "agent",
    "id": "agy-verifier-1",
    "model": "gemini-4-neon-high"
  },
  "payload": {
    "summary": "Cross-vendor verification PASS on track-api after fixing edge case in token delta parser.",
    "details_path": ".worktrees/task_20261205_a1b2c3/track-api/.artifacts/reports/verify-agy.md",
    "artifacts": [
      ".worktrees/task_20261205_a1b2c3/track-api/.artifacts/screenshots/api-smoke.png"
    ],
    "sha": "4b9c81d"
  },
  "timestamp_utc": "2026-12-05T01:45:00Z"
}
```

### 1.3 `IC-2` Conformance: Worktrees, `SWARM_BASE`, Container Mounts & Stacked PRs

`swarm` intentionally does not create Git worktrees itself ([`swarm/SKILL.md`](/Users/jeff/.gemini/config/skills/swarm/SKILL.md) `lines 110–118`, [`setup.md`](/Users/jeff/.gemini/antigravity/scratch/swarm/docs/setup.md) `lines 165–168`). Instead, the host Coordinator enforces `IC-2` before spawning any seat:

1. **Disjoint Worktree Creation**: For each track, the Coordinator runs `git worktree add .worktrees/<task_id>/<track>/ -b swarm/<task_id>/<track> <base_sha>`.
2. **`swarm spawn` Binding**: The Coordinator invokes `swarm spawn --room <task_id> --as <agent_id> --role <role> --track <track> --workspace .worktrees/<task_id>/<track>/ --base <base_sha>` (`--as` is mandatory per [`cli.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/cli.py) `line 1418`), which sets the worker subprocess `cwd` to that worktree ([`worker.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) `line 775`) and exports `SWARM_BASE=<base_sha>` ([`spawn.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) `lines 319–320`) so `workspace_snapshot()` diffs accurately against `<base_sha>` for read-only `agy` verifiers ([`worker.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) `lines 1969–1998`).
3. **Container Execution Boundary**: Untrusted build/test/Playwright commands invoked by a seat or hook run inside a per-track container mounting **only** `.worktrees/<task_id>/<track>/` at `/workspace`, with **zero `/var/run/docker.sock` mount** and visual proofs written to `/workspace/.artifacts/screenshots/<step>.png` (`<= 20 MiB`).
4. **Stacked-PR Restack Safety**: When promoting parallel track branches into stacked PR stages (`stack/<epic>/stage-1`, `stage-2`, ...), active linked worktrees checking out those branches are detached or removed before running `git rebase --update-refs` / `git-spice stack restack` in a single restack worktree, respecting `git-rebase(1)`'s exclusion of branches checked out in other worktrees ([`PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md)).

### 1.4 `IC-3` Conformance: macOS Seatbelt Separation & ToS Boundary

Direct inspection of [`spawn.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) (`lines 209–223`) confirms that on macOS (`darwin`), `swarm spawn` calls `ctypes.CDLL("/usr/lib/libSystem.B.dylib").sandbox_check(os.getpid(), None, 0)`. If non-zero (inside macOS Seatbelt), `refuse_if_sandboxed()` aborts with **exit code `4`** before acquiring Redis locks, because child worker processes inherit Seatbelt and cannot drop it ([`architecture.md`](/Users/jeff/.gemini/antigravity/scratch/swarm/docs/architecture.md) `lines 69–70`). Therefore:

- **Control Plane Outside Seatbelt**: The host Coordinator, `swarm spawn`, `swarm worker`, and Redis reside outside macOS Seatbelt (`sandbox_check() == 0`).
- **ToS-Compliant `agy` Dispatch**: Native Antigravity tasks run strictly through unmodified `agy` (`agy -p`, `agy acp`, `google-antigravity` Python SDK, or `/run-workflow`). Sibling `claude`, `codex`, `omp`, and `cmd` seats collaborate on `swarm:stream:<room_id>` with `verifier_vendor_penalty: 40`, `failover: true`, `swarm-headroom`, and `isolate.py` credential scrubbing.

### 1.5 Diagram 1: Three-Layer Antigravity, `swarm`, Gateway & OTel/Langfuse Topology

```mermaid
flowchart TD
  User["Developer / Discord Gateway v10"] -->|"IC-1 task_id & directive"| Coord["Host Coordinator (Outside macOS Seatbelt)"]
  Coord -->|"git worktree add"| WT[".worktrees/&lt;task_id&gt;/&lt;track&gt;/ (IC-2)"]
  Coord -->|"XADD &amp; envelope translate"| Redis["Redis Streams: swarm:stream:&lt;room_id&gt;"]

  subgraph L1["Layer 1: Antigravity Native Harness (ToS Sec. 6 Compliant)"]
    AgyHeadless["Unmodified agy -p (stream-json) / agy acp"]
    AgyNative["Native Orchestrator / Subagents / /run-workflow"]
    AgySDK["Python SDK: LiteRTAgentConfig &amp; LocalOpenAIAgentConfig"]
    HooksMCP["hooks.json Policies &amp; mcp_config.json (Lazy Cache)"]
    AgyHeadless --- HooksMCP
    AgyNative --- HooksMCP
  end

  subgraph L2["Layer 2: swarm + swarm-headroom Control Plane"]
    Spawner["swarm spawn (9-Step Band, Pareto &amp; Vendor Picker)"]
    Meters["swarm-headroom Zero-Token Meters (12s Deadline)"]
    ClaudeSeat["claude Seat (Anthropic)"]
    CodexSeat["codex Seat (OpenAI)"]
    AgySeat["agy Seat (60 KB Read-Only Plan / Writable)"]
    OmpSeat["omp / cmd Seat (Gateway / Local)"]
    LocalGPU["Local GPU Pool (Ollama / mlx-serve / vLLM + isolate.py)"]
    Meters --> Spawner
    Spawner --> ClaudeSeat
    Spawner --> CodexSeat
    Spawner --> AgySeat
    Spawner --> OmpSeat
    Spawner -->|"local prefer/only/below"| LocalGPU
  end

  subgraph L3["Layer 3: Sidecar Gateway &amp; Unified Observability"]
    Loopback["127.0.0.1 Auth Bridge (SDK #35;127 Workaround)"]
    Gateway["LiteLLM Proxy (:4000) / Bifrost Go (:8080)"]
    OpenRouter["OpenRouter Fallback &amp; Multi-Cloud Upstream"]
    OTel["OTel GenAI + Langfuse OTLP/HTTP v4 (/api/public/otel)"]
    Loopback --> Gateway
    Gateway --> OpenRouter
    Gateway -->|"traceparent &amp; OTLP"| OTel
  end

  Coord -->|"IC-3 Native Dispatch"| AgyHeadless
  Coord -->|"swarm spawn"| Spawner
  AgySeat -->|"Unmodified CLI"| AgyHeadless
  AgySDK -->|"Unauthenticated 127.0.0.1"| Loopback
  OmpSeat -->|"OpenAI-compat /v1"| Gateway
  ClaudeSeat -->|"Worktree /workspace"| Sandbox["Task Container (/workspace, zero docker.sock)"]
  CodexSeat -->|"Worktree /workspace"| Sandbox
  AgyHeadless -->|"PostToolUse / PostInvocation / stream-json"| OTel
  Spawner -->|"swarm usage &amp; turn spans"| OTel
```

---

## 2. Layer 1: Google Antigravity Harness & Native Multi-Model Capabilities (`R2-F1`–`R2-F9`)

### 2.1 Native Model Catalog, Thinking Levels & Compaction Clamp (`R2-F1`)

Antigravity natively exposes first-party Google Gemini models alongside partner Anthropic Claude 5.5 models across the App, IDE, `agy` CLI, and `agy acp` ([Models Docs](https://antigravity.google/docs/models/), [Enterprise Docs](https://antigravity.google/docs/enterprise/)):

| Model | CLI Identifier(s) | Thinking Levels | Free / Plus | Pro (Trial / Paid) | Ultra | Enterprise / ADC |
|---|---|---|---|---|---|---|
| **Gemini 4 Neon** | `gemini-4-neon-{low,medium,high,xhigh}` | Low, Medium (def), High, Extra (`xhigh`) | ❌ | ✅ (Paid / eligible trial) | ✅ | ✅ |
| **Gemini 4 Carbon** | `gemini-4-carbon-{low,medium,high}` | Low, Medium (def), High | ❌ | ✅ | ✅ | ✅ |
| **Gemini 4 Hydrogen** | `gemini-4-hydrogen-{low,medium,high,xhigh}` | Low, Medium (def), High, Extra (`xhigh`) | ✅ (default) | ✅ | ✅ | ✅ |
| **Orchestrator** | `"Orchestrator (Neon)"`, `"Orchestrator (Carbon)"`, `gemini-pro-orchestrator-neon`, `gemini-pro-orchestrator` | Configured in `/model` (`--effort`/`/effort` rejected) | ❌ | ✅ | ✅ | ✅ (locked) |
| **Gemini 4 Argon** | `gemini-4-argon-{medium,high}` | Medium, High | ❌ | ❌ | ❌ | ✅ |
| **Gemini 3.8 Flash** | `gemini-3.8-flash-{medium,high}` | Low, Medium, High | ❌ | ❌ | ❌ | ✅ |
| **Gemini 3.7 Flash** | `gemini-3.7-flash-{medium,high}` | Low, Medium, High | ❌ | ❌ | ❌ | ✅ |
| **Gemini 3.6 Flash** | `gemini-3.6-flash-{medium,high}` | Low, Medium, High | ❌ | ❌ | ❌ | ✅ |
| **Gemini 3.1 Pro** | `gemini-3.1-pro-high` / `gemini-3.1-pro-preview` | Low, High | ❌ | ❌ | ❌ | ✅ |
| **Claude Sonnet 5.5** | `claude-sonnet-5-5-{low,medium,high,max}` | Low, Medium (def), High, Max | ❌ | ✅ (Paid non-trial) | ✅ | ✅ (Admin opt-in, token-billed) |
| **Claude Opus 5.5** | `claude-opus-5-5-{low,medium,high,max}` | Low, Medium (def), High, Max | ❌ | ✅ (Paid non-trial) | ✅ | ✅ (Admin opt-in, token-billed) |
| **Nano Banana 2** | Image generation built-in | Non-customizable | ✅ | ✅ | ✅ | ✅ (restricted in `us`/`eu` ADC) |

Key verified architectural behaviors and caveats:
- **512K Neon Window**: Gemini 4 Neon supports up to **512K context tokens** ([Models Docs](https://antigravity.google/docs/models/)).
- **Hybrid Execution Architecture**: Even when a developer or `agy -p` selects Claude Opus 5.5 or Claude Sonnet 5.5 as the primary reasoning/tool model, Antigravity continues running lightweight first-party Gemini models in the background for context management and summarization, consuming first-party Gemini quota/tokens ([Enterprise Docs](https://antigravity.google/docs/enterprise/)).
- **No Silent `--model` Fallback**: Passing an unrecognized `--model` slug to `agy -p` fails loudly with exit code `1` and JSON `status: "ERROR"`, listing valid slugs ([CLI Headless Docs](https://antigravity.google/docs/cli/headless/)).
- **Verified `antigravity-cli` Auto-Compaction Clamp (`#878`, `#1432`, `#1245`)**: Even on models advertised with 1,048,576-token windows (such as Gemini 4 Argon), `antigravity-cli`'s `GetCheckpointConfig` (`CheckpointConfig.MaxTokenLimit`) enforces an internal auto-compaction threshold around ~140k–256,000 tokens (`0x3E800`), silently summarizing older turns, dropping exact symbol names/schemas, and invalidating prompt cache mid-run ([Issue #878](https://github.com/google-antigravity/antigravity-cli/issues/878), [Issue #1432](https://github.com/google-antigravity/antigravity-cli/issues/1432), [Issue #1245](https://github.com/google-antigravity/antigravity-cli/issues/1245)). System mitigations: keep MCP tools lazy-loaded (`R2-F7`), prevent unconditional `PreInvocation` injections (`R2-F8`), and decompose large tracks into fresh subagents or `swarm` turns before reaching ~150k tokens.

### 2.2 Native `Orchestrator` Dual-Model Mode (`R2-F2`)

Antigravity's native `Orchestrator` pairs a high-reasoning **Planner** model with a fast **Executor** model inside a single conversation turn ([Models Docs](https://antigravity.google/docs/models/)):

- **Pro / Ultra Pairings**: Planner options are `Gemini 4 Neon` (default), `Gemini 4 Carbon`, or `Claude Opus 5.5`; Executor options are `Gemini 4 Hydrogen` (default), `Gemini 4 Neon`, or `Claude Sonnet 5.5`. Selecting the same model with different thinking levels triggers handoffs; selecting identical model + thinking level runs directly without handoff.
- **Auto-Handoff Triggers**: Control transfers automatically from Executor back to Planner when friction occurs—specifically **when verification fails twice**, on unexpected interface behavior, or when the user sends a mid-turn steering message ([Models Docs](https://antigravity.google/docs/models/)).
- **Enterprise / ADC Lock & `/effort` Rejection**: In Gemini Enterprise / ADC mode, Orchestrator is locked exclusively to `gemini-pro-orchestrator` (**Gemini 4 Carbon High** planner + **Gemini 4 Hydrogen High** executor); Planner submenus, Orchestrator Settings, Neon/Claude orchestrator pairings, and standalone `--effort` / `/effort` overrides are unavailable and rejected ([Models Docs](https://antigravity.google/docs/models/), [Enterprise Docs](https://antigravity.google/docs/enterprise/)).

### 2.3 Antigravity Python SDK (`R2-F3`)

Installed via `pip install google-antigravity` (plus `litert-lm` for on-device checkpoints), the Python SDK provides three connection configurations ([SDK Overview](https://antigravity.google/docs/sdk/overview/), [SDK Local Models](https://antigravity.google/docs/sdk/local-models/)):

1. **`LocalAgentConfig`** ([`local_connection_config.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_connection_config.py), [`models.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/models.py)):
   - Targets Cloud Gemini API (`GEMINI_API_KEY` or `api_key=...`) or Vertex AI / Gemini Enterprise (`vertex=True` or `GOOGLE_GENAI_USE_VERTEXAI=True` / `GOOGLE_GENAI_USE_ENTERPRISE=True`, `project`, `location`).
   - Defaults: `DEFAULT_MODEL = "gemini-4-hydrogen"`, `DEFAULT_IMAGE_GENERATION_MODEL = "gemini-3.1-flash-lite-image"`, `policies=[policy.confirm_run_command()]`, `workspaces=[os.getcwd()]`. `app_data_dir` (default `~/.gemini/antigravity`) **must be absolute** if overridden, and `skills_paths` cannot be combined with `inline_skills` (raises `ValueError`).
   - Supports `models: list[ModelTarget]` where `ModelTarget.endpoint` is `GeminiAPIEndpoint(base_url, http_headers, api_key, options)` or `VertexEndpoint(base_url, http_headers, project, location, api_key, options)`.
   - Supports multimodal inputs (`from_file("spec.pdf")`, `Image.from_file("chart.png")`), dynamic/static subagents (`CapabilitiesConfig(enable_subagents=True)`, `SubagentConfig`), and Pydantic structured output (`response_schema=Model` -> `await response.structured_output()`) ([SDK Subagents](https://antigravity.google/docs/sdk/subagents/), [SDK Structured Output](https://antigravity.google/docs/sdk/structured-output/)).

2. **`LiteRTAgentConfig`** ([`litert_connection_config.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/litert_connection_config.py), [`litert_connection.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/litert_connection.py)):
   - Runs on-device `.litertlm` checkpoints (e.g., Gemma 4) with `backend` (`'gpu'` default Metal/CUDA, `'npu'`, `'cpu'`), `vision_backend` (auto-detected via `litert_lm.ModelInfo`, requiring `google-antigravity >= 0.1.24` and `litert-lm >= 0.19.1`), `audio_backend`, `enable_speculative_decoding`, `port` (`0` = ephemeral), and `download_if_missing`.
   - Automatically invokes `.lightweight()` (trims tool/system prompt overhead) and configures 64K KV-cache compaction via `derive_litert_compaction_config()` (`max(1024, 65536 - 16384 - 8192) = 40960`, i.e., `token_threshold=40960`), with automatic cross-turn KV prefix caching.
   - **Verified Path Caveats**: Tilde (`~`) is **not** expanded in `model_path` or `cache_dir`, and `cache_dir` **must already exist** on disk before `litert_lm.Engine` initializes.

3. **`LocalOpenAIAgentConfig`** ([`local_openai_connection_config.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_openai_connection_config.py), [`local_openai_connection.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_openai_connection.py), [`localharness.proto`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/proto/localharness.proto)):
   - Connects an Antigravity SDK `Agent` to any OpenAI-compatible `base_url` + `model` (Ollama, LM Studio, vLLM, or sidecar gateway), with explicit `.lightweight()` support.
   - **Verified Issue `#127` & `main` Branch Auth Gap**: Although [Issue #127](https://github.com/google-antigravity/antigravity-sdk-python/issues/127) was marked closed as completed on 2026-10-24, direct inspection of `main` branch source confirms `LocalOpenAIConnectionStrategy._build_harness_config()` still emits only `localharness_pb2.GemmaEndpoint(base_url=self._base_url)`, and `localharness.proto` defines only `message GemmaEndpoint { string base_url = 1; }`. Neither `api_key` nor `http_headers` is accepted on `LocalOpenAIAgentConfig` or forwarded from `ModelTarget.endpoint`. **Design Workaround**: Point `LocalOpenAIAgentConfig` at a **host-local loopback auth-bridge (`http://127.0.0.1:4001/v1`)** (implemented in [Section 4.2](#42-sidecar-gateway-litellm-proxy--openrouter-fallback-r2-f14)) that injects a budget-capped `Authorization: Bearer $LITELLM_VIRTUAL_KEY` + W3C `traceparent` upstream into LiteLLM/Bifrost, or use `LocalAgentConfig` with `GeminiAPIEndpoint` for Gemini-format endpoints.
   - **Schema Normalization Caveats (`#158`, `#272`)**: [Issue #158](https://github.com/google-antigravity/antigravity-sdk-python/issues/158) fixed uppercase JSON Schema enum values (`"OBJECT"`, `"STRING"`) rejected by strict OpenAI-compatible servers; open [Issue #272](https://github.com/google-antigravity/antigravity-sdk-python/issues/272) tracks `normalize_schema` lowercasing property names that match uppercase type keywords (avoid property keys named `OBJECT`, `STRING`, `NUMBER`, etc.).

```python
import os
from pathlib import Path
from pydantic import BaseModel
from google.antigravity import Agent, LiteRTAgentConfig, LocalOpenAIAgentConfig

class TrackPlan(BaseModel):
    files_to_edit: list[str]
    risk_summary: str

# 1. On-device LiteRT checkpoint (expand '~' and pre-create cache_dir explicitly)
cache_dir = Path("~/.cache/litert-lm").expanduser()
cache_dir.mkdir(parents=True, exist_ok=True)
litert_cfg = LiteRTAgentConfig(
    model_path=str(Path("~/models/gemma-4-26b-a4b.litertlm").expanduser()),
    backend="gpu",
    cache_dir=str(cache_dir),
    response_schema=TrackPlan,
)  # .lightweight() and token_threshold=40960 applied automatically

# 2. Sidecar gateway via loopback auth bridge (bypasses Issue #127 GemmaEndpoint auth gap)
gateway_cfg = LocalOpenAIAgentConfig(
    base_url=os.environ.get("AGY_LOOPBACK_GATEWAY_URL", "http://127.0.0.1:4001/v1"),
    model="reasoner-primary",
    workspaces=["./.worktrees/task_20261205_a1b2c3/track-api"],  # illustrative example path
    app_data_dir="/Users/jeff/.gemini/antigravity",
).lightweight()

agent = Agent(config=gateway_cfg)
```

### 2.4 Headless CLI (`agy -p` & `stream-json`) (`R2-F4`)

`agy -p` (`--print`, `--prompt`) provides non-interactive execution with strict `stdout`/`stderr` separation ([CLI Headless Docs](https://antigravity.google/docs/cli/headless/), [CLI Reference](https://antigravity.google/docs/cli/reference/)):

- **Core Flags**: `--output-format text|json|stream-json`, `--input-format text|stream-json` (requires `--output-format stream-json`; ignores `-p`; reads stdin line-by-line until EOF), `--json-schema` (inline JSON, `.json` path, or primitive type populating `structured_output`), `--model <slug>`, `--effort <low|medium|high|xhigh|max>`, `--agent <name>`, `-c`/`--continue`, `--conversation <id>`, `--mode <accept-edits|auto|plan>`, `--sandbox`, `--dangerously-skip-permissions`, `--disable-slash-commands`, `--print-timeout <duration>` (`0s` default = unlimited), `--add-dir <dir>` (repeatable).
- **`auto` Mode Soft-Denial**: Since `v1.5.7`, `agy -p` defaults to `auto` permission mode on non-enterprise accounts (`default` on Business/Enterprise). Unapproved actions in headless mode are **soft-denied**—execution continues and exits `0` with a notice on `stderr` ([CLI Headless Docs](https://antigravity.google/docs/cli/headless/)).
- **Stdin NDJSON (`--input-format stream-json`)**: Accepts `{"event":"user","message":{"content":"..."}}` or `[{"type":"text","text":"..."}]` (`text` is the **only** supported content block type). Unrecognized `event` names are skipped with a `stderr` warning.
- **Stdout NDJSON (`--output-format stream-json`)**:
  - `init` (once at start): `{"event":"init","conversation_id":"<uuid>","init":{"cwd":"...","tools":[...],"permission_mode":"request-review|always-proceed","model":"...","agent":"...","json_schema":{...}}}`
  - `step_update` (per step delta): `{"event":"step_update","step_update":{"conversation_id":"<uuid>","step_index":0,"state":"ACTIVE|DONE","step_type":"user_input|agent_response|tool|checkpoint","tool_name":"...","text_delta":"...","duration_seconds":0.07,"usage":{"input_tokens":0,"output_tokens":0,"thinking_tokens":0,"cache_read_tokens":0,"total_tokens":0},"tool_info":{...},"subagent_info":{"subagents":[...]}}}`
  - `result` (once per turn; identical payload to `--output-format json`): `{"event":"result","result":{"conversation_id":"<uuid>","status":"SUCCESS|ERROR|CANCELED|INTERRUPTED|INVALID|WAITING|RUNNING","response":"...","error":"...","duration_seconds":6.88,"num_turns":1,"structured_output":{...},"json_schema":{...},"usage":{...}}}`
- **Counter Scope Nuance**: In multi-turn `stream-json` sessions, `result.response` is **per-turn**, whereas `result.num_turns`, `result.usage`, and `result.duration_seconds` are **cumulative** across the session ([CLI Headless Docs](https://antigravity.google/docs/cli/headless/)).
- **Exact Exit Codes**:
  - `0`: Clean `SUCCESS` or soft-denied tool in `auto`/`default` mode.
  - `1`: Invalid JSON on stdin, missing `"event"` field, non-`text` block type, unknown `--model` slug, unauthenticated headless run, or failed CI run.
  - `2`: Slash command (`/model`, `/usage`) or `control_request`/`control_response` sent on `stream-json` stdin.

### 2.5 Agent Client Protocol (`agy acp`) (`R2-F5`)

`agy acp` exposes Antigravity as an **ACP protocol version 1** JSON-RPC stdio server identifying as `Antigravity ACP Server`, logging to `~/.gemini/antigravity-cli/log/acp-*.log` ([CLI ACP Docs](https://antigravity.google/docs/cli/acp/), [IDE ACP Docs](https://antigravity.google/docs/ide/extensions/acp/)):

- **Flags**: `--process-per-session` (required for editor-configured HTTP MCP servers), `--ide-mcp-port` (requires `nc` on `PATH`), `--login` (browserless SSH/headless code flow), `--add-dir`, `--agent`, `--sandbox`, `--dangerously-skip-permissions`, `--log-file`, `--disable-telemetry`.
- **Auth & Error `-32000`**: Unauthenticated requests return JSON-RPC error `Authentication required` (code `-32000`). Supported methods: `oauth-personal`, `oauth-business`, `gemini-api-key` (`GEMINI_API_KEY`), `agent-platform` (ADC + `GOOGLE_CLOUD_PROJECT`/`GOOGLE_CLOUD_LOCATION` or `settings.json` `gcp`), and `terminal-login`.
- **Client Model Matrix**: Gemini models are offered in all ACP clients; **Claude 5.5 models** are offered only to JetBrains IDEs (including JetBrains Air), Android Studio, Android Performance Analyzer, Zed, and Xcode ([CLI ACP Docs](https://antigravity.google/docs/cli/acp/)). Note that standalone Antigravity IDE is excluded for Gemini Enterprise ([Enterprise Docs](https://antigravity.google/docs/enterprise/)).

| Editor / IDE | Configuration Location | Concrete Setup |
|---|---|---|
| **Zed** | `settings.json` | `{"agent_servers": {"Antigravity": {"type": "custom", "command": "agy", "args": ["acp"]}}}` |
| **JetBrains IDEs** | `~/.jetbrains/acp.json` (AI Assistant plugin) | `{"agent_servers": {"Antigravity": {"command": "/usr/local/bin/agy", "args": ["acp"]}}}` |
| **Xcode** | Settings > Intelligence > Agents > Add an Agent | Command: `/usr/local/bin/agy` (tilde `~` **not** expanded), Arguments: `acp` |
| **Android Studio** | Built-in ACP Registry | Select **Antigravity** directly from the IDE ACP Registry |
| **VS Code** | Community ACP Client extension (`settings.json`) | `{"acp.agents": {"Antigravity": {"command": "agy", "args": ["acp"]}}}` |

### 2.6 Native Multi-Agent Orchestration (`R2-F6`)

Antigravity includes four complementary native multi-agent primitives ([Subagents Docs](https://antigravity.google/docs/subagents/), [Antigravity Swarm Docs](https://antigravity.google/docs/swarm/), [Dynamic Workflows Docs](https://antigravity.google/docs/dynamic-workflows/), [Teamwork Docs](https://antigravity.google/docs/teamwork/)):

1. **Custom Subagents (`.agents/agents/<name>.md`)**:
   - Discovered in `.agents/agents/<name>.md` (or `<name>/agent.md`), `~/.gemini/config/agents/<name>.md`, and `<plugin>/agents/`. Built-in subagents are `research`, `browser`, and `self`.
   - `invoke_subagent` supports workspace modes `inherit`, `branch` (isolated Git worktree auto-cleaned on kill), and `share`; max nesting depth is **10 levels**; states are `Running`, `Idle` (auto-wakes via `send_message` / `@name` preserving context), and `Killed`.
   - **Verified Bug**: Misspelled or unmapped tool names in `tools:` can cause the subagent process to hang during execution ([Subagents Docs](https://antigravity.google/docs/subagents/)).

   ```markdown
   ---
   name: track-verifier
   description: Cross-model read-only verifier for a track worktree
   tools:
     - read_file
     - run_command
     - call_mcp_tool
   mainAgent: false
   subagent: true
   model: pro
   commandExecutionPolicy: sandbox
   mcpServers: []
   skills: []
   ---
   Inspect the git diff against SWARM_BASE, run the track test suite, and report PASS or FAIL with exact file/line evidence.
   ```

2. **Native `/swarm`**: Turns the main conversation into Coordinator + named `@worker`s + `@verifier` (recommended 1 verifier per 2–4 workers) + `@monitor` (posts only if all agents go silent before completion) on a shared public board (`@name`, `@group`, `@all`). Idle `Waiting` workers consume **zero tokens**. Supports cross-model steering (e.g., running `@verifier` on a different model than `@worker`s), **but pauses on quota exhaustion without auto-retry** until manually messaged, model-switched, or a board post arrives ([Antigravity Swarm Docs](https://antigravity.google/docs/swarm/)).
3. **Native `/run-workflow` (Dynamic Workflows)**: Generates and executes an embedded background Python >= 3.8 script (`ANTIGRAVITY_PYTHON` override) exposing `phase()`, `log()`, `agent()`, `parallel()` (cancels siblings if one fails), `pipeline()`, and `await trajectory()`, plus `args`, `CONVERSATION_ID`, `STEP_INDEX`, `WORKSPACES`. Each `agent()` supports `model` (`inherit`, `flash_lite`, `flash`, `pro`), `type_name`, `workspace` (`inherit`, `branch`, `share`), and returns JSON-Schema-validated results via `finish` ([Dynamic Workflows Docs](https://antigravity.google/docs/dynamic-workflows/)):

   ```python
   # Executed inside Antigravity /run-workflow background Python runtime
   phase("parallel-spec-audit")
   findings = await parallel(
       ["track-api", "track-ui"],
       lambda track: agent(
           prompt=f"Audit {track} against OpenAPI & Gherkin contracts.",
           model="flash",
           workspace="branch",
           schema={"type": "object", "properties": {"ok": {"type": "boolean"}, "gaps": {"type": "array", "items": {"type": "string"}}}, "required": ["ok", "gaps"]},
       ),
   )
   phase("final-synthesis")
   summary = await agent(prompt=f"Synthesize gaps: {findings}", model="pro")
   ```

4. **Native `/teamwork`** (paid plans): Runs a two-phase structured workflow—Phase 1 scoping interview producing an artifact, followed by Phase 2 `Sentinel` + `Project Orchestrator` + `Explorers` + `Workers` (exclusive file ownership in `~/teamwork_projects/{PROJECT_NAME}`) + `Critic`, `Challenger`, `Auditor`, and `Success Auditor` gates across 5 workflow paths and 3 integrity modes (`development`, `demo`, `benchmark`) ([Teamwork Docs](https://antigravity.google/docs/teamwork/)).

### 2.7 Model Context Protocol (MCP Config & Lazy Loading) (`R2-F7`)

In the runtime implementation, `orchestrator agent-mcp` (`src/orchestrator/agent_mcp.py`) provides workers (`claude -p --mcp-config .artifacts/mcp_config.json` and `agy`) with direct stdio MCP tools (`declare_hypothesis`, `ask_human`, `publish_proof`, `propose_verdict`) and the `orchestrator://learnings` resource backed by `.orchestrator/learnings.md`, replacing brittle stdout heuristics. Simultaneously, `orchestrator experiment` (`src/orchestrator/experiment.py`) orchestrates competing tracks (`track-a` Claude Code vs. `track-b` Antigravity) verified in `--network=none` containers and judged by a Blind Verifier.

Antigravity discovers MCP configs at `~/.gemini/config/mcp_config.json` (exists locally, 0 bytes), `<workspace>/.agents/mcp_config.json`, and `<plugin-root>/mcp_config.json`, managed via `/mcp` or `agy mcp add|remove|list|enable|disable` ([MCP Docs](https://antigravity.google/docs/mcp/)). Note that `./scripts/mcp-tools.js` below (and `./scripts/*.sh` in Section 3.1) are illustrative runtime script paths, not files committed in this planning repository:

```json
{
  "mcpServers": {
    "sidecar-tools": {
      "command": "node",
      "args": ["./scripts/mcp-tools.js"],
      "env": { "LITELLM_URL": "http://127.0.0.1:4000/v1" },
      "cwd": "/workspace",
      "disabled": false,
      "enabledTools": ["query_traces", "run_container_gate"],
      "disabledTools": ["dangerous_admin"],
      "timeoutSeconds": 180,
      "tools": {
        "run_container_gate": {
          "eager": false,
          "background": "always"
        }
      }
    },
    "vertex-mcp": {
      "serverUrl": "https://mcp.googleapis.com/mcp/",
      "authProviderType": "google_credentials",
      "timeoutSeconds": 300
    },
    "oauth-mcp": {
      "serverUrl": "https://mcp.dev-ai-system.internal/mcp/",
      "headers": { "X-Env": "dev" },
      "oauth": {
        "clientId": "antigravity-dev-client",
        "clientSecret": "env_injected_secret"
      },
      "timeoutSeconds": 180
    }
  }
}
```

Key verified MCP constraints and behaviors ([MCP Docs](https://antigravity.google/docs/mcp/)):
- **Supported Transports Only**: `command` (`stdio`) or `serverUrl`/`url` (**Streamable HTTP**). Legacy HTTP+SSE (`httpUrl`, `sseUrl`) is **unsupported**.
- **Lazy vs. Eager Schema Loading**: By default (`eager: false`), Antigravity writes tool schemas to `<app-data-dir>/mcp/<serverName>/<toolName>.json` (`~/.gemini/antigravity/mcp/...` for App/IDE; `~/.gemini/antigravity-cli/mcp/...` for CLI) plus optional `instructions.md`. The agent inspects schemas on disk and invokes `call_mcp_tool(ServerName, ToolName, Arguments)`, avoiding prompt bloat (critical given the 256K compaction clamp `#1432`/`#1245`). Setting `"eager": true` pre-registers `mcp_<serverName>_<toolName>` upfront (evaluated after `enabledTools`/`disabledTools`); disk-write failure falls back to eager. Supports dynamic `notifications/tools/list_changed`.
- **Timeouts (`timeoutSeconds`)**: Defaults to **180s per tool call** and **300s to connect/list tools**. A positive integer overrides **both** limits; `-1` disables both; `0` or omitted keeps defaults.
- **OAuth 2.0 PKCE (`S256`) & `google_credentials`**:
  - `authProviderType: "google_credentials"` injects Google ADC (`gcloud auth application-default login` + `set-quota-project`) **only** when `serverUrl` matches `*.googleapis.com`, `*.google.com`, `localhost`, or `unix://`.
  - OAuth 2.0 PKCE (`S256` required) checks `/.well-known/oauth-protected-resource` + `/.well-known/oauth-authorization-server` in order: (1) manual `oauth.clientId`/`clientSecret`, (2) **CIMD** via `https://antigravity.google/oauth/client-metadata.json` (`token_endpoint_auth_method: "none"`), (3) **DCR** (RFC 7591). Redirect URIs: `https://antigravity.google/oauth-callback` (local App/CLI/IDE, DCR `client_name: "Google Antigravity"`) vs `https://antigravity.google.com/oauth/callback` (Remote Agents, DCR `client_name: "Google Antigravity Remote"`). **Caveat**: Remote Agents does **not** support CIMD (requires DCR or pre-registered client). Tokens cache in `~/.gemini/antigravity/mcp_oauth_tokens.json`.
- **MCP Apps (`ui://`)**: Tools referencing a `ui://` HTML resource render inline/side-panel/full-page in Antigravity App and fall back to plain text in CLI/headless surfaces. Permissions use `mcp(server/tool)`, `mcp(server/*)`, `mcp(*)`.

### 2.8 Lifecycle Hooks (`hooks.json`) (`R2-F8`)

Antigravity loads hooks from `.agents/hooks.json`, `~/.gemini/config/hooks.json`, and `<plugin-root>/hooks.json` (inspectable via `/hooks`; hooks inside `~/.gemini/antigravity-cli/settings.json` are **ignored**) ([Hooks Docs](https://antigravity.google/docs/hooks/)). Note that `PreToolUse` and `PostToolUse` wrap handlers in `{"matcher": "<regex>", "hooks": [...]}`, whereas `SessionStart`, `PreInvocation`, `PostInvocation`, and `Stop` take a flat array of command handlers directly under the event key (handler `type` defaults to `"command"`, `timeout` defaults to `30`s):

```json
{
  "dev-ai-governance": {
    "enabled": true,
    "SessionStart": [
      { "type": "command", "command": "./scripts/hooks/otel_session_start.sh", "timeout": 10 }
    ],
    "PreToolUse": [
      {
        "matcher": "read_file|write_file|edit_file|run_command|call_mcp_tool|mcp_.*",
        "hooks": [
          { "type": "command", "command": "./scripts/hooks/pre_tool_policy.py", "timeout": 15 }
        ]
      }
    ],
    "PostToolUse": [
      {
        "matcher": "*",
        "hooks": [
          { "type": "command", "command": "./scripts/hooks/post_tool_otel.py", "timeout": 10 }
        ]
      }
    ],
    "PreInvocation": [
      { "type": "command", "command": "./scripts/hooks/pre_invocation_guard.py", "timeout": 10 }
    ],
    "PostInvocation": [
      { "type": "command", "command": "./scripts/hooks/post_invocation_otel.py", "timeout": 10 }
    ],
    "Stop": [
      { "type": "command", "command": "./scripts/hooks/stop_verify_guard.py", "timeout": 15 }
    ]
  }
}
```

Verified stdin/stdout contracts and mandatory guards ([Hooks Docs](https://antigravity.google/docs/hooks/)):
- **Common CamelCase Stdin Fields**: `conversationId`, `workspacePaths`, `transcriptPath` (`<app_data_dir>/brain/<conversationId>/.system_generated/logs/transcript.jsonl`), `artifactDirectoryPath`, `modelName`, `lastUserInput`, `hookEventName`, `cwd`.
- **Active Canonical Tool Names Only**: `PreToolUse`/`PostToolUse` regex matchers compare verbatim against active canonical names (`read_file`, `write_file`, `edit_file`, `run_command`, `search_web`, `manage_task`, `schedule`, `call_mcp_tool`, `mcp_<srv>_<tool>`, `invoke_subagent`, `define_subagent`, `send_message`, `manage_subagents`, `ask_question`, `generate_image`, `browser_*`). Legacy retired names (`view_file`, `write_to_file`, `replace_file_content`) are **not** rewritten and will never fire.
- **`PreToolUse` / `PostToolUse`**: Receive `toolCall` (`{id, name, args}`) and `stepIdx`; `PostToolUse` also receives `error` and returns `{}`. `PreToolUse` returns `{"decision": "allow|auto_approve|deny|ask|force_ask|deny_unless_prior_grant", "reason": "...", "overwrite": {...}, "permissionOverrides": [...]}`.
- **`PreInvocation` Context-Bloat Guard**: Receives `invocationNum` (0-indexed) and `initialNumSteps`; returns `injectSteps` (`systemMessage`, `userMessage`, `errorMessage`, deprecated `ephemeralMessage`) and `terminationBehavior` (`"terminate"` or `""`). Because injected `systemMessage`/`userMessage` steps persist permanently in conversation history, the hook **must** hash prior state and inject only on state changes (e.g., new `IC-1` Discord directive) to avoid exhausting context.
- **`PostInvocation`**: Returns `injectSteps` + `terminationBehavior` (`"force_continue"` | `"terminate"` | `""`).
- **`Stop` `continuationActive` Guard**: Receives `executionNum`, `terminationReason` (`NO_TOOL_CALL`, `MAX_INVOCATIONS`, `ERROR`, `TERMINAL_CUSTOM_HOOK`, etc.), `fullyIdle` (required), and `continuationActive` (`true` when `executionNum > 0`). Returning `{"decision": "continue", "reason": "..."}` without checking `if data.get("continuationActive"): return {"decision": "allow"}` creates an infinite continuation loop.

### 2.9 Multi-Tier Auth, Billing, Quotas & ToS Section 6 (`R2-F9`)

Antigravity supports five distinct billing/authentication tiers ([Plans Docs](https://antigravity.google/docs/plans/), [Workspace Docs](https://antigravity.google/docs/workspace/), [Pay-As-You-Go Docs](https://antigravity.google/docs/pay-as-you-go/), [Enterprise Docs](https://antigravity.google/docs/enterprise/)):

1. **Personal OAuth** (Free / AI Plus / AI Pro / AI Ultra): Cached OAuth login; Pro/Ultra enforce 5-hour + weekly rolling limits grouped into **`Gemini Models`** vs **`Claude and GPT models`** (`/usage` / `/quota`), with optional AI Credit overages (`Never`/`Always`, `useG1Credits`, `/credits`) ([CLI Usage Docs](https://antigravity.google/docs/cli/commands/usage/), [CLI Credits Docs](https://antigravity.google/docs/cli/commands/credits/)). Free/Plus refresh weekly without a 5-hour cycle.
2. **Google Workspace Account**: Receives only `Antigravity Starter Quota` (no paid plans or AI credits); must upgrade via personal account, GCP Pay As You Go, or Gemini Enterprise ([Workspace Docs](https://antigravity.google/docs/workspace/)).
3. **`GEMINI_API_KEY`** (CLI & SDK only): Sets `modelProvider: "gemini"` and bills Google AI Studio token rates ([CLI Reference](https://antigravity.google/docs/cli/reference/)).
4. **GCP Pay-As-You-Go** (App `v2.31.0+`, CLI `v1.4.11+`): Bills per token to `aiplatform.googleapis.com` (`roles/aiplatform.user` / `roles/aiplatform.endpoints.predict`), zero included quota, telemetry off, Claude enabled via Model Garden ([Pay-As-You-Go Docs](https://antigravity.google/docs/pay-as-you-go/)).
5. **Gemini Enterprise** (Standard $10/mo, Plus $15/mo, or Pay-as-you-go `roles/discoveryengine.agentspaceUser`): Supports Google Cloud SSO, **BYOID/WIF** (*Use Advanced SSO Config* with `locations/global/workforcePools/...`), and **Headless ADC** (`gcloud auth application-default login` + `AGY_ADC_AUTH=true` or `"enableAdc": true` in `~/.gemini/config/config.json`—confirmed absent in local [`config.json`](/Users/jeff/.gemini/config/config.json)).
   - **Enterprise Regional PSC TLS Caveat**: Global PGA VIPs (`private.googleapis.com`, `restricted.googleapis.com`) serve a single-level `*.googleapis.com` wildcard cert that fails `x509` TLS verification for `businessaicode.{us,eu}.rep.googleapis.com`. Fix: deploy **regional PSC endpoints + Private Cloud DNS zones** for `*.rep.googleapis.com` while keeping global PSC/PGA routing for `businessaicode.googleapis.com` and `cloudcode-pa.googleapis.com` ([Enterprise Docs](https://antigravity.google/docs/enterprise/)).

**Strict ToS Section 6 Compliance Boundary** ([FAQ](https://antigravity.google/docs/faq/), [`setup.md`](/Users/jeff/.gemini/antigravity/scratch/swarm/docs/setup.md) `lines 90–108`):

| Prohibited (Never Implement) | Permitted (Design Standard) |
|---|---|
| Extracting Antigravity OAuth tokens into `omp`, `Claude Code`, `OpenCode`, or `litellm` | Invoking unmodified `agy -p`, `agy acp`, custom subagents, MCP, `hooks.json`, `/run-workflow` |
| Wrapping `agy` as a raw OpenAI/LLM proxy for external agent loops | Running `claude`, `codex`, `omp`, `agy`, `cmd` as peer unmodified seats in `swarm` |
| Sharing/pooling/reselling one user's personal Antigravity plan across multiple users | Using `GEMINI_API_KEY`, GCP Pay-As-You-Go, or Gemini Enterprise for multi-user/CI workloads |

### 2.10 Diagram 2: `agy -p` Stream-JSON, `hooks.json` Policy & Lazy MCP Flow

```mermaid
sequenceDiagram
  autonumber
  participant Coord as "Host Coordinator (swarm worker)"
  participant Agy as "Unmodified agy -p (--input-format stream-json)"
  participant Hook as "hooks.json Scripts (PreInvocation / PreToolUse / Stop)"
  participant MCP as "MCP Cache and Server (stdio / Streamable HTTP)"

  Coord->>Agy: "Spawn process and send user NDJSON event on stdin"
  Agy-->>Coord: "stdout init (conversation_id, tools, model)"
  Agy->>Hook: "SessionStart stdin (conversationId, transcriptPath)"
  Hook-->>Agy: "stdout injectSteps (only if state changed)"
  Agy->>Hook: "PreInvocation stdin (invocationNum=0, initialNumSteps)"
  Hook-->>Agy: "stdout {} (context-bloat guard skips repeat inject)"
  Note over Agy,MCP: "Lazy MCP default: schemas cached in app_data_dir/mcp/srv/tool.json"
  Agy->>Hook: "PreToolUse stdin (toolCall.name='call_mcp_tool', stepIdx)"
  Hook-->>Agy: "stdout {'decision':'allow', 'overwrite':{...}}"
  Agy->>MCP: "call_mcp_tool(ServerName, ToolName, Args) [timeoutSeconds=180]"
  MCP-->>Agy: "Tool result (or ui:// resource fallback in CLI)"
  Agy->>Hook: "PostToolUse stdin (toolCall.id, error)"
  Hook-->>Agy: "stdout {}"
  Agy-->>Coord: "stdout step_update (ACTIVE/DONE, delta tokens)"
  Agy->>Hook: "Stop stdin (terminationReason, fullyIdle, continuationActive)"
  alt "continuationActive is false and tests pending"
    Hook-->>Agy: "stdout {'decision':'continue', 'reason':'Run verify'}"
  else "continuationActive is true or clean"
    Hook-->>Agy: "stdout {'decision':'allow'}"
  end
  Agy-->>Coord: "stdout result (per-turn response, cumulative num_turns and usage)"
```

---

## 3. Layer 2: `swarm` + `swarm-headroom` Multi-Vendor Control Plane (`R2-F10`–`R2-F13`)

### 3.1 `swarm` Configuration & 5 Seat Adapters (`R2-F10`)

`swarm` loads configuration from `$SWARM_CONFIG`, else `~/.config/swarm/config.yaml`, else `~/.config/messagebus/swarm.yaml` ([`config.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py) `lines 35–42`). Below is the complete, production-ready `~/.config/swarm/config.yaml` integrating Antigravity (`agy` read-only + writable), Anthropic (`claude`), OpenAI (`codex`), sidecar-backed `omp`, `cmd`, `swarm-headroom`, local GPU spillover, failover, and context budgeting:

```yaml
seats:
  claude:
    kind: claude
    launcher: [claude]
    pool: claude-sub
    meter: claude
    weight: 1.0
  codex:
    kind: codex
    launcher: [codex]
    pool: codex-sub
    meter: codex
    weight: 1.0
  agy:
    kind: agy
    command: [agy]
    writes: false                      # Default for agy: --sandbox --mode plan + 60 KB snapshot
    pool: agy-gemini
    meter: { agy: "Gemini Models" }
    weight: 1.0
  agy-writer:
    kind: agy
    command: [agy]
    writes: true                       # Explicit opt-in: --dangerously-skip-permissions + --resume
    pool: agy-gemini
    meter: { agy: "Gemini Models" }
    weight: 0.9
  omp-gateway:
    kind: omp
    launcher: [omp]
    pool: sidecar-gateway
    meter: { command: ["./scripts/gateway_meter.sh"] }  # illustrative example path
    weight: 0.85
  cmd:
    kind: cmd
    command: ["./scripts/custom_seat.sh"]  # illustrative example path
  local-ollama:
    kind: codex
    local: true
    launcher: [codex]                  # Local launcher must be 1 word, non-wrapper
    endpoint: http://127.0.0.1:11434/v1
    probe: http://127.0.0.1:11434/v1/models
    pool: mac-gpu
    capacity: 2
  local-mlx:
    kind: claude
    local: true
    launcher: [claude]
    endpoint: http://127.0.0.1:11234
    probe: http://127.0.0.1:11234/v1/models
    pool: mac-gpu
    capacity: 2

models:
  - model: gpt-*-astra
    index: 61
    seats: [codex]
    effort: medium
  - model: gemini-4-neon-high
    index: 58
    seats: [agy, agy-writer]           # Effort encoded in slug; agy adapter omits --effort
  - model: claude-opus-5-5
    index: 56
    seats: [claude]
    effort: medium
  - model: gpt-*-sol
    index: 55
    seats: [codex]
    effort: medium
  - model: claude-sonnet-5-5
    index: 52
    seats: [claude]
    effort: high
  - model: gemini-4-hydrogen-high
    index: 46
    seats: [agy, agy-writer]
  - model: gpt-*-terra
    index: 38
    seats: [codex]
    effort: medium
  - model: claude-haiku-5-5
    index: 30
    seats: [claude]
    effort: medium
  - model: sidecar-gateway/openrouter-sonnet-fallback
    index: 50
    seats: [omp-gateway]
    effort: high
    roles: [worker, verifier-lite]     # index 50 is below deep (56..62); omit deep
  - model: qwen3-coder-30b
    index: 43
    seats: [local-ollama, local-mlx]
    roles: [worker, verifier-lite]
  - model: qwen3-14b
    index: 36
    seats: [local-ollama, local-mlx]
    roles: [simple]                    # index <= 40 required by config.py local_candidates() for simple

roles:
  simple:        { min: 24, max: 40, writes: true }
  worker:        { min: 41, max: 55, writes: true }
  deep:          { min: 56, max: 62, writes: true }
  verifier:      { min: 56, max: 62, writes: false }
  verifier-lite: { min: 48, max: 55, writes: false }

headroom:
  daily_pct: 14.0
  floor_pct: 5.0
  refresh_minutes: 10.0

local:
  roles: [simple, worker]
  hours: ["23:00-07:00"]
  days: [sat, sun]                     # Weekend days only; Mon-Fri daytime spillover governed by hours + below: 20.0
  below: 20.0

pareto_weight: 30.0
pareto_margin: 5.0
unknown_score: 0.0
spread_penalty: 10.0
verifier_vendor_penalty: 40.0
vendor_penalty: 5.0
failover: true
cold_minutes: 60.0
cold_context_tokens: 150000.0
compact_tokens: 400000.0
idle_compact_tokens: 120000.0
idle_compact_seconds: 120.0
coalesce_seconds: 3.0
stall_minutes: 15.0
claude_flags: "--permission-mode acceptEdits --allowedTools Edit Write Read Glob Grep Bash(git:*) Bash(gh:*) Bash(swarm:*) Bash(python:*) Bash(pytest:*) Bash(ls:*) Bash(cat:*) Bash(mkdir:*)"
```

**Seat Endpoint & Provider Wiring Notes**:
- **`omp-gateway` (`~/.omp/agent/models.yml`)**: Non-local `omp` seats select models as `<provider-id>/<model-id>` ([`omp` `providers.md`](https://raw.githubusercontent.com/can1357/oh-my-pi/main/docs/providers.md), [`omp` `models.md`](https://raw.githubusercontent.com/can1357/oh-my-pi/main/docs/models.md)). Define `sidecar-gateway` in `~/.omp/agent/models.yml` pointing at LiteLLM (`http://127.0.0.1:4000/v1`, or Bifrost `http://127.0.0.1:8080/v1`) with `authHeader: true` and a budget-capped `LITELLM_VIRTUAL_KEY` environment variable:

```yaml
providers:
  sidecar-gateway:
    baseUrl: http://127.0.0.1:4000/v1
    api: openai-completions
    apiKey: LITELLM_VIRTUAL_KEY
    authHeader: true
    models:
      - id: openrouter-sonnet-fallback
        name: OpenRouter Sonnet via Sidecar Gateway
        contextWindow: 200000
        maxTokens: 16384
```

- **`local-mlx` (`kind: claude`) Protocol Compatibility**: Because `local-mlx` uses `kind: claude`, `isolate.py` sets `ANTHROPIC_BASE_URL=http://127.0.0.1:11234` ([`seats.md`](/Users/jeff/.gemini/antigravity/scratch/swarm/docs/seats.md) `line 366`), which requires the local `:11234` server (e.g., `oMLX` or an Anthropic-compatible adapter) to expose an **Anthropic Messages-compatible `/v1/messages`** endpoint. If your local MLX server exposes only OpenAI `/v1/chat/completions`, configure that seat as `kind: codex` or `kind: omp` instead ([`seats.md`](/Users/jeff/.gemini/antigravity/scratch/swarm/docs/seats.md) `lines 367–368`).

Direct inspection of [`worker.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) (`lines 1810–1956`) and [`config.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py) (`lines 16–394`) establishes exact adapter mechanics:

| Seat `kind` | First Wake Invocation (`worker.py`) | Subsequent Wake / Session | `effort` Translation | Auto-Post, Usage & Guardrails |
|---|---|---|---|---|
| `claude` (`1810–1832`) | `<launcher> -p --output-format stream-json --verbose <claude_flags> [--autocompact N] --session-id <uuid> --append-system-prompt <sys> [--model M] [--effort E] [--settings JSON]` | `--resume <uuid>` (`<agent>.<key>.session`); prompt on `stdin` | `--effort <E>` | Cumulative `total_cost_usd` (`SESSION_TOTALS["claude"]`); `call_context_of` reads `assistant` events (`cold_minutes` eligible) |
| `codex` (`1835–1855`) | `<launcher> [local_flags] exec --json -s workspace-write --skip-git-repo-check [-m M] [-c model_reasoning_effort=E] [-c model_auto_compact_token_limit=N] -` | `exec resume ... <sid> -`; prompt on `stdin`; supports `*` wildcard resolved via `$CODEX_HOME/models_cache.json` | `-c model_reasoning_effort=<E>` | Auto-posts `agent_message` (`kind=auto`/`echo`); `turn.completed` cumulative `in`/`cached`/`out`; cost estimated via `rates.lookup` (`~`) |
| `omp` (`1880–1902`) | `<launcher> [--profile P] [--config <omp.config.yml>] -p --mode json --session-dir <dir> [--model M] [--thinking E] <sys + prompt>` | `-c <prompt>` (`<agent>.<key>.omp/`); `stdin=None` | `--thinking <E>` | Parses `turn_end` (`fresh = input + cacheWrite`, `cached = cacheRead`, `cost = usage.cost.total`); records `peak_context` |
| `agy` (`writes: false`, default) (`1904–1942`) | `<cmd> --sandbox --mode plan --disable-slash-commands --output-format json [--model M] --print=<sys + AGY_NOTE + prompt + workspace_snapshot>` | **No `--resume`**—fresh snapshot every wake; `SNAPSHOT_LIMIT = 60_000` bytes, `AGY_ARGV_LIMIT = 120_000` bytes | **Omitted** (effort encoded in model slug) | `replies_on_stdout() == True`; always auto-posts `obj["response"]` (`auto`/`echo`); cumulative tokens (`~` cost); no `peak_context` |
| `agy` (`writes: true`) (`1916–1929`) | `<cmd> --dangerously-skip-permissions --disable-slash-commands --output-format json [--model M] --print=<sys + prompt>` | Adds `--resume <sid>` before `--model`; `AGY_ARGV_LIMIT = 120_000` still enforced | **Omitted** | Can call `swarm send`; auto-posts `obj["response"]` only if no post since `head`; cumulative tokens (`~` cost) |
| `cmd` (`1945–1947`) | `<command>` or `shlex.split($SWARM_SEAT_CMD)` | Same; prompt on `stdin` | **Omitted** (also ignores `--model`) | Optional JSON lines with `usage` / `total_cost_usd` (last wins); auto-posts stdout if seat did not post |

Additional verified runtime guards ([`worker.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py), [`isolate.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py)):
- **`auto` / `echo` Ping-Pong Loop Guard**: `auto_kind()` tags an auto-posted reply as `kind="echo"` whenever all triggering posts were `auto` or `echo`; `read_deliverable()` skips `echo` posts unless `body == "__SHUTDOWN__"` (`lines 431, 1729–1732`).
- **`refuse_terminator()` `--` Guard**: `claude_flags`, `$SWARM_CLAUDE_FLAGS`, `launcher`, and `agy` `command` arrays must never contain `"--"` so appended flags (`--settings`, `--model`) cannot become prompt text ([`isolate.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py) `lines 85–90`, [`config.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py) `lines 60–63, 207–212`).
- **Idle Kill & Stale Resume**: Worker turns time out after `SWARM_SEAT_TIMEOUT = 7200` s (exit `124`); stale `--resume` IDs automatically drop `.session` and retry fresh (`lines 738–747`).

### 3.2 9-Step Seat Selection Pipeline (`R2-F11`)

When `swarm spawn --room R --as <agent_id> --role ROLE [--track T]` runs (without `--harness`/`--model` pinning), [`spawn.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) (`lines 105–201`) and [`config.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py) (`lines 456–711`) execute a deterministic **9-step selection pipeline**:

1. **Prefetch Outside Locks**: Unless `--harness` is set or room local mode is `only`, runs external `picker` (`PICKER_TIMEOUT = 20` s) or `headroom.scores()` restricted to `seats_in_band(cfg, role)` before touching Redis locks.
2. **Acquire Redis Locks**: Acquires `swarm:lock:spawn:<room>` (`LOCK_WAIT = 50` s, `LOCK_LIFE = 120` s), re-reads room `local_mode`, and acquires `swarm:lock:pool:<pool>` in sorted pool order if local seats are eligible (retries up to `SCORE_ATTEMPTS = 3` on `NeedScores`).
3. **Role Band & Write-Eligibility Filter**: Filters `models[]` to `min <= index <= max` across default bands (`simple: 24-40`, `worker: 41-55`, `deep: 56-62`, `verifier: 56-62 (writes: false)`, `verifier-lite: 48-55 (writes: false)`), enforces `roles` allowlists, drops `writes: false` seats if `band.get("writes", True)` is true, and excludes seats with active non-overdue block marks (`auth`, `pool`, `plan`).
4. **Tier Classification**: Orders candidates by meter freshness tier: `METERED (0) < FAILED (1) < OVERDUE (2) < OVERDUE_THROTTLED (3)`; any `"throttled"` seat is excluded.
5. **Pool `spread_penalty`**: Subtracts `spread_penalty * load.get(pool, 0)` (default `10.0` per live non-retired member in that pool, excluding self on respawn).
6. **Pareto Cost Dock**: Using `~/.config/swarm/ratings.json` (`swarm ratings fetch` / `$SWARM_RATINGS`), compares each candidate against the cheapest `METERED` candidate whose intelligence is `>= round(index) - pareto_margin` (default `5.0`, `PRICE_FLOOR = 0.001`). Subtracts `pareto_weight * log2(max(task_usd, 0.001) / cheapest)` (default `pareto_weight: 30.0`). Unrated candidates receive the `worst` dock among rated `METERED` candidates.
7. **Local Candidate Admission**: In unset (`off`) mode, local seats join undocked (`band["min"]` waived, `band["max"]` enforced) if `role in local.roles` and either `local.hours`/`local.days` window is open or `max(METERED cloud pre-Pareto score) <= local.below`.
8. **Vendor Diversity Dock**: Resolves vendor (`'local'` if `local: true`, else prefix `claude-` -> `anthropic`, `gpt-` -> `openai`, `gemini-` -> `google`, else `KIND_VENDORS[kind]`):
   - **Read-only (`writes: false`) with `--track T`**: Docks any vendor that wrote on track `T` (live or retired) by **`verifier_vendor_penalty` (`40.0`)**—enforcing cross-vendor verification while gracefully permitting single-vendor fallback if no other vendor exists.
   - **Writing roles**: Docks `vendor_penalty` (`5.0`) per live `working` member of that vendor in the room, subtracting `spread_penalty` overlap on same-pool members (`max(0, vendor_penalty - spread_penalty) * same_pool`). Never moves candidates across tiers.
9. **Deterministic Tie-Break**: Selects `max(found, key=lambda c: (-c[4], c[0], c[1], c[5]))`—best tier, highest docked score, highest model `index`, lowest `task_usd`.

### 3.3 `swarm-headroom` Meters, Failover & Local GPU Spillover (`R2-F12`)

**Zero-Token Scoring Formula** ([`headroom.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/headroom.py) `lines 137–158`):
Over the longest rate-limit window with `length_h >= 24.0` (falling back to `0.0` if only `<24h` windows exist, or `None` if no windows):

$$\text{score} = \bigl(100.0 - \text{longest}[\text{used}]\bigr) - \frac{\text{daily\_pct}}{24.0} \times \text{hours\_left}$$

- **Floor Gate**: If **any** window (short or long) has `100.0 - w["used"] < floor_pct` (default `5.0`), the seat is marked `"throttled"`. Expired resets roll forward (`used = 0.0`).
- **Weight & Named Sub-Limits**: `value * weight` if `value >= 0` else `value / weight`; named sub-limits (`limit: fable`) emit `seat:limit` scores and `model_rank()` takes `min(seat_score, limit_score)`.

**Zero-Token Meter Probes & Deadlines** ([`headroom.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/headroom.py) `lines 44–61, 250–680`, [`usage_live.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/usage_live.py) `lines 25–728`):
- All cloud meters run concurrently under `METER_DEADLINE = 12` s (`LIVE_READ_TIMEOUT = 8` s, `MAX_LIVE_STDOUT = 256 KiB`), writing `0600` atomic caches under `<state_dir>/.headroom/` protected by `fcntl.flock` and `SIGKILL` process-group cleanup.
- **`claude`**: Picks newer by timestamp between `swarm headroom tee` cache (`.headroom/claude/<account>.json`) and live `<launcher> -p /usage --setting-sources '' --strict-mcp-config` (`LIVE_FAIL_SECS = 60`).
- **`codex`**: Picks newer across the last `1,000,000` bytes of the 5 newest `$CODEX_HOME/sessions/*/*/*/*.jsonl` rollouts and live `<launcher> app-server` JSON-RPC (`initialize` -> `initialized` -> `account/rateLimits/read`), respecting `codex-recovery/<pool>.json` timestamps so recovered accounts suppress stale `credits_depleted` rollouts ([`blocks.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/blocks.py) `lines 264–274`).
- **`agy`**: Invokes `<command> -p /quota` parsing TSV (`pool \t window \t pct% \t iso_reset`, default `"Gemini Models"` or custom `meter: {agy: "Claude and GPT models"}`), cached `AGY_CACHE_SECS = 300` s, timeout `AGY_TIMEOUT = 10` s, failed read cached `AGY_FAIL_SECS = 120` s.
- **`command`**: `meter: {command: [...]}` (`COMMAND_TIMEOUT = 10` s, `COMMAND_FAIL_SECS = 120` s, reads JSON number / `null` / `"throttled"` from last stdout line).

**Automatic Failover (`failover: true`)** ([`worker.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) `lines 1250–1432`):
When `failover: true` and an **unpinned** role-spawned worker (`auto_seat == "1"`, not spawned with `--harness`/`--model`) enters `blocked` on an `auth`/`billing`/`plan` structured error, `failover_pick_and_join()` runs the picker, spawns a replacement worker on the winning seat (`HANDOFF_TIMEOUT = 10.0` s PID handoff), posts `<id> moved from <old-seat> to <new-seat>: <reason>`, and exits `0`. Rate-limited to once per hour (`FAILOVER_COOLDOWN_SECS = 3600`), rolling back cleanly if handoff fails.

**Local GPU Spillover & Hermetic Isolation (`isolate.py`)**:
- `swarm headroom detect` probes `127.0.0.1` ports `1234` (LM Studio), `11434` (Ollama), `8080` (llama.cpp), `11234` (mlx-serve), `8012` & `8000` (oMLX) `/v1/models` (`1`s timeout, `NoRedirect`).
- `swarm --room R local [prefer|only|off]` controls admission: `prefer` ranks `up`+`free` local seats (`score = 100 * free / capacity`) above cloud; `only` skips meters and exits `EXIT_REFUSED = 5` if unavailable ([`spawn.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) `lines 393–395`); `agy` is excluded from `LOCAL_KINDS = ("omp", "codex", "claude", "cmd")` ([`config.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py) `lines 22, 68–69`).
- [`worker.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) (`base_env()`, `line 1749`) strips `CMUX_*` (and `/cmux-cli-shims` from `PATH`) for **all** seats, while [`isolate.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py) & [`omp_providers.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/omp_providers.py) strip `ANTHROPIC_*`, `CLAUDE_CODE_*`, `OPENAI_*`, `CODEX_*`, and (for `omp`) `AWS_*`, `AZURE_*`, `GOOGLE_*`, `GEMINI_*`, `FOUNDRY_*` + 140+ `OMP_ENV` keys for `local: true` seats; reject `VENDOR_SUFFIXES` (`anthropic.com`, `claude.ai`, `claude.com`, `openai.com`, `chatgpt.com`, `amazonaws.com`, `googleapis.com`, `azure.com`) via `normalize_host()` (`unquote()`, IDNA, lowercase, strip trailing dot); exempt the local host in `NO_PROXY`/`no_proxy`; inject `DUMMY_KEY = "sk-swarm-local-seat"` + private `0700` `CLAUDE_CONFIG_DIR`/`CODEX_HOME`; disable telemetry/OTel; and block `OMP_CLOUD_PROVIDERS`. **Caveat**: `swarm` cannot stop an `omp` profile's internal subagent roles (`smol`, `slow`, `plan`) from calling cloud endpoints mid-turn ([`seats.md`](/Users/jeff/.gemini/antigravity/scratch/swarm/docs/seats.md) `lines 464–469`), and `swarm spawn` exits `4` inside macOS Seatbelt ([`spawn.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) `lines 209–223`).

### 3.4 Cold-Cache Rotation, Compaction & Mail Coalescing (`R2-F13`)

Verified context and wake budgets in [`worker.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) (`lines 63–70, 252–261, 455–482, 634–736, 1820–1896`):
- **Cold-Cache Rotation (`cold_minutes: 60`, `cold_context_tokens: 150000`)**: Before waking a cloud `claude` or `omp` session idle `> 60m` whose last turn `peak_context > 150,000`, `swarm` rotates into a fresh session injected with a catch-up brief (`BRIEF_MAX_CHARS = 20,000`), its last 3 own posts (`COLD_POST_CHAR_LIMIT = 4000`), `swarm notes`, and transcript path—avoiding expensive cold prompt-cache rewrites. Skipped for `local: true` seats and for `codex`/`agy` because they report cumulative totals rather than per-call `peak_context` ([`seats.md`](/Users/jeff/.gemini/antigravity/scratch/swarm/docs/seats.md) `line 228`).
- **Compaction (`compact_tokens: 400000`, `idle_compact_tokens: 120000`, `idle_compact_seconds: 120`)**: Passed to cloud seats as `claude --autocompact 400000` (when `>= 100k`), `codex -c model_auto_compact_token_limit=400000`, and `omp --config` YAML (`thresholdTokens: 400000`, `idleEnabled: true`, `idleThresholdTokens: 120000`, `idleTimeoutSeconds: 120`).
- **Mail Coalescing (`coalesce_seconds: 3`)**: Holds waking a seat for `3`s after the first new mail post (hard-capped at `COALESCE_MAX_SECS = 10.0` s, `WAKE_MAX_POSTS = 100`, `WAKE_MAX_BYTES = 200 KiB`), bypassed immediately on `stop`, coordinator `done`, or `local == "only"`.

### 3.5 Diagram 3: Model-per-Role Routing, Headroom, Spillover & Failover Flow

```mermaid
flowchart TD
  StartSpawn["swarm spawn --room R --as AGENT --role ROLE --track T"] --> Seatbelt{"macOS sandbox_check != 0?"}
  Seatbelt -->|"Yes"| Exit4["Abort Exit 4 (Outside Seatbelt Required)"]
  Seatbelt -->|"No"| LocalMode{"Room local_mode?"}

  LocalMode -->|"only"| LocalOnlyPool["Skip Cloud Meters; Probe Local GPU Pool"]
  LocalOnlyPool -->|"No up/free local seat"| Exit5["Abort Exit 5 (EXIT_REFUSED)"]
  LocalOnlyPool -->|"Local seat free"| IsolateEnv["Run isolate.py (Scrub Keys, NO_PROXY, DUMMY_KEY)"]

  LocalMode -->|"prefer"| LocalPrefer{"Up &amp; Free Local Seat?"}
  LocalPrefer -->|"Yes"| IsolateEnv
  LocalPrefer -->|"No"| CloudPrefetch["Prefetch Meters (12s Deadline: claude/codex/agy -p /quota)"]

  LocalMode -->|"unset (off)"| CloudPrefetch
  CloudPrefetch --> AcquireLock["Lock swarm:lock:spawn:R &amp; swarm:lock:pool:*"]
  AcquireLock --> FilterBand["Filter Role Band [min..max], writes, block marks"]
  FilterBand --> ScoreFormula["Score = (100 - used) - daily_pct/24 * left; Gate floor_pct 5%"]
  ScoreFormula --> Docks["Apply spread_penalty (10), Pareto (30, margin 5) into docked"]
  Docks --> SpilloverGate{"Unset Mode: role in local.roles AND (window_open OR max viable cloud &lt;= local.below)?"}
  SpilloverGate -->|"Yes"| AdmitLocal["Admit Up/Free Local Seats Undocked into docked (index &lt;= band.max)"]
  SpilloverGate -->|"No"| VerifierCheck{"Role writes:false &amp; --track T?"}
  AdmitLocal --> VerifierCheck
  VerifierCheck -->|"Yes"| CrossVendor["Dock Track Writer Vendor by verifier_vendor_penalty (40)"]
  VerifierCheck -->|"No"| SameVendor["Dock Live Working Vendor by vendor_penalty (5)"]
  CrossVendor --> TieBreak["Tie-Break best(docked): (-tier, score, index, task_usd)"]
  SameVendor --> TieBreak
  TieBreak --> WinnerLocal{"Selected seat local:true?"}
  WinnerLocal -->|"Yes"| IsolateEnv
  WinnerLocal -->|"No"| CloudLaunch["Launch Cloud Seat (compact_tokens: 400000, cold_minutes: 60)"]

  IsolateEnv --> RunWorker["Execute Worker in .worktrees/&lt;task_id&gt;/&lt;track&gt;/"]
  CloudLaunch --> RunWorker
  RunWorker --> BlockCheck{"Blocked on auth/billing/plan?"}
  BlockCheck -->|"No"| DoneWork["Emit Stream Event &amp; Record Token/Cost Delta"]
  BlockCheck -->|"Yes &amp; failover:true &amp; auto_seat"| Failover["failover_pick_and_join (Max 1/hr, 10s PID Handoff)"]
  Failover -->|"Succeeded"| RunWorker
  Failover -->|"Pinned or Cooldown"| BlockedNode["Mark Seat Blocked &amp; Notify Coordinator"]
```

---

## 4. Layer 3: Sidecar LLM Gateway & Unified Observability (`R2-F14`)

### 4.1 Gateway Role & Trade-Off Matrix

Because Antigravity App/CLI has no BYOK/custom endpoint support ([Plans Docs](https://antigravity.google/docs/plans/)) and ToS Section 6 prohibits wrapping `agy` as a proxy ([FAQ](https://antigravity.google/docs/faq/)), Layer 3 operates as an **OpenAI-compatible sidecar** on `127.0.0.1` consumed by `omp` seats, `cmd` seats, custom-endpoint `claude`/`codex` seats, MCP tools, and Antigravity SDK `LocalOpenAIAgentConfig` (via a `127.0.0.1:4001` loopback auth bridge resolving [Issue #127](https://github.com/google-antigravity/antigravity-sdk-python/issues/127)):

| Dimension | **LiteLLM Proxy** (Python, OSS) | **Bifrost by Maxim AI** (Go, OSS) | **OpenRouter** (Managed SaaS) |
|---|---|---|---|
| **Best Fit** | Default sidecar (`<300` RPS); rich virtual keys, Postgres budgets, `context_window_fallbacks` ([LiteLLM Configs](https://docs.litellm.ai/docs/proxy/configs)) | High-concurrency swarm fanout; microsecond Go overhead, adaptive load balancing, MCP governance ([Bifrost GitHub](https://github.com/maximhq/bifrost)) | Zero-ops upstream aggregator (`500+` models, 1 key, automatic provider failover) ([OpenRouter Fallbacks](https://openrouter.ai/docs/guides/routing/model-fallbacks)) |
| **Routing & Fallbacks** | `least-busy` / `latency-based`, `fallbacks`, `context_window_fallbacks`, `enable_pre_call_checks` ([LiteLLM Router API](https://docs.litellm.ai/docs/router/api_reference/configuration)) | CEL `routing-rules`, adaptive Model Catalog, per-fallback full retry budget ([Bifrost Retries](https://docs.getbifrost.ai/features/retries-and-fallbacks.md), [Bifrost Routing Rules](https://docs.getbifrost.ai/providers/routing-rules.md)) | `"models": [...]` fallback array + `"provider"` (`order`, `zdr`, `sort`) ([OpenRouter Provider Selection](https://openrouter.ai/docs/guides/routing/provider-selection)) |
| **Circuit Breaking** | Explicit `allowed_fails` + `cooldown_time` precedence (`litellm_params` -> `Retry-After` -> `router_settings`) ([LiteLLM Reliability](https://docs.litellm.ai/docs/router/learn/reliability)) | Immediate key rotation on `401`/quota; backoff rotation on `429`; exponential backoff on `5xx` ([Bifrost Retries](https://docs.getbifrost.ai/features/retries-and-fallbacks.md)) | Automatic upstream provider failover; `402`/`403`/`429` status codes ([OpenRouter Limits](https://openrouter.ai/docs/api_reference/limits)) |
| **Observability** | OTel v2 `callbacks: ["langfuse_otel"]` (`LITELLM_OTEL_V2=true`), native `traceparent` nesting ([LiteLLM OTel v2](https://docs.litellm.ai/docs/observability/opentelemetry_v2)) | Native `otel` plugin (`trace_type: "genai_extension"`), `x-bf-session-id` & `x-bf-dim-*` ([Bifrost OTel](https://docs.getbifrost.ai/features/observability/otel.md), [Request Options](https://docs.getbifrost.ai/providers/request-options.md)) | Unified dashboard + cost metadata returned inline |
| **Key Trade-Off** | Python memory/GIL bottleneck above ~300–500 RPS | Requires separate Go binary; no `context_window_fallbacks` preset like LiteLLM | Cloud-only SaaS; requires `HTTP-Referer` & `X-OpenRouter-Title` for attribution ([App Attribution](https://openrouter.ai/docs/app-attribution)) |

### 4.2 Sidecar Gateway: LiteLLM Proxy & OpenRouter Fallback (`R2-F14`)

Note two critical verified LiteLLM semantics in `litellm_config.yaml` ([LiteLLM Router API](https://docs.litellm.ai/docs/router/api_reference/configuration), [LiteLLM OTel v2](https://docs.litellm.ai/docs/observability/opentelemetry_v2)):
1. **`allowed_fails` Activation**: Setting `allowed_fails: 3` explicitly in `router_settings` is mandatory to activate count-based cooldowns; otherwise LiteLLM falls back to its per-process 50% error-rate threshold (`DEFAULT_FAILURE_THRESHOLD_PERCENT = 0.5`, minimum 5 requests). Cooldown precedence is `litellm_params.cooldown_time` -> upstream `Retry-After` header -> `router_settings.cooldown_time` (default `5` s).
2. **OTel v2 & `llm_only` Scope**: Setting `LITELLM_OTEL_V2=true` with `callbacks: ["langfuse_otel"]` and `LITELLM_OTEL_LANGFUSE_SPAN_SCOPE=llm_only` prevents proxy HTTP, auth, Redis, and Postgres spans from inflating Langfuse ingestion volume by ~10x, while `OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=span_only` attaches prompts/completions cleanly ([LiteLLM Langfuse](https://docs.litellm.ai/docs/observability/langfuse_integration), [LiteLLM OTel v2](https://docs.litellm.ai/docs/observability/opentelemetry_v2)).

```yaml
model_list:
  - model_name: reasoner-primary
    litellm_params:
      model: anthropic/claude-sonnet-4-5
      api_key: os.environ/ANTHROPIC_API_KEY
      rpm: 200
      cooldown_time: 30
  - model_name: reasoner-primary
    litellm_params:
      model: openrouter/anthropic/claude-sonnet-4.5
      api_key: os.environ/OPENROUTER_API_KEY
      extra_headers:
        HTTP-Referer: "https://github.com/dev-ai-system/plan"
        X-OpenRouter-Title: "dev-ai-system-sidecar"
  - model_name: openrouter-sonnet-fallback
    litellm_params:
      model: openrouter/anthropic/claude-sonnet-4.5
      api_key: os.environ/OPENROUTER_API_KEY
      extra_headers:
        HTTP-Referer: "https://github.com/dev-ai-system/plan"
        X-OpenRouter-Title: "dev-ai-system-sidecar"
  - model_name: reasoner-long-context
    litellm_params:
      model: vertex_ai/gemini-2.5-pro
      vertex_project: os.environ/VERTEX_PROJECT
      vertex_location: us-central1
  - model_name: local-coder
    litellm_params:
      model: openai/qwen3-coder-30b
      api_base: http://127.0.0.1:11434/v1
      api_key: "DUMMY_KEY"

router_settings:
  routing_strategy: "least-busy"
  num_retries: 2
  allowed_fails: 3                     # Explicitly set to activate count-based cooldown vs 50% default
  cooldown_time: 30
  enable_pre_call_checks: true
  fallbacks:
    - {"reasoner-primary": ["reasoner-long-context", "local-coder"]}
    - {"openrouter-sonnet-fallback": ["reasoner-long-context", "local-coder"]}
  context_window_fallbacks:
    - {"reasoner-primary": ["reasoner-long-context"]}
  redis_host: os.environ/REDIS_HOST
  redis_port: 6379
  redis_password: os.environ/REDIS_PASSWORD

litellm_settings:
  drop_params: true
  callbacks: ["langfuse_otel"]         # Env: LITELLM_OTEL_V2=true, LITELLM_OTEL_LANGFUSE_SPAN_SCOPE=llm_only
                                       # Env: OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=span_only

callback_settings:
  otel:
    excluded_services: ["redis", "postgres"]

general_settings:
  master_key: os.environ/LITELLM_MASTER_KEY
  database_url: os.environ/DATABASE_URL
```

Virtual keys and budget fallbacks (`/key/generate` with `max_budget`, `budget_duration`, `tpm_limit`, `rpm_limit`, `budget_fallbacks`) are persisted via `database_url` ([LiteLLM Virtual Keys](https://docs.litellm.ai/docs/proxy/virtual_keys), [LiteLLM Budget Fallbacks](https://docs.litellm.ai/docs/proxy/budget_fallbacks)).

**Loopback Auth-Bridge for Antigravity SDK (`127.0.0.1:4001` -> `127.0.0.1:4000`)**: Because `LocalOpenAIAgentConfig` (`GemmaEndpoint`) transmits no `api_key` or `http_headers` ([Issue #127](https://github.com/google-antigravity/antigravity-sdk-python/issues/127)), run a minimal loopback-only reverse proxy injecting a **budget-capped virtual key (`$LITELLM_VIRTUAL_KEY`)**—never `LITELLM_MASTER_KEY`—and forwarding W3C `traceparent`/`tracestate`/`baggage`:

```python
import http.client
import http.server
import os

UPSTREAM_HOST = os.environ.get("LITELLM_HOST", "127.0.0.1")
UPSTREAM_PORT = int(os.environ.get("LITELLM_PORT", "4000"))
VIRTUAL_KEY = os.environ["LITELLM_VIRTUAL_KEY"]  # Budget-capped virtual key, NEVER LITELLM_MASTER_KEY
HOP_BY_HOP = frozenset({
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "host",
})


def _connection_tokens(headers) -> set[str]:
    tokens: set[str] = set()
    for val in headers.get_all("Connection", []):
        for item in val.split(","):
            tok = item.strip().lower()
            if tok:
                tokens.add(tok)
    return tokens


def _read_chunked_body(rfile) -> bytes:
    chunks: list[bytes] = []
    while True:
        line = rfile.readline(65536)
        if not line:
            raise ValueError("Truncated chunk header")
        size = int(line.split(b";", 1)[0].strip(), 16)
        if size < 0:
            raise ValueError("Negative chunk size")
        if size == 0:
            while rfile.readline(65536) not in (b"", b"\r\n", b"\n"):
                pass
            break
        data = rfile.read(size)
        if len(data) != size or rfile.read(2) != b"\r\n":
            raise ValueError("Malformed chunk payload")
        chunks.append(data)
    return b"".join(chunks)


class LoopbackAuthBridge(http.server.BaseHTTPRequestHandler):
    def _proxy(self) -> None:
        te = self.headers.get("Transfer-Encoding", "")
        cl_values = self.headers.get_all("Content-Length", [])
        body: bytes | None = None
        if te:
            if "chunked" not in te.lower():
                self.send_error(501, f"Unsupported Transfer-Encoding: {te}")
                return
            try:
                body = _read_chunked_body(self.rfile)
            except ValueError as exc:
                self.send_error(400, f"Invalid chunked body: {exc}")
                return
        elif cl_values:
            if len({v.strip() for v in cl_values}) > 1:
                self.send_error(400, "Conflicting Content-Length headers")
                return
            cl_raw = cl_values[0].strip()
            if not (cl_raw.isascii() and cl_raw.isdigit()):
                self.send_error(400, "Invalid Content-Length")
                return
            length = int(cl_raw)
            body = self.rfile.read(length) if length > 0 else b""
            if len(body) != length:
                self.send_error(400, "Truncated request body")
                return

        req_hop = HOP_BY_HOP | _connection_tokens(self.headers) | {"authorization", "content-length"}
        headers = {k: v for k, v in self.headers.items() if k.lower() not in req_hop}
        headers["Authorization"] = f"Bearer {VIRTUAL_KEY}"
        if body is not None:
            headers["Content-Length"] = str(len(body))

        headers_sent = False
        conn = http.client.HTTPConnection(UPSTREAM_HOST, UPSTREAM_PORT, timeout=300)
        try:
            conn.request(self.command, self.path, body=body, headers=headers)
            resp = conn.getresponse()
            self.send_response_only(resp.status, resp.reason)
            resp_hop = HOP_BY_HOP | _connection_tokens(resp.headers)
            for k, v in resp.getheaders():
                if k.lower() not in resp_hop:
                    self.send_header(k, v)
            self.end_headers()
            headers_sent = True
            while chunk := resp.read1(8192):
                try:
                    self.wfile.write(chunk)
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    self.close_connection = True
                    break
        except (OSError, http.client.HTTPException) as exc:
            self.close_connection = True
            if not headers_sent:
                self.send_error(502, f"Upstream gateway error: {exc}")
        finally:
            conn.close()

    def do_GET(self) -> None:
        self._proxy()

    def do_POST(self) -> None:
        self._proxy()


if __name__ == "__main__":
    http.server.ThreadingHTTPServer(("127.0.0.1", 4001), LoopbackAuthBridge).serve_forever()
```

> **Container Isolation Warning**: Bind strictly to `127.0.0.1:4001` on the host and **never** expose host `127.0.0.1:4001` to untrusted task containers (via `--network=host`, `host.docker.internal`, or port forwarding), because any process reaching `:4001` inherits `$LITELLM_VIRTUAL_KEY`. Untrusted containers must run under `--network=none` or an egress-filtered bridge without `:4001` access.

### 4.3 Bifrost (`config.json`) & OpenRouter Concrete Configurations

For high-concurrency deployments replacing LiteLLM behind the same `http://127.0.0.1:8080/v1` OpenAI contract, **Bifrost** configures its native `otel` plugin in `config.json` ([Bifrost Plugins](https://docs.getbifrost.ai/deployment-guides/config-json/plugins.md), [Bifrost OTel](https://docs.getbifrost.ai/features/observability/otel.md)) and accepts `x-bf-session-id` (grouping traces by session) and `x-bf-dim-*` custom dimensions propagated to child spans ([Bifrost Request Options](https://docs.getbifrost.ai/providers/request-options.md)):

```json
{
  "plugins": [
    {
      "name": "otel",
      "enabled": true,
      "config": {
        "service_name": "dev-ai-bifrost",
        "traces_enabled": true,
        "collector_url": "https://cloud.langfuse.com/api/public/otel/v1/traces",
        "trace_type": "genai_extension",
        "protocol": "http",
        "trace_headers": {
          "Authorization": "env.LANGFUSE_BASIC_AUTH",
          "x-langfuse-ingestion-version": "4"
        },
        "group_traces_by_session": true,
        "apply_trace_dimensions_to_child_spans": true
      }
    }
  ]
}
```

When LiteLLM or Bifrost dispatches to **OpenRouter** (`POST https://openrouter.ai/api/v1/chat/completions`), requests pass `HTTP-Referer` and `X-OpenRouter-Title` attribution headers alongside `"models"` fallback arrays and `"provider"` routing preferences ([OpenRouter Model Fallbacks](https://openrouter.ai/docs/guides/routing/model-fallbacks), [OpenRouter Provider Selection](https://openrouter.ai/docs/guides/routing/provider-selection), [OpenRouter App Attribution](https://openrouter.ai/docs/app-attribution)):

```json
{
  "models": ["anthropic/claude-sonnet-4.5", "google/gemini-2.5-pro"],
  "provider": {
    "order": ["Anthropic", "Google Vertex"],
    "allow_fallbacks": true,
    "require_parameters": true,
    "data_collection": "deny",
    "sort": "latency"
  },
  "messages": [{ "role": "user", "content": "Implement IC-1 envelope translator." }]
}
```

Handle `402` (credit exhaustion, inspect `GET /api/v1/key`), `403` (budget cap), `429` (rate limit), and mid-stream SSE `finish_reason: "error"` by triggering gateway `fallbacks` ([OpenRouter Limits](https://openrouter.ai/docs/api_reference/limits)).

### 4.4 Unified OpenTelemetry GenAI + Langfuse OTLP/HTTP Schema

Langfuse ingests OpenTelemetry spans over **OTLP/HTTP** (protobuf or JSON; gRPC is not supported) at `/api/public/otel/v1/traces` (`https://cloud.langfuse.com/api/public/otel`, `us.cloud.langfuse.com`, `jp.cloud.langfuse.com`, `hipaa.cloud.langfuse.com`, or self-hosted `>= v3.22.0` at `http://127.0.0.1:3000/api/public/otel`) ([Langfuse OTel Docs](https://langfuse.com/integrations/native/opentelemetry)). Every exporter **must** set:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="https://cloud.langfuse.com/api/public/otel"
export OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Basic $(printf '%s' "${LANGFUSE_PUBLIC_KEY}:${LANGFUSE_SECRET_KEY}" | base64 | tr -d '\n'),x-langfuse-ingestion-version=4"
```

Setting `x-langfuse-ingestion-version=4` enables real-time ingestion (without it, spans can be delayed up to 10 minutes) ([Langfuse OTel Docs](https://langfuse.com/integrations/native/opentelemetry)). In accordance with current OTel GenAI Semantic Conventions, spans use **`gen_ai.provider.name`** (replacing deprecated `gen_ai.system`) ([OTel GenAI Attributes](https://opentelemetry.io/docs/specs/semconv/registry/attributes/gen-ai/), [OTel GenAI Repo](https://github.com/open-telemetry/semantic-conventions-genai)).

The Coordinator creates a W3C `traceparent` (`00-<trace_id>-<root_span_id>-01`) per `IC-1` `task_id` and propagates `task_id`, `track`, `langfuse.session.id`, and `langfuse.user.id` via OTel Baggage (`BaggageSpanProcessor`) and HTTP headers (`traceparent` is natively nested by LiteLLM OTel v2; `isolate.py` deliberately strips OTel vars from `local: true` seats) ([LiteLLM OTel v2](https://docs.litellm.ai/docs/observability/opentelemetry_v2), [Langfuse OTel Docs](https://langfuse.com/integrations/native/opentelemetry)):

| Plane / Span Name | Emitter | `langfuse.observation.type` | Key OTel & Langfuse Attributes |
|---|---|---|---|
| **1. `task.execute`** (Root) | Host Coordinator (`IC-1`) | `"span"` | `langfuse.trace.name="task:<task_id>"`, `langfuse.session.id="<task_id>"`, `langfuse.user.id="<discord_uid>"`, `langfuse.trace.tags=["swarm","<track>"]`, `langfuse.trace.metadata.{task_id,track}` |
| **2. `agy.session` / `agy.invocation` / `agy.tool`** | `hooks.json` (`SessionStart`, `PostToolUse`, `PostInvocation`, `Stop`) + `agy -p --output-format stream-json` | `"agent"` / `"tool"` | `gen_ai.conversation.id="<agy_conversationId>"`, `gen_ai.provider.name="gcp.gen_ai"`, `gen_ai.request.model="<modelName>"`, `gen_ai.usage.{input_tokens,output_tokens,cache_read.input_tokens}`, `langfuse.observation.metadata.{task_id,track}` |
| **3. `swarm.seat.turn`** | `swarm worker` / `swarm stats` (`stream-json`, `--mode json`, `turn.completed`) | `"agent"` | `gen_ai.agent.id="<seat_id>"`, `gen_ai.provider.name="anthropic\|openai\|gcp.gen_ai\|openrouter"`, `gen_ai.usage.cost`, `langfuse.observation.metadata.{track,role,vendor,headroom_pct}` |
| **4. `chat <model>`** | LiteLLM `langfuse_otel` or Bifrost `otel` (`genai_extension`) nested under `traceparent` | `"generation"` | `gen_ai.operation.name="chat"`, `gen_ai.provider.name`, `gen_ai.request.model`, `gen_ai.response.model`, `gen_ai.usage.*`, `server.address`, `server.port`, `span.status.code=ERROR` on failed retry before fallback |

### 4.5 Diagram 4: Cross-Vendor Execution, Verification, Fallback & Unified Trace Flow

```mermaid
sequenceDiagram
  autonumber
  participant Coord as "Host Coordinator (traceparent root)"
  participant Swarm as "swarm + Redis Stream"
  participant Claude as "claude Seat (Track Worker)"
  participant Agy as "agy Seat (Verifier, Writes False)"
  participant OMP as "omp Seat (Sidecar Client)"
  participant GW as "LiteLLM / Bifrost Sidecar"
  participant LF as "Langfuse /api/public/otel/v1/traces"

  Coord->>LF: "OTLP Span task.execute (task_id, session_id)"
  Coord->>Swarm: "swarm spawn --room task_id --as track-api-1 --role worker --track track-api"
  Swarm->>Claude: "Launch claude-sonnet-5-5 in .worktrees/task_id/track-api"
  Claude-->>Swarm: "Post deliverable + commit SHA to swarm:stream"
  Swarm-->>LF: "OTLP Span swarm.seat.turn (vendor=anthropic, cost)"
  Coord->>Swarm: "swarm spawn --room task_id --as track-api-verifier --role verifier --track track-api"
  Note over Swarm,Agy: "anthropic docked by verifier_vendor_penalty=40, google wins"
  Swarm->>Agy: "agy --sandbox --mode plan --print (60 KB SWARM_BASE snapshot)"
  Agy-->>Swarm: "Auto-post verdict (PASS/FAIL) + token usage"
  Swarm-->>LF: "OTLP Span agy.session (conversation_id, vendor=google)"
  Coord->>Swarm: "swarm spawn --room task_id --as track-ui-1 --role worker --track track-ui --harness omp-gateway"
  Swarm->>OMP: "omp -p --mode json (TRACEPARENT injected)"
  OMP->>GW: "POST /v1/chat/completions (traceparent, sidecar-gateway/openrouter-sonnet-fallback)"
  GW->>GW: "Upstream 429, allowed_fails=3 cooldown 30s, trigger fallbacks"
  GW-->>LF: "OTLP Span chat openrouter-sonnet-fallback (ERROR) + chat reasoner-long-context (OK)"
  GW-->>OMP: "200 OK completion from OpenRouter / Vertex fallback"
  OMP-->>Swarm: "turn_end JSON usage and status"
  Swarm-->>Coord: "Translate stream entries to IC-1 JSON envelopes"
```

---

## Cited Sources

### Local Authoritative Code & Config Files (Directly Inspected)
- [`/Users/jeff/.gemini/config/config.json`](/Users/jeff/.gemini/config/config.json) (lines 1–34 — Antigravity user settings, `sidecars`, absence of `enableAdc`)
- [`/Users/jeff/.gemini/config/mcp_config.json`](/Users/jeff/.gemini/config/mcp_config.json) (local global MCP config file, 0 bytes)
- [`/Users/jeff/.gemini/config/plugins/gdocs/plugin.json`](/Users/jeff/.gemini/config/plugins/gdocs/plugin.json) & [`policy.json`](/Users/jeff/.gemini/config/plugins/gdocs/policy.json) (plugin structure & permission grants)
- [`/Users/jeff/.gemini/config/skills/swarm/SKILL.md`](/Users/jeff/.gemini/config/skills/swarm/SKILL.md) (lines 1–203 — coordinator workflow & worktree rules)
- [`/Users/jeff/.gemini/config/skills/swarm-headroom/SKILL.md`](/Users/jeff/.gemini/config/skills/swarm-headroom/SKILL.md) (lines 1–155 — headroom setup & default bands)
- [`/Users/jeff/.gemini/config/skills/swarm-rooms/SKILL.md`](/Users/jeff/.gemini/config/skills/swarm-rooms/SKILL.md) (lines 1–74 — Redis Streams rooms & cursors)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/docs/architecture.md`](/Users/jeff/.gemini/antigravity/scratch/swarm/docs/architecture.md) (lines 1–72 — Seatbelt & Redis architecture)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/docs/seats.md`](/Users/jeff/.gemini/antigravity/scratch/swarm/docs/seats.md) (lines 1–469 — seat adapters, selection pipeline, local spillover, cold rotation)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/docs/setup.md`](/Users/jeff/.gemini/antigravity/scratch/swarm/docs/setup.md) (lines 90–196 — Antigravity ToS Section 6 & worktree setup)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/examples/config.yaml`](/Users/jeff/.gemini/antigravity/scratch/swarm/examples/config.yaml) (lines 1–135 — canonical `swarm` configuration defaults)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py) (lines 1–774 — schema validation, `DEFAULT_CLAUDE_FLAGS`, `LOCAL_KINDS`, Pareto & vendor docks)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) (lines 1–2311 — 5 seat adapters, `SNAPSHOT_LIMIT`, `AGY_ARGV_LIMIT`, `failover`, cold rotation, compaction, coalescing)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/headroom.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/headroom.py) (lines 1–1177 — zero-token scoring formula, `agy -p /quota`, `METER_DEADLINE`)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/usage_live.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/usage_live.py) (lines 1–728 — live `claude` & `codex app-server` probes)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py) (lines 1–200 — credential scrubbing, `VENDOR_SUFFIXES`, `NO_PROXY`, `refuse_terminator`)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/omp_providers.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/omp_providers.py) (lines 1–47 — `OMP_CLOUD_PROVIDERS` & `OMP_ENV`)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/local.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/local.py) (lines 1–359 — local modes, `probe`, spillover admission)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) (lines 1–412 — Redis locks, `SWARM_BASE`, macOS `sandbox_check` exit `4`, `EXIT_REFUSED=5`)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/cli.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/cli.py) (lines 1270–1450 — mandatory `spawn --as`, `send --kind`, `state` choices)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py) (lines 1–600 — Redis keys, `PRESENCE_TTL`, native stream fields)
- [`/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/blocks.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/blocks.py) (lines 1–324 — structured block marks & `codex-recovery`)
- [`/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md`](/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md) (`IC-1`..`IC-5` interface contracts)

### Official Google Antigravity Documentation (Verified HTTP 200)
- [Models & Orchestrator](https://antigravity.google/docs/models/)
- [Enterprise & Hybrid Execution Architecture](https://antigravity.google/docs/enterprise/)
- [Plans & BYOK Policy](https://antigravity.google/docs/plans/)
- [FAQ & Terms of Service Section 6](https://antigravity.google/docs/faq/)
- [Pay As You Go (GCP Project)](https://antigravity.google/docs/pay-as-you-go/)
- [Google Workspace Accounts](https://antigravity.google/docs/workspace/)
- [CLI Headless & `stream-json`](https://antigravity.google/docs/cli/headless/)
- [CLI Agent Client Protocol (`agy acp`)](https://antigravity.google/docs/cli/acp/)
- [IDE ACP Extensions](https://antigravity.google/docs/ide/extensions/acp/)
- [CLI Reference](https://antigravity.google/docs/cli/reference/)
- [CLI Usage/Quotas (`/usage`, `/quota`)](https://antigravity.google/docs/cli/commands/usage/)
- [CLI AI Credits (`/credits`)](https://antigravity.google/docs/cli/commands/credits/)
- [Python SDK Overview](https://antigravity.google/docs/sdk/overview/)
- [Python SDK Local Models](https://antigravity.google/docs/sdk/local-models/)
- [Python SDK Subagents](https://antigravity.google/docs/sdk/subagents/)
- [Python SDK Structured Output](https://antigravity.google/docs/sdk/structured-output/)
- [Custom Subagents](https://antigravity.google/docs/subagents/)
- [Antigravity `/swarm`](https://antigravity.google/docs/swarm/)
- [Dynamic Workflows (`/run-workflow`)](https://antigravity.google/docs/dynamic-workflows/)
- [Antigravity `/teamwork`](https://antigravity.google/docs/teamwork/)
- [Model Context Protocol (`mcp_config.json`)](https://antigravity.google/docs/mcp/)
- [Lifecycle Hooks (`hooks.json`)](https://antigravity.google/docs/hooks/)

### Antigravity GitHub Repositories, Source & Issues (Verified HTTP 200)
- [SDK Issue `#127` (`LocalOpenAIAgentConfig` auth)](https://github.com/google-antigravity/antigravity-sdk-python/issues/127)
- [SDK Issue `#158` (Schema enum normalization)](https://github.com/google-antigravity/antigravity-sdk-python/issues/158)
- [SDK Issue `#272` (`normalize_schema` property name caveat)](https://github.com/google-antigravity/antigravity-sdk-python/issues/272)
- [SDK `local_openai_connection_config.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_openai_connection_config.py)
- [SDK `local_openai_connection.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_openai_connection.py)
- [SDK `litert_connection_config.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/litert_connection_config.py)
- [SDK `litert_connection.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/litert_connection.py)
- [SDK `local_connection_config.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_connection_config.py)
- [SDK `models.py`](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/models.py)
- [SDK `localharness.proto` (`GemmaEndpoint`)](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/proto/localharness.proto)
- [CLI Issue `#878` (1M window auto-compaction request)](https://github.com/google-antigravity/antigravity-cli/issues/878)
- [CLI Issue `#1432` (256K compaction clamp)](https://github.com/google-antigravity/antigravity-cli/issues/1432)
- [CLI Issue `#1245` (Compaction clamp follow-up)](https://github.com/google-antigravity/antigravity-cli/issues/1245)

### Sidecar Gateways, OpenTelemetry & Langfuse (Verified HTTP 200)
- [LiteLLM Proxy Configuration](https://docs.litellm.ai/docs/proxy/configs)
- [LiteLLM Router API Reference](https://docs.litellm.ai/docs/router/api_reference/configuration)
- [LiteLLM Router Reliability (Cooldowns & Fallbacks)](https://docs.litellm.ai/docs/router/learn/reliability)
- [LiteLLM Virtual Keys](https://docs.litellm.ai/docs/proxy/virtual_keys)
- [LiteLLM Budget Fallbacks](https://docs.litellm.ai/docs/proxy/budget_fallbacks)
- [LiteLLM OpenTelemetry v2 (`langfuse_otel`)](https://docs.litellm.ai/docs/observability/opentelemetry_v2)
- [LiteLLM Langfuse Integration](https://docs.litellm.ai/docs/observability/langfuse_integration)
- [Bifrost GitHub Repository](https://github.com/maximhq/bifrost)
- [Bifrost Retries & Fallbacks](https://docs.getbifrost.ai/features/retries-and-fallbacks.md)
- [Bifrost OpenTelemetry Plugin](https://docs.getbifrost.ai/features/observability/otel.md)
- [Bifrost Routing Rules (CEL)](https://docs.getbifrost.ai/providers/routing-rules.md)
- [Bifrost Request Options (`x-bf-*`)](https://docs.getbifrost.ai/providers/request-options.md)
- [Bifrost `config.json` Plugins](https://docs.getbifrost.ai/deployment-guides/config-json/plugins.md)
- [OpenRouter Model Fallbacks](https://openrouter.ai/docs/guides/routing/model-fallbacks)
- [OpenRouter Provider Selection](https://openrouter.ai/docs/guides/routing/provider-selection)
- [OpenRouter App Attribution](https://openrouter.ai/docs/app-attribution)
- [OpenRouter Limits & Error Codes](https://openrouter.ai/docs/api_reference/limits)
- [OpenTelemetry GenAI Attributes Registry](https://opentelemetry.io/docs/specs/semconv/registry/attributes/gen-ai/)
- [OpenTelemetry GenAI Semantic Conventions Repo](https://github.com/open-telemetry/semantic-conventions-genai)
- [Langfuse OpenTelemetry Integration (`/api/public/otel`)](https://langfuse.com/integrations/native/opentelemetry)
- [OMP Model & Provider Configuration (`models.yml`)](https://raw.githubusercontent.com/can1357/oh-my-pi/main/docs/models.md)
- [OMP Providers & Credentials](https://raw.githubusercontent.com/can1357/oh-my-pi/main/docs/providers.md)
