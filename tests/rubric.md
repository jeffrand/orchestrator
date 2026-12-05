# Evaluation Rubric — Dev AI System Technical Plan

This rubric is the authoritative acceptance specification for evaluating the Dev AI System Technical Plan deliverable (`/Users/jeff/teamwork_projects/dev_ai_system_plan/`). It binds `ORIGINAL_REQUEST.md` Acceptance Criteria to:
1. Automated Tier 1–4 checks (`tests/run_e2e.sh`),
2. M5 self-audit (`docs/rubric-self-check.md`), and
3. M6 independent reviewer / adversarial Tier 5 verification.

---

## 1. Alignment with Acceptance Criteria

- **Criterion A — Completeness & Research Grounding**:
  - Every requested capability across R1, R2, R3, and R4 is concretely specified (architecture, CLI flags, protocols, schemas, numeric limits, and failure/edge-case handling) — zero high-level placeholders (`TODO`, `TBD`, `FIXME`, `XXX`, stub sections).
  - Every technical claim about external tools, platforms, Antigravity, containers/isolation, and Discord capabilities cites a verifiable research source in the section/document `## Cited Sources` and consolidated `docs/05-research-bibliography.md` (exact `https://`/`http://` URL or verified local file path — zero fabricated URLs like `example.com`).
- **Criterion B — Diagram Validity**:
  - 100% of ```` ```mermaid ```` blocks across the deliverable pass real Mermaid v12 syntax validation (`tests/validate_diagrams.mjs`) with zero parse errors.
  - Diagrams illustrate execution flows across all **three required areas**:
    1. Core development workflows (rapid iteration, SDD, swarm execution, containers/isolation, TDD, stacked PRs),
    2. Antigravity multi-model orchestration (native Gemini/Claude, Orchestrator, `agy -p`/`acp`, SDK, `swarm` seats, sidecar gateway),
    3. Discord communication (Gateway v10, `GUILD_FORUM` threads, slash commands/3s ACK, rate-limit coalescing, screenshot upload).

---

## 2. Scoring Scale & Global Binary Pass Gate

Every item (all **47 features** + all **5 interface contracts**) is scored on a deterministic `0 / 1 / 2` scale:

| Score | Label | Deterministic Definition |
|---|---|---|
| **0** | Missing / Placeholder | Section or mechanism is absent, empty, stubbed, or contains placeholder markers (`TBD`, `TODO`, `FIXME`, `XXX`, `coming soon`, `[insert ...]`). |
| **1** | High-Level Mention Only | Capability is mentioned conceptually or in summary prose, but lacks concrete operational mechanisms (exact tools, CLI flags, schemas, protocols, numeric limits, or edge-case behavior) **OR** lacks inline citations resolving to `## Cited Sources`. |
| **2** | Concrete Actionable Specification + Cited Source | Capability has (a) concrete architecture/workflow, (b) exact tools/flags/schemas/numeric boundaries/failure handling, (c) explicit cross-plane alignment where applicable, **AND** (d) inline citation(s) resolving cleanly to real entries in `## Cited Sources` + `docs/05-research-bibliography.md`. |

### Global Deliverable Pass Criteria (ALL must hold)
1. **Feature Score Floor**: **47 / 47** features (`R1-F1..F12`, `R2-F1..F14`, `R3-F1..F14`, `R4-F15..F21`) score **`2`**. Zero `0`s, zero `1`s.
2. **Interface Contract Score Floor**: **5 / 5** interface contracts (`IC-1..IC-5`) score **`2`**.
3. **Diagram Validity & Coverage**: `validate_diagrams.mjs` exits `0` (zero parse errors across all Mermaid blocks), all 6 allowed diagram types (`flowchart`, `sequenceDiagram`, `stateDiagram-v2`, `gitGraph`, `architecture-beta`, `C4Context`) are present, and all 3 required execution-flow areas are illustrated.
4. **Automated E2E Gate**: `bash tests/run_e2e.sh` (Tiers 1–4) exits `0` on the deliverable AND `bash tests/run_e2e.sh --self-test` exits `0`.

---

## 3. Complete 47-Feature Rubric Matrix

### 3.1 R1 — Development Workflows & Execution Architecture (`R1-F1..R1-F12`)

| ID | Feature | Primary File(s) | Concrete Evidence Required for Score = 2 | Required Cited Source Anchor(s) | Auto Check ID |
|---|---|---|---|---|---|
| **R1-F1** | Fast inner-loop hot reload & live sync | `docs/01-workflows-and-swarm.md`, `TECHNICAL_PLAN.md` | Specifies Vite native-ESM HMR, Tilt `Live Update` / Skaffold incremental file sync, and `mirrord` cluster traffic/env mirroring with sub-2s edit-to-running feedback target and build-skip boundaries. | `vite.dev`, `tilt.dev`, `skaffold.dev`, `metalbear.com/mirrord` | `T1-FEAT-01` |
| **R1-F2** | Ephemeral prototype branches & worktree snapshots | `docs/01-workflows-and-swarm.md` | Exact `git worktree add` workflow for `proto/<slug>` branches, shared `.git` object store behavior, and fast rollback (`git worktree remove` / `git stash`). | `git-scm.com/docs/git-worktree` | `T1-FEAT-01` |
| **R1-F3** | Structured SDD lifecycle & delta specs | `docs/01-workflows-and-swarm.md`, `TECHNICAL_PLAN.md` | Concrete pipeline combining GitHub Spec Kit 5-stage (`constitution -> specify -> plan -> tasks -> implement`) and OpenSpec (`openspec/specs/` truth + `openspec/changes/<id>/` `proposal.md`, delta `spec.md`, `design.md`, `tasks.md`, archive merge). | `github.com/github/spec-kit`, `openspec.dev` | `T1-FEAT-02` |
| **R1-F4** | Executable contract-first schemas & BDD | `docs/01-workflows-and-swarm.md` | Specifies OpenAPI 3.1, AsyncAPI 3.1, JSON Schema, and Gherkin `.feature` Given/When/Then contracts generated/validated pre-code for stubs and contract tests. | `spec.openapis.org`, `asyncapi.com`, `json-schema.org`, `cucumber.io` | `T1-FEAT-02` |
| **R1-F5** | Durable Redis Streams room & cursor bus | `docs/01-workflows-and-swarm.md`, `TECHNICAL_PLAN.md` | Documents `agent-swarm` Redis keys (`swarm:stream:<room>`, `swarm:cursor:<room>:<agent>`, `PRESENCE_TTL=90`s, `BLOCK_CHUNK_MS=1000`ms, `exit 0/10/11`) and/or Redis `XADD`/`XGROUP`/`XREADGROUP`/`XACK`/`XAUTOCLAIM` crash recovery. | `redis.io`, local `swarm/src/swarm/store.py` | `T1-FEAT-03`, `T2-SWARM-01` |
| **R1-F6** | Role specialization, worktree sharding & low-wakeup routing | `docs/01-workflows-and-swarm.md` | Specifies 2–6 file-disjoint tracks in separate worktrees, 1:2–4 verifier ratio, `--to` (<=2) vs `--cc`/`--kind fyi|ack|verdict`, `lock:spawn`/`lock:pool`, `swarm room roll` (>1500 posts/24h). | `swarm/SKILL.md`, `swarm/src/swarm/spawn.py`, `swarm/src/swarm/worker.py` | `T1-FEAT-03`, `T2-SWARM-01` |
| **R1-F7** | Stacked branches & automated cascading rebase | `docs/01-workflows-and-swarm.md` | Specifies `git rebase --update-refs` (Git >=2.38), `git-spice` (`gs`), `gt`, or `gh-stack`, plus explicit `git-rebase(1)` rule that linked-worktree-checked-out branches are skipped and must be detached/parked before restack. | `git-scm.com/docs/git-rebase`, `gh-stack`, `git-spice`/`graphite.com` | `T1-FEAT-04`, `T2-GIT-01` |
| **R1-F8** | Stack-aware CI gating & merge queue | `docs/01-workflows-and-swarm.md` | Specifies per-PR required checks, GitHub stack-aware Merge Queue (in-order enqueue, +50% group buffer, cascading ejection of upper PRs on lower-PR failure/conflict). | `docs.github.com` Merge Queue / Stacked PRs | `T1-FEAT-04` |
| **R1-F9** | Reproducible dev environments (`devcontainer.json`) | `docs/02-containers-and-tdd.md` | Concrete `devcontainer.json` schema (`workspaceMount`, `workspaceFolder`, OCI Features, ordered lifecycle hooks `initializeCommand` -> `onCreateCommand` -> `updateContentCommand` -> `postCreateCommand` -> `postStartCommand` -> `postAttachCommand`). | `containers.dev` | `T1-FEAT-05` |
| **R1-F10** | Concurrent task sandboxing, quotas, network & secrets | `docs/02-containers-and-tdd.md`, `TECHNICAL_PLAN.md` | Specifies per-task container/micro-VM with `--cpus`, `--memory`, `--pids-limit`, `--network=none` / egress proxy, BuildKit `--mount=type=secret`, explicit prohibition of host `/var/run/docker.sock`, macOS Seatbelt separation (`sandbox_check` exit `4`), and Sysbox/Kata/Firecracker/`apple/container`/OrbStack matrix. | `docs.docker.com`, `nestybox/sysbox`, `firecracker-microvm.github.io`, `katacontainers.io`, `apple/container`, `orbstack.dev` | `T1-FEAT-05`, `T2-CONT-01..05` |
| **R1-F11** | Red-Green-Refactor + coverage/static/mutation gates | `docs/02-containers-and-tdd.md` | Enforces Red (failing test observed first) -> Green -> Refactor, static checks (`ruff`, `mypy`, `eslint`, `tsc`), and incremental mutation gates (`mutmut` Python, `Stryker` JS/TS) with threshold blocking verdict. | `mutmut.readthedocs.io`, `stryker-mutator.io` | `T1-FEAT-06` |
| **R1-F12** | Headless UI & terminal verification + screenshot capture | `docs/02-containers-and-tdd.md`, `docs/04-discord-control-plane.md` | Specifies containerized Playwright Chromium (`--shm-size=1gb` / `--disable-dev-shm-usage`, `--init`, `page.screenshot`), `xvfb-run` for GUI/X11, `charmbracelet/freeze` or `asciinema`+`agg` for terminal capture, writing `<= 20 MiB` artifacts. | `playwright.dev`, `github.com/charmbracelet/freeze`, `docs.asciinema.org` | `T1-FEAT-06`, `T2-VIS-01` |

### 3.2 R2 — Antigravity Harness & Multi-Model Support (`R2-F1..R2-F14`)

| ID | Feature | Primary File(s) | Concrete Evidence Required for Score = 2 | Required Cited Source Anchor(s) | Auto Check ID |
|---|---|---|---|---|---|
| **R2-F1** | Native Antigravity multi-provider model catalog | `docs/03-antigravity-multimodel.md` | Lists native Google Gemini 4 (`neon`, `carbon`, `hydrogen`, `argon`), Gemini 3.x, and Anthropic Claude 5.5 (`sonnet-5-5`, `opus-5-5`) with thinking levels (`low`/`medium`/`high`/`xhigh`/`max`), plus explicit boundary (no native OpenAI GPT/Codex, no App/CLI BYOK). | `antigravity.google/docs/models/`, `antigravity.google/docs/plans/` | `T1-FEAT-07` |
| **R2-F2** | Native Antigravity Orchestrator dual-model mode | `docs/03-antigravity-multimodel.md` | Details Planner + Executor pairing, auto-handoff on verification failure, and Enterprise/ADC constraint (`gemini-pro-orchestrator`: Carbon High + Hydrogen High; `/effort` restriction). | `antigravity.google/docs/models/`, `antigravity.google/docs/enterprise/` | `T1-FEAT-07` |
| **R2-F3** | Antigravity Python SDK local & OpenAI-compatible models | `docs/03-antigravity-multimodel.md` | Details `google-antigravity` SDK `LiteRTAgentConfig` (on-device `.litertlm`, Metal/CUDA/NPU, 64k KV compaction) and `LocalOpenAIAgentConfig` (`base_url`, `model` for Ollama/LM Studio/vLLM/gateway + GitHub #127 auth header caveat + `~` path expansion caveat). | `antigravity.google/docs/sdk/local-models/`, `antigravity.google/docs/sdk/overview/` | `T1-FEAT-07` |
| **R2-F4** | Antigravity CLI headless & streaming JSON | `docs/03-antigravity-multimodel.md` | Specifies `agy -p` (`--output-format stream-json`, `--input-format stream-json`, `--json-schema`, `--model`, `--effort`, `--print-timeout`), NDJSON `init`/`step_update`/`result` events, and exit codes (`1` invalid JSON/model, `2` slash command on stream stdin). | `antigravity.google/docs/cli/headless/`, `antigravity.google/docs/cli/reference/` | `T1-FEAT-07` |
| **R2-F5** | Agent Client Protocol (`agy acp`) | `docs/03-antigravity-multimodel.md` | Details `agy acp` JSON-RPC stdio server integration for Zed, JetBrains, Xcode, Android Studio, VS Code, plus `agy acp --login` credential reuse and Enterprise IDE scope. | `antigravity.google/docs/cli/acp/`, `antigravity.google/docs/enterprise/` | `T1-FEAT-07` |
| **R2-F6** | Native Antigravity subagents, `/swarm`, `/run-workflow`, `/teamwork` | `docs/03-antigravity-multimodel.md` | Specifies `invoke_subagent` (depth max 10, `inherit`/`branch`/`share`), `/swarm` shared board (pauses without auto-retry on quota exhaustion), `/run-workflow` Python `parallel()`/`pipeline()`, and `/teamwork` phase gates. | `antigravity.google/docs/subagents/`, `swarm/`, `dynamic-workflows/`, `teamwork/` | `T1-FEAT-07` |
| **R2-F7** | Antigravity MCP (`stdio` & Streamable HTTP) & lazy loading | `docs/03-antigravity-multimodel.md` | Details `mcp_config.json`, `stdio` + Streamable HTTP (no legacy HTTP+SSE), lazy schema caching (`call_mcp_tool`) vs `eager: true`, OAuth PKCE (CIMD/DCR) / ADC, `ui://` MCP Apps, `180s`/`300s` timeouts. | `antigravity.google/docs/mcp/` | `T1-FEAT-07` |
| **R2-F8** | Antigravity lifecycle hooks (`hooks.json`) | `docs/03-antigravity-multimodel.md` | Specifies `SessionStart`, `PreToolUse`, `PostToolUse`, `PreInvocation`, `PostInvocation`, `Stop` hooks, decisions (`allow`/`deny`/`ask`/`overwrite`/`injectSteps`/`terminate`), active tool-name matcher rule (`read_file` vs `view_file`), and context bloat guard. | `antigravity.google/docs/hooks/` | `T1-FEAT-07` |
| **R2-F9** | Antigravity multi-tier auth, quotas & ToS compliance | `docs/03-antigravity-multimodel.md`, `TECHNICAL_PLAN.md` | Specifies OAuth, `GEMINI_API_KEY`, Pay-As-You-Go, Enterprise ADC (`AGY_ADC_AUTH=true`), 5h/weekly meters, and explicit ToS boundary: zero OAuth token extraction, zero wrapping `agy` as raw LLM proxy; unmodified `agy -p`/`agy acp` only. | `antigravity.google/docs/faq/`, `plans/`, `enterprise/`, `cli/commands/usage/` | `T1-FEAT-07`, `T2-AGY-01` |
| **R2-F10** | `swarm` multi-vendor seat adapters (`claude`, `codex`, `omp`, `agy`, `cmd`) | `docs/03-antigravity-multimodel.md` | Documents all 5 `swarm` seats and explicitly addresses the `agy` headless boundary (`SNAPSHOT_LIMIT=60_000`, `AGY_ARGV_LIMIT=120_000`, read-only `--mode plan --sandbox` vs writable `--dangerously-skip-permissions`). | `swarm/docs/seats.md`, `swarm/src/swarm/worker.py` | `T1-FEAT-08`, `T2-AGY-02` |
| **R2-F11** | `swarm` intelligence bands, Pareto cost dock & cross-vendor penalty | `docs/03-antigravity-multimodel.md` | Documents role bands (`simple: 24-40`, `worker: 41-55`, `deep: 56-62`, `verifier: 56-62`, `verifier-lite: 48-55`), `pareto_weight: 30`, `spread_penalty: 10`, and `verifier_vendor_penalty: 40` for cross-vendor verification. | `swarm/docs/seats.md`, `swarm/examples/config.yaml` | `T1-FEAT-08`, `T2-MOD-01` |
| **R2-F12** | `swarm-headroom` quota meters, local GPU spillover & failover | `docs/03-antigravity-multimodel.md` | Details zero-token meters (`claude -p /usage`, `codex app-server`, `agy -p /quota`), `free% - daily_pct * days_left` scoring, `local: true` pools (`mlx-serve`/`Ollama`/`vLLM`/`LM Studio`/`llama.cpp` + `isolate.py` scrubbing; `agy` cannot be `local: true`), and `failover: true` (1/hr). | `swarm-headroom/SKILL.md`, `swarm/src/swarm/isolate.py`, `swarm/docs/seats.md` | `T1-FEAT-08` |
| **R2-F13** | `swarm` cold-cache rotation & context budgeting | `docs/03-antigravity-multimodel.md` | Details `cold_minutes: 60`, `cold_context_tokens: 150000`, `compact_tokens: 400000`, `idle_compact_tokens: 120000`, `coalesce_seconds: 3`, and why cold rotation is skipped for `codex`/`agy`. | `swarm/docs/seats.md` | `T1-FEAT-08` |
| **R2-F14** | Sidecar LLM gateway (LiteLLM/Bifrost/OpenRouter) & OTel/Langfuse | `docs/03-antigravity-multimodel.md`, `TECHNICAL_PLAN.md` | Specifies OpenAI-compatible sidecar gateway (LiteLLM `cooldown_time`, `fallbacks`, `context_window_fallbacks` vs Bifrost high-RPS Go + OpenRouter), feeding `omp`/`cmd`/SDK/`endpoint:` seats, with unified OpenTelemetry + Langfuse tracing. | `litellm.ai`, `getmaxim.ai`, `openrouter.ai`, `langfuse.com` | `T1-FEAT-08`, `T2-MOD-01` |

### 3.3 R3 — Discord Communication Plane (`R3-F1..R3-F14`)

| ID | Feature | Primary File(s) | Concrete Evidence Required for Score = 2 | Required Cited Source Anchor(s) | Auto Check ID |
|---|---|---|---|---|---|
| **R3-F1** | Discord Gateway v10 WebSocket & Hello/Heartbeat | `docs/04-discord-control-plane.md` | Specifies `GET /gateway/bot`, WSS `wss://gateway.discord.gg/?v=10&encoding=json`, `Opcode 10 Hello`, `Opcode 1 Heartbeat`, `Opcode 11 Heartbeat ACK`, and non-reconnect close codes (`4004`, `4013`, `4014`). | `discord.com/developers/docs/events/gateway`, `opcodes-and-status-codes` | `T1-FEAT-09` |
| **R3-F2** | Gateway intents & privileged `MESSAGE_CONTENT` | `docs/04-discord-control-plane.md` | Specifies exact bitmask (`GUILDS`, `GUILD_MESSAGES`, `GUILD_MESSAGE_REACTIONS`, `MESSAGE_CONTENT` `1<<15`), portal toggle requirement, and empty-`content` failure mode without `MESSAGE_CONTENT`. | `discord.com/developers/docs/events/gateway` | `T1-FEAT-09` |
| **R3-F3** | Gateway Resume, sharding & send rate limits | `docs/04-discord-control-plane.md` | Specifies `Opcode 6 Resume` (`session_id`, `seq`), sharding threshold (`>= 2,500` guilds), `max_concurrency` stagger, and `120` sends/`60s` per-shard cap. | `discord.com/developers/docs/events/gateway` | `T1-FEAT-09` |
| **R3-F4** | Transport architecture: Gateway Bot vs HTTP Interactions | `docs/04-discord-control-plane.md`, `TECHNICAL_PLAN.md` | Explicit architectural justification for Gateway Bot over HTTP-only Interactions (NAT traversal without public HTTPS + receiving `MESSAGE_CREATE`/`MESSAGE_REACTION_ADD`/`THREAD_*`). | `discord.com/developers/docs/interactions/receiving-and-responding`, `events/gateway` | `T1-FEAT-09` |
| **R3-F5** | `GUILD_FORUM` & thread-per-task/PR topology | `docs/04-discord-control-plane.md` | Specifies `GUILD_FORUM` (`type: 15`), `<= 20` `available_tags`, `<= 5` `applied_tags`, `1-100` char thread title, `~1,000` active guild thread cap vs `500` channel cap, and `auto_archive_duration`. | `discord.com/developers/docs/topics/threads`, `resources/channel` | `T1-FEAT-09` |
| **R3-F6** | Slash commands for LLM direction | `docs/04-discord-control-plane.md` | Defines schemas/options for `/task`, `/steer`, `/approve`, `/abort`, `/status` (`<=100` commands, `<=25` options/choices/autocomplete, `guild_only: true`). | `discord.com/developers/docs/interactions/application-commands` | `T1-FEAT-10` |
| **R3-F7** | Interaction 3s ACK, deferred response & 15m webhook lifecycle | `docs/04-discord-control-plane.md` | Enforces `< 3s` initial ACK (Callback Type `5` or `6`), `PATCH @original` / followups within `15 min` token window, and Bot `POST /channels/{id}/messages` fallback after 15m. | `discord.com/developers/docs/interactions/receiving-and-responding` | `T1-FEAT-10`, `T2-DISC-01`, `T2-DISC-02` |
| **R3-F8** | Interactive Components V1/V2 & Modals | `docs/04-discord-control-plane.md` | Specifies Buttons (`Type 2`), Selects (`Types 3/5-8`), Modals (`Type 9`), `IS_COMPONENTS_V2` (`1<<15`, max `40` components, `4000` `TextDisplay` chars, and immutability / no legacy `content`/`embeds`). | `discord.com/developers/docs/components/reference`, `using-message-components` | `T1-FEAT-10`, `T2-DISC-04` |
| **R3-F9** | Thread reply ingestion & reaction acknowledgments | `docs/04-discord-control-plane.md` | Specifies filtering `MESSAGE_CREATE` by active task thread ID + `!author.bot` + `MESSAGE_REACTION_ADD` shortcuts routed into `discord:inbound:<task_id>`. | `discord.com/developers/docs/events/gateway`, `resources/channel` | `T1-FEAT-10` |
| **R3-F10** | Header-driven rate limits & Cloudflare ban prevention | `docs/04-discord-control-plane.md` | Enforces global `50 req/s`, dynamic `X-RateLimit-Bucket`/`X-RateLimit-Remaining`/`X-RateLimit-Reset-After` parsing, edit coalescing (`>=1500ms`), and `10,000 / 10m` invalid-request Cloudflare IP ban guard. | `discord.com/developers/docs/topics/rate-limits` | `T1-FEAT-10`, `T2-DISC-05` |
| **R3-F11** | Message/Embed/Component payload caps & `.diff`/`.log` fallback | `docs/04-discord-control-plane.md` | Enforces `2000` `content`, `4096` embed `description`, `6000` total embed chars, `4000` V2 `TextDisplay` chars, with automatic truncation + `.diff`/`.log` file attachment fallback. | `discord.com/developers/docs/resources/message`, `components/reference` | `T1-FEAT-10`, `T2-DISC-04` |
| **R3-F12** | Screenshot & artifact upload (`multipart/form-data` & `attachment://`) | `docs/04-discord-control-plane.md` | Specifies `multipart/form-data` (`payload_json` + `files[0..9]`), `attachment://<filename>` inline rendering, `20 MiB` default upload limit (`50`/`100 MiB` boosted), and v10 edit `attachments` retention. | `discord.com/developers/docs/reference`, `change-log`, `resources/message` | `T1-FEAT-11`, `T2-DISC-03` |
| **R3-F13** | Container visual capture bridge to Discord | `docs/04-discord-control-plane.md`, `docs/02-containers-and-tdd.md` | Bridges containerized Playwright (`--shm-size=1gb`/`--disable-dev-shm-usage`, `--init`), `Xvfb`, `freeze`/`asciinema`+`agg` outputs in `/workspace/.artifacts/screenshots/` with `<= 20 MiB` resize/compression to Discord upload. | `playwright.dev/docs/docker`, `charmbracelet/freeze`, `docs.asciinema.org` | `T1-FEAT-11` |
| **R3-F14** | Discord security, RBAC, `allowed_mentions` & prompt hygiene | `docs/04-discord-control-plane.md` | Enforces guild/user/role allowlisting, `"allowed_mentions": {"parse": []}` on all LLM messages, untrusted input framing / control-token stripping, and secret vaulting (no token in image/logs). | `discord.com/developers/docs/resources/message`, `application-commands` | `T1-FEAT-11`, `T2-DISC-06` |

### 3.4 R4 — Research & Execution Diagrams (`R4-F15..R4-F21`)

| ID | Feature | Primary File(s) | Concrete Evidence Required for Score = 2 | Required Cited Source Anchor(s) | Auto Check ID |
|---|---|---|---|---|---|
| **R4-F15** | `flowchart` diagrams (workflows, containers, TDD, routing) | `docs/01`, `docs/02`, `docs/03`, `TECHNICAL_PLAN.md` | At least one valid `flowchart` illustrating core dev workflows / container isolation / TDD or routing, following `IC-5` quoting & `EndNode` rules. | `mermaid.js.org/syntax/flowchart.html` | `T1-FEAT-12`, `T4-DIAG-02` |
| **R4-F16** | `sequenceDiagram` diagrams (Discord, Antigravity routing, containers) | `docs/03`, `docs/04`, `TECHNICAL_PLAN.md` | At least one valid `sequenceDiagram` illustrating chronological Discord ACK/followup/screenshot flow and/or Antigravity multi-model routing. | `mermaid.js.org/syntax/sequenceDiagram.html` | `T1-FEAT-12`, `T4-DIAG-04` |
| **R4-F17** | `stateDiagram-v2` diagrams (task/container/PR/Discord state machines) | `docs/01`, `docs/02`, `docs/04`, `TECHNICAL_PLAN.md` | At least one valid `stateDiagram-v2` modeling task, container, or PR lifecycle state transitions. | `mermaid.js.org/syntax/stateDiagram.html` | `T1-FEAT-12`, `T4-DIAG-01` |
| **R4-F18** | `gitGraph` diagrams (multi-stage PRs & stacked branch restacks) | `docs/01-workflows-and-swarm.md`, `TECHNICAL_PLAN.md` | At least one valid `gitGraph` illustrating multi-stage stacked branches, commits, and merges with quoted slash-branch names. | `mermaid.js.org/syntax/gitgraph.html` | `T1-FEAT-12`, `T4-DIAG-01` |
| **R4-F19** | `architecture-beta` / `C4Context` system topology diagrams | `TECHNICAL_PLAN.md`, `docs/03-antigravity-multimodel.md` | Valid `architecture-beta` and `C4Context` topology diagrams modeling the 4-plane system and Antigravity multi-provider harness. | `mermaid.js.org/syntax/architecture.html`, `mermaid.js.org/syntax/c4.html` | `T1-FEAT-12`, `T4-DIAG-03` |
| **R4-F20** | Offline/CI Mermaid syntax validation (`validate_diagrams.mjs`) | `tests/validate_diagrams.mjs`, `docs/05-research-bibliography.md`, `README.md` | Documented validation workflow and automated zero-parse-error validation of every Mermaid block using real Mermaid v12 parser. | `mermaid.js.org`, `jsdom` | `T1-FEAT-12`, `T4-DIAG-05` |
| **R4-F21** | Completeness & Research Grounding rubric verification | `docs/05-research-bibliography.md`, `docs/rubric-self-check.md`, `tests/rubric.md` | Consolidated bibliography + self-check matrix scoring all 47 features and `IC-1..IC-5` with verified `https://` URLs or local paths (zero `example.com` / dangling citations). | All R1–R4 official docs & inspected local paths | `T1-FEAT-12`, `T3-CITE-*`, `T4-RUBRIC-*` |

---

## 4. Interface Contract Rubric (`IC-1..IC-5`)

| Contract | Scope | Concrete Consistency Evidence Required for Score = 2 | Auto Check ID |
|---|---|---|---|
| **IC-1** | Task & Event Envelope (Discord ↔ Coordinator ↔ `swarm` ↔ Containers) | Exact canonical ID `task_<YYYYMMDD>_<short_uuid>`, Redis Streams keys (`swarm:stream:<room_id>`, `discord:outbound:<task_id>`, `discord:inbound:<task_id>`), and normalized JSON envelope (`event_id`, `task_id`, `track`, `source`, `kind`, `actor`, `payload`, `timestamp_utc`) consistent across M1, M3, M4, M5. | `T3-IC1` |
| **IC-2** | Worktree, Container & Stacked-PR Ownership | Host worktree `.worktrees/<task_id>/<track>/` (`swarm/<task_id>/<track>`), `/workspace` container mount, zero `/var/run/docker.sock`, BuildKit secrets, `/workspace/.artifacts/screenshots/` `<= 20 MiB`, and linked-worktree park/detach before `git rebase --update-refs` across M1, M2, M4, M5. | `T3-IC2` |
| **IC-3** | Antigravity Harness ↔ Multi-Provider Seat | Coordinator/`swarm spawn` outside macOS Seatbelt (`sandbox_check` exit `4`), unmodified `agy -p`/`agy acp`/SDK (no ToS violations), sibling `claude`/`codex`/`omp` seats with `verifier_vendor_penalty: 40`, `failover: true`, `isolate.py` scrubbing across M1, M2, M3, M5. | `T3-IC3` |
| **IC-4** | Discord Thread & Artifact Publishing | `GUILD_FORUM` (`type: 15`) post `[<task_id>] <short_title>` (`<=100` chars), status tags, `<3s` Type `5`/`6` ACK, `15m` `@original`, `>=1500ms` edit coalescing, `"allowed_mentions": {"parse": []}`, `2000`/`4096`/`6000`/`4000` limits, `files[n]` + `attachment://` `<= 20 MiB` aligned between M2 & M4. | `T3-IC4` |
| **IC-5** | Mermaid Diagram & Citation Formatting | Only allowed types (`flowchart`, `sequenceDiagram`, `stateDiagram-v2`, `gitGraph`, `architecture-beta`, `C4Context`), quoting/`#quot;`/`#35;`/non-lowercase-`end` hygiene, zero parse errors, and 100% inline-to-`## Cited Sources` traceability with zero fabricated URLs. | `T3-IC5`, `T4-DIAG-05` |

---

## 5. Independent Reviewer / M6 Deterministic Audit Protocol

An independent reviewer or M6 evaluator executes these exact steps in order:
1. **Run Full Automated Suite**:
   - `bash tests/run_e2e.sh --self-test` -> Confirm exit code `0` (positive fixture passes 100%; all 6 negative fixtures fail on expected tiers).
   - `bash tests/run_e2e.sh --tier 1` -> Confirm exit code `0` (completeness, zero placeholders, valid internal links, 60 feature assertions).
   - `bash tests/run_e2e.sh --tier 2` -> Confirm exit code `0` (all 17 boundary/error/edge-case rules present).
   - `bash tests/run_e2e.sh --tier 3` -> Confirm exit code `0` (`IC-1..IC-5` consistency & 100% citation resolution).
   - `bash tests/run_e2e.sh --tier 4` -> Confirm exit code `0` (100% Mermaid v12 zero-parse-error sweep + 3-area diagram coverage + rubric coverage).
2. **Audit `docs/rubric-self-check.md`**:
   - Spot-check at least 12 features across R1–R4 (3 per requirement) and all 5 `IC-*` contracts by reading the cited file path and section anchor directly.
   - Verify each sampled item merits Score `2` (concrete mechanism + verified source, not vague prose).
3. **Spot-Check External & Local Citations**:
   - Sample cited URLs in `docs/05-research-bibliography.md` (confirm official domains `antigravity.google`, `discord.com`, `git-scm.com`, `docs.docker.com`, `playwright.dev`, `mermaid.js.org`, `containers.dev`, etc.) and verify local file citations (`/Users/jeff/.gemini/antigravity/scratch/swarm/...`, `/Users/jeff/.gemini/config/skills/...`) exist on disk.
4. **Diagram Semantic Audit**:
   - Inspect extracted Mermaid blocks across `TECHNICAL_PLAN.md` and `docs/01..04` to confirm diagrams accurately reflect the prose contracts (`IC-1..IC-5`) across all 3 required execution-flow areas.
