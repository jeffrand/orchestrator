# Dev AI System Technical Plan

**Bottom line:** One Discord control plane drives multi-model **Google Antigravity** (`agy`) and **`agent-swarm` (Redis Streams)** workers across isolated containers, Git worktrees, live external preview URLs (`/preview/<target_id>/`), and stacked PRs—with live per-project web dashboards (`/projects/<name>`), SVG task-dependency DAGs, and natural-language `@orchestrator` mention routing.

---

## What "LLM-Native" Means Beyond Writing Code

Writing code and opening PRs is only ~15% of shipping software. A truly **LLM-native workflow** shifts the human from **operator** to **reviewer of taste, tradeoffs, and intent** across the entire product lifecycle:

1. **Pre-Build Clarification & Throwaway Prototypes (Before Committing to Production Code)** — Instead of writing a rigid spec upfront or letting an agent guess silently on an empty repo, a 1-sentence pitch triggers a fast Clarify Gate (2–4 opinionated product/architecture questions with inline defaults + 1-click `Build with Defaults` or `Prototype 2 Directions` via `/explore` on live external URLs) and distills the decisions into `SPEC.md`.
2. **Living Task Graphs & Dynamic Re-Planning (1 Initiative -> Evolving Multi-Task Plan)** — Prompts are not trapped 1:1 with a single worktree. One Initiative decomposes into a dependency-linked multi-stage task graph (`planned` → `in_progress` → `in_review` → `done` / `abandoned`) inside a single Discord thread and Mission Control's `Living Plans` + SVG DAG views. As stages ship or decisions change, the orchestrator and human can add, edit, reorder, or abandon future tasks (auto-rewiring downstream dependencies) with a full Plan Revision Log and automatic stage advancement on PR merge.
3. **Synthetic Users & Visual UX Critique (Verification Beyond Unit Tests)** — Instead of stopping at `pytest` and `HTTP 200`, synthetic user personas (first-time mobile user, power user, adversarial tester) exercise the live `/preview/` URL, paired with a Vision LLM design critique that catches layout/contrast/flow bugs and repairs them autonomously before paging a human.
4. **Decision Memos & Evals-as-Specs (Reviewing Judgment, Not Raw Diffs)** — Every task defines what "good" means (correctness, UX polish, simplicity, edge cases). Review surfaces a concise decision brief—side-by-side screenshots, rubric scores, why Track A beat Track B, and the 2 riskiest architectural calls—instead of a 3,000-line diff.
5. **Autonomous Post-Merge Ops & Error-to-PR Self-Healing** — The workflow does not stop at `Done — PR Merged`. It watches `#errors` and live runtime logs, reproduces failures in an isolated worktree, adds a regression test, verifies the fix, and posts a ready-to-merge fix PR.
6. **Compounding Institutional Memory & Self-Evolving Workflow** — Every `/steer` correction, PR review comment, and `Kill Hypothesis` reason becomes an active eval regression or workflow rule, and recurring orchestration friction turns into self-proposed PRs (`#feedback` → `/reload`).
7. **Audience-Ready Artifacts Automatically** — Every shipped stage outputs stakeholder-ready proof by default: a live external preview link, visual before/after changelog, docs verified against the running app, and a short demo summary.

| Lifecycle Phase | Traditional Coding-Agent Wrapper | Full-Lifecycle LLM-Native Target |
|---|---|---|
| **Discovery & Spec** | Human writes detailed `/task` prompt | Clarify Gate with inline defaults → optional **live throwaway prototypes** (`/explore`) |
| **Planning & Build** | 1:1 prompt-to-worktree code generation | **Living Task Graph** (`/plan`, dynamic add/edit/abandon + auto-advance) + **bounded auto-repair** |
| **Verification** | `pytest` + `HTTP 200` + DOM count | **Synthetic user personas** + **Vision UX critique** on live external `/preview/` |
| **Human Review** | PR link + raw diff + line-count score | **Decision brief**: side-by-side visuals, rubric scores, risk callouts, live URL |
| **Post-Merge / Ops** | Ends at `Done` | Watches `#errors`/logs → auto-reproduces → opens verified fix PR |
| **Memory / Meta** | Append-only notes | Turns steers/kills into **active regression evals & self-upgrades** |

---

**Core architectural bets & tradeoffs:**
- **Outbound Discord Gateway v10 over HTTP webhooks:** Receives thread replies (`MESSAGE_CREATE`) and reactions natively behind NAT without exposing public webhook endpoints.
- **Seatbelt-free host control plane + `--network=none` sandboxes:** Keeps Git/Redis/Discord credentials off untrusted containers while avoiding macOS Seatbelt `sandbox_check` exit `4`.
- **Single live-edited Status Embed + Web Dashboard:** Replaces noisy log walls with an 8-stage workflow Kanban (`pending` → `in_progress` → `in_testing` → `re_integrating` → `in_review` / `waiting_for_input` → `done` / `blocked`), `.diff` + PNG artifacts, and direct `agy --resume` links.

---

## Four-Plane Architecture Quick-Map

The system separates human control, AI model orchestration, development delivery, and sandboxed verification across four decoupled planes bound by five cross-plane interface contracts (`IC-1` through `IC-5`):

| Plane | Scope | Key Technologies & Contracts | Authoritative Specification |
|---|---|---|---|
| **Plane 1 — Workflows, SDD & Delivery** | Rapid `<2s` iteration, `proto/<slug>` worktrees, Spec Kit + OpenSpec delta specs, OpenAPI/AsyncAPI/JSON Schema/Gherkin, Redis Streams swarm tracks, stacked PRs (`--update-refs`), GitHub Merge Queue | `Vite`, `Tilt`, `Skaffold`, `mirrord`, `git worktree`, `OpenSpec`, `agent-swarm`, `git-spice`, `IC-1`, `IC-2` | [01 — Workflows & Swarm](docs/01-workflows-and-swarm.md#1-executive-overview--cross-plane-alignment-ic-1ic-4) |
| **Plane 2 — Isolation, TDD & Visual Proof** | `devcontainer.json`, `--network=none` + Squid egress proxy, BuildKit/tmpfs secrets, zero host docker socket, macOS Seatbelt separation, Red-Green-Refactor, mutation gates, headless capture (`<= 20 MiB`) | `Docker`, `Sysbox`, `Kata`, `Firecracker`, `apple/container`, `pytest`, `vitest`, `mutmut`, `StrykerJS`, `Playwright`, `Xvfb`, `freeze`, `agg`, `IC-2` | [02 — Containers & TDD](docs/02-containers-and-tdd.md#1-cross-plane-architecture--contracts-ic-1-ic-2-ic-3-ic-4) |
| **Plane 3 — Antigravity & Multi-Model Harness** | Native Gemini 4 & Claude 5.5, `Orchestrator`, `agy -p` (`stream-json`), `agy acp`, Python SDK, lazy MCP, `hooks.json`, ToS compliance, `swarm-headroom`, LiteLLM/Bifrost + OpenRouter + OTel/Langfuse | `Google Antigravity`, `agy`, `swarm`, `LiteLLM`, `Bifrost`, `OpenRouter`, `OpenTelemetry`, `Langfuse`, `IC-3` | [03 — Antigravity & Multi-Model](docs/03-antigravity-multimodel.md#1-cross-plane-architecture--interface-contracts-ic-1-ic-2-ic-3) |
| **Plane 4 — Discord Control & Screenshot Plane** | Outbound Gateway v10 WSS, `GUILD_FORUM` (`type: 15`) thread-per-task, slash commands (`/task`, `/steer`, `/approve`, `/abort`, `/status`), `<3s` ACK / `15m` `@original`, Components V1/V2 & Modals, `>=1500ms` coalescer, `20 MiB` `multipart/form-data`, RBAC | `Discord Gateway v10`, `GUILD_FORUM`, `IS_COMPONENTS_V2`, `X-RateLimit-Reset-After`, `allowed_mentions`, `IC-1`, `IC-4` | [04 — Discord Control Plane](docs/04-discord-control-plane.md#1-gateway-v10-transport--session-architecture-r3-f1r3-f4) |

---

## Deliverable Navigation

| Document | Purpose | Key Contents |
|---|---|---|
| [Master Technical Plan](TECHNICAL_PLAN.md) | Cross-plane synthesis & end-to-end execution | `C4Context`, `architecture-beta`, `sequenceDiagram`, and `flowchart` Mermaid v12 diagrams; `IC-1..IC-5` contracts; bootstrap runbook; failure & security matrix |
| [01 — Workflows & Swarm](docs/01-workflows-and-swarm.md) | Requirement **R1** (`R1-F1`..`R1-F8`) | Rapid HMR/sync, prototype worktrees, Spec Kit + OpenSpec, contract-first schemas, Redis Streams swarm bus, stacked PRs & Merge Queue |
| [02 — Containers & TDD](docs/02-containers-and-tdd.md) | Requirement **R1** (`R1-F9`..`R1-F12`) | `devcontainer.json`, multi-stage `Dockerfile`, two-phase network isolation, runtime matrix, programmatic Red-Green-Refactor, `mutmut`/StrykerJS, Playwright/`Xvfb`/`freeze`/`agg` |
| [03 — Antigravity & Multi-Model](docs/03-antigravity-multimodel.md) | Requirement **R2** (`R2-F1`..`R2-F14`) | Native Gemini 4 & Claude 5.5, `Orchestrator`, SDK, `agy -p`/`agy acp`, MCP, `hooks.json`, ToS Section 6, `swarm` 5 seats & headroom, LiteLLM/Bifrost/OpenRouter + OTel/Langfuse |
| [04 — Discord Control Plane](docs/04-discord-control-plane.md) | Requirement **R3** (`R3-F1`..`R3-F14`) | Gateway v10 WSS, `34305` intents, `GUILD_FORUM` threads, slash commands, `<3s` ACK, V1/V2 & `Type 9` Modals, rate-limit coalescer, `20 MiB` `multipart/form-data`, RBAC & prompt hygiene |
| [05 — Research Bibliography](docs/05-research-bibliography.md#research-bibliography) | Requirement **R4** (`R4-F21`) | Consolidated inventory of 163 live `HTTP 200` external citations, 24 verified local filesystem paths, and full claim-to-source traceability |
| [Rubric Self-Check Matrix](docs/rubric-self-check.md) | Acceptance audit (`47` features + `5` ICs) | 1:1 parity mapping of `R1-F1`..`R4-F21` and `IC-1`..`IC-5` to exact sections, diagrams, and cited sources |
| [Evaluation Rubric](tests/rubric.md) | Authoritative acceptance specification | Scoring definitions (`0/1/2`), global binary pass gate, and independent reviewer audit protocol |

---

## Validation Quickstart (`T1-FEAT-12.5` & `R4-F20`)

All documentation structure, cross-document interface contracts, research citations, and Mermaid v12 diagrams are automatically verified by the repository E2E suite under `tests/` (`mermaid@12.4.1` + `jsdom@31.0.1` calling `mermaid.parse()`):

```bash
# 1. Run full E2E suite (Tiers 1–4: structure, boundaries, IC-1..IC-5 & citations, Mermaid v12 + rubric parity)
bash tests/run_e2e.sh

# 2. Run E2E suite self-test (positive baseline + 6 negative regression fixtures)
bash tests/run_e2e.sh --self-test

# 3. Validate all Mermaid v12 diagrams directly with strict IC-5 hygiene checks
node tests/validate_diagrams.mjs --root . --strict-ic5 --require-nonempty --timeout-ms 120000

# 4. Run completeness, anchor, contract, and citation checks with structured JSON output
python3 tests/check_completeness_and_citations.py --root . --json
```

---

## Runtime Setup & Multi-Project Discord Usage

The host-side runtime lives under `src/orchestrator/` (`IC-1` Redis Streams bus, `IC-2` Git worktrees + hardened Docker runner, `IC-3` Antigravity CLI adapter, `IC-4` Discord Gateway v10 bridge, and per-project channel registry).

### 1. Install Locally
```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
```

### 2. Configure Host-Only Secrets (`~/.config/orchestrator/.env`)

> [!WARNING]
> **Self-Hosting Security Notice:** Orchestrator runs coding-agent CLIs (`agy --dangerously-skip-permissions` / `claude`) directly on the host machine inside project worktrees. **Never add this bot to an untrusted or public Discord server.** Always set `ORCHESTRATOR_ALLOWED_USER_IDS` to trusted admin Discord user IDs, and always set a strong `ORCHESTRATOR_DASHBOARD_PASSWORD` (plus Cloudflare Access / VPN if desired) before exposing Mission Control externally.

Create `~/.config/orchestrator/.env` with `chmod 600` (never commit this file or mount it into task containers):
```dotenv
DISCORD_APPLICATION_ID=<your_application_id>
DISCORD_BOT_TOKEN=<your_bot_token>
DISCORD_GUILD_ID=<your_guild_id>
DISCORD_CHANNEL_ID=<default_ops_channel_id>
ORCHESTRATOR_ALLOWED_USER_IDS=<comma_separated_admin_discord_user_ids>
ORCHESTRATOR_DASHBOARD_URL=http://127.0.0.1:8765
ORCHESTRATOR_DASHBOARD_PASSWORD=<strong_random_password_for_external_access>
# Optional: GitHub organization for /join onboarding & repo creation
# ORCHESTRATOR_GITHUB_ORG=<your_github_org>
```

### 3. Register Slash Commands & Per-Project Channels
Each project maps 1:1 from a Discord `GUILD_FORUM` (recommended) or text channel to a local git repository in `~/.config/orchestrator/projects.json`:
```bash
# Verify bot auth and default channel access
.venv/bin/orchestrator ping-discord

# Register /task, /status, /steer, /approve, /abort, /projects in your guild
.venv/bin/orchestrator register-commands

# Create a dedicated GUILD_FORUM channel (#proj-orchestrator) and register it
.venv/bin/orchestrator project add orchestrator --repo /path/to/orchestrator --create-forum

# Or bind an existing channel ID
.venv/bin/orchestrator project add webapp --repo /path/to/webapp --channel-id 123456789012345678

# List registered projects
.venv/bin/orchestrator project list
```

### 4. Run Automated Runtime Tests & Discord Bridge
```bash
# Run unit + integration tests (ephemeral local redis-server, temp git repos, mocked Discord transport)
.venv/bin/pytest -v

# Start the Discord Gateway v10 bridge
.venv/bin/orchestrator discord-bridge

# (Optional) Start the Workflow DAG / Kanban / Timeline Web UI
.venv/bin/orchestrator dashboard --port 8765
```

---

## End-to-End Discord Demo Walkthrough

Once `discord-bridge` is running, drive the entire lifecycle from Discord (desktop or mobile):

1. **Create or link a project** (in `#general`):
   ```text
   /project-add name: demo-api [repo: owner/name]
   ```
   - Creates `#proj-demo-api`, initializes `~/teamwork_projects/demo-api` (with `.gitignore` excluding `.artifacts/` and `.worktrees/`), and either clones the specified GitHub repo or creates a new private GitHub repo via `gh repo create`.

2. **Start a single task or a 2-track A/B experiment** (inside `#proj-demo-api`):
   ```text
   /task prompt: Build a /healthz endpoint with pytest tests [runner: auto|claude|agy] [mode: auto|single|experiment]
   ```
   - Infers a semantic task title and `<slug>-<4hex>` ID, injects prior `.orchestrator/learnings.md`, and injects the Agent-to-Orchestrator stdio MCP server (`orchestrator agent-mcp`).
   - In **`experiment`** mode, `plan_task_tracks()` launches **2 competing tracks in parallel** (`track-a` via Claude Code and `track-b` via Antigravity on ephemeral ports), verifies both via `run_container_verification()` (`--network=none` Docker or secret-scrubbed host), and runs `judge_competing_tracks()` (Blind Verifier) to **Ship** the winner, **Kill** the loser worktree/branch, and bank the lesson into `.orchestrator/learnings.md`.

3. **Monitor live in Mission Control & Discord** (inside the task thread):
   - Watch the **single live-edited Status Embed card** (`pending` → `in_progress` → `in_testing` → `in_review` / `waiting_for_input` → `done` / `killed`) with clickable Action Buttons (**`Approve & Merge`**, **`Steer / Revise`**, **`Kill Hypothesis`**), inline screenshots, and Draft PR link.
   - Open **Mission Control** (`<dashboard_url>/projects/<name>`) or **Run Inspector** (`<dashboard_url>/tasks/<task_id>`) — updated in real time over **Redis Pub/Sub + SSE (`/api/events`)** with a left-to-right topological DAG, phase-grouped tool traces, inline screenshot viewer (`/api/artifacts/`), and the **Eval & Ship/Kill Gate** scorecard.

4. **Interactive Q&A, PR Review Steering, or `#feedback` Meta-Loop**:
   - **Direct questions:** When an agent calls MCP `ask_human` (or asks a clarifying question, including clarify-first turn 1 in `#feedback` with read-only `--allowedTools`), the question is posted directly with `@mention` — reply inline in the thread (no `/steer` needed) to resume via `--resume <session_id>`.
   - **GitHub PR review & steering:** Leave inline comments on the Draft PR, then click **`Steer / Revise`** (Type 9 Modal) or type `/steer` — the coordinator fetches untrusted-framed PR comments (`<github_review_input>`) under a per-task `asyncio.Lock` and pushes fixes to the same PR.

5. **Approve, Kill, Self-Improve & Observability**:
   - **`Approve & Merge` button or `/approve`:** Marks the Draft PR ready and squash-merges (`gh pr merge`), moving the task to `done`.
   - **`Kill Hypothesis` button or `/kill reason:<text>`:** Closes the Draft PR, deletes the worktree/branch, emits `killed`, and appends the post-mortem rule to `.orchestrator/learnings.md`.
   - **`#errors` & `#feedback`:** Dead-thread `403`/`404` polling trips a 5-strike circuit breaker and alerts `#errors`; `/steer` or messages in `#feedback` run self-improvement tasks against `orchestrator` (followed by `/reload`).
   - **Quick reference:** Run `/help` in any channel.
