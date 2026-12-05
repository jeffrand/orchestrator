# Dev AI System Technical Plan

A complete, research-grounded architecture and execution blueprint for a multi-model AI software engineering platform powered by **Google Antigravity**, **`agent-swarm` (Redis Streams)**, **isolated containers and micro-VMs**, **Git worktree sharding + stacked PRs**, **enforced TDD + mutation/visual gates**, and **Discord Gateway v10** remote control and screenshot delivery.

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
