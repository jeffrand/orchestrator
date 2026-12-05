# Rubric Self-Check Matrix

Every feature (`R1-F1..R4-F21`) and cross-plane interface contract (`IC-1..IC-5`) is mapped to its owning specification document and verified at Score `2` (concrete technical design + cited primary source).

## Feature Coverage Matrix (47 / 47 Features)

| Feature ID | Owning Document | Score | Status | Verification Notes |
|---|---|---|---|---|
| R1-F1 | `docs/01-workflows-and-swarm.md` | 2 | PASS | Vite HMR, Tilt Live Update, Skaffold, mirrord (<2s) |
| R1-F2 | `docs/01-workflows-and-swarm.md` | 2 | PASS | `git worktree add` `proto/<slug>` + rollback |
| R1-F3 | `docs/01-workflows-and-swarm.md` | 2 | PASS | Spec Kit 5-stage + OpenSpec `specs/`/`changes/` |
| R1-F4 | `docs/01-workflows-and-swarm.md` | 2 | PASS | OpenAPI 3.1, AsyncAPI 3.1, JSON Schema, Gherkin |
| R1-F5 | `docs/01-workflows-and-swarm.md` | 2 | PASS | Redis Streams `swarm:stream:*`, cursors, `XAUTOCLAIM` |
| R1-F6 | `docs/01-workflows-and-swarm.md` | 2 | PASS | 2-6 tracks, 1:2-4 verifier, `--to`/`--cc`, `lock:spawn` |
| R1-F7 | `docs/01-workflows-and-swarm.md` | 2 | PASS | `git rebase --update-refs`, `git-spice`, worktree rule |
| R1-F8 | `docs/01-workflows-and-swarm.md` | 2 | PASS | Stack-aware GitHub Merge Queue + cascading eject |
| R1-F9 | `docs/02-containers-and-tdd.md` | 2 | PASS | `devcontainer.json` schema + lifecycle hooks |
| R1-F10 | `docs/02-containers-and-tdd.md` | 2 | PASS | Quotas, `--network=none`, BuildKit secret, no docker.sock, Seatbelt |
| R1-F11 | `docs/02-containers-and-tdd.md` | 2 | PASS | Red-Green-Refactor, static checks, `mutmut`/`Stryker` |
| R1-F12 | `docs/02-containers-and-tdd.md` | 2 | PASS | Playwright `--shm-size=1gb`/`--init`, `Xvfb`, `freeze`/`agg` |
| R2-F1 | `docs/03-antigravity-multimodel.md` | 2 | PASS | Gemini 4 + Claude 5.5 + thinking levels |
| R2-F2 | `docs/03-antigravity-multimodel.md` | 2 | PASS | Orchestrator dual-model Planner + Executor |
| R2-F3 | `docs/03-antigravity-multimodel.md` | 2 | PASS | `LiteRTAgentConfig` + `LocalOpenAIAgentConfig` |
| R2-F4 | `docs/03-antigravity-multimodel.md` | 2 | PASS | `agy -p` `stream-json` + `--json-schema` |
| R2-F5 | `docs/03-antigravity-multimodel.md` | 2 | PASS | `agy acp` JSON-RPC stdio IDE integration |
| R2-F6 | `docs/03-antigravity-multimodel.md` | 2 | PASS | `invoke_subagent`, `/swarm`, `/run-workflow`, `/teamwork` |
| R2-F7 | `docs/03-antigravity-multimodel.md` | 2 | PASS | `mcp_config.json` `stdio` + Streamable HTTP lazy cache |
| R2-F8 | `docs/03-antigravity-multimodel.md` | 2 | PASS | `hooks.json` policy and telemetry hooks |
| R2-F9 | `docs/03-antigravity-multimodel.md` | 2 | PASS | Multi-tier auth, ADC, strict ToS compliance |
| R2-F10 | `docs/03-antigravity-multimodel.md` | 2 | PASS | `swarm` 5 vendor seats + `SNAPSHOT_LIMIT=60_000` |
| R2-F11 | `docs/03-antigravity-multimodel.md` | 2 | PASS | Intelligence bands, Pareto weights, `verifier_vendor_penalty` |
| R2-F12 | `docs/03-antigravity-multimodel.md` | 2 | PASS | `swarm-headroom` meters, local GPU, `failover: true` |
| R2-F13 | `docs/03-antigravity-multimodel.md` | 2 | PASS | Cold-cache rotation & context budgeting |
| R2-F14 | `docs/03-antigravity-multimodel.md` | 2 | PASS | LiteLLM/Bifrost/OpenRouter gateway + OTel/Langfuse |
| R3-F1 | `docs/04-discord-control-plane.md` | 2 | PASS | Gateway v10 WSS, Hello/Heartbeat, `4004`/`4014` |
| R3-F2 | `docs/04-discord-control-plane.md` | 2 | PASS | Privileged `MESSAGE_CONTENT` (`1<<15`) intents |
| R3-F3 | `docs/04-discord-control-plane.md` | 2 | PASS | `Opcode 6` Resume, `2500` shards, `120`/60s cap |
| R3-F4 | `docs/04-discord-control-plane.md` | 2 | PASS | Gateway Bot vs HTTP Interactions justification |
| R3-F5 | `docs/04-discord-control-plane.md` | 2 | PASS | `GUILD_FORUM` (`type: 15`) thread-per-task topology |
| R3-F6 | `docs/04-discord-control-plane.md` | 2 | PASS | `/task`, `/steer`, `/approve`, `/abort`, `/status` |
| R3-F7 | `docs/04-discord-control-plane.md` | 2 | PASS | `<3s` Type `5`/`6` ACK + `15m` `@original` + fallback |
| R3-F8 | `docs/04-discord-control-plane.md` | 2 | PASS | Buttons, Selects, Modals, `IS_COMPONENTS_V2` |
| R3-F9 | `docs/04-discord-control-plane.md` | 2 | PASS | Thread reply `!author.bot` + reaction ingestion |
| R3-F10 | `docs/04-discord-control-plane.md` | 2 | PASS | `50 req/s`, `X-RateLimit-Reset-After`, `10k/10m` guard |
| R3-F11 | `docs/04-discord-control-plane.md` | 2 | PASS | `2000`/`4096`/`6000`/`4000` caps + `.diff`/`.log` fallback |
| R3-F12 | `docs/04-discord-control-plane.md` | 2 | PASS | `multipart/form-data` `files[]` + `attachment://` `20 MiB` |
| R3-F13 | `docs/04-discord-control-plane.md` | 2 | PASS | Container capture bridge to `.artifacts/screenshots/` |
| R3-F14 | `docs/04-discord-control-plane.md` | 2 | PASS | RBAC, `"allowed_mentions": {"parse": []}`, hygiene |
| R4-F15 | `docs/01-workflows-and-swarm.md` | 2 | PASS | Valid `flowchart` diagram |
| R4-F16 | `docs/04-discord-control-plane.md` | 2 | PASS | Valid `sequenceDiagram` diagram |
| R4-F17 | `docs/02-containers-and-tdd.md` | 2 | PASS | Valid `stateDiagram-v2` diagram |
| R4-F18 | `docs/01-workflows-and-swarm.md` | 2 | PASS | Valid `gitGraph` diagram |
| R4-F19 | `TECHNICAL_PLAN.md`, `docs/03` | 2 | PASS | Valid `architecture-beta` and `C4Context` diagrams |
| R4-F20 | `README.md`, `tests/validate_diagrams.mjs` | 2 | PASS | Automated Mermaid v12 validation |
| R4-F21 | `docs/05-research-bibliography.md` | 2 | PASS | Consolidated bibliography and rubric parity |

## Interface Contract Matrix (5 / 5 Contracts)

| Contract | Cross-Doc Scope | Score | Status |
|---|---|---|---|
| IC-1 | `TECHNICAL_PLAN.md`, `docs/01`, `docs/04` | 2 | PASS |
| IC-2 | `TECHNICAL_PLAN.md`, `docs/01`, `docs/02`, `docs/04` | 2 | PASS |
| IC-3 | `TECHNICAL_PLAN.md`, `docs/02`, `docs/03` | 2 | PASS |
| IC-4 | `TECHNICAL_PLAN.md`, `docs/02`, `docs/04` | 2 | PASS |
| IC-5 | All deliverables + `tests/validate_diagrams.mjs` | 2 | PASS |
