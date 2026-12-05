# Master Technical Plan

This master plan integrates all four architectural planes—Workflow & Spec Delivery, Container & TDD Isolation, Antigravity Multi-Model Orchestration, and Discord Gateway Control—into a unified execution system governed by Interface Contracts `IC-1` through `IC-5`. Every operational requirement from R1 through R4 is backed by verified primary documentation and enforced through automated E2E validation (`run_e2e.sh`, `validate_diagrams.mjs`, `check_completeness_and_citations.py`).

## System Topology Across Four Planes

The architecture decouples human direction (Discord Gateway v10), AI orchestration (Antigravity + `swarm` over Redis Streams + sidecar LLM gateway), and isolated task execution (per-track `git worktree` mounted inside resource-bounded containers/micro-VMs). Keeping the coordinator outside macOS Seatbelt guarantees `swarm spawn` can orchestrate unmodified vendor CLIs (`agy -p`, `claude`, `codex`, `omp`) while untrusted build/test workloads stay strictly sandboxed inside `--network=none` or egress-proxied containers [1](https://antigravity.google/docs/cli/headless/) [2](https://redis.io/docs/latest/develop/data-types/streams/).

```mermaid
architecture-beta
    group control(cloud)[Control Plane]
    group exec(server)[Execution Plane]

    service agy_orch(server)[Antigravity Harness] in control
    service redis_bus(database)[Redis Streams Bus] in control
    service worker_box(disk)[Isolated Task Container] in exec
    service llm_gw(internet)[Sidecar LLM Gateway] in exec

    agy_orch:R -- L:redis_bus
    redis_bus:B -- T:worker_box
    worker_box:R -- L:llm_gw
```

## Cross-Plane Interface Contracts (IC-1 to IC-5)

### IC-1: Task & Event Envelope

Every unit of work receives a canonical identifier matching `task_<YYYYMMDD>_<short_uuid>` (for example, `task_20261205_a1b2c3`). All planes exchange normalized JSON events across three deterministic Redis Stream namespaces: `swarm:stream:<room_id>` for multi-agent coordination, `discord:inbound:<task_id>` for validated human directives, and `discord:outbound:<task_id>` for rate-limited coalesced status updates and screenshots [2](https://redis.io/docs/latest/develop/data-types/streams/) [3](https://discord.com/developers/docs/events/gateway).

```json
{
  "event_id": "evt_01JEB8Z1",
  "task_id": "task_20261205_a1b2c3",
  "track": "track-api",
  "source": "discord|swarm|container|antigravity",
  "kind": "directive|status|verdict|question|blocked|artifact",
  "actor": {"type": "human|agent", "id": "uid_or_seat", "model": "gemini-4-carbon"},
  "payload": {"summary": "Stage 1 verified", "details_path": "docs/01.md", "artifacts": [".artifacts/screenshots/step1.png"], "sha": "abc1234"},
  "timestamp_utc": "2026-12-05T01:30:00Z"
}
```

### IC-2: Worktree, Container & Stacked-PR Ownership

Parallel swarm tracks execute in file-disjoint host worktrees at `.worktrees/<task_id>/<track>/` checked out to branch `swarm/<task_id>/<track>`. Each container mounts only its assigned worktree at `/workspace`, never mounts `/var/run/docker.sock`, injects secrets solely via BuildKit `--mount=type=secret` or runtime tmpfs, and writes Playwright visual proofs to `/workspace/.artifacts/screenshots/` (`<= 20 MiB`). Before cascading stacked PR restacks run via `git rebase --update-refs` or `git-spice` in a dedicated restack worktree, active linked worktrees MUST be detached or parked because `git-rebase(1)` skips branches currently checked out in another linked worktree [4](https://git-scm.com/docs/git-rebase) [5](https://docs.docker.com/build/building/secrets/).

### IC-3: Antigravity Harness & Multi-Provider Seat Contract

The coordinator and `swarm spawn` run outside macOS Seatbelt so `sandbox_check()` passes without exit `4`. Native Antigravity tasks invoke unmodified `agy -p --output-format stream-json`, `agy acp`, or the Antigravity Python SDK (`LiteRTAgentConfig`, `LocalOpenAIAgentConfig`) in full compliance with Antigravity Terms of Service (no OAuth extraction or raw proxy wrapping). Sibling seats (`claude`, `codex`, `omp`, `cmd`) coordinate over Redis Streams with `swarm-headroom` quota meters, `verifier_vendor_penalty: 40`, `failover: true`, and `isolate.py` credential scrubbing [1](https://antigravity.google/docs/cli/headless/) [6](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py).

### IC-4: Discord Thread & Artifact Publishing

The Discord Gateway v10 bridge provisions one `GUILD_FORUM` (`type: 15`) thread per task titled `[<task_id>] <short_title>` (`<= 100` chars) with up to 5 applied status tags. Slash/button interactions ACK within `< 3s` using Callback Type `5` or `6`, edit `@original` within the `15m` webhook window, coalesce bot edits at `>= 1500ms` respecting `X-RateLimit-Reset-After`, enforce `"allowed_mentions": {"parse": []}`, and upload container screenshots from `.artifacts/screenshots/` via `multipart/form-data` `files[n]` + `attachment://` strictly `<= 20 MiB` [3](https://discord.com/developers/docs/events/gateway) [7](https://discord.com/developers/docs/reference).

### IC-5: Mermaid Diagram & Citation Formatting

All diagrams restrict themselves to the six validated Mermaid v12 types (`flowchart`, `sequenceDiagram`, `stateDiagram-v2`, `gitGraph`, `architecture-beta`, `C4Context`), quote node labels with parentheses/colons, escape quotes/hashes (`#quot;`, `#35;`), avoid lowercase `end` node IDs, and pass `tests/validate_diagrams.mjs`. Every technical claim traces inline to `## Cited Sources` and [Research Bibliography](docs/05-research-bibliography.md#research-bibliography) [8](https://mermaid.js.org/syntax/flowchart.html).

## Bootstrap & End-to-End Execution Runbook

1. Provision the devcontainer toolchain (`devcontainer.json`) and verify host `sandbox_check()` is clear before launching the coordinator [9](https://containers.dev/implementors/json_reference/).
2. Start Redis Streams (`swarm:stream:<room_id>`), sidecar LiteLLM/Bifrost gateway with OpenTelemetry + Langfuse tracing, and the outbound Discord Gateway v10 bridge [2](https://redis.io/docs/latest/develop/data-types/streams/).
3. Create an OpenSpec change under `openspec/changes/<id>/`, obtain pre-code approval, and spawn 2–6 file-disjoint worktree tracks in isolated `--network=none` containers [10](https://openspec.dev/).
4. Run TDD Red-Green-Refactor, static checks, `mutmut`/`Stryker` mutation gates, and Playwright `--shm-size=1gb` screenshot capture, then verify via `bash tests/run_e2e.sh` [11](https://playwright.dev/docs/docker).

## Cited Sources

- [1] Antigravity Headless CLI: https://antigravity.google/docs/cli/headless/
- [2] Redis Streams Documentation: https://redis.io/docs/latest/develop/data-types/streams/
- [3] Discord Gateway v10: https://discord.com/developers/docs/events/gateway
- [4] Git Rebase Manual (`--update-refs`): https://git-scm.com/docs/git-rebase
- [5] Docker BuildKit Secrets: https://docs.docker.com/build/building/secrets/
- [6] Local Swarm Worker Implementation: `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py`
- [7] Discord API Reference (`20 MiB` upload limit): https://discord.com/developers/docs/reference
- [8] Mermaid Flowchart Syntax: https://mermaid.js.org/syntax/flowchart.html
- [9] Dev Containers Specification: https://containers.dev/implementors/json_reference/
- [10] OpenSpec Documentation: https://openspec.dev/
- [11] Playwright Docker Guide: https://playwright.dev/docs/docker
