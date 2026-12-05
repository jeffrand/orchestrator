# R1 Workflows & Execution Architecture

This document specifies Requirements `R1-F1` through `R1-F8` covering rapid code iteration, ephemeral prototyping, Spec-Driven Development (SDD), multi-agent swarm execution over Redis Streams, and stacked PR delivery with merge queues.

## R1-F1 and R1-F2: Rapid Code Iteration & Ephemeral Prototyping

Rapid inner-loop development targets `< 2s` edit-to-running feedback by eliminating full container rebuilds during local iteration. Frontend modules use **Vite** native-ESM Hot Module Replacement (HMR) so browser state stays warm while edited modules hot-swap in milliseconds [1](https://vite.dev/guide/features.html). Backend services running inside local Kubernetes or Compose environments use **Tilt** `Live Update` (`sync` + `run` without image rebuilds) or **Skaffold** incremental file sync, while cloud-dependent microservices use **mirrord** to mirror cluster environment variables, outgoing network traffic, and incoming HTTP requests straight into the developer's local process [2](https://docs.tilt.dev/live_update_reference.html) [3](https://skaffold.dev/docs/pipeline-stages/filesync/) [4](https://metalbear.com/mirrord/docs/overview/introduction/).

For speculative experimentation (`R1-F2`), engineers never pollute the active integration branch. Instead, they allocate ephemeral prototype worktrees (`proto/<slug>`) via `git worktree add`, sharing the underlying `.git` object store for instantaneous branch creation and zero duplicate repository clones [5](https://git-scm.com/docs/git-worktree). Successful prototypes graduate into formal SDD changes; discarded experiments roll back cleanly via `git stash` or `git worktree remove --force`.

```bash
# Create an isolated ephemeral prototype worktree with <2s Vite HMR loop
git worktree add .worktrees/proto/auth-ui -b proto/auth-ui
(cd .worktrees/proto/auth-ui && npx vite --port 5173)
# Rollback cleanly without touching main
git worktree remove --force .worktrees/proto/auth-ui
```

## R1-F3 and R1-F4: Spec-Driven Development & Executable Contracts

Before any production code is written, every feature passes through a structured Spec-Driven Development (SDD) pipeline combining **GitHub Spec Kit** (`/speckit.constitution -> /speckit.specify -> /speckit.plan -> /speckit.tasks -> /speckit.implement`) with **OpenSpec** directory governance [6](https://github.com/github/spec-kit) [7](https://openspec.dev/). Canonical truth specifications reside under `openspec/specs/`, while proposed modifications live under `openspec/changes/<change_id>/` containing `proposal.md`, delta `spec.md`, `design.md`, and `tasks.md`. Once verified, deltas archive atomically back into `openspec/specs/`.

To enforce pre-code contract gating (`R1-F4`), every change authors machine-verifiable schemas prior to implementation: **OpenAPI 3.1** for REST endpoints, **AsyncAPI 3.1** for Redis/event payloads, **JSON Schema** for configuration validation, and **Gherkin** `.feature` files (`Given` / `When` / `Then` scenarios) compiled into executable acceptance tests [8](https://spec.openapis.org/oas/v3.1.0.html) [9](https://www.asyncapi.com/docs/reference/specification/v3.0.0) [10](https://cucumber.io/docs/gherkin/reference/). Implementation tracks cannot spawn until the spec approval gate marks the contract valid.

## R1-F5 and R1-F6: Swarm Execution Over Redis Streams

Parallel implementation is orchestrated by `agent-swarm` using **Redis Streams** as a durable append-only event bus [11](https://redis.io/docs/latest/develop/data-types/streams/) [12](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py). Each feature room maps to `swarm:stream:<room_id>` (aligned with `IC-1` task IDs such as `task_<YYYYMMDD>_<short_uuid>`), while per-agent read offsets persist in `swarm:cursor:<room_id>:<agent_id>`. Workers maintain liveness via `PRESENCE_TTL=90`s heartbeats, block in `BLOCK_CHUNK_MS=1000`ms slices, exit cleanly (`exit 0`, `10`, or `11`), and recover orphaned pending entries after crashes using Redis `XGROUP` / `XREADGROUP` / `XACK` / `XAUTOCLAIM` semantics [11](https://redis.io/docs/latest/develop/data-types/streams/) [12](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py).

Work is partitioned into **2–6 file-disjoint tracks** checked out into separate host worktrees (`.worktrees/<task_id>/<track>/`, branch `swarm/<task_id>/<track>`). A dedicated `verifier` (or `verifier-lite`) operates at a **1:2–4** verifier-to-worker ratio, emitting structured `--kind verdict` events (`PASS` or `CHANGES_NEEDED`). Wakeup chatter is controlled by restricting `--to` mentions to `<= 2` direct recipients, routing non-blocking updates via `--cc` and `--kind fyi` / `ack`, serializing worker launches with atomic `lock:spawn` and `lock:pool` Redis locks, and compacting noisy rooms (>1500 posts/24h) via `swarm room roll` [13](/Users/jeff/.gemini/config/skills/swarm/SKILL.md) [14](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py).

```mermaid
flowchart TD
    Spec["Spec Kit / OpenSpec Gate (IC-1)"] --> Worktree["Git Worktree (.worktrees/task/track)"]
    Worktree --> Container["Isolated Container (--network=none, --pids-limit)"]
    Container --> TDD["TDD Red-Green-Refactor + Mutmut/Stryker"]
    TDD -->|"PASS + SHA"| Restack["Detach Worktrees + git rebase --update-refs"]
    Restack --> MergeQ["GitHub Stack-Aware Merge Queue"]
    MergeQ --> EndNode["Merged Main"]
```

## R1-F7 and R1-F8: Stacked Branches, Cascading Rebase & Merge Queue

Large multi-stage deliverables split into dependent stacked PRs (`stack/<epic>/stage-1`, `stage-2`, ...) managed by **git-spice** (`gs`) or **Graphite** (`gt`) / **gh-stack** atop Git `>= 2.38` `git rebase --update-refs` [15](https://git-scm.com/docs/git-rebase) [16](https://abhinav.github.io/git-spice/). Crucially, `git-rebase(1)` explicitly skips updating any branch that is currently checked out in another linked `git worktree` [15](https://git-scm.com/docs/git-rebase). Therefore, before running any cascading restack, the coordinator MUST detach (`git checkout --detach`) or park/remove parallel swarm worker worktrees and execute `git rebase --update-refs` inside a single dedicated restack worktree.

Stacked PRs feed a **GitHub stack-aware Merge Queue** (`R1-F8`) that validates each PR's required status checks, enqueues stack stages strictly in-order with a `+50%` queue group buffer, and performs cascading ejection of dependent upper PRs whenever a lower stage fails CI or encounters a merge conflict [17](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue).

```bash
# Park worker worktrees before single-worktree stacked restack (git-rebase(1) rule)
git -C .worktrees/task_20261205_a1b2c3/track-api checkout --detach
git rebase --update-refs origin/main
gs stack submit --fill
```

```mermaid
gitGraph
    commit id: "init"
    branch "stack/stage-1"
    commit id: "api-schema"
    branch "stack/stage-2"
    commit id: "ui-views"
    checkout main
    merge "stack/stage-1"
    checkout "stack/stage-2"
    commit id: "restack"
    checkout main
    merge "stack/stage-2"
```

## Cited Sources

### External Official Documentation

- [1] Vite Features & HMR: https://vite.dev/guide/features.html
- [2] Tilt Live Update Reference: https://docs.tilt.dev/live_update_reference.html
- [3] Skaffold File Sync: https://skaffold.dev/docs/pipeline-stages/filesync/
- [4] mirrord Overview: https://metalbear.com/mirrord/docs/overview/introduction/
- [5] Git Worktree Manual: https://git-scm.com/docs/git-worktree
- [6] GitHub Spec Kit: https://github.com/github/spec-kit
- [7] OpenSpec Documentation: https://openspec.dev/
- [8] OpenAPI 3.1 Specification: https://spec.openapis.org/oas/v3.1.0.html
- [9] AsyncAPI Specification: https://www.asyncapi.com/docs/reference/specification/v3.0.0
- [10] Cucumber Gherkin Reference: https://cucumber.io/docs/gherkin/reference/
- [11] Redis Streams Documentation: https://redis.io/docs/latest/develop/data-types/streams/
- [15] Git Rebase Manual (`--update-refs`): https://git-scm.com/docs/git-rebase
- [16] git-spice Documentation: https://abhinav.github.io/git-spice/
- [17] GitHub Merge Queue Documentation: https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue

### Local Implementation References

- [12] Swarm Store Implementation: `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py`
- [13] Swarm Skill Playbook: `/Users/jeff/.gemini/config/skills/swarm/SKILL.md`
- [14] Swarm Spawn Guard: `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py`
