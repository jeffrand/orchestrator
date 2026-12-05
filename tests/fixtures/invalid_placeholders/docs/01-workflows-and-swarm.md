# R1 Workflows & Execution Architecture

This document specifies Requirements `R1-F1` through `R1-F8` covering rapid code iteration, ephemeral prototyping, Spec-Driven Development (SDD), multi-agent swarm execution over Redis Streams, and stacked PR delivery with merge queues.

## R1-F1 and R1-F2: Rapid Code Iteration & Ephemeral Prototyping

Rapid inner-loop development targets `< 2s` edit-to-running feedback by eliminating full container rebuilds during local iteration. Frontend modules use **Vite** native-ESM Hot Module Replacement (HMR) so browser state stays warm while edited modules hot-swap in milliseconds [1](https://vite.dev/guide/features.html). Backend services running inside local Kubernetes or Compose environments use **Tilt** `Live Update` (`sync` + `run` without image rebuilds) or **Skaffold** incremental file sync, while cloud-dependent microservices use **mirrord** to mirror cluster environment variables, outgoing network traffic, and incoming HTTP requests straight into the developer's local process [2](https://docs.tilt.dev/live_update_reference.html) [3](https://skaffold.dev/docs/pipeline-stages/filesync/) [4](https://metalbear.com/mirrord/docs/overview/introduction/).

For speculative experimentation (`R1-F2`), engineers never pollute the active integration branch. Instead, they allocate ephemeral prototype worktrees (`proto/<slug>`) via `git worktree add`, sharing the underlying `.git` object store for instantaneous branch creation and zero duplicate repository clones [5](https://git-scm.com/docs/git-worktree). Successful prototypes graduate into formal SDD changes; discarded experiments roll back cleanly via `git stash` or `git worktree remove --force`.

```bash
git worktree add .worktrees/proto/auth-ui -b proto/auth-ui
git worktree remove --force .worktrees/proto/auth-ui
```

## R1-F3 and R1-F4: Spec-Driven Development & Executable Contracts

TBD: Spec Kit integration details and OpenSpec directory governance will be filled in later.
TODO: define OpenAPI 3.1, AsyncAPI 3.1, JSON Schema, and Gherkin pre-code gating rules.

## R1-F5 and R1-F6: Swarm Execution Over Redis Streams

Parallel implementation is orchestrated by `agent-swarm` using **Redis Streams** as a durable append-only event bus [11](https://redis.io/docs/latest/develop/data-types/streams/) [12](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py). Each feature room maps to `swarm:stream:<room_id>` (aligned with `IC-1` task IDs such as `task_<YYYYMMDD>_<short_uuid>`), while per-agent read offsets persist in `swarm:cursor:<room_id>:<agent_id>`. Workers maintain liveness via `PRESENCE_TTL=90`s heartbeats, block in `BLOCK_CHUNK_MS=1000`ms slices, exit cleanly (`exit 0`, `10`, or `11`), and recover orphaned pending entries after crashes using Redis `XGROUP` / `XREADGROUP` / `XACK` / `XAUTOCLAIM` semantics [11](https://redis.io/docs/latest/develop/data-types/streams/) [12](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py).

Work is partitioned into **2–6 file-disjoint tracks** checked out into separate host worktrees (`.worktrees/<task_id>/<track>/`, branch `swarm/<task_id>/<track>`). A dedicated `verifier` (or `verifier-lite`) operates at a **1:2–4** verifier-to-worker ratio, emitting structured `--kind verdict` events (`PASS` or `CHANGES_NEEDED`). Wakeup chatter is controlled by restricting `--to` mentions to `<= 2` direct recipients, routing non-blocking updates via `--cc` and `--kind fyi` / `ack`, serializing worker launches with atomic `lock:spawn` and `lock:pool` Redis locks, and compacting noisy rooms (>1500 posts/24h) via `swarm room roll` [13](/Users/jeff/.gemini/config/skills/swarm/SKILL.md) [14](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py).

```mermaid
flowchart TD
    Spec["Spec Kit Gate"] --> Worktree["Git Worktree (.worktrees/task/track)"]
    Worktree --> EndNode["Merged Main"]
```

## R1-F7 and R1-F8: Stacked Branches, Cascading Rebase & Merge Queue

Large multi-stage deliverables split into dependent stacked PRs (`stack/<epic>/stage-1`, `stage-2`, ...) managed by **git-spice** (`gs`) atop Git `>= 2.38` `git rebase --update-refs` [15](https://git-scm.com/docs/git-rebase) [16](https://abhinav.github.io/git-spice/). Before running any cascading restack, the coordinator detaches or parks linked worktrees so `git-rebase(1)` does not skip them, feeding GitHub stack-aware Merge Queue (`+50%` buffer, in-order enqueue, cascading ejection) [17](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue).

```mermaid
gitGraph
    commit id: "init"
    branch "stack/stage-1"
    commit id: "api-schema"
    checkout main
    merge "stack/stage-1"
```

## Cited Sources

- [1] Vite Features & HMR: https://vite.dev/guide/features.html
- [2] Tilt Live Update Reference: https://docs.tilt.dev/live_update_reference.html
- [3] Skaffold File Sync: https://skaffold.dev/docs/pipeline-stages/filesync/
- [4] mirrord Overview: https://metalbear.com/mirrord/docs/overview/introduction/
- [5] Git Worktree Manual: https://git-scm.com/docs/git-worktree
- [11] Redis Streams Documentation: https://redis.io/docs/latest/develop/data-types/streams/
- [12] Swarm Store Implementation: `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py`
- [13] Swarm Skill Playbook: `/Users/jeff/.gemini/config/skills/swarm/SKILL.md`
- [14] Swarm Spawn Guard: `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py`
- [15] Git Rebase Manual (`--update-refs`): https://git-scm.com/docs/git-rebase
- [16] git-spice Documentation: https://abhinav.github.io/git-spice/
- [17] GitHub Merge Queue Documentation: https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue
