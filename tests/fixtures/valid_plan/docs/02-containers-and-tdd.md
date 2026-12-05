# R1 Isolation, TDD & Visual Verification

This document specifies Requirements `R1-F9` through `R1-F12` covering reproducible `devcontainer.json` environments, concurrent container/micro-VM sandboxing, Red-Green-Refactor TDD with mutation gates, and headless visual/terminal screenshot capture.

## Isolation Plane & Host Contract Overview

All concurrent execution tracks share a single host-to-container isolation boundary governed by `IC-2` and `IC-3`. Host coordination processes (`swarm spawn` and the control plane) operate outside macOS Seatbelt so `sandbox_check()` succeeds cleanly, while each task track runs inside an ephemeral container or micro-VM mounting strictly `.worktrees/<task_id>/<track>/` at `/workspace` [2](https://docs.docker.com/engine/containers/resource_constraints/) [7](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py).

## R1-F9 and R1-F10: Devcontainer Reproducibility & Concurrent Task Sandboxing

Every task container boots from a deterministic `.devcontainer/devcontainer.json` definition pinning Python, Node, and verification runtimes via OCI Features and ordered lifecycle hooks (`initializeCommand` -> `onCreateCommand` -> `updateContentCommand` -> `postCreateCommand` -> `postStartCommand` -> `postAttachCommand`) [1](https://containers.dev/implementors/json_reference/). Each parallel swarm track mounts only its isolated host worktree (`.worktrees/<task_id>/<track>/`) at `/workspace` inside the container, ensuring disjoint filesystem access across concurrent tasks.

Untrusted agent workloads execute under strict resource, network, and credential isolation (`R1-F10`):
- **Resource Quotas**: `--cpus=2`, `--memory=4g`, and `--pids-limit=256` prevent fork bombs and noisy-neighbor starvation [2](https://docs.docker.com/engine/containers/resource_constraints/).
- **Network Isolation**: Task containers default to `--network=none` during unit/mutation runs and route package/model calls strictly through an authenticated internal egress proxy when external access is explicitly required [2](https://docs.docker.com/engine/containers/resource_constraints/).
- **Secret Hygiene**: Build-time credentials use BuildKit `--mount=type=secret` (never `ARG` or `ENV`), and host `/var/run/docker.sock` is **never mounted** into untrusted task containers to eliminate root-equivalent container escape [3](https://docs.docker.com/build/building/secrets/).
- **Runtime Matrix & Seatbelt Separation**: Linux CI enforces **Sysbox** rootless Docker-in-Docker or **Kata Containers** + **Firecracker** micro-VM hardware isolation; local macOS uses **OrbStack**, **Docker Desktop**, or **`apple/container`** [4](https://github.com/nestybox/sysbox) [5](https://firecracker-microvm.github.io/) [6](https://github.com/apple/container). Crucially, the host coordinator and `swarm spawn` MUST run outside macOS Seatbelt because `swarm` invokes `sandbox_check()` and exits with code `4` if launched inside a Seatbelt sandbox [7](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py).

```json
{
  "name": "dev-ai-task-sandbox",
  "workspaceFolder": "/workspace",
  "runArgs": ["--cpus=2", "--memory=4g", "--pids-limit=256", "--network=none", "--init", "--shm-size=1gb"],
  "initializeCommand": "echo host-preflight",
  "onCreateCommand": "python3 --version && node --version",
  "postCreateCommand": "npm ci --prefer-offline"
}
```

## R1-F11 and R1-F12: TDD Red-Green-Refactor, Mutation Gates & Visual Capture

Implementation follows strict **Red-Green-Refactor** discipline (`R1-F11`): workers must observe a failing test first in **pytest** (Python) or **vitest** / **jest** (TypeScript/JavaScript) before writing implementation code, refactor only under green suites, and pass static analysis gates (**ruff**, **mypy**, **eslint**, **tsc**) [8](https://docs.pytest.org/en/stable/) [9](https://vitest.dev/). To verify test assertion quality beyond line coverage, incremental mutation testing runs via **mutmut** (Python) and **Stryker** (JS/TS), blocking `PASS` verdicts if surviving mutants exceed the configured threshold [10](https://mutmut.readthedocs.io/) [11](https://stryker-mutator.io/).

For UI and CLI verification (`R1-F12`), containerized **Playwright** Chromium executes with `--shm-size=1gb`, `--disable-dev-shm-usage`, and `--init` to prevent `/dev/shm` tab crashes and zombie child processes [12](https://playwright.dev/docs/docker). Graphical X11 apps run under `xvfb-run`, and terminal flows capture deterministic snapshots via **charmbracelet/freeze** or **asciinema** + **agg** [13](https://github.com/charmbracelet/freeze) [14](https://docs.asciinema.org/). All rendered visual proofs write to `/workspace/.artifacts/screenshots/<step>.png` capped at `<= 20 MiB` (`IC-2`, `IC-4`) for direct Discord bridge upload.

```mermaid
stateDiagram-v2
    [*] --> Queued
    Queued --> SpecApproved: OpenSpec gate
    SpecApproved --> RunningContainer: Spawn worktree sandbox
    RunningContainer --> VerifyingTDD: Red-Green-Refactor
    VerifyingTDD --> PrOpen: Playwright <=20MiB proof
    VerifyingTDD --> RunningContainer: CHANGES_NEEDED
    PrOpen --> Merged: Merge Queue pass
    Merged --> [*]
```

## Cited Sources

- [1] Dev Containers JSON Reference: https://containers.dev/implementors/json_reference/
- [2] Docker Runtime Resource Constraints: https://docs.docker.com/engine/containers/resource_constraints/
- [3] Docker BuildKit Secrets: https://docs.docker.com/build/building/secrets/
- [4] Sysbox Container Runtime: https://github.com/nestybox/sysbox
- [5] Firecracker Micro-VMs: https://firecracker-microvm.github.io/
- [6] Apple Containerization (`apple/container`): https://github.com/apple/container
- [7] Swarm Spawn Seatbelt Check: `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py`
- [8] Pytest Documentation: https://docs.pytest.org/en/stable/
- [9] Vitest Documentation: https://vitest.dev/
- [10] Mutmut Mutation Testing: https://mutmut.readthedocs.io/
- [11] Stryker Mutator: https://stryker-mutator.io/
- [12] Playwright Docker Guide: https://playwright.dev/docs/docker
- [13] Charmbracelet Freeze: https://github.com/charmbracelet/freeze
- [14] Asciinema Documentation: https://docs.asciinema.org/
