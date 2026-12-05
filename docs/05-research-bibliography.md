# 05 — Consolidated Research Bibliography & Claim Traceability (`R4`)

This document consolidates every verified research source backing the Dev AI System Technical Plan across Requirements **R1** (Development Workflows, Containers, TDD & Visual Proof), **R2** (Google Antigravity Harness, Multi-Model Orchestration & Observability), **R3** (Discord Gateway v10 Control & Screenshot Plane), and **R4** (Mermaid v12 Execution Diagrams & E2E Rubric Verification), as well as Cross-Plane Interface Contracts **IC-1** through **IC-5**.

All **163 external URLs** listed below were live-verified (`HTTP 200`), and all **24 local filesystem paths** were verified present on disk (`exists=True`).

---

## Research Bibliography

### 1. Local Inspected Code, Skill & Configuration Files (24 Verified Paths + 2 Host Records)

| ID | Local Filesystem Path / Host Verification | Features / Contracts Backed | Verified Findings & Symbols |
|---|---|---|---|
| **L-01** | `/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md` | `IC-1..IC-5`, `R1-F3`, `R3-F5..F6`, `R3-F9..F10`, `R3-F13..F14` | Canonical `task_<YYYYMMDD>_<short_uuid>`, Redis streams, worktree ownership, Seatbelt/ToS boundaries, `GUILD_FORUM`, `20 MiB`, `IC-5` rules |
| **L-02** | `/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/sub_orch_m4/SCOPE.md` | `R3-F1..R3-F14`, `IC-4` | M4 Discord communication plane scope and deliverable boundaries |
| **L-03** | `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py` | `R1-F5`, `R1-F6`, `IC-1`, `R2-F10..F13` | `SOCKET_TIMEOUT=5`, `BLOCK_CHUNK_MS=1000`, `PRESENCE_TTL=90`, `SPAWN_BACKLOG=20`, `BUSY_DAY_POSTS=1500`, `ROLL_UNREAD_CAP=100`, `NOTES_MAX_BYTES=16 KiB`, `MOVE_HOPS=5`, `swarm:stream:<room>` |
| **L-04** | `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py` | `R1-F6`, `R1-F10`, `IC-2`, `IC-3`, `R2-F11..F12` | `LOCK_LIFE=120`, `LOCK_WAIT=50`, `sandbox_check` exit `4`, duplicate exit `3`, `EXIT_REFUSED=5`, `SWARM_BASE`, `SCORE_ATTEMPTS=3` |
| **L-05** | `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py` | `R1-F5`, `R1-F6`, `IC-3`, `R2-F10`, `R2-F12`, `R2-F13` | `WAKE_MAX_POSTS=100`, `WAKE_MAX_BYTES=200 KiB`, `COALESCE_MAX_SECS=10.0`, `IDLE_EXIT=124`, `SNAPSHOT_LIMIT=60_000`, `AGY_ARGV_LIMIT=120_000`, `agy_seat()`, 5 seat adapters, `failover_pick_and_join()`, `FAILOVER_COOLDOWN_SECS=3600` |
| **L-06** | `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py` | `R1-F6`, `IC-3`, `R2-F10..F13` | `DEFAULT_SEATS["agy"]`, `writes()`, `LOCAL_KINDS`, `pareto_weight=30`, `pareto_margin=5`, `spread_penalty=10`, `verifier_vendor_penalty=40`, `cold_minutes=60`, `cold_context_tokens=150_000`, `compact_tokens=400_000`, `coalesce_seconds=3` |
| **L-07** | `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/local.py` | `R1-F6`, `R2-F12` | `EXIT_REFUSED=5`, local `probe()`, spillover admission |
| **L-08** | `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/cli.py` | `R1-F5`, `R1-F6`, `IC-1`, `R2-F10` | `WAIT_MAX_POSTS=100`, `WAIT_MAX_BYTES=200 KiB`, mandatory `spawn --as`, `send --kind`, `room roll`, `--to` warning |
| **L-09** | `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py` | `R1-F10`, `IC-3`, `R2-F10`, `R2-F12`, `R2-F14` | `clean_env()`, `exempt_from_proxy()`, `NO_PROXY`, `VENDOR_SUFFIXES`, `normalize_host()`, `DUMMY_KEY`, `refuse_terminator()`, OTel suppression for local seats |
| **L-10** | `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/headroom.py` | `R2-F12` | Zero-token scoring formula, `METER_DEADLINE=12`, `LIVE_READ_TIMEOUT=8`, `AGY_CACHE_SECS=300`, `agy -p /quota` |
| **L-11** | `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/usage_live.py` | `R2-F12` | Live `claude -p /usage` and `codex app-server` JSON-RPC probes |
| **L-12** | `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/omp_providers.py` | `R2-F12` | `OMP_CLOUD_PROVIDERS` and 140+ `OMP_ENV` scrubbed credential keys |
| **L-13** | `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/blocks.py` | `R2-F11`, `R2-F12` | Structured block marks (`auth`, `pool`, `plan`) and `codex-recovery` |
| **L-14** | `/Users/jeff/.gemini/antigravity/scratch/swarm/docs/architecture.md` | `IC-3`, `R2-F10` | Seatbelt inheritance and Redis Streams room architecture |
| **L-15** | `/Users/jeff/.gemini/antigravity/scratch/swarm/docs/seats.md` | `R2-F10..F13` | Seat adapters, 9-step selection pipeline, `local-mlx` endpoint note, cold rotation skip for `codex`/`agy` |
| **L-16** | `/Users/jeff/.gemini/antigravity/scratch/swarm/docs/setup.md` | `IC-2`, `IC-3`, `R2-F9` | Antigravity ToS Section 6 compliance and worktree setup |
| **L-17** | `/Users/jeff/.gemini/antigravity/scratch/swarm/examples/config.yaml` | `R2-F10..F13` | Canonical `swarm` default configuration parameters |
| **L-18** | `/Users/jeff/.gemini/config/skills/swarm/SKILL.md` | `R1-F6`, `IC-2`, `R2-F10..F11` | 2–6 disjoint tracks, 1:2–4 verifier ratio, `verifier-lite` vs `verifier`, worktree coordinator conventions |
| **L-19** | `/Users/jeff/.gemini/config/skills/swarm-headroom/SKILL.md` | `R2-F11`, `R2-F12` | Headroom setup, spare-quota meters, and default role intelligence bands |
| **L-20** | `/Users/jeff/.gemini/config/skills/swarm-rooms/SKILL.md` | `R1-F5`, `R2-F10` | Redis Streams rooms, cursors, and peer coordination rules |
| **L-21** | `/Users/jeff/.gemini/config/config.json` | `R2-F9` | Antigravity local settings, `sidecars`, absence of `enableAdc` |
| **L-22** | `/Users/jeff/.gemini/config/mcp_config.json` | `R2-F7` | Local global MCP configuration file |
| **L-23** | `/Users/jeff/.gemini/config/plugins/gdocs/plugin.json` | `R2-F6`, `R2-F7`, `R2-F8` | Plugin manifest structure |
| **L-24** | `/Users/jeff/.gemini/config/plugins/gdocs/policy.json` | `R2-F7`, `R2-F8` | Plugin permission grants |
| **L-25** | Host CLI & Manpages (`uv 0.11.13`, `git 2.39.2`) | `R1-F2`, `R1-F7` | `uv` link-mode/freeze semantics and `git-worktree(1)`, `git-stash(1)`, `git-rebase(1)` local manual checks |
| **L-26** | Host Runtime Environment (`macOS 27.2.1 arm64`, `Docker 27.5.1`, `Redis 7.2.6`, `Node v23.7.0`, `Python 3.13.2`) | `R1-F9..F12` | Verified local versions for Buildx `v0.20.1`, Compose `v2.32.4`, Git `2.39.2`, and `uv 0.11.13` |

### 2. R1 Sources — Workflows, Worktrees, SDD, Contracts, Redis & Stacked PRs (39 Live URLs)

| # | Live HTTP-200 Canonical URL | Scope & Key Verified Facts | Module | Feature(s) |
|---|---|---|---|---|
| 1 | [https://vite.dev/config/server-options](https://vite.dev/config/server-options) | Vite Server Options (`server.ws`, `server.hmr`, `server.watch`, `server.allowedHosts`) | `docs/01` | `R1-F1` |
| 2 | [https://vite.dev/guide/api-hmr](https://vite.dev/guide/api-hmr) | Vite HMR Client API (`import.meta.hot`) | `docs/01` | `R1-F1` |
| 3 | [https://docs.tilt.dev/](https://docs.tilt.dev/) | Tilt `Live Update` & `Tiltfile` incremental sync reference | `docs/01` | `R1-F1` |
| 4 | [https://github.com/tilt-dev/tilt-extensions/tree/master/restart_process](https://github.com/tilt-dev/tilt-extensions/tree/master/restart_process) | Tilt `ext://restart_process` extension (`docker_build_with_restart`, `custom_build_with_restart`) | `docs/01` | `R1-F1` |
| 5 | [https://skaffold.dev/docs/filesync/](https://skaffold.dev/docs/filesync/) | Skaffold File Sync (`manual`, `infer`, `auto`, `tar`/UID requirements) | `docs/01` | `R1-F1` |
| 6 | [https://skaffold.dev/docs/references/yaml/](https://skaffold.dev/docs/references/yaml/) | Skaffold YAML configuration reference (`skaffold/v4beta14`) | `docs/01` | `R1-F1` |
| 7 | [https://metalbear.com/mirrord/docs/config](https://metalbear.com/mirrord/docs/config) | mirrord configuration guide (SIP caveat, `steal`/`mirror`) | `docs/01` | `R1-F1` |
| 8 | [https://metalbear.com/mirrord/docs/reference/configuration](https://metalbear.com/mirrord/docs/reference/configuration) | mirrord configuration reference (`http_filter`, `outgoing.filter`, `fs.mode`) | `docs/01` | `R1-F1` |
| 9 | [https://git-scm.com/docs/git-worktree](https://git-scm.com/docs/git-worktree) | `git-worktree(1)` (`refs/worktree/*`, `extensions.worktreeConfig`, `--porcelain -z`) | `docs/01`, `docs/02` | `R1-F2`, `R1-F10`, `IC-2` |
| 10 | [https://git-scm.com/docs/git-stash](https://git-scm.com/docs/git-stash) | `git-stash(1)` (`refs/stash`, `git stash create`) | `docs/01` | `R1-F2` |
| 11 | [https://git-scm.com/docs/git-update-ref](https://git-scm.com/docs/git-update-ref) | `git-update-ref(1)` private worktree snapshot refs | `docs/01` | `R1-F2` |
| 12 | [https://git-scm.com/docs/git-reset](https://git-scm.com/docs/git-reset) | `git-reset(1)` deterministic prototype rollback | `docs/01` | `R1-F2` |
| 13 | [https://git-scm.com/docs/git-clean](https://git-scm.com/docs/git-clean) | `git-clean(1)` untracked worktree reset | `docs/01` | `R1-F2` |
| 14 | [https://git-scm.com/docs/git-gc](https://git-scm.com/docs/git-gc) | `git-gc(1)` (`gc.worktreePruneExpire`) | `docs/01` | `R1-F2` |
| 15 | [https://git-scm.com/docs/git-rebase](https://git-scm.com/docs/git-rebase) | `git-rebase(1)` (`--update-refs` linked-worktree exclusion rule) | `docs/01`, `docs/02` | `R1-F7`, `R1-F10`, `IC-2` |
| 16 | [https://docs.astral.sh/uv/concepts/cache/](https://docs.astral.sh/uv/concepts/cache/) | Astral `uv` cache and link-mode semantics | `docs/01` | `R1-F2` |
| 17 | [https://pnpm.io/symlinked-node-modules-structure](https://pnpm.io/symlinked-node-modules-structure) | `pnpm` symlinked `node_modules` & content-addressable store | `docs/01` | `R1-F2` |
| 18 | [https://github.com/github/spec-kit](https://github.com/github/spec-kit) | GitHub Spec Kit (`specify-cli`, `.specify/`, `/speckit.*`, `[P]` tasks) | `docs/01` | `R1-F3` |
| 19 | [https://openspec.dev/docs](https://openspec.dev/docs) | OpenSpec documentation (`openspec init`, `validate`, `archive`, `config profile`) | `docs/01` | `R1-F3` |
| 20 | [https://github.com/Fission-AI/OpenSpec](https://github.com/Fission-AI/OpenSpec) | OpenSpec repository & delta spec format (`ADDED`/`MODIFIED`/`REMOVED`/`RENAMED`) | `docs/01` | `R1-F3` |
| 21 | [https://spec.openapis.org/oas/v3.1.0.html](https://spec.openapis.org/oas/v3.1.0.html) | OpenAPI Specification v3.1.0 (`jsonSchemaDialect`, `webhooks`) | `docs/01` | `R1-F4` |
| 22 | [https://redocly.com/docs/cli/](https://redocly.com/docs/cli/) | Redocly CLI OpenAPI linter documentation | `docs/01` | `R1-F4` |
| 23 | [https://docs.stoplight.io/docs/spectral/674b27b261c3c-overview](https://docs.stoplight.io/docs/spectral/674b27b261c3c-overview) | Stoplight Spectral API style linter documentation | `docs/01` | `R1-F4` |
| 24 | [https://openapi-ts.dev/](https://openapi-ts.dev/) | `openapi-typescript` zero-runtime type generation | `docs/01` | `R1-F4` |
| 25 | [https://docs.stoplight.io/docs/prism/674b27b261c3c-overview](https://docs.stoplight.io/docs/prism/674b27b261c3c-overview) | Stoplight Prism mock server documentation | `docs/01` | `R1-F4` |
| 26 | [https://schemathesis.readthedocs.io/](https://schemathesis.readthedocs.io/) | Schemathesis property-based API fuzzer | `docs/01` | `R1-F4` |
| 27 | [https://www.asyncapi.com/docs/reference/specification/v3.1.0](https://www.asyncapi.com/docs/reference/specification/v3.1.0) | AsyncAPI Specification v3.1.0 (`channels`, `operations`, `messages`) | `docs/01` | `R1-F4`, `IC-1` |
| 28 | [https://github.com/asyncapi/cli](https://github.com/asyncapi/cli) | AsyncAPI CLI (`@asyncapi/cli`, `asyncapi validate`) | `docs/01` | `R1-F4` |
| 29 | [https://json-schema.org/specification](https://json-schema.org/specification) | JSON Schema Draft 2020-12 specification | `docs/01` | `R1-F4`, `IC-1` |
| 30 | [https://ajv.js.org/](https://ajv.js.org/) | Ajv JSON Schema validator (`Ajv2020`, `ajv-formats`) | `docs/01` | `R1-F4` |
| 31 | [https://python-jsonschema.readthedocs.io/](https://python-jsonschema.readthedocs.io/) | Python `jsonschema` (`Draft202012Validator`) | `docs/01` | `R1-F4` |
| 32 | [https://cucumber.io/docs/gherkin/reference/](https://cucumber.io/docs/gherkin/reference/) | Cucumber Gherkin BDD reference | `docs/01` | `R1-F4` |
| 33 | [https://pytest-bdd.readthedocs.io/](https://pytest-bdd.readthedocs.io/) | Pytest-BDD executable `.feature` runner | `docs/01` | `R1-F4` |
| 34 | [https://redis.io/docs/latest/develop/data-types/streams/](https://redis.io/docs/latest/develop/data-types/streams/) | Redis Streams & Consumer Groups (`XADD`, `XGROUP`, `XREADGROUP`, `XACK`, `XAUTOCLAIM`) | `docs/01` | `R1-F5`, `IC-1` |
| 35 | [https://abhinav.github.io/git-spice/](https://abhinav.github.io/git-spice/) | `git-spice` (`gs`) & `spice.repoSync.detachWorktrees` | `docs/01` | `R1-F7`, `IC-2` |
| 36 | [https://graphite.com/docs](https://graphite.com/docs) | Graphite CLI (`gt`) stacked PR workflow documentation | `docs/01` | `R1-F7` |
| 37 | [https://github.com/github/gh-stack](https://github.com/github/gh-stack) | GitHub `gh-stack` CLI extension | `docs/01` | `R1-F7` |
| 38 | [https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-stacked-pull-requests](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-stacked-pull-requests) | GitHub Docs — Merging Stacked Pull Requests | `docs/01` | `R1-F8` |
| 39 | [https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-a-pull-request-with-a-merge-queue](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-a-pull-request-with-a-merge-queue) | GitHub Docs — Managing & Merging with a Merge Queue | `docs/01` | `R1-F8` |

### 3. R1 Sources — Containers, Micro-VMs, TDD, Mutation & Visual Capture (46 Live URLs)

| # | Live HTTP-200 Canonical URL | Scope & Key Verified Facts | Module | Feature(s) |
|---|---|---|---|---|
| 40 | [https://containers.dev/implementors/spec/](https://containers.dev/implementors/spec/) | Development Containers Specification (General & Ordered Lifecycle Hooks) | `docs/02` | `R1-F9` |
| 41 | [https://containers.dev/implementors/json_reference/](https://containers.dev/implementors/json_reference/) | Development Containers `devcontainer.json` schema reference | `docs/02` | `R1-F9` |
| 42 | [https://containers.dev/implementors/features/](https://containers.dev/implementors/features/) | Development Containers OCI Features specification | `docs/02` | `R1-F9` |
| 43 | [https://github.com/devcontainers/cli](https://github.com/devcontainers/cli) | Dev Containers CLI (`@devcontainers/cli`) | `docs/02` | `R1-F9` |
| 44 | [https://docs.astral.sh/uv/guides/integration/docker/](https://docs.astral.sh/uv/guides/integration/docker/) | Astral `uv` Docker integration (`--frozen`, `--no-install-project`) | `docs/02` | `R1-F9` |
| 45 | [https://docs.docker.com/engine/security/](https://docs.docker.com/engine/security/) | Docker Engine security & daemon socket attack surface | `docs/02` | `R1-F10`, `IC-2` |
| 46 | [https://docs.docker.com/enterprise/security/hardened-desktop/enhanced-container-isolation/](https://docs.docker.com/enterprise/security/hardened-desktop/enhanced-container-isolation/) | Docker Desktop Enhanced Container Isolation (ECI) | `docs/02` | `R1-F10` |
| 47 | [https://docs.docker.com/engine/containers/resource_constraints/](https://docs.docker.com/engine/containers/resource_constraints/) | Docker Engine resource constraints (`--cpus`, `--memory`, `--pids-limit`) | `docs/02` | `R1-F10` |
| 48 | [https://docs.docker.com/reference/cli/docker/container/run/](https://docs.docker.com/reference/cli/docker/container/run/) | Docker `container run` CLI (`--tmpfs`, `-p 127.0.0.1::3000`, `--network=none`) | `docs/02` | `R1-F10` |
| 49 | [https://docs.docker.com/build/building/secrets/](https://docs.docker.com/build/building/secrets/) | Docker BuildKit secrets (`--secret`, `--mount=type=secret`) | `docs/02` | `R1-F10`, `IC-2` |
| 50 | [https://docs.docker.com/reference/dockerfile/](https://docs.docker.com/reference/dockerfile/) | Docker Dockerfile reference (`RUN --mount=type=secret`) | `docs/02` | `R1-F10` |
| 51 | [https://docs.docker.com/engine/network/](https://docs.docker.com/engine/network/) | Docker networking & `--internal` bridge isolation | `docs/02` | `R1-F10` |
| 52 | [https://docs.docker.com/reference/compose-file/deploy/](https://docs.docker.com/reference/compose-file/deploy/) | Docker Compose `deploy.resources.limits` | `docs/02` | `R1-F10` |
| 53 | [https://docs.docker.com/reference/compose-file/networks/](https://docs.docker.com/reference/compose-file/networks/) | Docker Compose `networks` (`internal: true`) | `docs/02` | `R1-F10` |
| 54 | [https://hub.docker.com/r/ubuntu/squid/tags](https://hub.docker.com/r/ubuntu/squid/tags) | Canonical `ubuntu/squid` egress proxy container tags | `docs/02` | `R1-F10` |
| 55 | [https://github.com/nestybox/sysbox](https://github.com/nestybox/sysbox) | Nestybox Sysbox rootless system containers | `docs/02` | `R1-F10` |
| 56 | [https://katacontainers.io/](https://katacontainers.io/) | Kata Containers (`io.containerd.kata.v2`) | `docs/02` | `R1-F10` |
| 57 | [https://github.com/kata-containers/kata-containers/tree/main/docs/design](https://github.com/kata-containers/kata-containers/tree/main/docs/design) | Kata Containers architecture (`virtio-fs` vs Firecracker `devicemapper`) | `docs/02` | `R1-F10` |
| 58 | [https://firecracker-microvm.github.io/](https://firecracker-microvm.github.io/) | AWS Firecracker micro-VMs (`<=125ms` boot, `<5 MiB` overhead) | `docs/02` | `R1-F10` |
| 59 | [https://github.com/firecracker-microvm/firecracker](https://github.com/firecracker-microvm/firecracker) | AWS Firecracker source repository | `docs/02` | `R1-F10` |
| 60 | [https://orbstack.dev/docs](https://orbstack.dev/docs) | OrbStack macOS container runtime documentation | `docs/02` | `R1-F10` |
| 61 | [https://github.com/apple/container](https://github.com/apple/container) | Apple `container` CLI (`Virtualization.framework` per-container micro-VM) | `docs/02` | `R1-F10` |
| 62 | [https://docs.pytest.org/en/stable/reference/exit-codes.html](https://docs.pytest.org/en/stable/reference/exit-codes.html) | Pytest exit codes (`0..5`) for programmatic Red-phase enforcement | `docs/02` | `R1-F11` |
| 63 | [https://docs.pytest.org/en/stable/how-to/output.html](https://docs.pytest.org/en/stable/how-to/output.html) | Pytest JUnit XML (`--junitxml`) output specification | `docs/02` | `R1-F11` |
| 64 | [https://vitest.dev/guide/cli.html](https://vitest.dev/guide/cli.html) | Vitest CLI (`vitest run`, `--passWithNoTests`) | `docs/02` | `R1-F11` |
| 65 | [https://vitest.dev/guide/reporters.html](https://vitest.dev/guide/reporters.html) | Vitest reporters (`--reporter=json`, `--outputFile`) | `docs/02` | `R1-F11` |
| 66 | [https://docs.astral.sh/ruff/linter/](https://docs.astral.sh/ruff/linter/) | Astral Ruff static linter | `docs/02` | `R1-F11` |
| 67 | [https://docs.astral.sh/ruff/formatter/](https://docs.astral.sh/ruff/formatter/) | Astral Ruff formatter (`--check`) | `docs/02` | `R1-F11` |
| 68 | [https://mypy.readthedocs.io/en/stable/command_line.html](https://mypy.readthedocs.io/en/stable/command_line.html) | Mypy static type checker (`--strict`) | `docs/02` | `R1-F11` |
| 69 | [https://eslint.org/docs/latest/use/command-line-interface](https://eslint.org/docs/latest/use/command-line-interface) | ESLint CLI (`--max-warnings 0`, `--exit-on-fatal-error`) | `docs/02` | `R1-F11` |
| 70 | [https://www.typescriptlang.org/docs/handbook/compiler-options.html](https://www.typescriptlang.org/docs/handbook/compiler-options.html) | TypeScript compiler options (`--noEmit`) | `docs/02` | `R1-F11` |
| 71 | [https://mutmut.readthedocs.io/en/latest/](https://mutmut.readthedocs.io/en/latest/) | Mutmut 3.x documentation (`MUTANT_UNDER_TEST`, `results --all true`) | `docs/02` | `R1-F11` |
| 72 | [https://pypi.org/project/mutmut/](https://pypi.org/project/mutmut/) | PyPI `mutmut` package | `docs/02` | `R1-F11` |
| 73 | [https://stryker-mutator.io/docs/stryker-js/configuration/](https://stryker-mutator.io/docs/stryker-js/configuration/) | StrykerJS configuration (`thresholds.break`) | `docs/02` | `R1-F11` |
| 74 | [https://stryker-mutator.io/docs/stryker-js/incremental/](https://stryker-mutator.io/docs/stryker-js/incremental/) | StrykerJS incremental mutation mode | `docs/02` | `R1-F11` |
| 75 | [https://stryker-mutator.io/docs/stryker-js/vitest-runner/](https://stryker-mutator.io/docs/stryker-js/vitest-runner/) | StrykerJS Vitest runner | `docs/02` | `R1-F11` |
| 76 | [https://playwright.dev/docs/docker](https://playwright.dev/docs/docker) | Playwright Docker (`--shm-size=1gb`, `--init`, `--disable-dev-shm-usage`, `--user pwuser`) | `docs/02`, `docs/04` | `R1-F12`, `R3-F13` |
| 77 | [https://playwright.dev/docs/screenshots](https://playwright.dev/docs/screenshots) | Playwright screenshots (`fullPage`, `clip`, `locator.screenshot`) | `docs/02` | `R1-F12` |
| 78 | [https://playwright.dev/docs/test-snapshots](https://playwright.dev/docs/test-snapshots) | Playwright visual comparisons (`toHaveScreenshot`, Linux baseline parity) | `docs/02` | `R1-F12` |
| 79 | [https://manpages.debian.org/bookworm/xvfb/xvfb-run.1.en.html](https://manpages.debian.org/bookworm/xvfb/xvfb-run.1.en.html) | Debian `xvfb-run(1)` manual (`--auto-servernum`, `--server-args`) | `docs/04` | `R1-F12`, `R3-F13` |
| 80 | [https://github.com/charmbracelet/freeze](https://github.com/charmbracelet/freeze) | Charmbracelet `freeze` terminal image capture CLI | `docs/02`, `docs/04` | `R1-F12`, `R3-F13` |
| 81 | [https://github.com/charmbracelet/freeze/releases](https://github.com/charmbracelet/freeze/releases) | Charmbracelet `freeze` releases (`v0.2.1`, `checksums.txt`) | `docs/02` | `R1-F9`, `R1-F12` |
| 82 | [https://docs.asciinema.org/manual/cli/quick-start/](https://docs.asciinema.org/manual/cli/quick-start/) | Asciinema CLI Quick Start (`asciinema rec -c`) | `docs/04` | `R1-F12`, `R3-F13` |
| 83 | [https://github.com/asciinema/asciinema/releases](https://github.com/asciinema/asciinema/releases) | Asciinema CLI releases (`v3.0.0`) | `docs/02` | `R1-F9`, `R1-F12` |
| 84 | [https://docs.asciinema.org/manual/agg/](https://docs.asciinema.org/manual/agg/) | Asciinema `agg` GIF generator (`--fps-cap`, `--speed`) | `docs/02`, `docs/04` | `R1-F12`, `R3-F13` |
| 85 | [https://github.com/asciinema/agg/releases](https://github.com/asciinema/agg/releases) | Asciinema `agg` releases (`v1.9.0`) | `docs/02` | `R1-F9`, `R1-F12` |

### 4. R2 Sources — Antigravity Harness, Multi-Model, Sidecar Gateways & OTel/Langfuse (57 Live URLs)

| # | Live HTTP-200 Canonical URL | Scope & Key Verified Facts | Module | Feature(s) |
|---|---|---|---|---|
| 86 | [https://antigravity.google/docs/models/](https://antigravity.google/docs/models/) | Antigravity native models (Gemini 4 `neon`/`carbon`/`hydrogen`/`argon`, Claude 5.5) & `Orchestrator` | `docs/03` | `R2-F1`, `R2-F2` |
| 87 | [https://antigravity.google/docs/enterprise/](https://antigravity.google/docs/enterprise/) | Antigravity Enterprise & Hybrid Architecture (ADC, PSC TLS, locked Orchestrator) | `docs/03` | `R2-F1`, `R2-F2`, `R2-F5`, `R2-F9` |
| 88 | [https://antigravity.google/docs/plans/](https://antigravity.google/docs/plans/) | Antigravity Plans & BYOK policy boundaries | `docs/03` | `R2-F1`, `R2-F9`, `R2-F14` |
| 89 | [https://antigravity.google/docs/faq/](https://antigravity.google/docs/faq/) | Antigravity FAQ & Terms of Service Section 6 compliance | `docs/03` | `R2-F9`, `IC-3`, `R2-F14` |
| 90 | [https://antigravity.google/docs/pay-as-you-go/](https://antigravity.google/docs/pay-as-you-go/) | Antigravity Pay As You Go (GCP `aiplatform.googleapis.com`) | `docs/03` | `R2-F9` |
| 91 | [https://antigravity.google/docs/workspace/](https://antigravity.google/docs/workspace/) | Antigravity Google Workspace accounts (`Starter Quota`) | `docs/03` | `R2-F9` |
| 92 | [https://antigravity.google/docs/cli/headless/](https://antigravity.google/docs/cli/headless/) | Antigravity CLI headless (`agy -p`, `stream-json`, exit codes, soft-denial) | `docs/03` | `R2-F1`, `R2-F4` |
| 93 | [https://antigravity.google/docs/cli/acp/](https://antigravity.google/docs/cli/acp/) | Antigravity CLI Agent Client Protocol (`agy acp`) | `docs/03` | `R2-F5` |
| 94 | [https://antigravity.google/docs/ide/extensions/acp/](https://antigravity.google/docs/ide/extensions/acp/) | Antigravity IDE ACP extensions | `docs/03` | `R2-F5` |
| 95 | [https://antigravity.google/docs/cli/reference/](https://antigravity.google/docs/cli/reference/) | Antigravity CLI reference (`GEMINI_API_KEY`, flags) | `docs/03` | `R2-F4`, `R2-F9` |
| 96 | [https://antigravity.google/docs/cli/commands/usage/](https://antigravity.google/docs/cli/commands/usage/) | Antigravity CLI usage & quota commands (`/usage`, `/quota`) | `docs/03` | `R2-F9` |
| 97 | [https://antigravity.google/docs/cli/commands/credits/](https://antigravity.google/docs/cli/commands/credits/) | Antigravity CLI AI credits (`/credits`) | `docs/03` | `R2-F9` |
| 98 | [https://antigravity.google/docs/sdk/overview/](https://antigravity.google/docs/sdk/overview/) | Antigravity Python SDK overview | `docs/03` | `R2-F3` |
| 99 | [https://antigravity.google/docs/sdk/local-models/](https://antigravity.google/docs/sdk/local-models/) | Antigravity Python SDK local models (`LiteRTAgentConfig`, `LocalOpenAIAgentConfig`) | `docs/03` | `R2-F3` |
| 100 | [https://antigravity.google/docs/sdk/subagents/](https://antigravity.google/docs/sdk/subagents/) | Antigravity Python SDK subagents | `docs/03` | `R2-F3` |
| 101 | [https://antigravity.google/docs/sdk/structured-output/](https://antigravity.google/docs/sdk/structured-output/) | Antigravity Python SDK structured output (`response_schema`) | `docs/03` | `R2-F3` |
| 102 | [https://antigravity.google/docs/subagents/](https://antigravity.google/docs/subagents/) | Antigravity custom subagents (`.agents/agents/*.md`, max depth 10) | `docs/03` | `R2-F6` |
| 103 | [https://antigravity.google/docs/swarm/](https://antigravity.google/docs/swarm/) | Antigravity native `/swarm` (quota exhaustion pause behavior) | `docs/03` | `R2-F6`, `IC-3` |
| 104 | [https://antigravity.google/docs/dynamic-workflows/](https://antigravity.google/docs/dynamic-workflows/) | Antigravity Dynamic Workflows (`/run-workflow`, `parallel()`, `pipeline()`) | `docs/03` | `R2-F6` |
| 105 | [https://antigravity.google/docs/teamwork/](https://antigravity.google/docs/teamwork/) | Antigravity native `/teamwork` phased gates | `docs/03` | `R2-F6` |
| 106 | [https://antigravity.google/docs/mcp/](https://antigravity.google/docs/mcp/) | Antigravity MCP (`mcp_config.json`, lazy caching, OAuth PKCE/DCR/CIMD, `180s`/`300s`, `ui://`) | `docs/03` | `R2-F7` |
| 107 | [https://antigravity.google/docs/hooks/](https://antigravity.google/docs/hooks/) | Antigravity lifecycle hooks (`hooks.json`, active tool names, `continuationActive`) | `docs/03` | `R2-F8` |
| 108 | [https://github.com/google-antigravity/antigravity-sdk-python/issues/127](https://github.com/google-antigravity/antigravity-sdk-python/issues/127) | Antigravity SDK Issue `#127` (`LocalOpenAIAgentConfig` missing auth header) | `docs/03` | `R2-F3`, `R2-F14` |
| 109 | [https://github.com/google-antigravity/antigravity-sdk-python/issues/158](https://github.com/google-antigravity/antigravity-sdk-python/issues/158) | Antigravity SDK Issue `#158` (Schema enum normalization) | `docs/03` | `R2-F3` |
| 110 | [https://github.com/google-antigravity/antigravity-sdk-python/issues/272](https://github.com/google-antigravity/antigravity-sdk-python/issues/272) | Antigravity SDK Issue `#272` (`normalize_schema` property name caveat) | `docs/03` | `R2-F3` |
| 111 | [https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_openai_connection_config.py](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_openai_connection_config.py) | SDK Source: `local_openai_connection_config.py` | `docs/03` | `R2-F3` |
| 112 | [https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_openai_connection.py](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_openai_connection.py) | SDK Source: `local_openai_connection.py` (`GemmaEndpoint`) | `docs/03` | `R2-F3` |
| 113 | [https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/litert_connection_config.py](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/litert_connection_config.py) | SDK Source: `litert_connection_config.py` | `docs/03` | `R2-F3` |
| 114 | [https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/litert_connection.py](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/litert_connection.py) | SDK Source: `litert_connection.py` (`derive_litert_compaction_config`, `40960`) | `docs/03` | `R2-F3` |
| 115 | [https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_connection_config.py](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/connections/local/local_connection_config.py) | SDK Source: `local_connection_config.py` | `docs/03` | `R2-F3` |
| 116 | [https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/models.py](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/models.py) | SDK Source: `models.py` (`ModelTarget`, endpoints) | `docs/03` | `R2-F3` |
| 117 | [https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/proto/localharness.proto](https://raw.githubusercontent.com/google-antigravity/antigravity-sdk-python/main/google/antigravity/proto/localharness.proto) | SDK Source: `localharness.proto` (`GemmaEndpoint`) | `docs/03` | `R2-F3` |
| 118 | [https://github.com/google-antigravity/antigravity-cli/issues/878](https://github.com/google-antigravity/antigravity-cli/issues/878) | Antigravity CLI Issue `#878` (1M window auto-compaction request) | `docs/03` | `R2-F1` |
| 119 | [https://github.com/google-antigravity/antigravity-cli/issues/1432](https://github.com/google-antigravity/antigravity-cli/issues/1432) | Antigravity CLI Issue `#1432` (256K compaction clamp `0x3E800`) | `docs/03` | `R2-F1`, `R2-F7` |
| 120 | [https://github.com/google-antigravity/antigravity-cli/issues/1245](https://github.com/google-antigravity/antigravity-cli/issues/1245) | Antigravity CLI Issue `#1245` (Compaction clamp follow-up) | `docs/03` | `R2-F1`, `R2-F7` |
| 121 | [https://docs.litellm.ai/docs/proxy/configs](https://docs.litellm.ai/docs/proxy/configs) | LiteLLM Proxy configuration | `docs/03` | `R2-F14` |
| 122 | [https://docs.litellm.ai/docs/router/api_reference/configuration](https://docs.litellm.ai/docs/router/api_reference/configuration) | LiteLLM Router API (`allowed_fails`, `cooldown_time`, `fallbacks`, `context_window_fallbacks`) | `docs/03` | `R2-F14` |
| 123 | [https://docs.litellm.ai/docs/router/learn/reliability](https://docs.litellm.ai/docs/router/learn/reliability) | LiteLLM Router reliability (cooldowns and fallbacks) | `docs/03` | `R2-F14` |
| 124 | [https://docs.litellm.ai/docs/proxy/virtual_keys](https://docs.litellm.ai/docs/proxy/virtual_keys) | LiteLLM virtual keys (`/key/generate`) | `docs/03` | `R2-F14` |
| 125 | [https://docs.litellm.ai/docs/proxy/budget_fallbacks](https://docs.litellm.ai/docs/proxy/budget_fallbacks) | LiteLLM budget fallbacks | `docs/03` | `R2-F14` |
| 126 | [https://docs.litellm.ai/docs/observability/opentelemetry_v2](https://docs.litellm.ai/docs/observability/opentelemetry_v2) | LiteLLM OpenTelemetry v2 (`LITELLM_OTEL_V2`, `langfuse_otel`, `traceparent`) | `docs/03` | `R2-F14` |
| 127 | [https://docs.litellm.ai/docs/observability/langfuse_integration](https://docs.litellm.ai/docs/observability/langfuse_integration) | LiteLLM Langfuse integration (`LITELLM_OTEL_LANGFUSE_SPAN_SCOPE=llm_only`) | `docs/03` | `R2-F14` |
| 128 | [https://github.com/maximhq/bifrost](https://github.com/maximhq/bifrost) | Bifrost by Maxim AI Go gateway repository | `docs/03` | `R2-F14` |
| 129 | [https://docs.getbifrost.ai/features/retries-and-fallbacks.md](https://docs.getbifrost.ai/features/retries-and-fallbacks.md) | Bifrost retries & fallbacks | `docs/03` | `R2-F14` |
| 130 | [https://docs.getbifrost.ai/features/observability/otel.md](https://docs.getbifrost.ai/features/observability/otel.md) | Bifrost OpenTelemetry plugin (`genai_extension`) | `docs/03` | `R2-F14` |
| 131 | [https://docs.getbifrost.ai/providers/routing-rules.md](https://docs.getbifrost.ai/providers/routing-rules.md) | Bifrost CEL routing rules | `docs/03` | `R2-F14` |
| 132 | [https://docs.getbifrost.ai/providers/request-options.md](https://docs.getbifrost.ai/providers/request-options.md) | Bifrost request options (`x-bf-session-id`, `x-bf-dim-*`) | `docs/03` | `R2-F14` |
| 133 | [https://docs.getbifrost.ai/deployment-guides/config-json/plugins.md](https://docs.getbifrost.ai/deployment-guides/config-json/plugins.md) | Bifrost `config.json` plugins | `docs/03` | `R2-F14` |
| 134 | [https://openrouter.ai/docs/guides/routing/model-fallbacks](https://openrouter.ai/docs/guides/routing/model-fallbacks) | OpenRouter model fallbacks (`"models": [...]`) | `docs/03` | `R2-F14` |
| 135 | [https://openrouter.ai/docs/guides/routing/provider-selection](https://openrouter.ai/docs/guides/routing/provider-selection) | OpenRouter provider selection (`order`, `zdr`, `sort`) | `docs/03` | `R2-F14` |
| 136 | [https://openrouter.ai/docs/app-attribution](https://openrouter.ai/docs/app-attribution) | OpenRouter app attribution (`HTTP-Referer`, `X-OpenRouter-Title`) | `docs/03` | `R2-F14` |
| 137 | [https://openrouter.ai/docs/api_reference/limits](https://openrouter.ai/docs/api_reference/limits) | OpenRouter limits & error codes (`402`/`403`/`429`) | `docs/03` | `R2-F14` |
| 138 | [https://opentelemetry.io/docs/specs/semconv/registry/attributes/gen-ai/](https://opentelemetry.io/docs/specs/semconv/registry/attributes/gen-ai/) | OpenTelemetry GenAI semantic attributes (`gen_ai.provider.name`) | `docs/03` | `R2-F14` |
| 139 | [https://github.com/open-telemetry/semantic-conventions-genai](https://github.com/open-telemetry/semantic-conventions-genai) | OpenTelemetry GenAI semantic conventions repository | `docs/03` | `R2-F14` |
| 140 | [https://langfuse.com/integrations/native/opentelemetry](https://langfuse.com/integrations/native/opentelemetry) | Langfuse native OpenTelemetry OTLP/HTTP integration | `docs/03` | `R2-F14` |
| 141 | [https://raw.githubusercontent.com/can1357/oh-my-pi/main/docs/models.md](https://raw.githubusercontent.com/can1357/oh-my-pi/main/docs/models.md) | OMP model & provider configuration (`models.yml`) | `docs/03` | `R2-F10` |
| 142 | [https://raw.githubusercontent.com/can1357/oh-my-pi/main/docs/providers.md](https://raw.githubusercontent.com/can1357/oh-my-pi/main/docs/providers.md) | OMP providers & credential configuration | `docs/03` | `R2-F10` |

### 5. R3 Sources — Discord Gateway v10, Forum Threads, Interactions, Rate Limits & Media (14 Live URLs)

| # | Live HTTP-200 Canonical URL | Scope & Key Verified Facts | Module | Feature(s) |
|---|---|---|---|---|
| 143 | [https://discord.com/developers/docs/events/gateway](https://discord.com/developers/docs/events/gateway) | Discord Gateway v10 (discovery, Opcodes `1/2/6/7/9/10/11`, intents `34305`, sharding, `120/60s`) | `docs/04` | `R3-F1..R3-F4`, `R3-F9` |
| 144 | [https://discord.com/developers/docs/events/gateway-events](https://discord.com/developers/docs/events/gateway-events) | Discord Gateway events (`READY`, `RESUMED`, `MESSAGE_CREATE`, `MESSAGE_REACTION_ADD`, `THREAD_*`) | `docs/04` | `R3-F1`, `R3-F3..F5`, `R3-F9` |
| 145 | [https://discord.com/developers/docs/topics/opcodes-and-status-codes](https://discord.com/developers/docs/topics/opcodes-and-status-codes) | Discord opcodes & status codes (`4000..4014`, `10062`, `50027`, `50035`) | `docs/04` | `R3-F1`, `R3-F3`, `R3-F6..F7` |
| 146 | [https://discord.com/developers/docs/interactions/receiving-and-responding](https://discord.com/developers/docs/interactions/receiving-and-responding) | Receiving & Responding (Gateway vs HTTP, `<3s` ACK, Types `4..9`, `?with_response=true`, `15m`) | `docs/04` | `R3-F4`, `R3-F7`, `R3-F8`, `IC-4` |
| 147 | [https://discord.com/developers/docs/interactions/application-commands](https://discord.com/developers/docs/interactions/application-commands) | Application Commands (Bulk `PUT`, `200`/day, `100` cap, `25` options/choices, `8,000` chars) | `docs/04` | `R3-F6`, `R3-F14` |
| 148 | [https://discord.com/developers/docs/components/reference](https://discord.com/developers/docs/components/reference) | Components Reference (V1 + V2 `9/10/11/12/13/14/17`, Modal `Label` `18`, `40`/`4,000` caps) | `docs/04` | `R3-F8`, `R3-F11`, `R3-F12` |
| 149 | [https://discord.com/developers/docs/components/using-message-components](https://discord.com/developers/docs/components/using-message-components) | Using Message Components (`IS_COMPONENTS_V2` `1<<15` immutability, Modal `Type 9`) | `docs/04` | `R3-F7`, `R3-F8` |
| 150 | [https://discord.com/developers/docs/resources/channel](https://discord.com/developers/docs/resources/channel) | Channels Resource (`GUILD_FORUM` `15`, `PUBLIC_THREAD` `11`, `available_tags <=20`, `applied_tags <=5`) | `docs/04` | `R3-F5`, `IC-4` |
| 151 | [https://discord.com/developers/docs/topics/threads](https://discord.com/developers/docs/topics/threads) | Threads Topic (`500` channel exemption, `~1,000` active guild thread cap) | `docs/04` | `R3-F5`, `IC-4` |
| 152 | [https://discord.com/developers/docs/topics/rate-limits](https://discord.com/developers/docs/topics/rate-limits) | Rate Limits (`X-RateLimit-Bucket`, `X-RateLimit-Reset-After`, `50 req/s`, `10k/10m` ban rule) | `docs/04` | `R3-F10`, `IC-4` |
| 153 | [https://discord.com/developers/docs/resources/message](https://discord.com/developers/docs/resources/message) | Message Resource (`2,000`/`4,096`/`6,000` caps, `allowed_mentions`, v10 `PATCH` `attachments`) | `docs/02`, `docs/04` | `R1-F12`, `R3-F5`, `R3-F11..F12`, `R3-F14`, `IC-4` |
| 154 | [https://discord.com/developers/docs/reference](https://discord.com/developers/docs/reference) | Discord API Reference (`multipart/form-data`, `payload_json`, `files[0..9]`, `attachment://`) | `docs/02`, `docs/04` | `R1-F12`, `R3-F12`, `IC-4` |
| 155 | [https://discord.com/developers/docs/change-log](https://discord.com/developers/docs/change-log) | Discord Change Log (`20 MiB` Default File Upload Limit Increase, **September 3, 2026**) | `docs/04` | `R1-F12`, `R3-F12`, `IC-2`, `IC-4` |
| 156 | [https://discord.com/developers/docs/resources/guild](https://discord.com/developers/docs/resources/guild) | Guild Resource (`premium_tier` `0..3` -> `50 MiB` / `100 MiB` upload caps) | `docs/04` | `R3-F5`, `R3-F12` |

### 6. R4 Sources — Mermaid v12 Diagram Specifications & Validation Tooling (7 Live URLs)

| # | Live HTTP-200 Canonical URL | Scope & Key Verified Facts | Module | Feature(s) |
|---|---|---|---|---|
| 157 | [https://mermaid.js.org/syntax/flowchart.html](https://mermaid.js.org/syntax/flowchart.html) | Mermaid v12 `flowchart` syntax, quoting, and subgraph rules | `docs/02`, `docs/04`, `TECHNICAL_PLAN.md` | `R4-F15`, `IC-5` |
| 158 | [https://mermaid.js.org/syntax/sequenceDiagram.html](https://mermaid.js.org/syntax/sequenceDiagram.html) | Mermaid v12 `sequenceDiagram` participant, alt/opt, and escaping rules | `docs/03`, `docs/04`, `TECHNICAL_PLAN.md` | `R4-F16`, `IC-5` |
| 159 | [https://mermaid.js.org/syntax/stateDiagram.html](https://mermaid.js.org/syntax/stateDiagram.html) | Mermaid v12 `stateDiagram-v2` syntax and composite states | `docs/01`, `docs/02`, `docs/04` | `R4-F17`, `IC-5` |
| 160 | [https://mermaid.js.org/syntax/gitgraph.html](https://mermaid.js.org/syntax/gitgraph.html) | Mermaid v12 `gitGraph` branching, commits, and merge syntax | `docs/01`, `TECHNICAL_PLAN.md` | `R4-F18`, `IC-5` |
| 161 | [https://mermaid.js.org/syntax/architecture.html](https://mermaid.js.org/syntax/architecture.html) | Mermaid v12 `architecture-beta` groups, services, junctions, and `{group}` modifiers | `TECHNICAL_PLAN.md` | `R4-F19`, `IC-5` |
| 162 | [https://mermaid.js.org/syntax/c4.html](https://mermaid.js.org/syntax/c4.html) | Mermaid v12 `C4Context` system context, boundary blocks, and relations | `TECHNICAL_PLAN.md` | `R4-F19`, `IC-5` |
| 163 | [https://github.com/jsdom/jsdom](https://github.com/jsdom/jsdom) | `jsdom` headless DOM environment backing offline `mermaid.parse()` CI verification | `README.md`, `TECHNICAL_PLAN.md` | `R4-F20`, `IC-5` |

### 7. Claim-to-Source Traceability Matrix (`R1`–`R4` & `IC-1`–`IC-5`)

| Requirement / Contract | Covered Capabilities | Primary Source IDs (`[1..163]`, `[L-01..L-26]`) |
|---|---|---|
| **R1-F1** | Vite HMR, Tilt `Live Update`, Skaffold file sync, `mirrord` traffic/env mirroring | `1–8` |
| **R1-F2** | Ephemeral `git worktree` prototypes (`proto/<slug>`), `refs/worktree/*` snapshots, `uv`/`pnpm` caches | `9–14`, `16–17`, `L-25` |
| **R1-F3** | Spec Kit 5-stage pipeline + OpenSpec delta specs (`openspec/specs/` + `openspec/changes/`) | `18–20`, `L-01` |
| **R1-F4** | OpenAPI 3.1.0, AsyncAPI 3.1.0, JSON Schema Draft 2020-12, Cucumber Gherkin pre-code contracts | `21–33` |
| **R1-F5** | Durable Redis Streams rooms, `swarm:stream:<room>`, cursors, `XGROUP`/`XREADGROUP`/`XACK`/`XAUTOCLAIM` | `34`, `L-03`, `L-05`, `L-08`, `L-20` |
| **R1-F6** | Disjoint worktree sharding (2–6 tracks), 1:2–4 verifier ratio, `--to`/`--cc`, `lock:spawn`/`lock:pool`, `room roll` | `L-03..L-08`, `L-18` |
| **R1-F7** | Stacked PRs (`git rebase --update-refs`, `git-spice`, `gt`, `gh-stack`) & linked-worktree park/detach rule | `15`, `35–37`, `L-25` |
| **R1-F8** | Stack-aware CI (`pull_request` + `merge_group`), +50% buffer, cascading ejection in GitHub Merge Queue | `38–39` |
| **R1-F9** | `devcontainer.json` schema, ordered lifecycle hooks, multi-stage `Dockerfile`, `@devcontainers/cli` | `40–44`, `81`, `83`, `85`, `L-26` |
| **R1-F10** | Quotas, `--network=none`/Squid proxy, BuildKit secrets, zero `docker.sock`, Seatbelt exit `4`, Sysbox/Kata/Firecracker/`apple/container` | `9`, `15`, `45–61`, `L-04`, `L-09`, `L-26` |
| **R1-F11** | Enforced Red-Green-Refactor (`pytest`/`vitest`), static gates (`ruff`/`mypy`/`eslint`/`tsc`), `mutmut`/StrykerJS | `62–75`, `L-26` |
| **R1-F12** | Headless Playwright (`--shm-size=1gb`, `--init`, `16,384 px` guard), `xvfb-run`, `freeze`, `asciinema`+`agg` (`<= 20 MiB`) | `76–85`, `153–155`, `L-26` |
| **R2-F1..R2-F2** | Native Gemini 4 + Claude 5.5 catalog, compaction clamp, native `Orchestrator` dual-model mode | `86–88`, `92`, `118–120` |
| **R2-F3** | Antigravity Python SDK (`LocalAgentConfig`, `LiteRTAgentConfig`, `LocalOpenAIAgentConfig`, Issues `#127/#158/#272`) | `98–101`, `108–117` |
| **R2-F4..R2-F5** | Headless `agy -p` (`stream-json`, exit codes `0/1/2`) & Agent Client Protocol (`agy acp` stdio) | `87`, `92–95` |
| **R2-F6..R2-F8** | Custom subagents (depth 10), `/swarm`, `/run-workflow`, `/teamwork`, lazy MCP, `hooks.json` active matchers | `102–107`, `119`, `120`, `L-22..L-24` |
| **R2-F9** | 5-tier auth/quotas (OAuth, `GEMINI_API_KEY`, PAYG, Enterprise ADC) & strict Antigravity ToS Section 6 compliance | `87–91`, `95–97`, `L-16`, `L-21` |
| **R2-F10..R2-F13** | `swarm` 5 seat adapters, `agy` 60 KB/120 KB boundary, bands, Pareto dock, `verifier_vendor_penalty: 40`, `swarm-headroom`, `isolate.py`, cold rotation | `141–142`, `L-03..L-20` |
| **R2-F14** | Sidecar gateways (LiteLLM, Bifrost, OpenRouter), `LoopbackAuthBridge`, OpenTelemetry GenAI + Langfuse | `88–89`, `108`, `121–140`, `L-09` |
| **R3-F1..R3-F4** | Discord Gateway v10 WSS, `Opcode 1/6/7/9/10/11`, `34305` intents, sharding, `120/60s`, Gateway vs HTTP rationale | `143–146`, `L-02` |
| **R3-F5..R3-F9** | `GUILD_FORUM` (`type: 15`), slash commands, `<3s` Type `5/6` ACK, `15m` `@original`, Components V1/V2 & Modals, thread/reaction ingestion | `143–151`, `153`, `156`, `L-01..L-02` |
| **R3-F10..R3-F14** | Rate-limit buckets, `10k/10m` ban guard, `>=1500ms` coalescer, payload caps, `multipart/form-data` `<= 20 MiB`, capture bridge, RBAC/`allowed_mentions` | `76`, `79–80`, `82`, `84`, `146–156`, `L-01`, `L-02` |
| **R4-F15..R4-F21** | Validated Mermaid v12 (`flowchart`, `sequenceDiagram`, `stateDiagram-v2`, `gitGraph`, `architecture-beta`, `C4Context`), `jsdom` parser, rubric & citations | `157–163`, `1–156`, `L-01..L-26` |
| **IC-1..IC-5** | Cross-plane contracts: task/event envelope (`IC-1`), worktrees/containers (`IC-2`), Seatbelt/ToS/seats (`IC-3`), Discord threads/uploads (`IC-4`), Mermaid/citations (`IC-5`) | `9`, `15`, `27`, `29`, `34`, `35`, `45`, `49`, `89`, `103`, `146`, `150–155`, `157–163`, `L-01`, `L-02`, `L-03..L-06`, `L-08`, `L-09`, `L-14..L-18` |

---

## Verification & Reconciliation Methodology

Every citation in this consolidated bibliography meets two deterministic quality gates enforced by the E2E suite:

1. **Live External URL Verification (`HTTP 200` Only)**:
   - All `163` external links resolve with `HTTP 200` (after standard `301`/`302`/`307`/`308` HTTP documentation redirects).
   - Upstream documentation paths reorganized during M1–M2 authoring were reconciled to their live `HTTP 200` targets: GitHub stacked PRs and Merge Queue docs under `how-tos/merge-and-close-pull-requests/`, Stoplight Prism overview slug, mirrord `docs/config`, Skaffold `docs/filesync/`, Discord singular `change-log` (confirming the **September 3, 2026** default file upload limit increase to `20 MiB`), Asciinema `cli/quick-start/`, and Debian `xvfb-run(1)`.
   - Zero illustrative, placeholder, or loopback URLs are included in the bibliography.
2. **Verified Local Filesystem Paths Only (`Path.exists() == True`)**:
   - All `24` local paths (`L-01` through `L-24`) were directly verified present on disk via `os.path.exists()`.
   - Host dynamic-linker libraries cached inside the macOS dyld shared cache and container-internal mount paths are documented via host record prose (`L-25`, `L-26`) rather than unbacked filesystem path entries, keeping 100% of cited filesystem paths empirically verifiable.
3. **Diagram Parser Grounding**:
   - All `6` Mermaid v12 syntax manuals (`157`–`162`) and `jsdom` (`163`) back the automated `--strict-ic5` validation pipeline executed by `validate_diagrams.mjs` (`mermaid.parse()`), ensuring every diagram block across the 4-plane deliverable parses with zero errors.
