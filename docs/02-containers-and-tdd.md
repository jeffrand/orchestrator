# Container Isolation, Reproducible Environments, TDD & Visual Verification (`M2`)

**Bottom line:** Untrusted AI code, builds, mutation suites, and Playwright captures never run on the host—all execution is isolated inside `--network=none` / Squid-allowlisted containers and micro-VMs (`R1-F9`–`R1-F12`, `R4-F15`, `R4-F17`), while orchestration stays on the Seatbelt-free host.

**Key tradeoffs & invariants:**
- **Two-phase network isolation:** Dependencies resolve through a Squid egress allowlist, then tests and headless browsers run with `--network=none`—preventing data exfiltration at the cost of explicit allowlist maintenance.
- **Zero host socket / zero Redis credentials in containers:** `/var/run/docker.sock` and `REDIS_URL` stay host-only; the Coordinator translates container exit codes and `/workspace/.artifacts/` into `IC-1` events.

---

## 1. Cross-Plane Architecture & Contracts (`IC-1`, `IC-2`, `IC-3`, `IC-4`)

### 1.1 Control Plane vs. Sandbox Plane Split

Untrusted AI-generated code and third-party package hooks must never execute directly on the developer workstation or CI host with access to Git credentials, Docker daemon sockets, or Redis coordination keys. Conversely, `agent-swarm` cannot spawn multi-agent rooms from inside a macOS sandbox: direct inspection of [`spawn.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) (`lines 209–223`) confirms that `sandboxed()` calls `ctypes.CDLL("/usr/lib/libSystem.B.dylib").sandbox_check(os.getpid(), None, 0) != 0` on `darwin`, and `refuse_if_sandboxed()` prints an error and exits with code **`4`** because child processes inherit macOS Seatbelt and cannot drop it.

Accordingly, the system enforces a strict two-plane boundary:

| Plane | Execution Context | Responsibilities | Explicit Prohibitions |
|---|---|---|---|
| **Host Control Plane** | Trusted host OS outside macOS Seatbelt (`sandbox_check() == 0`) | Runs Coordinator, `swarm spawn`, Redis Streams bus, `git worktree` / `git commit` / `git rebase --update-refs`, Antigravity harness (`agy`), L7 egress proxy, and Discord Gateway bridge | Never runs untrusted `pytest`/`npm test`/Playwright suites directly on bare host filesystem |
| **Isolated Task Sandbox** | Per-task/per-track container or hardware micro-VM (`--read-only`, `--cap-drop=ALL`, `--pids-limit`) | Executes builds, Red-Green-Refactor tests, static linters, mutation suites, headless Chromium (`Playwright`), `Xvfb`, and terminal capture (`freeze`/`agg`) inside `/workspace` | Zero `/var/run/docker.sock` mount, zero host `$GIT_COMMON_DIR` write access, zero raw Redis admin credentials, zero unapproved network egress |

### 1.2 Cross-Plane Interface Contracts

- **`IC-1` (Task ID, Redis Streams & Event Envelope):**
  - Every task uses the canonical identifier `task_<YYYYMMDD>_<short_uuid>` (e.g., `task_20261205_a1b2c3`).
  - Inspection of [`store.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py) (`lines 19–52, 132–174`) verifies the `agent-swarm` Redis schema: `swarm:stream:<room_id>` (`k_stream`), `swarm:cursor:<room>:<agent>` (`k_cursor`), `swarm:presence:<room>:<agent>` (`PRESENCE_TTL = 90` s), `swarm:lock:spawn:<room>`, and `swarm:lock:pool:<pool>`.
  - Control-plane queues `discord:outbound:<task_id>` and `discord:inbound:<task_id>` sit alongside `swarm:stream:<room_id>` on host Redis (`127.0.0.1:6379`). Untrusted task containers **never** receive raw `REDIS_URL` access; instead, the host Coordinator/runner translates container exit codes, JUnit XML/JSON test reports, and artifact paths into the normalized `IC-1` JSON event envelope (`source: "container"`):

  ```json
  {
    "event_id": "evt_7f3c91a2",
    "task_id": "task_20261205_a1b2c3",
    "track": "track-api",
    "source": "container",
    "kind": "verdict",
    "actor": {"type": "agent", "id": "verifier-1", "model": "claude-sonnet-5-5"},
    "payload": {
      "summary": "Red/Green/Refactor + mypy --strict + mutmut (88.4%) + Playwright visual diff PASS",
      "details_path": ".worktrees/task_20261205_a1b2c3/track-api/.artifacts/reports/gate-summary.json",
      "artifacts": [
        ".worktrees/task_20261205_a1b2c3/track-api/.artifacts/screenshots/step-04-dashboard.png"
      ],
      "sha": "9e41b2c"
    },
    "timestamp_utc": "2026-12-05T01:42:10Z"
  }
  ```

- **`IC-2` (Single-Worktree Mount & Artifact Contract):**
  - Host prepares `.worktrees/<task_id>/<track>/` on branch `swarm/<task_id>/<track>` and bind-mounts **only** that track directory at `/workspace` inside the container, masking the linked worktree's regular `.git` pointer file (`S_ISREG`) with a read-only file-to-file bind mount (`--mount type=bind,source=/dev/null,target=/workspace/.git,readonly`, avoiding the `-ENOTDIR` startup crash caused by mounting directory-only `tmpfs` onto a regular file; see Section 3.1).
  - All verification screenshots and recordings are written to `/workspace/.artifacts/screenshots/<step>.png` (or `.gif` for bounded terminal animations) and validated to `<= 20 MiB` (`20,971,520` bytes) before the host Coordinator emits an `artifact` or `verdict` event.

- **`IC-3` (Antigravity Harness & Multi-Vendor Seat Boundary):**
  - Inspection of [`worker.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) (`lines 42–50, 1904–1942`) shows that `swarm`'s built-in `agy_seat()` operates in two modes: when `writes=False` (read-only `--sandbox --mode plan`), `AGY_NOTE` forbids tool/file calls and appends `workspace_snapshot()` truncated at `SNAPSHOT_LIMIT = 60_000` bytes (`AGY_ARGV_LIMIT = 120_000` bytes total on `--print=...`); when `writes=True`, it runs with `--dangerously-skip-permissions`. Meanwhile, [`config.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py) (`lines 30, 598`) defines `DEFAULT_SEATS["agy"]` and enforces `local_candidates()` `writes` capability filtering so read-only seats cannot be selected for write-capable local bands.
  - Therefore, Antigravity integrates across `IC-3` without breaking container boundaries via two clean patterns: (1) native Antigravity (`agy -p --output-format stream-json` / `agy acp`) on the host dispatches container verification commands via MCP/host runner into the target track's container, and (2) inside `swarm`, `agy` acts as a bounded planner/reviewer within `60_000` bytes or delegates execution to a container-backed `cmd`/`agy` wrapper while sibling seats (`claude`, `codex`, `omp`) have cloud/vendor env vars scrubbed by [`isolate.py`](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py) (`clean_env`, `exempt_from_proxy`).

- **`IC-4` (Discord Visual Proof Delivery):**
  - Because Discord increased its default unboosted attachment cap from `10 MiB` to **`20 MiB`** on September 3, 2026 ([Discord Change Log](https://discord.com/developers/docs/change-log)), artifacts in `/workspace/.artifacts/screenshots/` are strictly size-gated at `<= 20,971,520` bytes so the host Discord bridge can upload them directly via `multipart/form-data` (`files[n]` + `attachment://<filename>.png`) without hitting `413 Payload Too Large` ([Discord API Reference](https://discord.com/developers/docs/reference)).

### 1.3 Diagram 1: Host Control Plane vs. Isolated Task Sandbox & Egress Proxy Topology

All architecture and pipeline diagrams in this specification conform to `IC-5` (`mmdc` / `mermaid.parse()` zero-error syntax using quoted labels, `#quot;`/`#35;` escaping, and non-reserved identifiers per [Mermaid Flowchart Syntax](https://mermaid.js.org/syntax/flowchart.html) and [Mermaid State Diagram v2 Syntax](https://mermaid.js.org/syntax/stateDiagram.html)).

```mermaid
flowchart TB
    subgraph HostPlane["Host Control Plane (Outside macOS Seatbelt)"]
        Coord["Coordinator and swarm spawn (exit 4 if sandboxed)"]
        AgyHarness["Antigravity Harness (agy -p / agy acp, 60 KB plan snapshot)"]
        GitHost["Host Git Engine (worktree, commit, rebase --update-refs)"]
        RedisBus[("Redis Streams (swarm:stream:room_id, discord:outbound:task_id)")]
        ProxySidecar["Egress Proxy Sidecar (Squid or Tinyproxy CONNECT Allowlist)"]
    end

    subgraph SandboxPlane["Isolated Task Sandbox (Per-Track Container or Micro-VM)"]
        WTMount["Bind Mount (.worktrees/task_id/track -> /workspace, .git masked via /dev/null:ro)"]
        TmpfsSecrets["Tmpfs Secrets (/run/secrets mode 0400, zero docker.sock)"]
        PhaseA["Phase A Container: --network=none (pytest, ruff, mypy, mutmut, Stryker)"]
        PhaseB["Phase B Fresh Container: --internal Bridge + HTTP_PROXY (Playwright)"]
        LoopbackPort["Loopback Port (-p 127.0.0.1::3000 -> docker port)"]
        Artifacts["Visual Proof (/workspace/.artifacts/screenshots/step.png <= 20 MiB)"]
    end

    AgyHarness -->|"Orchestrates task"| Coord
    Coord -->|"1. Create worktree"| GitHost
    Coord -->|"2. Publish and read cursors"| RedisBus
    GitHost -->|"3. Mount single track"| WTMount
    Coord -->|"4. Inject tmpfs secrets"| TmpfsSecrets
    WTMount --> PhaseA
    WTMount --> PhaseB
    PhaseB -->|"Allowlisted CONNECT"| ProxySidecar
    PhaseB --> LoopbackPort
    LoopbackPort --> Artifacts
    Artifacts -->|"5. Host reads <= 20 MiB & emits IC-1 event"| RedisBus
```

---

## 2. Reproducible Developer Environments (`R1-F9`)

Every task container and local developer session is anchored to the [Development Containers Specification](https://containers.dev/implementors/spec/) (`devcontainer.json`) so local macOS workstations and Linux CI runners resolve identical Python, Node.js, static analysis, mutation, and browser verification binaries.

### 2.1 `.devcontainer/devcontainer.json` Reference Specification

Per the [devcontainer.json Reference](https://containers.dev/implementors/json_reference/) and [Features Specification](https://containers.dev/implementors/features/):

- **Mutual Exclusivity (`build` vs. `dockerComposeFile`):** Single-container mode uses `image` or `build` (`dockerfile`, `context`), which honors `workspaceMount`, `runArgs`, `capAdd`, and `securityOpt`. When `dockerComposeFile` is specified (e.g., to co-launch an `--internal` egress proxy sidecar), top-level `image`, `build`, `workspaceMount`, `runArgs`, `capAdd`, and `securityOpt` in `devcontainer.json` are **ignored/delegated**—all hardening flags and volume mounts must be declared in `compose.yaml` (`cap_add`, `security_opt`, `deploy.resources.limits.pids`, `volumes`).
- **`containerEnv` vs. `remoteEnv`:** `containerEnv` binds static variables at container creation time (changing them requires a full rebuild); `remoteEnv` injects variables into client tools, lifecycle hooks, and shells without rebuilding. Host variables use `${localEnv:VAR}` (evaluating to `""` if unset unless a default is provided).
- **Non-Root Alignment & Startup Readiness:** `remoteUser: "dev"` paired with `updateRemoteUserUID: true` aligns the container user's UID/GID to the host user on Linux (avoiding root-owned artifacts in `.worktrees/`). `overrideCommand: true` (the default for `image`/`build`, whereas `dockerComposeFile` defaults to `false`) keeps the container alive via an idle sleep loop; setting `overrideCommand: false` without a long-lived `CMD`/`ENTRYPOINT` causes immediate exit and attach failure. `waitFor: "postCreateCommand"` prevents IDE/agent attachment until lockfile sync finishes.

```jsonc
// .devcontainer/devcontainer.json (Single-Container Hardened Profile)
{
  "name": "dev-ai-sandbox-py313-node23",
  "build": {
    "dockerfile": "Dockerfile",
    "context": "..",
    "target": "devcontainer"
  },
  "features": {
    "ghcr.io/devcontainers/features/common-utils:2": {
      "installZsh": false,
      "configureZshAsDefaultShell": false,
      "username": "dev",
      "userUid": "1000",
      "userGid": "1000"
    }
  },
  "workspaceMount": "source=${localWorkspaceFolder},target=/workspace,type=bind,consistency=cached",
  "workspaceFolder": "/workspace",
  "mounts": [
    "source=/dev/null,target=/workspace/.git,type=bind,readonly",
    "type=tmpfs,target=/tmp,tmpfs-size=536870912"
  ],
  "runArgs": [
    "--init",
    "--cpus=2.0",
    "--memory=4g",
    "--memory-swap=4g",
    "--pids-limit=256",
    "--shm-size=1gb",
    "--read-only",
    "--cap-drop=ALL",
    "--security-opt=no-new-privileges:true"
  ],
  "capAdd": [],
  "securityOpt": ["no-new-privileges:true"],
  "containerEnv": {
    "UV_COMPILE_BYTECODE": "1",
    "UV_LINK_MODE": "copy",
    "UV_PROJECT_ENVIRONMENT": "/opt/toolchain/.venv",
    "UV_CACHE_DIR": "/tmp/uv-cache",
    "XDG_CACHE_HOME": "/tmp/.cache",
    "NODE_PATH": "/opt/toolchain/node_modules",
    "npm_config_cache": "/tmp/.npm",
    "npm_config_logs_dir": "/tmp/npm-logs",
    "PYTHONDONTWRITEBYTECODE": "1",
    "NODE_ENV": "development"
  },
  "remoteEnv": {
    "PLAYWRIGHT_BROWSERS_PATH": "/ms-playwright",
    "HTTP_PROXY": "${localEnv:SANDBOX_HTTP_PROXY}",
    "HTTPS_PROXY": "${localEnv:SANDBOX_HTTPS_PROXY}",
    "NO_PROXY": "localhost,127.0.0.1"
  },
  "forwardPorts": [3000, 8000],
  "portsAttributes": {
    "3000": { "label": "Frontend Dev Server (single-session interactive only)", "onAutoForward": "silent", "protocol": "http" },
    "8000": { "label": "Backend API (single-session interactive only)", "onAutoForward": "ignore", "protocol": "http" }
  },
  "remoteUser": "dev",
  "updateRemoteUserUID": true,
  "overrideCommand": true,
  "waitFor": "postCreateCommand",
  "initializeCommand": "test -f .git && mkdir -p .artifacts/screenshots .artifacts/reports",
  "onCreateCommand": {
    "py-check": "uv --version && python3 --version",
    "node-check": "node --version && npm --version"
  },
  "updateContentCommand": "uv sync --locked --no-install-project --dry-run",
  "postCreateCommand": {
    "python": "uv run --no-sync --offline python3 -c 'import pytest; print(pytest.__version__)'",
    "node": "if [ -d /workspace/node_modules ] && [ ! -L /workspace/node_modules ] && [ ! -e /workspace/node_modules/.package-lock.json ] && ! find /workspace/node_modules -mindepth 1 -maxdepth 1 ! -name .vite 2>/dev/null | grep -q .; then rm -rf /workspace/node_modules/.vite && rmdir /workspace/node_modules 2>/dev/null || true; fi && ([ -e /workspace/node_modules ] || ln -sfn /opt/toolchain/node_modules /workspace/node_modules) && vitest --version && eslint --version && tsc --version"
  },
  "postStartCommand": "ruff --version && mypy --version && mmdc --version",
  "postAttachCommand": "echo 'Sandbox ready at /workspace'"
}
```

**Single-Session `forwardPorts` vs. Concurrent Multi-Track Ports:** `forwardPorts: [3000, 8000]` in `devcontainer.json` is strictly for **single-session interactive development** in an IDE. For concurrent multi-track headless runs (`>= 2` parallel tasks), `forwardPorts` MUST be omitted/disabled in favor of ephemeral loopback port binding (`-p 127.0.0.1::<port>` + `docker port`, see Section 3.3). Under `--read-only`, `containerEnv` redirects `UV_CACHE_DIR`, `XDG_CACHE_HOME`, `npm_config_cache`, and `npm_config_logs_dir` to `/tmp` (never read-only `/home/dev`) while `UV_PROJECT_ENVIRONMENT=/opt/toolchain/.venv` reuses the pre-baked Python virtualenv without writing to `/opt/toolchain`. Crucially, `NODE_PATH=/opt/toolchain/node_modules` only affects CommonJS `require()` and is **ignored** by Node.js ESM `import`, ESLint v9 flat configs (`eslint.config.mjs`), TypeScript (`tsc --noEmit`), and `vitest` external package resolution. Therefore, `postCreateCommand.node` first clears any cache-only `/workspace/node_modules/.vite/` directory (only when `/workspace/node_modules` is a real directory lacking `.package-lock.json` and any other files/packages, preserving real repo-owned `node_modules/` untouched) and ensures `/workspace/node_modules` resolves `/opt/toolchain/node_modules` via symlink (`[ -e /workspace/node_modules ] || ln -sfn /opt/toolchain/node_modules /workspace/node_modules`, with `node_modules/` required in `.gitignore` so the symlink never leaks into host commits) before invoking `vitest`, `eslint`, and `tsc` directly on `PATH` (avoiding `npx`, which fails `ENOTCACHED` against an empty `tmpfs` `/tmp/.npm`). If a repository's `package-lock.json` differs from `/opt/toolchain`, override `npm_config_cache=/opt/npm-cache npm ci --offline --ignore-scripts` (keeping `npm_config_logs_dir=/tmp/npm-logs`) against the world-readable cache pre-warmed during the `Dockerfile` build while keeping `NODE_PATH=/opt/toolchain/node_modules` for any legacy CJS scripts.

### 2.2 Ordered Lifecycle Hooks & Parallel Execution Semantics

Per the [Dev Containers Lifecycle Specification](https://containers.dev/implementors/spec/), hooks execute in strict order:

1. `initializeCommand` (runs on the **host** before container creation—used to verify the `.git` worktree pointer and pre-create `.artifacts/`).
2. `onCreateCommand` (runs once inside the container after creation).
3. `updateContentCommand` (runs after creation and whenever cloud/CI prebuilds sync updated source).
4. `postCreateCommand` (runs once after user UID remapping; gates `waitFor: "postCreateCommand"`).
5. `postStartCommand` (runs on every container start/restart).
6. `postAttachCommand` (runs on every client attachment).

Each hook accepts a `string` (executed via `/bin/sh -c`), a `string[]` (direct `exec` without shell interpolation), or an object `{ "taskA": "...", "taskB": "..." }` that spawns named commands in parallel and waits for all to finish. **Fail-fast rule:** any non-zero exit code in any hook—including a single branch inside parallel `{}` object syntax—immediately aborts initialization (exit `1`) and prevents agent execution ([containers.dev spec](https://containers.dev/implementors/spec/)).

### 2.3 Multi-Stage `Dockerfile` with Pinned Toolchains (`Python 3.13` / `uv` + `Node 23`)

Combining the [Astral `uv` Docker Integration Guide](https://docs.astral.sh/uv/guides/integration/docker/), pinned `node:23-bookworm-slim` / Playwright dependencies ([Playwright Docker Docs](https://playwright.dev/docs/docker)), pinned `@mermaid-js/mermaid-cli`, and verified release binaries for [Charmbracelet `freeze`](https://github.com/charmbracelet/freeze) ([releases](https://github.com/charmbracelet/freeze/releases)), [Asciinema CLI](https://github.com/asciinema/asciinema/releases), and [`agg`](https://github.com/asciinema/agg/releases):

```dockerfile
# syntax=docker/dockerfile:1.10
FROM ghcr.io/astral-sh/uv:0.11.13 AS uv_bin
FROM node:23.7.0-bookworm-slim AS base

ENV DEBIAN_FRONTEND=noninteractive \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_INSTALL_DIR=/opt/uv-python \
    UV_PROJECT_ENVIRONMENT=/opt/toolchain/.venv \
    UV_CACHE_DIR=/tmp/uv-cache \
    XDG_CACHE_HOME=/tmp/.cache \
    NODE_PATH=/opt/toolchain/node_modules \
    npm_config_cache=/tmp/.npm \
    npm_config_logs_dir=/tmp/npm-logs \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright \
    PATH="/opt/toolchain/.venv/bin:/opt/toolchain/node_modules/.bin:${PATH}"

COPY --from=uv_bin /uv /uvx /usr/local/bin/

# Install Python 3.13.2, fonts (for freeze/agg/Playwright), Xvfb, ImageMagick, and Chromium libs
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl tini xvfb imagemagick scrot \
      fonts-jetbrains-mono fonts-dejavu-core fonts-liberation \
      libnss3 libnspr4 libatk1.0-0 libatk-bridge2.0-0 libcups2 \
      libdrm2 libxkbcommon0 libxcomposite1 libxdamage1 libxfixes3 \
      libxrandr2 libgbm1 libasound2 libpango-1.0-0 libcairo2 \
    && rm -rf /var/lib/apt/lists/* \
    && uv python install 3.13.2

# Install pinned terminal visual proof tools (freeze, asciinema v3, agg) with per-arch SHA256 verification
ARG TARGETARCH
ARG FREEZE_VERSION=v0.2.1
ARG ASCIINEMA_VERSION=v3.0.0
ARG AGG_VERSION=v1.9.0
ARG FREEZE_RELEASES=https://github.com/charmbracelet/freeze/releases
ARG ASCIINEMA_RELEASES=https://github.com/asciinema/asciinema/releases
ARG AGG_RELEASES=https://github.com/asciinema/agg/releases
ARG ASCIINEMA_SHA256_AMD64=dbbc9237be649cdc0c5c68daea58cf73389022a32024d9a816048bcebd7e6c48
ARG ASCIINEMA_SHA256_ARM64=20236a6fa9679c77e2d407404f80d67432d75c0fce42dbd78e26deafeecde385
ARG AGG_SHA256_AMD64=f111e315cd71056b116302342553dd765b7297579ed511f111d0cedb442aeda6
ARG AGG_SHA256_ARM64=2b4be407b97e00e1c313a41d154ced8fa3d02c560c8f47a0db4950a2576444c9
RUN set -eux; \
    case "${TARGETARCH}" in \
      amd64) FREEZE_ARCH="x86_64"; RUST_TRIPLE="x86_64-unknown-linux-gnu"; ASCIINEMA_SHA256="${ASCIINEMA_SHA256_AMD64}"; AGG_SHA256="${AGG_SHA256_AMD64}" ;; \
      arm64) FREEZE_ARCH="arm64"; RUST_TRIPLE="aarch64-unknown-linux-gnu"; ASCIINEMA_SHA256="${ASCIINEMA_SHA256_ARM64}"; AGG_SHA256="${AGG_SHA256_ARM64}" ;; \
      *) echo "Unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    test -n "${ASCIINEMA_SHA256}" && test -n "${AGG_SHA256}"; \
    tmp_dl="$(mktemp -d)"; cd "${tmp_dl}"; \
    curl -fsSLO "${FREEZE_RELEASES}/download/${FREEZE_VERSION}/checksums.txt"; \
    curl -fsSLO "${FREEZE_RELEASES}/download/${FREEZE_VERSION}/freeze_${FREEZE_VERSION#v}_Linux_${FREEZE_ARCH}.tar.gz"; \
    sha256sum --ignore-missing -c checksums.txt; \
    mkdir -p "${tmp_dl}/extract"; \
    tar -xzf "freeze_${FREEZE_VERSION#v}_Linux_${FREEZE_ARCH}.tar.gz" -C "${tmp_dl}/extract"; \
    install -m 0755 "$(find "${tmp_dl}/extract" -name freeze -type f | head -n 1)" /usr/local/bin/freeze; \
    curl -fsSL -o /usr/local/bin/asciinema "${ASCIINEMA_RELEASES}/download/${ASCIINEMA_VERSION}/asciinema-${RUST_TRIPLE}"; \
    echo "${ASCIINEMA_SHA256}  /usr/local/bin/asciinema" | sha256sum -c -; \
    curl -fsSL -o /usr/local/bin/agg "${AGG_RELEASES}/download/${AGG_VERSION}/agg-${RUST_TRIPLE}"; \
    echo "${AGG_SHA256}  /usr/local/bin/agg" | sha256sum -c -; \
    chmod 0755 /usr/local/bin/asciinema /usr/local/bin/agg; \
    rm -rf "${tmp_dl}"

# Non-root user matching devcontainer.json
RUN groupadd --gid 1000 dev \
    && useradd --uid 1000 --gid 1000 -m -s /bin/bash dev

WORKDIR /opt/toolchain
COPY pyproject.toml uv.lock package.json package-lock.json ./

# Pinned Node dependencies including @mermaid-js/mermaid-cli@12.2.0, vitest, eslint, tsc, @types/node, stryker, playwright
# Pre-warm world-readable /opt/npm-cache if project-local `npm ci --offline` in /workspace is ever required
RUN npm_config_cache=/opt/npm-cache npm ci --no-audit --no-fund \
    && playwright install chromium \
    && chmod -R a+rX /opt/toolchain /opt/npm-cache /ms-playwright \
    && chown -R dev:dev /opt/toolchain /ms-playwright

# Target 1 (fail-closed private PyPI builds, Section 3.2: `--target private-registry --secret id=pypi_token,...`)
FROM base AS private-registry
RUN --mount=type=secret,id=pypi_token,env=UV_INDEX_PRIVATE_PASSWORD,required=true \
    UV_CACHE_DIR=/opt/uv-cache uv sync --frozen --no-install-project \
    && chmod -R a+rX /opt/uv-cache /opt/toolchain/.venv \
    && chown -R dev:dev /opt/toolchain/.venv
USER dev
WORKDIR /workspace

# Target 2 (default devcontainer / public-PyPI target; builds out-of-the-box with `devcontainer up`)
FROM base AS devcontainer
RUN --mount=type=secret,id=pypi_token,env=UV_INDEX_PRIVATE_PASSWORD,required=false \
    UV_CACHE_DIR=/opt/uv-cache uv sync --frozen --no-install-project \
    && chmod -R a+rX /opt/uv-cache /opt/toolchain/.venv \
    && chown -R dev:dev /opt/toolchain/.venv
USER dev
WORKDIR /workspace
```

**`uv sync --frozen` vs. `--no-sync --offline`, Node Resolution & Multi-Target Secret Handling:** Inside the multi-stage `Dockerfile` build layer (`COPY pyproject.toml uv.lock`), `uv sync --frozen` installs directly from `uv.lock` into `/opt/toolchain/.venv` without re-validating lockfile freshness ([Astral `uv` Docker Guide](https://docs.astral.sh/uv/guides/integration/docker/)). Because `ENV PATH` prepends `/opt/toolchain/.venv/bin:/opt/toolchain/node_modules/.bin` and `UV_PROJECT_ENVIRONMENT=/opt/toolchain/.venv`, Phase A `--network=none` Python invocations run `uv run --no-sync --offline ...` against `/opt/toolchain/.venv` without attempting offline venv recreation or writing to read-only `/home/dev`. For Node.js, `NODE_PATH=/opt/toolchain/node_modules` only applies to CommonJS `require()` and is **ignored** by Node.js ESM `import`, ESLint v9 `eslint.config.mjs`, `tsc --noEmit`, and `vitest` external package resolution; accordingly, container/hook startup clears any cache-only `/workspace/node_modules/.vite/` directory (when no `.package-lock.json` or packages exist) and links `/workspace/node_modules` to `/opt/toolchain/node_modules` (`[ -e /workspace/node_modules ] || ln -sfn /opt/toolchain/node_modules /workspace/node_modules`, paired with `node_modules/` in `.gitignore` and ephemeral Phase A/B `EXIT` trap cleanup `rm -f /workspace/node_modules` when created by the container) or populates `/workspace/node_modules` via `npm_config_cache=/opt/npm-cache npm ci --offline --ignore-scripts` when a repository's `package-lock.json` differs, while keeping `NODE_PATH`, `PATH`, and `npm_config_logs_dir=/tmp/npm-logs` for direct `vitest`/`eslint`/`tsc`/`playwright` execution without `npx`. Both `asciinema` (`v3.0.0`) and `agg` (`v1.9.0`) fetch `*-unknown-linux-gnu` binaries matching Debian Bookworm `glibc` with per-arch SHA256 defaults (`ASCIINEMA_SHA256_AMD64`/`_ARM64`, `AGG_SHA256_AMD64`/`_ARM64`), while the default `devcontainer` target uses `required=false` so `devcontainer up` builds out-of-the-box against public PyPI and `docker buildx build --target private-registry --secret id=pypi_token,...` enforces fail-closed private-registry authentication (Section 3.2).

### 2.4 Programmatic `@devcontainers/cli` Orchestration

The host Coordinator drives lifecycle provisioning headlessly via [`@devcontainers/cli`](https://github.com/devcontainers/cli) keyed by `--id-label`:

```bash
TASK_ID="task_20261205_a1b2c3"
TRACK="track-api"
WT_DIR="$(pwd)/.worktrees/${TASK_ID}/${TRACK}"

devcontainer up \
  --workspace-folder "${WT_DIR}" \
  --id-label "task=${TASK_ID}" \
  --id-label "track=${TRACK}" \
  --remove-existing-container

devcontainer exec \
  --workspace-folder "${WT_DIR}" \
  --id-label "task=${TASK_ID}" \
  --id-label "track=${TRACK}" \
  uv run --no-sync --offline pytest --junitxml=.artifacts/reports/junit.xml
```

`devcontainer up` returns `0` only after `waitFor` hooks succeed (emitting `{"outcome":"success"}` JSON on stdout), and `devcontainer exec` relays the exact container command exit code (`0`–`5` for `pytest`) to the Coordinator.

---

## 3. Concurrent Task Sandboxing, Quotas, Network & Secrets (`R1-F10`)

### 3.1 Single-Worktree Bind Mount & `.git` Pointer Protection

Per `git-worktree(1)` ([Git Worktree Manual](https://git-scm.com/docs/git-worktree)), every linked worktree `.worktrees/<task_id>/<track>/` contains a `.git` **file** pointing back to the host repository's `$GIT_COMMON_DIR` (e.g., `gitdir: /repo/.git/worktrees/track-api`). If a container can write to that target, a compromised task can overwrite sibling track refs or plant executables in host `.git/hooks/` (triggering host RCE when the Coordinator runs `git commit`).

To preserve `IC-2` strict track isolation:

1. Mount **only** `.worktrees/<task_id>/<track>/` at `/workspace`.
2. Mask `/workspace/.git` with a read-only file-to-file bind mount (`--mount type=bind,source=/dev/null,target=/workspace/.git,readonly`) inside untrusted containers so `$GIT_COMMON_DIR` and `.git/hooks/` are unreachable. If macOS Docker Desktop VirtioFS rejects `source=/dev/null` with `Mounts denied` (because `/dev` is outside shared host directories), or for tools that `stat` for `S_ISREG`, bind-mount a `0444` empty regular sentinel file from a host-shared parent directory outside `${WT_DIR}` such as `.worktrees/.empty-git` (`source=$(pwd)/.worktrees/.empty-git,target=/workspace/.git,readonly`) so no backing sentinel file resides inside `/workspace`. Note that `--tmpfs` only masks a `.git/` directory in a full clone, whereas linked worktrees materialize `.git` as a regular file (`S_ISREG`), causing Linux `mount(2)` / `runc` to reject directory-backed `tmpfs` mounts with `-ENOTDIR`.
3. Keep all `git add`, `git commit`, and [`git rebase --update-refs`](https://git-scm.com/docs/git-rebase) operations on the host Coordinator (noting that `git-rebase(1)` skips any branch currently checked out in a linked worktree).
4. For tools that require read-only historical diff context (such as incremental mutation diffing), the host Coordinator generates a shallow read-only bundle or mounts `--mount type=bind,src=<repo>/.git/objects,dst=/git-ro/objects,readonly` alongside a sanitized diff file rather than exposing writable refs or hooks.

### 3.2 Prohibition of `/var/run/docker.sock` & Two-Stage Secret Injection

- **Zero `/var/run/docker.sock` Mount:** The Docker Unix socket (`0660 root:docker`) performs no per-API authorization ([Docker Engine Security](https://docs.docker.com/engine/security/)). Mounting `/var/run/docker.sock`—**even with `:ro`**—does not block HTTP `POST` requests to `dockerd`, allowing any container process to spawn `docker run --privileged -v /:/host` and gain full host root. Docker Desktop Enhanced Container Isolation ([ECI](https://docs.docker.com/enterprise/security/hardened-desktop/enhanced-container-isolation/)) blocks `docker.sock` mounts by default; our architecture forbids them unconditionally. Where nested builds are needed in Linux CI, use `Sysbox` rootless DinD (Section 3.4).
- **Stage 1 — Build-Time Secrets (BuildKit):** Never pass tokens via `ARG` or `ENV` (which bake secrets into `docker history` and image layers). Use `docker buildx build --target private-registry --secret id=pypi_token,src="${HOME}/.config/dev-ai/pypi.token" -t dev-ai-sandbox:pinned .` paired with `# syntax=docker/dockerfile:1.10` and `RUN --mount=type=secret,id=pypi_token,env=UV_INDEX_PRIVATE_PASSWORD,required=true` ([Docker BuildKit Secrets](https://docs.docker.com/build/building/secrets/), [Dockerfile Reference](https://docs.docker.com/reference/dockerfile/)). Setting `required=true` on the `private-registry` target aborts the build immediately if the secret is missing (while the default `devcontainer` target uses `required=false` so public-PyPI builds succeed out-of-the-box); note that changing a secret's content does not invalidate BuildKit's instruction cache key.
- **Stage 2 — Runtime Secrets (`tmpfs` `/run/secrets`):** Never pass long-lived secrets as `docker run -e KEY=...` (readable via `docker inspect`). Instead, mount an ephemeral `--tmpfs "/run/secrets:rw,noexec,nosuid,size=4m,mode=0700,uid=$(id -u),gid=$(id -g)"` (setting `uid`/`gid` so non-root `--user "$(id -u):$(id -g)"` owns `/run/secrets` instead of `root:root`), and populate `0400` secret files at startup via a one-shot stdin/FD entrypoint wrapper (for `docker run -i`, reading the payload into `/run/secrets/env`, sourcing/exporting, and unlinking `/run/secrets/env` prior to `exec "$@"`) or via `devcontainer exec -i` / `docker exec -i` before launching the target command ([Docker `container run` Reference](https://docs.docker.com/reference/cli/docker/container/run/)).

### 3.3 Hardened `docker run`, Loopback Ports & Two-Phase Network Isolation

Task execution splits networking across **two separate container lifecycles** sharing the same `.worktrees/<task_id>/<track>/` mount (because Docker forbids `docker network connect` on `--network=none` containers, and `--shm-size` and `-p` are creation-time-only flags):

- **Phase A (Untrusted Code, Unit Tests, Static & Mutation Gates — `--network=none`):** Zero external or LAN network interfaces exist; only loopback (`127.0.0.1`) is active ([Docker Networking](https://docs.docker.com/engine/network/)). Phase A runs to completion and tears down (`--rm` / `docker rm`) before Phase B starts.
- **Phase B (Fresh Container: Dependency Sync, MCP HTTP, Playwright Verification — `--internal` Bridge + L7 Egress Proxy):** `docker network create --driver bridge --internal <net>` strips the default external gateway route ([Docker Compose Networks](https://docs.docker.com/reference/compose-file/networks/)). Phase B spawns a **fresh** container attached to `internal_net` with creation-time flags `--shm-size=1gb`, `--init`, and `-p 127.0.0.1::3000`, mounting the same `.worktrees/<task_id>/<track>/` worktree. An L7 proxy sidecar (Squid via [`ubuntu/squid`](https://hub.docker.com/r/ubuntu/squid/tags) or Tinyproxy) attached to both `internal_net` and an external bridge permits `CONNECT` only to an explicit domain allowlist (`pypi.org`, `files.pythonhosted.org`, `registry.npmjs.org`, `github.com`), with `NO_PROXY=localhost,127.0.0.1,host.docker.internal` (matching `isolate.py:78-83`).
- **Concurrent Loopback Ephemeral Ports:** To allow `>= 2` tracks to verify live web UIs simultaneously without host port collisions, bind exclusively to loopback ephemeral ports via `-p 127.0.0.1::3000` (or `-P`) and resolve the assigned port dynamically with `docker port <cid> 3000/tcp` ([Docker `container run` Reference](https://docs.docker.com/reference/cli/docker/container/run/)).

#### Phase A: Hardened `docker run` Template (`--network=none`)

```bash
TASK_ID="task_20261205_a1b2c3"
TRACK="track-api"
WT_DIR="$(pwd)/.worktrees/${TASK_ID}/${TRACK}"

# Stream runtime secrets via stdin/FD 0 into tmpfs /run/secrets (mode 0400) prior to exec
docker run --rm -i --init \
  --name "swarm-${TASK_ID}-${TRACK}-phase-a" \
  --user "$(id -u):$(id -g)" \
  --cpus="2.0" \
  --memory="4g" \
  --memory-swap="4g" \
  --pids-limit=256 \
  --read-only \
  --cap-drop=ALL \
  --security-opt=no-new-privileges:true \
  --network=none \
  -e HOME=/tmp \
  -e UV_CACHE_DIR=/tmp/uv-cache \
  -e XDG_CACHE_HOME=/tmp/.cache \
  -e NODE_PATH=/opt/toolchain/node_modules \
  -e npm_config_cache=/tmp/.npm \
  -e npm_config_logs_dir=/tmp/npm-logs \
  -e UV_PROJECT_ENVIRONMENT=/opt/toolchain/.venv \
  --tmpfs /tmp:rw,noexec,nosuid,size=512m \
  --tmpfs "/run/secrets:rw,noexec,nosuid,size=4m,mode=0700,uid=$(id -u),gid=$(id -g)" \
  --mount "type=bind,source=${WT_DIR},target=/workspace" \
  --mount "type=bind,source=/dev/null,target=/workspace/.git,readonly" \
  --workdir /workspace \
  dev-ai-sandbox:pinned \
  /bin/sh -c '
    (umask 0177 && cat > /run/secrets/env)
    chmod 0400 /run/secrets/env
    set -a
    . /run/secrets/env
    set +a
    rm -f /run/secrets/env
    created_nm_link=0
    child_pid=""
    cleanup() {
      rc=$?
      trap - EXIT INT TERM
      if [ -n "${child_pid}" ]; then
        kill "${child_pid}" 2>/dev/null || true
        wait "${child_pid}" 2>/dev/null || true
      fi
      if [ "${created_nm_link}" -eq 1 ] && [ -L /workspace/node_modules ]; then
        rm -f /workspace/node_modules
      fi
      exit "$rc"
    }
    trap cleanup EXIT INT TERM
    if [ -d /workspace/node_modules ] && [ ! -L /workspace/node_modules ] && [ ! -e /workspace/node_modules/.package-lock.json ] && ! find /workspace/node_modules -mindepth 1 -maxdepth 1 ! -name .vite 2>/dev/null | grep -q .; then
      rm -rf /workspace/node_modules/.vite
      rmdir /workspace/node_modules 2>/dev/null || true
    fi
    if [ ! -e /workspace/node_modules ]; then
      ln -sfn /opt/toolchain/node_modules /workspace/node_modules
      created_nm_link=1
    fi
    uv run --no-sync --offline pytest -q --junitxml=.artifacts/reports/junit.xml &
    child_pid=$!
    wait "${child_pid}"
    rc=$?
    child_pid=""
    exit "$rc"
  ' < "${HOME}/.config/dev-ai/task-runtime.env"
```

**macOS UID (`501:20`) vs. Linux `dev` (`1000:1000`) & `--read-only` Cache Handling:** Passing `--user "$(id -u):$(id -g)"` on macOS (`501:20`) runs as an unmapped UID absent from the Linux container's `/etc/passwd` (defaulting `HOME=/`, which triggers `Permission denied` / `EROFS` under `--read-only` when `uv` or `npm` initializes caches). Setting `-e HOME=/tmp -e UV_CACHE_DIR=/tmp/uv-cache -e XDG_CACHE_HOME=/tmp/.cache -e npm_config_cache=/tmp/.npm` guarantees writable per-container cache paths on both macOS Docker Desktop/OrbStack (where VirtioFS maps host bind-mount ownership transparently) and Linux CI (where `--user "$(id -u):$(id -g)"` matches `dev` `1000:1000` or the runner UID so `.artifacts/` files are never root-owned). Setting `-e UV_PROJECT_ENVIRONMENT=/opt/toolchain/.venv` alongside `uv run --no-sync --offline` reuses the pre-baked image virtualenv in Phase A without attempting offline `.venv` creation. Because `NODE_PATH` only affects CommonJS `require()`, the wrapper removes any cache-only `/workspace/node_modules/.vite/` directory (lacking `.package-lock.json` and any other entries, leaving real `node_modules/` untouched), symlinks `/workspace/node_modules -> /opt/toolchain/node_modules` if absent, runs `uv run` in the background with `wait` so `SIGTERM` interrupts cleanly while preserving `$rc`, and removes only that container-created symlink in an `EXIT`/`INT`/`TERM` trap (with `node_modules/` in `.gitignore` as a safeguard so no dangling symlink leaks into host commits; repos with a different `package-lock.json` can instead run `npm_config_cache=/opt/npm-cache npm ci --offline --ignore-scripts`). *(For `devcontainer` workflows, `devcontainer exec -i` similarly streams secrets into `/run/secrets` before launching tests. For compiled runners or V8/JIT tools writing executable code to `/tmp`, omit `noexec` on `/tmp` or redirect `TMPDIR=/workspace/.tmp` and scrub `.tmp` before host commit. Resource constraint semantics follow [Docker Resource Constraints](https://docs.docker.com/engine/containers/resource_constraints/).)*

#### Phase B: Allowlisted Egress Proxy & Hardened `compose.yaml`

**Compose `pids_limit` Pitfall:** In modern Docker Compose (`v2.32.4` verified locally), combining legacy top-level `pids_limit` with `deploy.resources.limits.pids` triggers a schema validation conflict ([Docker Compose Deploy Reference](https://docs.docker.com/reference/compose-file/deploy/)). Always declare `deploy.resources.limits.{cpus, memory, pids}` consistently:

```yaml
services:
  egress-proxy:
    image: ubuntu/squid:6.6-24.04_edge
    init: true
    read_only: true
    cap_drop: ["ALL"]
    security_opt: ["no-new-privileges:true"]
    tmpfs:
      - /var/spool/squid:rw,noexec,nosuid,size=64m
      - /var/log/squid:rw,noexec,nosuid,size=64m
      - /run:rw,noexec,nosuid,size=8m
    volumes:
      - ./config/squid-allowlist.conf:/etc/squid/squid.conf:ro
    networks:
      internal_net:
        ipv4_address: 172.28.0.254
      external_net: {}

  task-runner:
    image: dev-ai-sandbox:pinned
    user: "${HOST_UID:-1000}:${HOST_GID:-1000}"
    init: true
    read_only: true
    cap_drop: ["ALL"]
    security_opt: ["no-new-privileges:true"]
    shm_size: "1gb"
    deploy:
      resources:
        limits:
          cpus: "2.0"
          memory: 4g
          pids: 256
    ports:
      - "127.0.0.1::3000"
    tmpfs:
      - /tmp:rw,nosuid,size=512m
    volumes:
      - "${WT_DIR:?WT_DIR must be set}:/workspace"
      - "/dev/null:/workspace/.git:ro"
    environment:
      HOME: "/tmp"
      UV_PROJECT_ENVIRONMENT: "/opt/toolchain/.venv"
      UV_CACHE_DIR: "/tmp/uv-cache"
      XDG_CACHE_HOME: "/tmp/.cache"
      NODE_PATH: "/opt/toolchain/node_modules"
      npm_config_cache: "/tmp/.npm"
      npm_config_logs_dir: "/tmp/npm-logs"
      HTTP_PROXY: "http://172.28.0.254:3128"
      HTTPS_PROXY: "http://172.28.0.254:3128"
      NO_PROXY: "localhost,127.0.0.1,host.docker.internal"
    entrypoint:
      - /bin/sh
      - -c
      - |
        created_nm_link=0
        child_pid=""
        cleanup() {
          rc=$$?
          trap - EXIT INT TERM
          if [ -n "$${child_pid}" ]; then
            kill "$${child_pid}" 2>/dev/null || true
            wait "$${child_pid}" 2>/dev/null || true
          fi
          if [ "$${created_nm_link}" -eq 1 ] && [ -L /workspace/node_modules ]; then
            rm -f /workspace/node_modules
          fi
          exit "$$rc"
        }
        trap cleanup EXIT INT TERM
        if [ -d /workspace/node_modules ] && [ ! -L /workspace/node_modules ] && [ ! -e /workspace/node_modules/.package-lock.json ] && ! find /workspace/node_modules -mindepth 1 -maxdepth 1 ! -name .vite 2>/dev/null | grep -q .; then
          rm -rf /workspace/node_modules/.vite
          rmdir /workspace/node_modules 2>/dev/null || true
        fi
        if [ ! -e /workspace/node_modules ]; then
          ln -sfn /opt/toolchain/node_modules /workspace/node_modules
          created_nm_link=1
        fi
        if [ "$$#" -gt 0 ]; then
          "$$@"
        else
          sleep infinity &
          child_pid=$$!
          wait "$${child_pid}"
        fi
      - _
    networks:
      - internal_net

networks:
  internal_net:
    driver: bridge
    internal: true
    ipam:
      config:
        - subnet: 172.28.0.0/16
  external_net:
    driver: bridge
```

*(As an alternative to mounting `/var/log/squid` `tmpfs`, configure `access_log none` and `cache_log /dev/stderr` in `squid-allowlist.conf` so Squid never writes log files under `read_only: true`. Lightweight alternative: `Tinyproxy` configured with `FilterDefaultDeny Yes` and a domain regex allowlist file. When using `--internal`, internal DNS isolation prevents raw DNS tunneling out of `task-runner`. `user: "${HOST_UID:-1000}:${HOST_GID:-1000}"` defaults to `1000:1000` (`dev`) and accepts host `HOST_UID`/`HOST_GID` overrides on non-`1000` Linux CI runners, while `task-runner`'s `entrypoint` clears any cache-only `/workspace/node_modules/.vite/` directory, links `/workspace/node_modules -> /opt/toolchain/node_modules` if absent, runs idle `sleep infinity` in the background with `wait` so `SIGTERM` (`docker compose down`) kills `child_pid` cleanly, and removes container-created symlinks on `EXIT`/`INT`/`TERM`.)*

### 3.4 Tiered Runtime Matrix (macOS Local vs. Linux CI/Cloud)

| Tier / OS | Runtime / Engine | Isolation Mechanism | Mount & Resource Behavior | Key Operational Caveats |
|---|---|---|---|---|
| **macOS Local (Baseline)** | **Docker Desktop `27.5.1`** (`desktop-linux`, verified installed locally) | Shared Linux VM + namespaces, seccomp, AppArmor/cgroups, optional [ECI](https://docs.docker.com/enterprise/security/hardened-desktop/enhanced-container-isolation/) | VirtioFS bind mounts; supports full Compose `--internal` proxy stacks | Daemon must be started; Coordinator & `swarm spawn` must run outside Seatbelt (`spawn.py:216` exit `4`) |
| **macOS Local (Low-Overhead)** | [**OrbStack**](https://orbstack.dev/docs) | Single optimized shared Linux VM (Rust/Swift) | Dynamic memory ballooning, ~2s startup, fast VirtioFS bind mounts, Rosetta `amd64`, `.orb.local` DNS | Drop-in `DOCKER_HOST` / `docker compose` replacement; ideal daily macOS upgrade |
| **macOS Local (VM-per-Container)** | [**`apple/container`**](https://github.com/apple/container) (`Virtualization.framework`) | **Dedicated micro-VM per OCI container** over `vmnet` | Apple Silicon (`arm64`) + macOS `>= 26` (host verified `27.2.1 arm64`); supports `--read-only`, `--tmpfs`, `--shm-size`, `--cpus`, `--memory` | Default builder VM is **`2 CPUs / 2 GiB RAM`** (OOMs Chromium/Python builds unless raised via `container builder start --cpus 8 --memory 16g`); runtime defaults `4 CPUs / 1 GiB`; **no native `docker compose`**, so multi-container egress proxy topologies fall back to Docker Desktop / OrbStack |
| **Linux CI (Nested DinD / Testcontainers)** | [**Sysbox**](https://github.com/nestybox/sysbox) (`--runtime=sysbox-runc`) | Unprivileged rootless system container (user namespaces + `procfs`/`sysfs` emulation + syscall trapping) | Near-native cgroup performance; safely runs inner `dockerd` / `systemd` / KinD without `--privileged` | Requires Linux kernel **`>= 5.12` idmapped mounts** or `shiftfs` (otherwise host bind mounts appear as `nobody:nogroup`); `mknod`, `binfmt_misc`, and nested `unshare -U` fail with `EPERM` |
| **Linux CI / Cloud (Untrusted Multi-Tenant)** | [**Kata Containers**](https://katacontainers.io/) (`io.containerd.kata.v2`) + Cloud Hypervisor / QEMU vs. [**Firecracker**](https://firecracker-microvm.github.io/) ([repo](https://github.com/firecracker-microvm/firecracker)) | Hardware KVM micro-VM + dedicated guest kernel per pod/container | **Cloud Hypervisor / QEMU** support `virtio-fs` (`virtiofsd`) for `.worktrees/` bind mounts. **Firecracker** (`kata-fc`) boots in `<= 125 ms` with `< 5 MiB` VMM RAM overhead | **Critical `IC-2` distinction:** Firecracker lacks `virtio-fs` and device hotplug, requiring `devicemapper` block snapshotters ([Kata Design Docs](https://github.com/kata-containers/kata-containers/tree/main/docs/design)); therefore, direct `.worktrees/` bind mounts under Kata **must** select Cloud Hypervisor or QEMU (`virtio-fs`), reserving Firecracker for block-synced/ephemeral CI jobs |

### 3.5 Diagram 2: Per-Task Container Isolation & Two-Phase Network Lifecycle

```mermaid
stateDiagram-v2
    [*] --> WorktreeReady : "Host creates .worktrees/task_id/track"
    WorktreeReady --> ImageBuilt : "BuildKit --mount=type=secret (no layer leak)"
    ImageBuilt --> UntrustedTest : "Phase A container --network=none --read-only --pids-limit=256"
    UntrustedTest --> FailedGate : "Unit, static, or mutation gate fails"
    UntrustedTest --> PhaseATeardown : "Phase A gates pass -> exit container & docker rm"
    PhaseATeardown --> InternalProxyVerify : "Spawn fresh Phase B container on internal_net"
    InternalProxyVerify --> VisualCapture : "Creation-time --shm-size=1gb, --init, -p 127.0.0.1 ephemeral port 3000"
    VisualCapture --> FailedGate : "Visual diff or > 20 MiB artifact error"
    VisualCapture --> HostCommit : "Host Coordinator commits and emits IC-1 event"
    FailedGate --> Cleanup : "Emit diagnostic .log/.diff and verdict CHANGES_NEEDED"
    HostCommit --> Cleanup : "docker rm / micro-VM teardown and worktree unlock"
    Cleanup --> [*]
```

---

## 4. Enforced Red-Green-Refactor TDD, Static Analysis & Mutation Gates (`R1-F11`)

Every track worker and verifier enforces a machine-checked four-stage quality pipeline inside the isolated sandbox before the host Coordinator allows a Git commit or PR promotion.

### 4.1 Programmatic Red-Phase Enforcement (`pytest` & `vitest`)

A naive check like `pytest || true` or `exit_code != 0` creates a dangerous loophole: broken imports, syntax errors, or empty test suites pass as "Red" failures. Per [Pytest Exit Codes](https://docs.pytest.org/en/stable/reference/exit-codes.html) and [Pytest Output / JUnit XML](https://docs.pytest.org/en/stable/how-to/output.html), `pytest` defines six exit codes: `0` (all passed), `1` (tests failed), `2` (interrupted), `3` (internal error), `4` (usage error), and `5` (no tests collected).

The Red-phase runner **must** enforce:
1. **Python (`pytest`):** Execute `uv run --no-sync --offline pytest --junitxml=.artifacts/reports/red-junit.xml`. Accept **only** `exit_code == 1` **and** parse `red-junit.xml` (handling missing or malformed XML cleanly with exit `2`) to confirm `tests > 0`, `failures > 0`, and `errors == 0`. Exit codes `0`, `2`, `3`, `4`, or `5` abort the gate immediately.
2. **TypeScript / JavaScript (`vitest`):** Per [Vitest CLI](https://vitest.dev/guide/cli.html) and [Vitest Reporters](https://vitest.dev/guide/reporters.html), bare `vitest` defaults to interactive watch mode and hangs indefinitely inside containers. Always invoke `vitest run --reporter=json --outputFile=.artifacts/reports/red-vitest.json` directly on `PATH` (`/opt/toolchain/node_modules/.bin/vitest`, avoiding `npx` which ignores `PATH` and fails `ENOTCACHED` under `--network=none`) with `/workspace/node_modules` resolving `/opt/toolchain/node_modules` (via the container-startup symlink + `EXIT` trap cleanup or `npm_config_cache=/opt/npm-cache npm ci --offline --ignore-scripts` when `package-lock.json` differs, because `NODE_PATH` only affects CommonJS `require()` and is ignored by ESM imports inside Vitest tests) and **omit `--passWithNoTests`**. Verify `rc === 1`, `numTotalTests > 0`, `numFailedTests > 0`, `numFailedTestSuites > 0`, and `testResults.every(s => s.assertionResults.length > 0)` (rejecting import/syntax load crashes where `numTotalTests === 0`).
3. **Red-to-Green Test Hash Lock (`.artifacts/reports/red-pytest-manifest.sha256` & `.artifacts/reports/red-vitest-manifest.sha256`):** At Red pass, `verify_red_gate.py` collects Python test files across `tests/`, `src/`, and repo root (`test_*.py` / `*_test.py`) into `.artifacts/reports/red-pytest-manifest.sha256` (failing with exit `2` if zero test files exist), and `verify_vitest_red_gate.mjs` recursively collects `*.test.*` / `*.spec.*` files across both `tests/` and `src/` into `.artifacts/reports/red-vitest-manifest.sha256`. Before Green pass succeeds, the runner verifies the matching manifest so an agent cannot game Red-Green-Refactor by deleting or weakening failing Red assertions (`assert True is False` -> `assert True`). Any Refactor-phase additions must append new test files or receive explicit verifier approval.

```python
# scripts/verify_red_gate.py — Executed by Host/Sandbox Gate Wrapper
import hashlib
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

junit_path = Path(".artifacts/reports/red-junit.xml")
junit_path.parent.mkdir(parents=True, exist_ok=True)
junit_path.unlink(missing_ok=True)

proc = subprocess.run(
    ["uv", "run", "--no-sync", "--offline", "pytest", f"--junitxml={junit_path}"],
    check=False,
)
if proc.returncode != 1:
    sys.stderr.write(f"RED GATE REJECTED: expected pytest exit code 1, got {proc.returncode}\n")
    sys.exit(2)

if not junit_path.exists():
    sys.stderr.write(f"RED GATE REJECTED: missing JUnit XML at {junit_path} (early conftest/plugin abort)\n")
    sys.exit(2)

try:
    root = ET.parse(junit_path).getroot()
except ET.ParseError as exc:
    sys.stderr.write(f"RED GATE REJECTED: malformed JUnit XML ({exc})\n")
    sys.exit(2)

suites = root.findall("testsuite") if root.tag == "testsuites" else [root]
tests = sum(int(s.attrib.get("tests", 0)) for s in suites)
failures = sum(int(s.attrib.get("failures", 0)) for s in suites)
errors = sum(int(s.attrib.get("errors", 0)) for s in suites)

if tests == 0 or failures == 0 or errors > 0:
    sys.stderr.write(
        f"RED GATE REJECTED: invalid JUnit counts (tests={tests}, failures={failures}, errors={errors})\n"
    )
    sys.exit(2)

SKIP_DIRS = {".git", ".artifacts", ".venv", "mutants", "__pycache__", "node_modules"}
test_files_set: set[Path] = set()
if Path("tests").is_dir():
    for p in Path("tests").rglob("*.py"):
        if p.is_file() and not any(part in SKIP_DIRS for part in p.parts):
            test_files_set.add(p)
for search_root in (Path("src"), Path(".")):
    if not search_root.is_dir():
        continue
    for p in search_root.rglob("*.py"):
        if not p.is_file() or any(part in SKIP_DIRS for part in p.parts):
            continue
        if p.name.startswith("test_") or p.name.endswith("_test.py"):
            test_files_set.add(p)

test_files = sorted(test_files_set)
if not test_files:
    sys.stderr.write("RED GATE REJECTED: no Python test files found under tests/, src/, or root\n")
    sys.exit(2)

manifest_path = Path(".artifacts/reports/red-pytest-manifest.sha256")
manifest_path.parent.mkdir(parents=True, exist_ok=True)
manifest_lines = [
    f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.as_posix()}"
    for p in test_files
]
manifest_path.write_text("\n".join(manifest_lines) + "\n", encoding="utf-8")
print(f"RED GATE PASS: {failures}/{tests} failing tests verified; locked {len(test_files)} test file(s).")
```

```javascript
// scripts/verify_vitest_red_gate.mjs — Vitest Red-Phase Gate + Hash Lock
import { spawnSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

const reportPath = path.resolve('.artifacts/reports/red-vitest.json');
fs.mkdirSync(path.dirname(reportPath), { recursive: true });
fs.rmSync(reportPath, { force: true });

const res = spawnSync(
  'vitest',
  ['run', '--reporter=json', `--outputFile=${reportPath}`],
  { stdio: 'inherit' },
);
const rc = res.status ?? 2;
if (rc !== 1) {
  console.error(`RED GATE REJECTED: expected vitest exit code 1, got ${rc}`);
  process.exit(2);
}

if (!fs.existsSync(reportPath)) {
  console.error(`RED GATE REJECTED: missing Vitest JSON report at ${reportPath}`);
  process.exit(2);
}

let report;
try {
  report = JSON.parse(fs.readFileSync(reportPath, 'utf8'));
} catch (err) {
  console.error(`RED GATE REJECTED: malformed Vitest JSON report (${err.message})`);
  process.exit(2);
}

const suitesOk =
  Array.isArray(report.testResults) &&
  report.testResults.length > 0 &&
  report.testResults.every((s) => Array.isArray(s.assertionResults) && s.assertionResults.length > 0);

if (!(report.numTotalTests > 0 && report.numFailedTests > 0 && report.numFailedTestSuites > 0 && suitesOk)) {
  console.error(
    `RED GATE REJECTED: invalid Vitest counts (total=${report.numTotalTests}, failed=${report.numFailedTests}, failedSuites=${report.numFailedTestSuites}, suitesOk=${suitesOk})`,
  );
  process.exit(2);
}

const SKIP_DIRS = new Set(['node_modules', '.artifacts', '.git']);
const collectTests = (dir) =>
  fs.existsSync(dir)
    ? fs.readdirSync(dir, { withFileTypes: true }).flatMap((ent) => {
        if (SKIP_DIRS.has(ent.name)) return [];
        const full = path.join(dir, ent.name);
        if (ent.isDirectory()) return collectTests(full);
        return /\.(?:test|spec)\.[cm]?[jt]sx?$/.test(ent.name) ? [full] : [];
      })
    : [];

const files = Array.from(
  new Set(['tests', 'src'].flatMap((root) => collectTests(path.resolve(root)))),
).sort();
if (files.length === 0) {
  console.error('RED GATE REJECTED: no test files found under tests/ or src/');
  process.exit(2);
}

const manifestPath = path.resolve('.artifacts/reports/red-vitest-manifest.sha256');
fs.mkdirSync(path.dirname(manifestPath), { recursive: true });
const lines = files.map((f) => {
  const hash = crypto.createHash('sha256').update(fs.readFileSync(f)).digest('hex');
  return `${hash}  ${path.relative(process.cwd(), f).replace(/\\/g, '/')}`;
});
fs.writeFileSync(manifestPath, `${lines.join('\n')}\n`);
console.log(`RED GATE PASS: ${report.numFailedTests}/${report.numTotalTests} failing assertions; locked ${files.length} test file(s).`);
```

```bash
# Green-Phase Pre-Check: verify Red-phase test assertions were not deleted or weakened
sha256sum -c .artifacts/reports/red-pytest-manifest.sha256
sha256sum -c .artifacts/reports/red-vitest-manifest.sha256
```

### 4.2 Green, Refactor & Static Analysis Gates

Once Red evidence is recorded, the worker writes minimal code to reach Green (`pytest` exit `0`, `vitest run` exit `0`), refactors cleanly, and runs non-mutating static gates (`--network=none`):

| Language | Tool & Command | Exit Code Semantics | Reference |
|---|---|---|---|
| **Python Lint** | `uv run --no-sync --offline ruff check .` | `0` clean, `1` lint violations, `2` invalid config/internal error (`--exit-non-zero-on-fix` if autofix enabled) | [Astral Ruff Linter](https://docs.astral.sh/ruff/linter/) |
| **Python Format** | `uv run --no-sync --offline ruff format --check .` | `0` formatted, `1` formatting drift (without mutating files), `2` abnormal error | [Astral Ruff Formatter](https://docs.astral.sh/ruff/formatter/) |
| **Python Types** | `uv run --no-sync --offline mypy --strict src/` | `0` clean (`Success: no issues found`), `1` type errors, `2` malformed config / fatal syntax error | [Mypy CLI & Exit Codes](https://mypy.readthedocs.io/en/stable/command_line.html) |
| **JS/TS Lint** | `eslint . --max-warnings 0 --exit-on-fatal-error` | `0` clean with zero warnings, `1` errors or warnings `> 0`, `2` fatal config/parse error | [ESLint CLI](https://eslint.org/docs/latest/use/command-line-interface) |
| **TypeScript Types** | `tsc --noEmit` | `0` clean, `1` type errors, `2` invalid CLI args/config | [TypeScript Compiler Options](https://www.typescriptlang.org/docs/handbook/compiler-options.html) |

*(Note: Both ESLint v9 ESM flat configs such as `eslint.config.mjs` importing `@eslint/js` and `tsc --noEmit` resolving `'vitest'`, `'@playwright/test'`, and `@types/node` (`node:fs`, `node:path` in `tests/e2e/capture_helper.ts`) ignore `NODE_PATH`; they depend on `/workspace/node_modules` resolving `/opt/toolchain/node_modules` (which includes `@types/node` alongside `@mermaid-js/mermaid-cli@12.2.0`, `vitest`, `eslint`, `tsc`, `stryker`, and `playwright`) via the container-ephemeral symlink or offline `npm ci --ignore-scripts`.)*

### 4.3 Mutation Testing Gates (`mutmut` 3.x & StrykerJS)

High line coverage does not guarantee assertion strength. Mutation gates inject faults (inverted conditions, boundary shifts, deleted returns) and verify that the test suite kills them.

#### Python: `mutmut` 3.x (`pyproject.toml` + Mandatory Exit-Code Wrapper)

Per [Mutmut Documentation](https://mutmut.readthedocs.io/en/latest/) and [PyPI `mutmut`](https://pypi.org/project/mutmut/):
- **3.x Schema Rule:** `[tool.mutmut]` keys such as `paths_to_mutate` (or `source_paths` in `mutmut 3.10+`, which deprecates `paths_to_mutate`), `do_not_mutate`, `also_copy`, and `pytest_add_cli_args` must be **TOML arrays (`[...]`)**, not v2 scalar strings.
- **`MUTANT_UNDER_TEST` Env Pitfall:** Mutmut 3.x injects `__mutmut_` trampolines controlled via `MUTANT_UNDER_TEST`. Unit tests that run `unittest.mock.patch.dict(os.environ, {}, clear=True)` erase `MUTANT_UNDER_TEST` and cause spurious mutant failures; test fixtures must preserve `MUTANT_UNDER_TEST` when clearing environment dictionaries.
- **Critical CI Behavior & Worktree Hygiene:** `mutmut run` exits **`0` even when mutants survive** (it only exits non-zero if the baseline unmutated test suite fails), and `mutmut results` **omits `killed` mutants by default** unless `--all true` is passed. Furthermore, `mutmut 3.x`'s `mutmut show <mutant_name>` expects an individual mutant key (calling `mutmut show all` raises `FileNotFoundError`), so CI must iterate over surviving/non-killed mutant names parsed from `mutmut results --all true`. Therefore, CI **must** run `mutmut results --all true`, fail immediately on any `not checked`, `segfault`, or `suspicious` mutants (`> 0`), include `no tests` and `timeout` alongside `survived` in `TOTAL`, and remove `mutants/` via an `EXIT` `trap` (`trap 'rm -rf mutants/' EXIT`) or add `mutants/` to `.gitignore` before host `git commit` so mutated source copies in `/workspace/mutants/` never pollute the PR diff even on failure exits. Use `# pragma: no mutate` sparingly for proven equivalent mutants.

```toml
# pyproject.toml (Python TDD, Static & Mutmut 3.x Configuration)
[tool.pytest.ini_options]
testpaths = ["tests"]
addopts = "-ra --strict-markers"

[tool.ruff]
line-length = 100
target-version = "py313"

[tool.mypy]
python_version = "3.13"
strict = true

[tool.mutmut]
# mutmut 3.0–3.9 uses paths_to_mutate; mutmut 3.10+ prefers source_paths = ["src/app"]
paths_to_mutate = ["src/app"]
do_not_mutate = ["*__tests.py"]
also_copy = ["tests/", "conftest.py"]
process_isolation = "fork"
mutate_only_covered_lines = true
pytest_add_cli_args = ["-q"]
```

```bash
# scripts/verify_mutmut_gate.sh — Enforces >= 80% mutation kill score (mutmut 3.x)
set -euo pipefail
trap 'rm -rf mutants/' EXIT
MIN_SCORE="${MUTMUT_MIN_SCORE:-80}"

uv run --no-sync --offline mutmut run
RESULTS=$(uv run --no-sync --offline mutmut results --all true)
echo "${RESULTS}"

KILLED=$(printf '%s\n' "${RESULTS}" | grep -cE ':\s*killed\b' || true)
SURVIVED=$(printf '%s\n' "${RESULTS}" | grep -cE ':\s*survived\b' || true)
NO_TESTS=$(printf '%s\n' "${RESULTS}" | grep -cE ':\s*no tests\b' || true)
TIMEOUT=$(printf '%s\n' "${RESULTS}" | grep -cE ':\s*timeout\b' || true)
NOT_CHECKED=$(printf '%s\n' "${RESULTS}" | grep -cE ':\s*not checked\b' || true)
SEGFAULT=$(printf '%s\n' "${RESULTS}" | grep -cE ':\s*segfault\b' || true)
SUSPICIOUS=$(printf '%s\n' "${RESULTS}" | grep -cE ':\s*suspicious\b' || true)

if [ "${NOT_CHECKED}" -gt 0 ] || [ "${SEGFAULT}" -gt 0 ] || [ "${SUSPICIOUS}" -gt 0 ]; then
  echo "MUTATION GATE FAIL: incomplete/abnormal mutants (not_checked=${NOT_CHECKED}, segfault=${SEGFAULT}, suspicious=${SUSPICIOUS})" >&2
  exit 1
fi

TOTAL=$((KILLED + SURVIVED + NO_TESTS + TIMEOUT))
if [ "${TOTAL}" -eq 0 ]; then
  echo "MUTATION GATE FAIL: 0 scored mutants (check paths_to_mutate/source_paths/coverage)" >&2
  exit 1
fi

SCORE=$((100 * KILLED / TOTAL))
echo "Mutation score: ${SCORE}% (${KILLED}/${TOTAL}; survived=${SURVIVED}, no_tests=${NO_TESTS}, timeout=${TIMEOUT}, minimum=${MIN_SCORE}%)"
if [ "${SCORE}" -lt "${MIN_SCORE}" ]; then
  awk -F: '/:[[:space:]]*(survived|no tests|timeout)([[:space:]]|$)/ {gsub(/^[[:space:]]+|[[:space:]]+$/, "", $1); print $1; if (++n >= 10) exit}' <<< "${RESULTS}" \
    | while IFS= read -r m; do
        uv run --no-sync --offline mutmut show "$m" || true
      done
  exit 1
fi
```

#### JS/TS: StrykerJS (`stryker.config.mjs` + Incremental Caching)

Per [Stryker Configuration](https://stryker-mutator.io/docs/stryker-js/configuration/), [Incremental Mode](https://stryker-mutator.io/docs/stryker-js/incremental/), and [Vitest Runner](https://stryker-mutator.io/docs/stryker-js/vitest-runner/):
- Unlike `mutmut`, Stryker natively exits **`1`** whenever the overall mutation score falls below `thresholds.break`.
- **Two Critical Caveats:** (1) Even with `incremental: true`, `thresholds.break` evaluates the *global* report score across `incrementalFile`, and (2) upgrading Vitest major versions or non-deterministic parallel test names can desync `killedBy`/`coveredBy` keys inside `.artifacts/reports/stryker-incremental.json`, artificially depressing the score. Purge `.artifacts/reports/stryker-incremental.json` automatically whenever `package-lock.json` changes `vitest` or `@stryker-mutator/*` versions.

```javascript
// stryker.config.mjs
// @ts-check
/** @type {import('@stryker-mutator/api/core').PartialStrykerOptions} */
const config = {
  testRunner: 'vitest',
  coverageAnalysis: 'perTest',
  mutate: ['src/**/*.ts', '!src/**/*.test.ts', '!src/**/*.spec.ts'],
  reporters: ['clear-text', 'progress', 'html', 'json'],
  incremental: true,
  incrementalFile: '.artifacts/reports/stryker-incremental.json',
  thresholds: {
    high: 85,
    low: 70,
    break: 60,
  },
};
export default config;
```

### 4.4 Diagram 3: Enforced TDD Red-Green-Refactor, Static, Mutation & Visual Gate Pipeline

```mermaid
flowchart TD
    SpecContract["Spec & Executable Contract (OpenAPI, Gherkin, tasks.md)"] --> RedPhase["1. Red Phase (Write Failing Tests First)"]
    RedPhase --> RedCheck{"pytest exit == 1 & errors == 0 OR vitest failed > 0?"}
    RedCheck -->|"No (exit 0/2/3/4/5 or watch hang)"| RedAbort["Reject Gate: Fix Test Harness or Assertions"]
    RedAbort --> RedPhase
    RedCheck -->|"Yes (Red Evidence Recorded)"| GreenPhase["2. Green Phase (Minimal Implementation in Sandbox)"]
    GreenPhase --> GreenCheck{"All Unit & Contract Tests Pass?"}
    GreenCheck -->|"No"| GreenPhase
    GreenCheck -->|"Yes"| RefactorStatic["3. Refactor & Static Gates (ruff, mypy --strict, eslint, tsc --noEmit)"]
    RefactorStatic --> StaticCheck{"Zero Lint, Format & Type Errors?"}
    StaticCheck -->|"No"| RefactorStatic
    StaticCheck -->|"Yes"| MutationGate["4. Mutation Gate (mutmut results wrapper / Stryker break: 60)"]
    MutationGate --> MutationCheck{"Kill Score >= Threshold?"}
    MutationCheck -->|"No (Survivors > Cap)"| GreenPhase
    MutationCheck -->|"Yes"| VisualGate["5. Visual Gate (Playwright --shm-size=1gb, Xvfb, freeze/agg <= 20 MiB)"]
    VisualGate --> VisualCheck{"toHaveScreenshot Pass & Size <= 20 MiB?"}
    VisualCheck -->|"No"| GreenPhase
    VisualCheck -->|"Yes"| HostVerdict["6. Host Coordinator Verdict PASS + Discord attachment:// Upload"]
```

---

## 5. Headless UI & Terminal Verification + Visual Proof (`R1-F12`, `IC-2`, `IC-4`)

### 5.1 Containerized Playwright Chromium (`--shm-size=1gb` & `--init`)

Per [Playwright Docker Docs](https://playwright.dev/docs/docker), default Docker containers allocate only `64 MiB` to `/dev/shm`, causing Chromium renderer tabs to crash with `SIGSEGV` (exit `135`/`11` / "Aw, Snap!"). While Playwright documents `--ipc=host` as one workaround, **sharing `--ipc=host` across concurrent task containers breaks IPC namespace isolation** and risks cross-task shared-memory snooping.

Therefore, every concurrent UI verification container **must** use:
- **`--shm-size=1gb`** per container (preserving strict IPC namespace isolation) plus Chromium launch arg `--disable-dev-shm-usage` as a belt-and-suspenders fallback.
- **`--init`** (tini PID 1) so terminated Chromium renderer subprocesses are reaped cleanly instead of accumulating as zombies.
- **Image Pinning:** `mcr.microsoft.com/playwright:v1.64.1-noble` (or the pinned `Dockerfile` in Section 2.3).
- **`root` vs. `--user pwuser` Tradeoff:** Running Chromium as `root` disables Chromium's internal userns sandbox (requiring `--no-sandbox`), whereas `--user pwuser` (or `--user 1000:1000`) preserves Chromium's sandbox when the container's seccomp profile permits `clone(CLONE_NEWUSER)`. Under hardened `--cap-drop=ALL --security-opt=no-new-privileges:true`, verify whether the host seccomp profile allows userns inside the container; if restricted (e.g., default Docker Desktop seccomp without custom profile), run as non-root `dev`/`pwuser` with `--no-sandbox` inside the outer container/micro-VM boundary rather than granting outer container capabilities.

### 5.2 Deterministic Screenshots, `16,384 px` Ceiling & Linux-Only Snapshot Baselines

Per [Playwright Screenshots](https://playwright.dev/docs/screenshots) and [Visual Comparisons (`toHaveScreenshot`)](https://playwright.dev/docs/test-snapshots):

- **Cross-OS Font Drift Rule:** Generating `toHaveScreenshot()` baselines on macOS (`*-darwin.png`) and verifying in a Linux container (`*-linux.png`) always fails due to platform suffix mismatches and macOS CoreText vs. Linux FreeType/Skia subpixel font hinting. Both `playwright test --update-snapshots` (invoked directly on `PATH` inside the container with `/workspace/node_modules` resolving `/opt/toolchain/node_modules`, since ESM configs and `tsc --noEmit` over `playwright.config.ts` / `capture_helper.ts` ignore `NODE_PATH` when resolving `'@playwright/test'`, while keeping `NODE_PATH=/opt/toolchain/node_modules` for CJS plugins) and CI verification runs **must** execute inside the pinned Linux container.
- **`16,384 px` Height/Width Ceiling Guard:** Calling `page.screenshot({ fullPage: true })` on unbounded log streams or infinite-scroll views (`scrollHeight * devicePixelRatio > 16,384px` or `scrollWidth * devicePixelRatio > 16,384px`) hits Chromium's GPU/software compositor texture ceiling (`SEGV_MAPERR` or container OOM). Every capture helper must measure `Math.max(document.documentElement.scrollHeight, document.body?.scrollHeight ?? 0)` (and `scrollWidth`) multiplied by `window.devicePixelRatio` first: if within `16384`, capture `fullPage: true` and assert `toHaveScreenshot(..., { fullPage: true })`; otherwise call `await page.setViewportSize({ width: 1280, height: 8000 })` before passing `clip: { x: 0, y: 0, width: 1280, height: 8000 }` (because Playwright bounds `clip` to the active viewport) or use targeted `locator.screenshot()`.

```typescript
// playwright.config.ts
import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './tests/e2e',
  outputDir: '.artifacts/playwright-results',
  use: {
    viewport: { width: 1280, height: 800 },
    screenshot: { mode: 'only-on-failure', fullPage: true },
  },
  expect: {
    toHaveScreenshot: {
      animations: 'disabled',
      threshold: 0.2,
      maxDiffPixelRatio: 0.01,
    },
  },
});
```

```typescript
// tests/e2e/capture_helper.ts
import { expect, type Page } from '@playwright/test';
import fs from 'node:fs';
import path from 'node:path';

const MAX_DISCORD_BYTES = 20 * 1024 * 1024; // 20 MiB (IC-2 / IC-4)
const MAX_CHROMIUM_HEIGHT = 16384;
const SCREENSHOT_ROOT = path.resolve('.artifacts/screenshots');

export async function captureProof(page: Page, stepName: string): Promise<string> {
  const outPath = path.resolve(SCREENSHOT_ROOT, `${stepName}.png`);
  if (!outPath.startsWith(`${SCREENSHOT_ROOT}${path.sep}`)) {
    throw new Error(`Invalid stepName path traversal: ${stepName}`);
  }
  fs.mkdirSync(path.dirname(outPath), { recursive: true });

  const dims = await page.evaluate(() => ({
    scrollHeight: Math.max(document.documentElement.scrollHeight, document.body?.scrollHeight ?? 0),
    scrollWidth: Math.max(document.documentElement.scrollWidth, document.body?.scrollWidth ?? 0),
    dpr: window.devicePixelRatio || 1,
  }));
  const oversized =
    dims.scrollHeight * dims.dpr > MAX_CHROMIUM_HEIGHT ||
    dims.scrollWidth * dims.dpr > MAX_CHROMIUM_HEIGHT;

  const prevViewport = oversized ? (page.viewportSize() ?? { width: 1280, height: 800 }) : null;
  if (oversized) {
    await page.setViewportSize({ width: 1280, height: 8000 });
  }
  try {
    if (!oversized) {
      await page.screenshot({ path: outPath, fullPage: true, animations: 'disabled' });
    } else {
      await page.screenshot({
        path: outPath,
        clip: { x: 0, y: 0, width: 1280, height: 8000 },
        animations: 'disabled',
      });
    }

    const bytes = fs.statSync(outPath).size;
    if (bytes > MAX_DISCORD_BYTES) {
      try {
        fs.unlinkSync(outPath);
      } catch {
        // Ignore unlink errors before raising the Discord cap failure
      }
      throw new Error(`Artifact ${outPath} is ${bytes} bytes (> ${MAX_DISCORD_BYTES} byte Discord cap)`);
    }

    await expect(page).toHaveScreenshot(
      `${stepName}.png`,
      oversized ? { fullPage: false, clip: { x: 0, y: 0, width: 1280, height: 8000 } } : { fullPage: true },
    );
    return outPath;
  } finally {
    if (prevViewport) {
      await page.setViewportSize(prevViewport);
    }
  }
}
```

### 5.3 X11 Desktop GUI Capture (`Xvfb` + `import` / `scrot`)

For Electron, Qt, GTK, or native Linux GUI targets lacking WebDriver hooks, execute inside a virtual X11 framebuffer ([`xvfb-run(1)`](https://manpages.debian.org/bookworm/xvfb/xvfb-run.1.en.html)). Always pass `--auto-servernum` (preventing `:99` display lock collisions under concurrent tasks) and explicit `--server-args="-screen 0 1280x800x24"` (default falls back to `640x480` / `1280x96`):

```bash
xvfb-run --auto-servernum --server-args="-screen 0 1280x800x24" \
  sh -c './dist/desktop-app & APP_PID=$!; sleep 2; import -window root /workspace/.artifacts/screenshots/gui-step.png; kill "$APP_PID"'
```

### 5.4 Terminal & CLI Proof (`charmbracelet/freeze` and `asciinema` + `agg`)

For CLI tools, TUI dashboards, and test-runner summaries:

1. **Static Styled Terminal PNG (`charmbracelet/freeze`):** Renders ANSI command output into high-DPI PNG/SVG/WebP ([charmbracelet/freeze](https://github.com/charmbracelet/freeze)). Container images **must** include `fonts-jetbrains-mono` / `fonts-dejavu-core` (as in Section 2.3's `Dockerfile`) to prevent tofu boxes (`□`):

   ```bash
   freeze --execute "uv run --no-sync --offline pytest -v" \
     --theme dracula \
     --font.family "JetBrains Mono" \
     --font.size 15 \
     --window \
     --padding 15,20 \
     --output /workspace/.artifacts/screenshots/cli-pytest.png
   ```

2. **Animated Terminal GIF (`asciinema rec` + `agg`):** Records a PTY session ([asciinema CLI](https://docs.asciinema.org/manual/cli/quick-start/)) and converts it to GIF via [`agg`](https://docs.asciinema.org/manual/agg/). Because `agg`'s default `--fps-cap 30` and long idle pauses can bloat GIFs past Discord's `20 MiB` (`20,971,520` byte) upload ceiling, cap frame rate (`--fps-cap 15`), clamp idle gaps (`--idle-time-limit 2`), bound terminal dimensions (`120x30`), and validate byte size before publishing:

   ```bash
   asciinema rec --command="uv run --no-sync --offline pytest -v" \
     --idle-time-limit=2 --cols=120 --rows=30 --overwrite \
     /workspace/.artifacts/reports/demo.cast

   agg --theme dracula \
     --text-font-family "JetBrains Mono" \
     --font-size 16 --line-height 1.4 \
     --fps-cap 15 --speed 1.5 --idle-time-limit 2 \
     /workspace/.artifacts/reports/demo.cast \
     /workspace/.artifacts/screenshots/cli-demo.gif

   # Enforce IC-2 / IC-4 20 MiB Discord cap (retry at fps-cap 10 or fall back to freeze PNG)
   test "$(wc -c < /workspace/.artifacts/screenshots/cli-demo.gif)" -le 20971520
   ```

### 5.5 Discord Bridge Upload Handoff (`IC-4`)

Once any `.png` or `.gif` artifact in `/workspace/.artifacts/screenshots/` passes the `<= 20,971,520` byte check, the host Coordinator posts an `IC-1` `artifact` event referencing the relative worktree path. The Discord bridge attaches the file as `files[0]` alongside `payload_json` with `"allowed_mentions": {"parse": []}` and embeds `"image": {"url": "attachment://step-04-dashboard.png"}` ([Discord Messages Resource](https://discord.com/developers/docs/resources/message), [Discord API Reference](https://discord.com/developers/docs/reference)).

---

## Cited Sources

### Inspected Local Files & Host Tooling
- `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py` (lines 209–223: `sandboxed()` / `refuse_if_sandboxed()` macOS Seatbelt exit `4` guard; lines 23–24, 189–200: Redis spawn/pool locks)
- `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py` (lines 19–52, 101–118, 132–174: Redis Streams `swarm:stream:<room>`, cursors, `PRESENCE_TTL = 90`, `git rev-parse --git-common-dir`)
- `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/isolate.py` (lines 14–38, 78–83, 103–114, 180–200: `clean_env()`, `exempt_from_proxy()`, `NO_PROXY`)
- `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py` (lines 42–50, 1742–1761, 1904–2007: `AGY_NOTE`, `SNAPSHOT_LIMIT = 60_000`, `AGY_ARGV_LIMIT = 120_000`, `agy_seat()`)
- `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py` (lines 30, 598: `DEFAULT_SEATS["agy"]` and `local_candidates()` `writes` capability filtering)
- Local host verification: macOS `27.2.1` `arm64` (`sw_vers`, `uname -m`), Docker `27.5.1`, Buildx `v0.20.1-desktop.2`, Docker Compose `v2.32.4-desktop.1`, Redis `7.2.6`, Git `2.39.2`, Node `v23.7.0`, Python `3.13.2`, `uv 0.11.13`

### Authoritative External Specifications & Documentation
- [Development Containers Specification (General)](https://containers.dev/implementors/spec/)
- [Development Containers `devcontainer.json` Reference](https://containers.dev/implementors/json_reference/)
- [Development Containers Features Specification](https://containers.dev/implementors/features/)
- [Dev Containers CLI (`@devcontainers/cli`)](https://github.com/devcontainers/cli)
- [Astral `uv` Docker Integration Guide](https://docs.astral.sh/uv/guides/integration/docker/)
- [Docker Engine Security & Daemon Attack Surface](https://docs.docker.com/engine/security/)
- [Docker Desktop Enhanced Container Isolation (ECI)](https://docs.docker.com/enterprise/security/hardened-desktop/enhanced-container-isolation/)
- [Docker Engine Resource Constraints](https://docs.docker.com/engine/containers/resource_constraints/)
- [Docker `container run` Reference](https://docs.docker.com/reference/cli/docker/container/run/)
- [Docker BuildKit Secrets](https://docs.docker.com/build/building/secrets/)
- [Docker Dockerfile Reference (`RUN --mount=type=secret`)](https://docs.docker.com/reference/dockerfile/)
- [Docker Networking & `--internal` Bridge](https://docs.docker.com/engine/network/)
- [Docker Compose File — `deploy`](https://docs.docker.com/reference/compose-file/deploy/)
- [Docker Compose File — `networks` (`internal: true`)](https://docs.docker.com/reference/compose-file/networks/)
- [Canonical `ubuntu/squid` Container Image Tags](https://hub.docker.com/r/ubuntu/squid/tags)
- [Git Worktree Manual (`git-worktree(1)`)](https://git-scm.com/docs/git-worktree)
- [Git Rebase Manual (`git-rebase(1)`)](https://git-scm.com/docs/git-rebase)
- [Nestybox Sysbox Rootless System Containers](https://github.com/nestybox/sysbox)
- [Kata Containers](https://katacontainers.io/)
- [Kata Containers Design Architecture](https://github.com/kata-containers/kata-containers/tree/main/docs/design)
- [AWS Firecracker MicroVMs](https://firecracker-microvm.github.io/)
- [AWS Firecracker Repository](https://github.com/firecracker-microvm/firecracker)
- [OrbStack Documentation](https://orbstack.dev/docs)
- [Apple `container` CLI (`Virtualization.framework`)](https://github.com/apple/container)
- [Pytest Exit Codes](https://docs.pytest.org/en/stable/reference/exit-codes.html)
- [Pytest Output (`--junitxml`)](https://docs.pytest.org/en/stable/how-to/output.html)
- [Vitest CLI](https://vitest.dev/guide/cli.html)
- [Vitest Reporters (`--reporter=json`)](https://vitest.dev/guide/reporters.html)
- [Astral Ruff Linter](https://docs.astral.sh/ruff/linter/)
- [Astral Ruff Formatter](https://docs.astral.sh/ruff/formatter/)
- [Mypy CLI & Exit Codes](https://mypy.readthedocs.io/en/stable/command_line.html)
- [ESLint CLI & Exit Codes](https://eslint.org/docs/latest/use/command-line-interface)
- [TypeScript Compiler Options (`--noEmit`)](https://www.typescriptlang.org/docs/handbook/compiler-options.html)
- [Mutmut Documentation](https://mutmut.readthedocs.io/en/latest/)
- [PyPI `mutmut`](https://pypi.org/project/mutmut/)
- [StrykerJS Configuration](https://stryker-mutator.io/docs/stryker-js/configuration/)
- [StrykerJS Incremental Mode](https://stryker-mutator.io/docs/stryker-js/incremental/)
- [StrykerJS Vitest Runner](https://stryker-mutator.io/docs/stryker-js/vitest-runner/)
- [Playwright Docker](https://playwright.dev/docs/docker)
- [Playwright Screenshots](https://playwright.dev/docs/screenshots)
- [Playwright Visual Comparisons (`toHaveScreenshot`)](https://playwright.dev/docs/test-snapshots)
- [Debian `xvfb-run(1)` Manual](https://manpages.debian.org/bookworm/xvfb/xvfb-run.1.en.html)
- [Charmbracelet `freeze`](https://github.com/charmbracelet/freeze)
- [Charmbracelet `freeze` Releases](https://github.com/charmbracelet/freeze/releases)
- [Asciinema CLI Quick Start](https://docs.asciinema.org/manual/cli/quick-start/)
- [Asciinema CLI Releases](https://github.com/asciinema/asciinema/releases)
- [Asciinema `agg` GIF Generator](https://docs.asciinema.org/manual/agg/)
- [Asciinema `agg` Releases](https://github.com/asciinema/agg/releases)
- [Discord API Reference (`multipart/form-data`)](https://discord.com/developers/docs/reference)
- [Discord Messages Resource](https://discord.com/developers/docs/resources/message)
- [Discord Developer Change Log (`20 MiB` Default Upload Cap)](https://discord.com/developers/docs/change-log)
- [Mermaid Flowchart Syntax](https://mermaid.js.org/syntax/flowchart.html)
- [Mermaid State Diagram v2 Syntax](https://mermaid.js.org/syntax/stateDiagram.html)
