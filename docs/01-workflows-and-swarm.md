# 01 — Development Workflows, Spec-Driven Gates, Swarm Execution & Multi-Stage PRs

**Module Ownership:** Milestone M1 (`R1-F1`..`R1-F8`, `R4-F15`, `R4-F17`, `R4-F18`)  
**Cross-Plane Contracts:** `IC-1` (Task & Event Envelope), `IC-2` (Worktree, Container & Restack Ownership), `IC-3` (Antigravity Seat Boundary), `IC-4` (Discord Thread & `/approve` Gate), `IC-5` (Mermaid & Citation Hygiene)

---

## 1. Executive Overview & Cross-Plane Alignment (`IC-1`..`IC-4`)

**Bottom line:** Discord directions become verified, stacked GitHub PRs through four deterministic gates—`<2s` prototype inner loops (`R1-F1`, `R1-F2`), executable OpenSpec/OpenAPI contracts (`R1-F3`, `R1-F4`), file-disjoint Redis Streams swarm tracks (`R1-F5`, `R1-F6`), and parked-worktree `--update-refs` restacking into Merge Queue (`R1-F7`, `R1-F8`).

**Key tradeoffs & invariants (`[L1]`):**
- **Contract-first before coding:** `swarm spawn` is blocked until OpenSpec + schema hashes (`contracts.sha256`) and human `/approve` land, trading upfront spec latency for zero cross-track merge drift.
- **Park worktrees before restacking:** Linked worktrees lock `git rebase --update-refs`; detaching active worktrees before restacking prevents rebase failures on parallel tracks.

Every phase enforces the four cross-plane contracts:

| Contract | Scope | Hard Invariants Enforced by M1 |
|---|---|---|
| **`IC-1` Task & Event Envelope** | Discord ↔ Coordinator ↔ `swarm` ↔ Containers | Canonical task ID `task_<YYYYMMDD>_<short_uuid>` (e.g., `task_20261205_a1b2c3`) maps 1:1 to a `swarm:stream:<room_id>` room, a `discord:inbound:<task_id>` stream, and a `discord:outbound:<task_id>` stream. All cross-plane events conform to the normalized JSON Schema Draft 2020-12 envelope (`event_id`, `task_id`, `track`, `source`, `kind`, `actor`, `payload`, `timestamp_utc`). |
| **`IC-2` Worktree, Container & Restack Ownership** | Git Worktrees ↔ Task Containers ↔ Stacked PRs | Swarm tracks check out `swarm/<task_id>/<track>` at `.worktrees/<task_id>/<track>/` (mounted at `/workspace` inside containers). `/var/run/docker.sock` is **never** mounted into task containers; secrets use BuildKit `--mount=type=secret` or runtime tmpfs env injection; Playwright screenshots land at `/workspace/.artifacts/screenshots/<step>.png` (`<= 20 MiB`). Active linked worktrees **must** be detached/parked before any `git rebase --update-refs` or `git-spice` stack restack. |
| **`IC-3` Antigravity Harness & Multi-Provider Seats** | Coordinator ↔ `agy` ↔ Sibling `swarm` Seats | The coordinator and `swarm spawn` execute on the host outside macOS Seatbelt (avoiding `sandbox_check` exit `4`). Inside `agent-swarm 0.1.0`, the `agy` seat defaults to `writes=false` (`SNAPSHOT_LIMIT=60_000` bytes, `AGY_ARGV_LIMIT=120_000` bytes), restricting it to read-only planning/review unless explicitly dispatched via unmodified `agy -p` / `agy acp` (M3) or paired with writable `claude`/`codex`/`omp` worker seats. |
| **`IC-4` Discord Forum & `/approve` Gate** | `GUILD_FORUM` (`type: 15`) ↔ SDD Lifecycle | Each `<task_id>` owns one forum thread titled `[<task_id>] <short_title>` (`<= 100` chars) with up to 5 applied status tags from `{queued, spec, running, verifying, pr-open, blocked, done}`. Interactions ACK in `< 3s` (Type `5`/`6`), follow up via `@original` up to `15m`, debounce updates at `>= 1500ms`, enforce `"allowed_mentions": {"parse": []}`, and gate `swarm spawn` on an explicit `/approve` event. |

### 1.1 Canonical `IC-1` Normalized Event Envelope

Every control directive, status update, Red/Green test proof, or verifier verdict crossing the Coordinator boundary uses this exact JSON envelope (validated before `XADD` per `R1-F4`):

```json
{
  "event_id": "evt_01je9x7k9m2p4q6r8s0t2v4w6y",
  "task_id": "task_20261205_a1b2c3",
  "track": "track-api",
  "source": "swarm",
  "kind": "verdict",
  "actor": {
    "type": "agent",
    "id": "verifier-1",
    "model": "claude-opus-5-5"
  },
  "payload": {
    "summary": "Track API Green: 18/18 pytest-bdd contract scenarios and Schemathesis fuzz passed.",
    "details_path": ".worktrees/task_20261205_a1b2c3/track-api/.artifacts/verdict.json",
    "artifacts": [
      ".worktrees/task_20261205_a1b2c3/track-api/.artifacts/screenshots/api-swagger.png"
    ],
    "sha": "9f3c1e7a4b2d8019c5e6f7a8b9c0d1e2f3a4b5c6"
  },
  "timestamp_utc": "2026-12-05T01:45:12Z"
}
```

### 1.2 End-to-End R1 Execution Workflow (`R4-F15`)

```mermaid
flowchart TD
    DiscordIn["Discord Direction: /task or Thread Reply (discord:inbound:task_id)"] --> ModeGate{"Workflow Mode?"}
    ModeGate -->|"Rapid Prototype"| ProtoWT["git worktree add .worktrees/proto/slug -b proto/slug"]
    ProtoWT --> InnerLoop["Inner Loop (<2s): Vite HMR / Tilt Live Update / Skaffold / mirrord"]
    InnerLoop -->|"Promoted to Feature"| SDDStage
    ModeGate -->|"Spec-Driven Feature"| SDDStage["SDD Spec Gate: Spec Kit 5-Stage + OpenSpec (proposal -> spec -> design -> tasks)"]
    SDDStage --> Contracts["Contract-First Schemas: OpenAPI 3.1 / AsyncAPI 3.1 / JSON Schema 2020-12 / Gherkin"]
    Contracts --> ApproveGate{"Discord /approve Gate (IC-4) + Red-Phase Baseline"}
    ApproveGate -->|"Revision Requested"| SDDStage
    ApproveGate -->|"Approved (spec -> running)"| SwarmPlan["Swarm Coordinator (Outside Seatbelt): Split into 2-6 File-Disjoint Tracks"]
    SwarmPlan --> TrackWT["Provision Worktrees & Containers: .worktrees/task_id/track -> /workspace"]
    TrackWT --> TDDLoop["Red-Green-Refactor + Static + Mutation (mutmut / Stryker) + Playwright PNG"]
    TDDLoop --> VerifierGate{"Swarm Verifier (1:2-4 Ratio)"}
    VerifierGate -->|"CHANGES_NEEDED (--to owner)"| TDDLoop
    VerifierGate -->|"PASS (--sha + --to coordinator)"| ParkWT["Park / Detach Linked Worktrees (git switch --detach HEAD)"]
    ParkWT --> Restack["Single-Worktree Restack: git rebase --update-refs / gs stack restack"]
    Restack --> StackPRs["Submit Stacked PRs (PR #35;1 -> PR #35;2 -> main)"]
    StackPRs --> MergeQ["GitHub Stack-Aware Merge Queue (In-Order + 50% Buffer + Cascading Eject)"]
    MergeQ --> Archive["Archive OpenSpec Delta + Remove Worktrees + swarm done"]
```

---

## 2. Fast Inner-Loop Hot Reload & Live Sync (`R1-F1`)

To maintain sub-2-second edit-to-feedback latency during both human prototyping and agent-driven TDD inside `IC-2` isolated containers, the workflow selects from a **3-tier inner-loop matrix** matched to the component under development:

| Tier | Workload Scope | Primary Tool | Transport / Mechanism | Target Latency | Critical Caveats |
|---|---|---|---|---|---|
| **Tier 1: Frontend / UI** | SPA, React/Vue/Svelte, Tailwind, browser assets | **Vite** ([vite.dev](https://vite.dev/config/server-options)) | Native browser ESM + WebSocket HMR (`server.ws` + `import.meta.hot`) | `50ms – 300ms` | Bind mounts on macOS/Windows Docker Desktop drop `inotify` events without `usePolling: true`; reverse proxies require `server.ws.clientPort` and `server.allowedHosts`. |
| **Tier 2A: Compose / Local K8s** | Polyglot API + workers + DB in local containers | **Tilt** ([docs.tilt.dev](https://docs.tilt.dev/)) | `live_update` file `sync()` + selective `run()` + process/container restart | `0.5s – 2.0s` | `restart_container()` works on `docker_compose`; K8s [`ext://restart_process`](https://github.com/tilt-dev/tilt-extensions/tree/master/restart_process) provides `docker_build_with_restart` (`docker_build`) and `custom_build_with_restart` (`custom_build`, filtering kwargs such as `tag`, `disable_push`, `dir`, `env` and rejecting `skips_local_docker`), but wraps the entrypoint with a shell helper so it fails on `distroless`/`scratch` images without a shell. |
| **Tier 2B: Declarative K8s Sync** | Standard Kubernetes manifests / Helm / Kustomize | **Skaffold** ([skaffold.dev](https://skaffold.dev/docs/filesync/)) | `tar`-streamed incremental file sync (`manual`, `infer`, or `auto`) | `0.5s – 2.0s` | Container **must** include `tar` and grant write permissions to the runtime UID; `manual` and `infer` **cannot** be mixed on one artifact; `auto` only supports Jib and Buildpacks. |
| **Tier 3: Remote Cluster Mirror** | Service needing staging VPC, RDS, Kafka, or Istio mesh | **mirrord** ([metalbear.com](https://metalbear.com/mirrord/docs/config)) | `LD_PRELOAD` / `DYLD_INSERT_LIBRARIES` socket, env & FS proxy to local process | `< 1s` (local process) | Unfiltered `steal` hijacks sibling agents' traffic—require Tera `http_filter`; macOS SIP blocks `DYLD_INSERT_LIBRARIES` on `/bin`, `/usr/bin`, `/System` binaries. |

### 2.1 Tier 1 — Vite Native-ESM HMR (`vite.config.ts`)

In modern Vite, WebSocket transport options (`protocol`, `host`, `port`, `path`, `timeout`, `clientPort`, `server`) live under `server.ws` rather than `server.hmr` (which retains `{ overlay?: boolean }` and legacy auto-syncing) ([Vite Server Options](https://vite.dev/config/server-options)). When running Vite inside an `IC-2` container behind a TLS reverse proxy (or host port map), `vite.config.ts` must explicitly bind `0.0.0.0`, enforce an explicit `allowedHosts` allowlist to block DNS-rebinding attacks (never blindly `true` on untrusted networks; `.localhost` and IP literals are allowed by default), and enable Chokidar polling when Docker bind-mount filesystem events are dropped ([Vite Server Options](https://vite.dev/config/server-options)):

```ts
// vite.config.ts — Container & TLS-Proxy Safe HMR Configuration
import { defineConfig } from 'vite';

export default defineConfig({
  server: {
    host: '0.0.0.0',
    port: Number(process.env.VITE_PORT ?? 5173),
    // Explicit allowlist prevents DNS rebinding; overridden only via __VITE_ADDITIONAL_SERVER_ALLOWED_HOSTS
    allowedHosts: ['.localhost', '.internal.dev'],
    hmr: {
      overlay: true,
    },
    ws: {
      protocol: (process.env.VITE_WS_PROTOCOL as 'ws' | 'wss') ?? 'ws',
      // Overrides client-side WebSocket port behind TLS termination on :443 without changing server listen port
      clientPort: process.env.VITE_CLIENT_PORT ? Number(process.env.VITE_CLIENT_PORT) : undefined,
    },
    watch: {
      // Required when host->VM Docker bind mounts (macOS/Windows) miss native inotify events
      usePolling: process.env.CHOKIDAR_USEPOLLING === 'true',
      interval: 150,
    },
  },
});
```

Stateful client modules implementing custom HMR boundaries must guard all calls with `if (import.meta.hot)` so production Rollup builds tree-shake the HMR hooks cleanly, mutate properties on `import.meta.hot.data` (reassigning `import.meta.hot.data = ...` discards state), clean up timers/WebSockets in `dispose()`, and handle permanent module removal in `prune()` ([Vite HMR API](https://vite.dev/guide/api-hmr)):

```ts
// src/realtime/client.ts — Tree-shakeable import.meta.hot lifecycle
export function connectStream(url: string): WebSocket {
  const prev = import.meta.hot?.data?.socket as WebSocket | undefined;
  const socket = prev && prev.readyState === WebSocket.OPEN ? prev : new WebSocket(url);

  if (import.meta.hot) {
    import.meta.hot.data.socket = socket; // Mutate property; never reassign import.meta.hot.data
    import.meta.hot.accept((newMod) => {
      if (!newMod) import.meta.hot?.invalidate('Module failed self-accept');
    });
    import.meta.hot.dispose(() => {
      // Clean up temporary listeners attached by this module version before swap
      socket.onmessage = null;
    });
    import.meta.hot.prune(() => {
      // Permanently close socket if module is removed from the dependency graph
      socket.close();
    });
  }
  return socket;
}
```

### 2.2 Tier 2A — Tilt `Live Update` (`Tiltfile`)

Tilt executes `live_update` steps in a strict pipeline order: `initial_sync` (0..1) → `fall_back_on(files)` (0..N) → `sync(local, remote)` (0..N) → `run(cmd, trigger=...)` (0..N) → restart ([Tilt Live Update](https://docs.tilt.dev/)). Structural manifest changes (`pyproject.toml`, `uv.lock`, `Dockerfile`) trigger `fall_back_on` to abort live sync and force a clean image rebuild:

```python
# Tiltfile — Kubernetes inner loop with ext://restart_process
# Note: ext://restart_process wraps entrypoint in a shell (incompatible with scratch/distroless);
# use docker_build_with_restart for docker_build or custom_build_with_restart for custom_build (filters kwargs: tag, disable_push, dir, env).
load('ext://restart_process', 'docker_build_with_restart')

k8s_yaml('k8s/api.yaml')
docker_build_with_restart(
    'dev-ai/api',
    '.',
    dockerfile='Dockerfile.dev',
    entrypoint='uv run uvicorn app.main:app --host 0.0.0.0 --port 8000',
    live_update=[
        fall_back_on(['pyproject.toml', 'uv.lock', 'Dockerfile.dev']),
        sync('./src', '/workspace/src'),
        run('uv sync --frozen', trigger=['pyproject.toml', 'uv.lock']),
    ],
)
k8s_resource('api', port_forwards=['8000:8000'])
```

When targeting local Docker Compose instead of Kubernetes (`docker_compose('docker-compose.yml')`), replace `docker_build_with_restart` with standard `docker_build(..., live_update=[fall_back_on(...), sync(...), run(...), restart_container()])` because `ext://restart_process` is Kubernetes-specific while `restart_container()` restarts the Compose service container directly ([Tilt Live Update](https://docs.tilt.dev/)).

### 2.3 Tier 2B — Skaffold File Sync (`skaffold.yaml`)

For declarative Kubernetes `skaffold dev` / `skaffold debug` inner loops, `skaffold/v4beta14` supports `manual`, `infer` (deriving destinations from `Dockerfile` `COPY`/`ADD` rules), and `auto` (Jib and Buildpacks only) ([Skaffold File Sync](https://skaffold.dev/docs/filesync/), [Skaffold YAML Reference](https://skaffold.dev/docs/references/yaml/)). Because Skaffold streams files via `tar` into the running pod, the container image **must** ship `tar` with a writable `dest` for the container's runtime UID, and `manual` and `infer` **cannot** be combined on the same artifact ([Skaffold File Sync](https://skaffold.dev/docs/filesync/)):

```yaml
# skaffold.yaml — Declarative K8s inner-loop file sync & port forwarding
apiVersion: skaffold/v4beta14
kind: Config
metadata:
  name: dev-ai-service
build:
  artifacts:
    - image: dev-ai/api
      context: .
      docker:
        dockerfile: Dockerfile.dev
      sync:
        manual:
          - src: "src/**/*.py"
            dest: /workspace/src
            strip: "src/"
portForward:
  - resourceType: Service
    resourceName: api
    namespace: dev
    port: 8000
    localPort: 8000
```

### 2.4 Tier 3 — Remote Cluster Impersonation (`mirrord`)

When an agent or developer needs staging database access, secrets, or service-mesh routing without building and pushing images on every edit, `.mirrord/mirrord.json` runs the process locally while impersonating a target Kubernetes Deployment or Pod ([mirrord Config Guide](https://metalbear.com/mirrord/docs/config), [mirrord Config Reference](https://metalbear.com/mirrord/docs/reference/configuration)). To prevent concurrent agents from hijacking each other's cluster requests, `incoming.mode: "steal"` **must** be paired with a Tera-templated `http_filter.header_filter` matching the agent's session baggage header:

```json
{
  "target": {
    "path": { "deployment": "api-staging" },
    "namespace": "staging"
  },
  "feature": {
    "network": {
      "incoming": {
        "mode": "steal",
        "http_filter": {
          "header_filter": "^baggage: .*mirrord-session={{ key }}.*$"
        }
      },
      "outgoing": {
        "filter": {
          "local": ["localhost", "127.0.0.1", "postgres.local"]
        }
      }
    },
    "env": {
      "include": "DATABASE_URL;REDIS_URL",
      "exclude": "PROD_ADMIN_TOKEN",
      "override": { "LOG_LEVEL": "debug" }
    },
    "fs": {
      "mode": "localwithoverrides"
    }
  }
}
```

Execute with `mirrord exec -f .mirrord/mirrord.json -- uv run uvicorn app.main:app --reload`. On macOS hosts, System Integrity Protection (SIP) blocks `DYLD_INSERT_LIBRARIES` injection into binaries under `/bin`, `/usr/bin`, and `/System` ([mirrord Config Guide](https://metalbear.com/mirrord/docs/config)); run `mirrord` either inside a Linux devcontainer or against an unprotected interpreter copy outside SIP-protected directories.

---

## 3. Ephemeral Prototype Branches, Worktree Snapshots & Isolation (`R1-F2`)

Every concurrent prototype spike and Swarm worker track executes in an isolated linked Git worktree backed by one shared `.git` object store (`$GIT_COMMON_DIR`) ([git-worktree(1)](https://git-scm.com/docs/git-worktree)).

### 3.1 Worktree Topology, Locking & Config Isolation

1. **Ephemeral Prototype Trees (`proto/<slug>`):** Used for rapid `<2s` inner-loop spikes before formal SDD commitment. Created locked so `git worktree prune` or `git gc` cannot sweep an offline mount:
   ```bash
   git worktree add --lock --reason "proto:${SLUG}" \
     -b "proto/${SLUG}" ".worktrees/proto/${SLUG}" main
   ```
   For throwaway experiments requiring no named branch, pass `--detach` instead of `-b "proto/${SLUG}"` ([git-worktree(1)](https://git-scm.com/docs/git-worktree)).
2. **Swarm Track Trees (`IC-2` Mandatory):** Bound 1:1 to `<task_id>` and file-disjoint `<track>`:
   ```bash
   git worktree add --lock --reason "swarm:${TASK_ID}:${TRACK}" \
     -b "swarm/${TASK_ID}/${TRACK}" ".worktrees/${TASK_ID}/${TRACK}" main
   ```
3. **Per-Worktree Git Config Isolation:** Run `git config extensions.worktreeConfig true` once at repository initialization so worktree-scoped settings (`git config --worktree core.sparseCheckout ...` or user/signing overrides) live in `$GIT_DIR/config.worktree` rather than polluting `$GIT_COMMON_DIR/config` ([git-worktree(1)](https://git-scm.com/docs/git-worktree)).
4. **Machine-Readable Discovery & Repair:** Inspect active worktrees via `git worktree list --porcelain -z` (emitting NUL-delimited `worktree`, `HEAD`, `branch`/`detached`, `locked`, and `prunable` stanzas) ([git-worktree(1)](https://git-scm.com/docs/git-worktree)). If a worktree directory is relocated on disk, restore bidirectional `.git` linkage using `git worktree repair <path>`. Note per `git-worktree(1)` that linked worktrees with Git submodules remain experimental (`-f` required for removal); avoid nested submodules in parallel swarm worktrees ([git-worktree(1)](https://git-scm.com/docs/git-worktree)).
5. **Teardown & GC Policy:** Retain `gc.worktreePruneExpire` at its `3.months.ago` default for human branch safety ([git-gc(1)](https://git-scm.com/docs/git-gc)), while explicitly unlocking and removing completed prototype/swarm trees at task completion:
   ```bash
   git worktree unlock ".worktrees/${TASK_ID}/${TRACK}" 2>/dev/null || true
   git worktree remove --force ".worktrees/${TASK_ID}/${TRACK}"   # -f -f removes even if still locked
   git worktree prune --expire now
   ```

### 3.2 Parallel-Safe Per-Worktree Snapshots (`refs/worktree/*`)

Per `git-worktree(1)`'s `REFS` specification, all refs under `refs/` are shared across every linked worktree **except** `refs/worktree/*` and `refs/bisect/*` ([git-worktree(1)](https://git-scm.com/docs/git-worktree)). Because `git stash push` writes to shared `refs/stash` ([git-stash(1)](https://git-scm.com/docs/git-stash)), running `git stash push` / `pop` concurrently across two Swarm worktrees creates race conditions and can pop Track A's edits into Track B.

Instead, agents and prototype scripts **must** anchor snapshots under private per-worktree `refs/worktree/snapshots/*`:

```bash
# Option A: Fast snapshot of tracked + staged state (does NOT alter working tree or refs/stash)
SNAP_SHA=$(git stash create "snap-$(date -u +%Y%m%dT%H%M%SZ)")
if [ -n "$SNAP_SHA" ]; then git update-ref "refs/worktree/snapshots/$(date -u +%s)" "$SNAP_SHA"; fi

# Option B: Full snapshot INCLUDING untracked files without mutating active index
TMP_IDX=$(mktemp)
cp "$(git rev-parse --git-path index)" "$TMP_IDX"
GIT_INDEX_FILE="$TMP_IDX" git add -A
TREE_SHA=$(GIT_INDEX_FILE="$TMP_IDX" git write-tree)
SNAP_SHA=$(git commit-tree "$TREE_SHA" -p HEAD -m "full-snap-$(date -u +%Y%m%dT%H%M%SZ)")
git update-ref "refs/worktree/snapshots/latest" "$SNAP_SHA"
rm -f "$TMP_IDX"

# Instant rollback to snapshot (or HEAD) removing untracked prototype clutter
git reset --hard "$SNAP_SHA" && git clean -fd
```

Note why Option B is essential for prototypes: `git stash create` snapshots only tracked/staged files and silently skips untracked files ([git-stash(1)](https://git-scm.com/docs/git-stash)). Using a temporary `GIT_INDEX_FILE` + `git write-tree` + `git commit-tree` + `git update-ref` captures untracked files cleanly into a private `refs/worktree/*` pointer without touching `HEAD` or any peer worktree ([git-update-ref(1)](https://git-scm.com/docs/git-update-ref), [git-reset(1)](https://git-scm.com/docs/git-reset), [git-clean(1)](https://git-scm.com/docs/git-clean)).

### 3.3 Cross-Worktree Dependency Caches & OS-ABI Shielding

Sharing a single host `.git` repository across 2–6 worktrees must not trigger 2–6 redundant multi-hundred-megabyte dependency downloads—nor corrupt native binaries when a macOS host bind-mounts `.worktrees/<task_id>/<track>` into a Linux container (`IC-2`):

1. **Python (`uv` 0.11+):** Keep `UV_CACHE_DIR` on the same filesystem volume as `.worktrees/` so `uv venv` / `uv sync --locked` uses copy-on-write `clone` (default on macOS APFS and Linux Btrfs) or `hardlink` (ext4 on same device; cross-device links fail with `EXDEV`) ([uv Cache Docs](https://docs.astral.sh/uv/concepts/cache/), local `uv 0.11.13` CLI `[L9]`). Avoid `--link-mode symlink`, because `uv cache clean` breaks symlinked `.venv` packages (`[L9]`). To prevent macOS Mach-O host wheels from colliding with Linux ELF wheels inside `/workspace`, set `UV_PROJECT_ENVIRONMENT=/opt/venv` inside containers or shadow `/workspace/.venv` with an anonymous Docker volume (`--volume /workspace/.venv`).
2. **Node.js (`pnpm`):** Share one global content-addressable `store-dir` (SHA-512 deduplicated) across all worktrees; `pnpm install --frozen-lockfile` hardlinks into each worktree's `node_modules/.pnpm` virtual store in milliseconds ([pnpm Store](https://pnpm.io/symlinked-node-modules-structure)). Inside Linux containers on macOS/Windows hosts, shadow `/workspace/node_modules` with an anonymous volume (`--volume /workspace/node_modules`) so native addons (`esbuild`, `lightningcss`, `sharp`) compile exclusively for the container's Linux ABI.

### 3.4 Deterministic Port, Compose & Database Slot Isolation

Each active worktree (`proto/<slug>` or `<task_id>/<track>`) receives a deterministic integer `SLOT` in `0..63` allocated by the Coordinator:

```bash
export COMPOSE_PROJECT_NAME="${TASK_ID}_${TRACK//-/_}"
export APP_PORT=$((8000 + SLOT))
export VITE_PORT=$((5173 + SLOT))
export DB_PORT=$((5432 + SLOT))
export DATABASE_URL="postgres://dev:dev@db:5432/app_${TASK_ID}_${TRACK//-/_}"
```

Within isolated container bridge networks (`IC-2`), containers communicate over internal service names (`db:5432`) while host-mapped debug/screenshot ports remain collision-free across all concurrent tasks.

---

## 4. Structured SDD Lifecycle & Delta Specs (`R1-F3`)

To prevent multi-agent drift and wasted model spend, no Swarm implementation track spawns from raw prompts. The repository unifies **GitHub Spec Kit** (global engineering constitution, ambiguity resolution, and `[P]` file-disjoint task checklists) ([GitHub Spec Kit](https://github.com/github/spec-kit)) with **OpenSpec** (canonical `openspec/specs/` system truth separated from per-task `openspec/changes/<task_id>/` delta specs) ([OpenSpec Docs](https://openspec.dev/docs), [OpenSpec Repo](https://github.com/Fission-AI/OpenSpec)).

### 4.1 Unified Repository Layout (`Spec Kit` + `OpenSpec` + `IC-1`/`IC-2`)

```text
<repo_root>/
├── .specify/
│   ├── memory/
│   │   └── constitution.md             # Global non-negotiables (TDD, container bounds, IC-1..IC-5)
│   ├── scripts/
│   │   └── check-prerequisites.sh      # Blocks swarm spawn if spec/contracts/approval missing
│   └── templates/                      # Spec Kit spec/plan/tasks templates
├── openspec/
│   ├── config.yaml                     # schema: spec-driven + repo context + per-artifact rules
│   ├── specs/                          # Canonical system truth (mutated ONLY on archive/merge)
│   │   └── <capability>/
│   │       └── spec.md                 # ### Requirement: + #### Scenario: (Given/When/Then)
│   └── changes/
│       ├── <task_id>/                  # Bound 1:1 to IC-1 task_<YYYYMMDD>_<short_uuid>
│       │   ├── proposal.md             # Problem statement, scope, Discord /approve metadata
│       │   ├── design.md               # Architecture, track boundaries, stack plan
│       │   ├── tasks.md                # Spec Kit [P] parallel & [Track] file-ownership checklist
│       │   ├── specs/
│       │   │   └── <capability>/
│       │   │       └── spec.md         # Delta blocks: ADDED / MODIFIED / REMOVED / RENAMED
│       │   └── contracts/              # Pre-code executable contracts (R1-F4)
│       │       ├── openapi.yaml        # OpenAPI 3.1.0 (HTTP + webhooks)
│       │       ├── asyncapi.yaml       # AsyncAPI 3.1.0 (Redis Streams / event bus)
│       │       ├── schemas/
│       │       │   └── ic1-event.schema.json   # JSON Schema Draft 2020-12
│       │       └── features/
│       │           └── task-bridge.feature     # Cucumber Gherkin @contract @tier1
│       └── archive/
│           └── <YYYY-MM-DD>-<task_id>/ # Folded change bundle after Merge Queue landing
└── .worktrees/
    └── <task_id>/<track>/              # IC-2 disjoint Swarm worker worktrees
```

### 4.2 Two-Layer Pipeline: Spec Kit Convergence + OpenSpec Delta Mechanics

1. **Bootstrapping & Governance (`Spec Kit`):** Provisioned via `uv tool install specify-cli --from git+https://github.com/github/spec-kit.git` (`specify check` verifies prerequisites; `specify init . --integration claude` — or `specify init --here --force --non-interactive --integration claude` for automated setups — scaffolds `.specify/`) ([GitHub Spec Kit](https://github.com/github/spec-kit)). The 5-stage gated flow executes `/speckit.constitution` → `/speckit.specify` → `/speckit.plan` → `/speckit.tasks` → `/speckit.implement`, reinforced by pre-code convergence gates `/speckit.clarify` (resolves underspecified requirements), `/speckit.checklist` (requirement completeness), and `/speckit.analyze` (read-only cross-artifact contradiction scan across `spec.md`, `plan.md`, and `tasks.md`) ([GitHub Spec Kit](https://github.com/github/spec-kit)).
2. **Parallel `[P]` Track Checklist (`tasks.md`):** Swarm track sharding derives directly from Spec Kit's `[P]` task annotation format, binding every task item to an explicit file path so tracks remain disjoint:
   ```markdown
   - [ ] T010 [US1] Freeze IC-1 event schema in openspec/changes/task_20261205_a1b2c3/contracts/schemas/ic1-event.schema.json
   - [ ] T011 [P] [track-api] Implement approval endpoint in src/api/tasks.py
   - [ ] T012 [P] [track-bridge] Implement Redis stream bridge in src/events/bridge.py
   ```
3. **Brownfield Delta Specs (`OpenSpec`):** Provisioned via `npm install -g @fission-ai/openspec@latest` (`openspec init`) ([OpenSpec Docs](https://openspec.dev/docs)). Each change writes delta sections (`## ADDED Requirements`, `## MODIFIED Requirements`, `## REMOVED Requirements` with Reason/Migration, and `## RENAMED Requirements` with `FROM:`/`TO:`) containing RFC 2119 `### Requirement:` headers and `#### Scenario:` Given/When/Then blocks ([OpenSpec Repo](https://github.com/Fission-AI/OpenSpec)):
   ```markdown
   ## ADDED Requirements

   ### Requirement: Discord Approval Gate Before Swarm Spawn
   The coordinator MUST NOT spawn implementation workers for a task until its OpenSpec proposal, delta specs, and contracts pass validation and receive a human `/approve` event over Discord (`IC-4`).

   #### Scenario: Spec approved via Discord triggers swarm spawn
   - **WHEN** `openspec/changes/task_20261205_a1b2c3/` passes `openspec validate "task_20261205_a1b2c3" --strict` and receives `approve` on `discord:inbound:task_20261205_a1b2c3`
   - **THEN** the coordinator transitions the task tag from `spec` to `running` and spawns file-disjoint worktree tracks

   ## MODIFIED Requirements

   ### Requirement: Task Event Envelope Validation
   The system SHALL validate every normalized `IC-1` payload against JSON Schema Draft 2020-12 (`additionalProperties: false`) prior to `XADD`.

   #### Scenario: Undeclared property rejected before publish
   - **WHEN** a worker emits an event containing an undeclared top-level field
   - **THEN** `Draft202012Validator` raises a validation error and aborts `XADD`
   ```
4. **Profile Standardization & CLI Gates:** Because OpenSpec separates `core` skills (`/opsx:explore`, `propose`, `apply`, `update`, `sync`, `archive`) from `expanded` skills (`/opsx:new`, `continue`, `ff`, `verify`, `bulk-archive`) and newer `/openspec-*` skill aliases ([OpenSpec Docs](https://openspec.dev/docs), [OpenSpec Repo](https://github.com/Fission-AI/OpenSpec)), `devcontainer.json` `postCreateCommand` pins an explicit preset (`openspec config profile core`, avoiding the interactive picker launched by bare `openspec config profile`) and CI/Coordinator gates invoke deterministic non-interactive CLI commands exclusively:
   ```bash
   openspec status --change "${TASK_ID}" --json   # Inspect artifact completion (non-interactive)
   openspec validate --all --strict               # Pre-spawn & CI structural gate
   openspec show "${TASK_ID}" --json              # Machine-readable plan extraction
   openspec archive "${TASK_ID}" --yes            # Folds delta specs into openspec/specs/ on merge without prompt
   ```

### 4.3 `IC-4` Discord `/approve` Gate & Parallel Delta Conflict Policy

- **Pre-Spawn Human Gate (`IC-4`):** After `openspec validate --all --strict`, `/speckit.analyze`, and static contract linting pass, the Coordinator posts the `proposal.md` summary, track split, and Red-phase baseline log to the task's Discord `GUILD_FORUM` thread (tag: `spec`) with an **Approve Spec** button (`/approve`). `.specify/scripts/check-prerequisites.sh` blocks `swarm spawn` until an authenticated `approve` directive arrives on `discord:inbound:<task_id>` `[L1]`.
- **Parallel Delta Conflict Policy:** Because OpenSpec `## MODIFIED Requirements` replaces the entire matching `### Requirement:` block without base-hash conflict markers, two concurrent tasks modifying the same requirement can overwrite each other if archived out of order ([OpenSpec Repo](https://github.com/Fission-AI/OpenSpec)). Therefore, the Coordinator enforces **single-capability write locking** across active `openspec/changes/*` bundles—or serializes merges via chronological `/opsx:sync` (`openspec archive`) on each lower stacked PR, escalating overlapping capabilities to `/opsx:bulk-archive` with coordinator diff review prior to Merge Queue enqueue.

### 4.4 Task, Spec, Swarm & Stacked-PR Lifecycle State Machine (`R4-F17`)

```mermaid
stateDiagram-v2
    [*] --> Queued: "IC-1 task created (Discord /task)"
    Queued --> SpecDrafting: "SDD Spec Kit + OpenSpec proposal"
    state spec_gate <<choice>>
    SpecDrafting --> spec_gate: "openspec validate --strict + Contract lint"
    spec_gate --> SpecDrafting: "Schema or analyze mismatch"
    spec_gate --> AwaitingApproval: "Ready for IC-4 /approve + Red-phase baseline"
    AwaitingApproval --> SpecDrafting: "Discord /steer revision"
    AwaitingApproval --> SwarmRunning: "Discord /approve -> swarm spawn (2-6 tracks)"

    state SwarmRunning {
        [*] --> Waiting
        Waiting --> Working: "Woken by --to (RC_DELIVERED=0)"
        Working --> Waiting: "Turn done / posted to stream"
        Working --> Blocked: "Auth/billing/question block"
        Blocked --> Waiting: "swarm unblock / question answered"
        Working --> Gone: "PRESENCE_TTL (90s) expired"
        Gone --> Waiting: "Respawn preserves cursor"
    }

    SwarmRunning --> Verifying: "All tracks push SHAs"
    state verdict_gate <<choice>>
    Verifying --> verdict_gate: "swarm send --kind verdict"
    verdict_gate --> SwarmRunning: "CHANGES_NEEDED (--to owner)"
    verdict_gate --> Restacking: "PASS (--to coordinator) -> swarm verify"

    Restacking --> PROpen: "Park worktrees -> rebase --update-refs -> submit stack"
    PROpen --> MergeQueue: "Per-PR checks + approvals green"
    state mq_gate <<choice>>
    MergeQueue --> mq_gate: "In-order merge_group (+50% buffer)"
    mq_gate --> PROpen: "Lower PR failed -> cascading eject"
    mq_gate --> Done: "All stack PRs merged -> openspec archive + swarm done"
    Done --> [*]
```

---

## 5. Executable Contract-First Schemas & BDD (`R1-F4`)

Specifications become enforceable TDD gates when every interface boundary (`HTTP/Webhooks`, `Redis Streams`, `JSON payloads`, and `Behavioral scenarios`) is authored as a machine-validatable contract inside `openspec/changes/<task_id>/contracts/` **before** any Swarm implementation worker spawns.

### 5.1 Pre-Code Contract Toolchain Matrix

| Contract Layer | Standard | Authoritative Validator & Linter | Mock / Type Generator | Red-Green Execution Runner | Known Pitfalls & Mitigations |
|---|---|---|---|---|---|
| **HTTP & Webhooks** | **OpenAPI 3.1.0** ([spec.openapis.org](https://spec.openapis.org/oas/v3.1.0.html)) | `@redocly/cli lint`, `@stoplight/spectral-cli lint` ([Redocly](https://redocly.com/docs/cli/), [Spectral](https://docs.stoplight.io/docs/spectral/674b27b261c3c-overview)) | `openapi-typescript` (`.d.ts`), `@stoplight/prism-cli mock` ([openapi-ts](https://openapi-ts.dev/), [Prism](https://docs.stoplight.io/docs/prism/674b27b261c3c-overview)) | `uvx schemathesis run` ([Schemathesis](https://schemathesis.readthedocs.io/)) | Never use OpenAPI 3.0 `nullable: true` or boolean `exclusiveMinimum: true` in 3.1.0 (use `type: [T, "null"]` & numeric bounds); Schemathesis is Python (`uvx`/Docker), **not** `npx`. |
| **Event Bus / Streams** | **AsyncAPI 3.1.0** ([asyncapi.com](https://www.asyncapi.com/docs/reference/specification/v3.1.0)) | `@asyncapi/cli` (`asyncapi validate`) ([AsyncAPI CLI](https://github.com/asyncapi/cli)) | Schema `$ref` shared with JSON Schema 2020-12 | Producer/consumer schema assertions in `pytest`/`vitest` | Decouple `channels` (topic address + messages) from `operations` (`action: send \| receive`); broken `$ref` or invalid `action` exits non-zero. |
| **Payload Envelopes** | **JSON Schema Draft 2020-12** ([json-schema.org](https://json-schema.org/specification)) | `ajv-cli --spec=draft2020 -c ajv-formats`, Python `Draft202012Validator` ([Ajv](https://ajv.js.org/), [python-jsonschema](https://python-jsonschema.readthedocs.io/)) | TypeScript / Pydantic schema bindings | Boundary unit tests + `Draft202012Validator.check_schema()` | `ajv-cli` defaults to `draft7` (failing `$defs`) and skips `format` checks unless `--spec=draft2020 -c ajv-formats` is explicitly passed. |
| **Acceptance BDD** | **Cucumber Gherkin** ([cucumber.io](https://cucumber.io/docs/gherkin/reference/)) | `cucumber-js --dry-run` / `pytest-bdd` collection | Step stubs | `uvx pytest -m contract`, `npx cucumber-js --tags "@contract and @tier1"` ([pytest-bdd](https://pytest-bdd.readthedocs.io/)) | `And`/`But` inherit the preceding `Given`/`When`/`Then` keyword; missing step definitions fail Red deterministically before code exists. |

### 5.2 Verified Pre-Code Contract Snippets

#### A. OpenAPI 3.1.0 (`contracts/openapi.yaml` — Draft 2020-12 Types & Webhooks)
```yaml
openapi: 3.1.0
jsonSchemaDialect: https://json-schema.org/draft/2020-12/schema
info:
  title: Task Orchestrator API
  version: 1.0.0
paths:
  /tasks/{task_id}/approve:
    post:
      operationId: approveTaskSpec
      parameters:
        - name: task_id
          in: path
          required: true
          schema:
            type: string
            pattern: '^task_[0-9]{8}_[a-z0-9]+$'
      responses:
        '202':
          description: Task approved for swarm spawn
webhooks:
  swarmVerdictReceived:
    post:
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: object
              required: [task_id, sha, status]
              properties:
                task_id: { type: string }
                sha: { type: [string, "null"] }
                status: { type: string, enum: [PASS, CHANGES_NEEDED] }
              additionalProperties: false
      responses:
        '200':
          description: Verdict acknowledged
```

#### B. AsyncAPI 3.1.0 (`contracts/asyncapi.yaml` — Decoupled Channels & Operations)
```yaml
asyncapi: 3.1.0
info:
  title: Swarm & Discord Event Bus
  version: 1.0.0
servers:
  localRedis:
    host: 127.0.0.1:6379
    protocol: redis
channels:
  swarmRoomStream:
    address: swarm:stream:{room_id}
    parameters:
      room_id:
        description: Task or epic room identifier mapped 1:1 to task_id
    messages:
      normalizedEvent:
        $ref: '#/components/messages/NormalizedEvent'
operations:
  publishNormalizedEvent:
    action: send
    channel:
      $ref: '#/channels/swarmRoomStream'
    messages:
      - $ref: '#/channels/swarmRoomStream/messages/normalizedEvent'
components:
  messages:
    NormalizedEvent:
      name: NormalizedEvent
      contentType: application/json
      payload:
        $ref: './schemas/ic1-event.schema.json'
```

#### C. JSON Schema Draft 2020-12 (`contracts/schemas/ic1-event.schema.json`)
```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://dev-ai-system.local/schemas/ic1-event.schema.json",
  "type": "object",
  "required": ["event_id", "task_id", "track", "source", "kind", "actor", "payload", "timestamp_utc"],
  "additionalProperties": false,
  "properties": {
    "event_id": { "type": "string", "minLength": 1 },
    "task_id": { "type": "string", "pattern": "^task_[0-9]{8}_[a-z0-9]+$" },
    "track": { "type": "string", "minLength": 1 },
    "source": { "type": "string", "enum": ["discord", "swarm", "container", "antigravity"] },
    "kind": { "type": "string", "enum": ["directive", "status", "verdict", "question", "blocked", "artifact"] },
    "actor": { "$ref": "#/$defs/Actor" },
    "payload": {
      "type": "object",
      "required": ["summary"],
      "properties": {
        "summary": { "type": "string" },
        "details_path": { "type": ["string", "null"] },
        "artifacts": { "type": "array", "items": { "type": "string" } },
        "sha": { "type": ["string", "null"] }
      },
      "additionalProperties": false
    },
    "timestamp_utc": { "type": "string", "format": "date-time" }
  },
  "$defs": {
    "Actor": {
      "type": "object",
      "required": ["type", "id"],
      "properties": {
        "type": { "type": "string", "enum": ["human", "agent"] },
        "id": { "type": "string", "minLength": 1 },
        "model": { "type": ["string", "null"] }
      },
      "additionalProperties": false
    }
  }
}
```

#### D. Cucumber Gherkin (`contracts/features/task-bridge.feature`)
```gherkin
@contract @tier1
Feature: IC-1 Task Event Contract & SDD Approval Gate

  Background:
    Given the OpenSpec change "task_20261205_a1b2c3" passes "openspec validate task_20261205_a1b2c3 --strict"
    And the OpenAPI 3.1.0 and JSON Schema 2020-12 contracts pass linting

  Scenario Outline: Valid and invalid IC-1 events at producer boundary
    When a producer submits an event from "<source>" with kind "<kind>" and extra_field "<extra>"
    Then schema validation returns "<outcome>"

    Examples:
      | source      | kind      | extra | outcome  |
      | discord     | directive | none  | accepted |
      | swarm       | verdict   | none  | accepted |
      | antigravity | status    | rogue | rejected |
```

### 5.3 Coordinator Contract-Checksum Freeze & Red→Green Witness Protocol

To eliminate spec-to-code drift across parallel Swarm workers:

1. **Static Lint & Generation (Pre-Approval):**
   ```bash
   npx @redocly/cli lint contracts/openapi.yaml
   npx @stoplight/spectral-cli lint contracts/openapi.yaml   # Requires .spectral.yaml/.spectral.yml or -r <ruleset>
   npx @asyncapi/cli validate contracts/asyncapi.yaml
   # Requires ajv-cli + ajv-formats installed/resolvable in Node (npm i -D ajv-cli ajv-formats)
   npx ajv validate --spec=draft2020 -c ajv-formats \
     -s contracts/schemas/ic1-event.schema.json -d fixtures/valid-event.json
   npx openapi-typescript contracts/openapi.yaml -o src/types/api.d.ts
   ```
2. **Contract Checksum Freeze & Prism Mock Launch:** Upon Discord `/approve`, the Coordinator computes SHA-256 digests of `openspec/changes/<task_id>/contracts/**`, stores them in `openspec/changes/<task_id>/contracts.sha256`, and starts `npx @stoplight/prism-cli mock contracts/openapi.yaml -p 4010` so UI/consumer tracks can integrate immediately against deterministic mocks while API tracks implement ([Prism Docs](https://docs.stoplight.io/docs/prism/674b27b261c3c-overview)).
3. **Red-Phase Baseline Proof:** Before spawning workers, the Coordinator runs the tagged contract tests (`uvx pytest -m contract`, `npx cucumber-js --tags "@contract and @tier1"`) and records the **Red** failure output in `discord:outbound:<task_id>`.
4. **Verifier Red→Green Witness Gate:** Swarm workers cannot alter `contracts/**` without triggering a Coordinator re-approval cycle. Before issuing `--kind verdict --status PASS`, the cross-vendor Swarm Verifier verifies `sha256sum -c contracts.sha256`, runs `openspec validate --all --strict`, executes the contract suite to **Green**, and runs `uvx schemathesis run contracts/openapi.yaml --url http://127.0.0.1:8080 --checks all` ([Schemathesis Docs](https://schemathesis.readthedocs.io/)).

---

## 6. Durable Redis Streams, `IC-1` Bridge, Role Specialization & Low-Wakeup Routing (`R1-F5`, `R1-F6`)

### 6.1 `agent-swarm` (`0.1.0`) Redis Key Schema, Timing Constants & Exit Codes

Direct inspection of the local `agent-swarm 0.1.0` runtime (`store.py` `[L2]`, `spawn.py` `[L3]`, `worker.py` `[L4]`, `config.py` `[L5]`, `local.py` `[L6]`, `cli.py` `[L7]`) establishes the exact Redis key layout, timing budgets, and failure semantics (prefix configurable via `SWARM_KEY_PREFIX`, defaulting to `swarm`; default Redis URL `redis://127.0.0.1:6379/0`):

#### A. Redis Key Schema (`store.py:132-204`)

Defined in [store.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py) (`lines 132-204`), with lock constants in [spawn.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) (`lines 23-24, 190-200`) and cursor-commit guarantees in [worker.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) (`lines 486-488`; built atop [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/)):

| Key Pattern | Redis Type | Purpose & Invariants |
|---|---|---|
| `swarm:stream:<room>` | Stream | Append-only room message log (`XADD *`). |
| `swarm:cursor:<room>:<agent>` | String | Per-agent last-read stream ID; committed **only after** wake completes ([worker.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) `lines 486-488`). |
| `swarm:presence:<room>:<agent>` | String (TTL) | Live heartbeat refreshed with `EX=PRESENCE_TTL` (`90s`). |
| `swarm:member:<room>:<agent>` | Hash | Stores `role`, `track`, `harness`, `model`, `workspace`, `conversation`, `joined`, `state`, `state_at`, `doing`, `replay_floor`, `backlog_floor`, `auto_seat`, `tokens_in`, `tokens_cached`, `tokens_out`, `turns`, `cost_usd`, `verified`, `finished_id`, `failure_*`. |
| `swarm:groups:<room>:<agent>` | Set | Broadcast group memberships (e.g., `workers`, `verifiers`). |
| `swarm:meta:<room>` | Hash | Room metadata (`title`). |
| `swarm:notes:<room>:<agent>` | Hash | Persistent scratchpad (`body`, `at`), capped at `NOTES_MAX_BYTES = 16 * 1024` (`16 KiB`), preserved across respawns. |
| `swarm:moved:<room>` | String | Forwarding pointer created by `swarm room roll`, followed up to `MOVE_HOPS = 5`. |
| `swarm:lock:spawn:<room>` | String (Lock) | Serializes spawns inside a room (`LOCK_LIFE=120s`, `LOCK_WAIT=50s`). |
| `swarm:lock:pool:<pool>` | String (Lock) | Serializes quota/local GPU pool slots in sorted lock order to prevent deadlocks. |
| `swarm:archived:<room>:<epoch-ms>:<live_key>` | Archived Keys | Created by room rollover/archival; default retention `SWARM_ARCHIVE_RETAIN_DAYS=7`, idle sweep `SWARM_ARCHIVE_IDLE_HOURS=6`. |

#### B. Exact Timing, Backlog & Budget Constants

- **Stream Polling & Presence:** `SOCKET_TIMEOUT = 5s`, `BLOCK_CHUNK_MS = 1000ms` (`XREAD` chunk inside socket timeout), `PRESENCE_TTL = 90s` ([store.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py) `lines 30-34`).
- **Wake & Wait Caps:** `WAKE_MAX_POSTS = 100`, `WAKE_MAX_BYTES = 200 * 1024` (`204,800 B`) in [worker.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) (`lines 65-66`); matching `WAIT_MAX_POSTS = 100`, `WAIT_MAX_BYTES = 200 * 1024` in [cli.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/cli.py) (`lines 21-22`).
- **Spawn Locks & Rollover:** `LOCK_LIFE = 120s`, `LOCK_WAIT = 50s` ([spawn.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) `lines 23-24`), `SPAWN_BACKLOG = 20` ([store.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py) `line 42`), `BUSY_DAY_POSTS = 1500` (`line 1390`), `ROLL_UNREAD_CAP = 100` (`line 1392`).
- **Coalescing & Context Rotation:** `coalesce_seconds = 3` ([config.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py) `line 332`), `COALESCE_MAX_SECS = 10.0` ([worker.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) `line 63`), `cold_minutes = 60`, `cold_context_tokens = 150_000`, `compact_tokens = 400_000` ([config.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py) `lines 327-329`).

#### C. Exit Codes & Seatbelt / `agy` Boundaries

| Exit / Constant | Value | Meaning & Architectural Rule |
|---|---|---|
| `RC_DELIVERED` | `0` | Matching addressed message delivered on `wait`/`poll` ([store.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py) `line 50`). |
| `RC_NONE` | `10` | Timeout reached with no matching message (`line 51`). |
| `RC_SHUTDOWN` | `11` | `"__SHUTDOWN__"` control sentinel delivered (`line 52`). |
| Duplicate Worker | `3` | `swarm spawn` detects an already-running live process for `--as <agent>` ([spawn.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) `lines 226-233`). |
| macOS Seatbelt Active | `4` | `libSystem.B.dylib:sandbox_check(os.getpid(), None, 0) != 0` ([spawn.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py) `lines 209-223`); **`IC-3` mandates running Coordinator + `swarm spawn` outside Seatbelt**. |
| `local.EXIT_REFUSED` | `5` | Room `local` policy (`only`) rejects all candidate cloud seats ([local.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/local.py) `line 24`). |
| `IDLE_EXIT` | `124` | Seat silent past `SWARM_SEAT_TIMEOUT=7200s` ([worker.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) `lines 62, 795-796`). |

**Antigravity `agy` Seat Boundary ([worker.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py) `lines 42-50, 1904-2007`, [config.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py) `lines 392-393`):** In `agent-swarm 0.1.0`, `writes(seat_cfg)` defaults to `False` when `kind == "agy"`. A read-only `agy_seat` passes `AGY_NOTE` (*"You cannot run tools or read files in this seat: do not call any tool..."*) plus a `workspace_snapshot()` capped at `SNAPSHOT_LIMIT = 60_000` bytes inside an argv payload capped at `AGY_ARGV_LIMIT = 120_000` bytes (staying safely below Linux `MAX_ARG_STRLEN` 128 KiB and macOS `ARG_MAX`) via `agy --sandbox --mode plan --disable-slash-commands --output-format json --print=<text>`. Writable `agy` seats (`writes: true`) pass `--dangerously-skip-permissions` while still respecting `AGY_ARGV_LIMIT = 120_000`. Consequently, M1 restricts default `agy` seats in `swarm` to read-only review/planning, routing code-editing worktrees to writable `claude`/`codex`/`omp` seats or native Antigravity `agy -p`/`agy acp` (per `IC-3` and M3).

### 6.2 `agent-swarm` Room Bus vs. Standard Redis Streams Consumer Groups (`IC-1` Bridge)

`agent-swarm` intentionally avoids competing-consumer `XREADGROUP` on `swarm:stream:<room>` because every agent in a room needs an independent view of shared coordination history rather than load-balanced message stealing. Conversely, the **Discord ↔ Coordinator bridge (`IC-1`)** requires competing-consumer reliability and Pending Entries List (PEL) crash recovery on `discord:inbound:<task_id>` and `discord:outbound:<task_id>` ([Redis Streams Docs](https://redis.io/docs/latest/develop/data-types/streams/)):

| Dimension | `agent-swarm` Room Bus (`swarm:stream:<room>`) | Standard Redis Streams Consumer Group (`discord:*:<task_id>`) |
|---|---|---|
| **Delivery Semantics** | Fan-out pub/sub + addressing (`--to`, `--cc`, `@group`, `all`); every agent keeps its own read offset (`swarm:cursor:<room>:<agent>`). | Competing consumers in a group (`XGROUP CREATE`); each message delivered to one worker via `XREADGROUP GROUP <g> <c> ... >`. |
| **Crash / Stall Recovery** | Cursor committed *only after* wake completes; respawn preserves cursor & `notes` (`16 KiB`); `stalled_room()` alerts after `15m`. | PEL records un-ACKed IDs; `XACK` confirms completion; recovery sweeps orphaned entries via `XAUTOCLAIM <stream> <group> <consumer> <min-idle-ms> 0-0`. |
| **Blocking & Presence** | `XREAD` with `BLOCK_CHUNK_MS=1000ms` inside `SOCKET_TIMEOUT=5s`; refreshes `swarm:presence:<room>:<agent>` (`PRESENCE_TTL=90s`). | `XREADGROUP ... BLOCK <ms>`; consumer health monitored via `XPENDING` idle duration. |
| **Backlog & Rollover** | `WakeCollector` caps wakes at `WAKE_MAX_POSTS=100` / `WAKE_MAX_BYTES=200 KiB`; `swarm room roll OLD NEW` (`>1500` posts/24h) migrates state & archives old keys. | `XTRIM ... MAXLEN ~` or `MINID` after `XACK` so in-flight PEL messages are never evicted prematurely. |

**`IC-1` Bridge Implementation:**
1. **Initialize Consumer Groups per Task:**
   ```bash
   redis-cli XGROUP CREATE "discord:inbound:${TASK_ID}"  "bridge-workers" "$" MKSTREAM
   redis-cli XGROUP CREATE "discord:outbound:${TASK_ID}" "discord-bridge" "$" MKSTREAM
   ```
2. **Inbound (Discord → Swarm):** The Discord Bot validates `/steer`, `/approve`, `/abort`, or thread replies (`IC-4`) and pushes normalized `IC-1` JSON via `XADD discord:inbound:<task_id> * payload <json>`. The Coordinator bridge reads via `XREADGROUP GROUP bridge-workers bridge-1 COUNT 10 BLOCK 1000 STREAMS discord:inbound:<task_id> >`, dispatches `swarm --room "$R" send --from operator --to coordinator --kind msg --topic discord-dir -` (or `--kind question` when routing a blocking query), and calls `XACK` (running `XAUTOCLAIM ... 60000 0-0` on startup/timer for crash recovery).
3. **Outbound (Swarm → Discord):** The bridge tails `swarm --room "$R" wait --as discord-bridge --wake-kinds question,verdict,done,system,blocked --timeout 60 --json`, translates posts into `IC-1` JSON envelopes, and `XADD`s to `discord:outbound:<task_id>` for the Discord Bot's rate-limited coalescer (`>= 1500ms` debounce).

### 6.3 Swarm Bus, Cursor Wakeup & Verifier Routing (`R4-F15`)

```mermaid
flowchart LR
    subgraph DiscordBridge ["Discord to Swarm IC-1 Bridge"]
        DIn["discord:inbound:task_id (XREADGROUP / XACK / XAUTOCLAIM)"]
        Adapter["IC-1 Envelope Translator (task_YYYYMMDD_short_uuid)"]
        DOut["discord:outbound:task_id (Coalesced >=1500ms + XACK)"]
        DIn --> Adapter
        Adapter --> DOut
    end

    subgraph SwarmRoom ["agent-swarm Room Bus (swarm:stream:room)"]
        Stream["Redis Stream: swarm:stream:room (XADD *)"]
        Locks["Atomic Spawn Locks: lock:spawn:room + lock:pool:pool (LOCK_LIFE=120s)"]
        Cursors["Per-Agent State: swarm:cursor / swarm:presence (TTL=90s) / swarm:notes (16 KiB)"]
        Stream --- Cursors
    end

    subgraph Workers ["2-6 Disjoint Track Workers + 1:2-4 Verifier"]
        Coord["Coordinator (swarm wait --wake-kinds question,verdict,done)"]
        W1["Track Worker 1 (claude/codex/omp, writable worktree)"]
        W2["Track Worker 2 (agy snapshot<=60KB or local isolated)"]
        Ver["Verifier / Verifier-Lite (cross-vendor penalty=40)"]
    end

    Adapter <-->|"swarm send / wait"| Stream
    Coord -->|"swarm spawn (exit 4 if Seatbelt)"| Locks
    Locks --> W1
    Locks --> W2
    Locks --> Ver
    Stream -->|"--to (max 2) Wakes immediately (RC_DELIVERED=0)"| W1
    Stream -->|"--cc / --kind fyi or ack Held until next wake (100 posts / 200 KiB)"| W2
    W1 -->|"Commit SHA + Proof"| Ver
    Ver -->|"--kind verdict --status CHANGES_NEEDED --to owner --cc coordinator"| Stream
    Ver -->|"--kind verdict --status PASS --to coordinator --cc owner"| Stream
    Stream --> Coord
```

### 6.4 Verified `swarm 0.1.0` Operational Runbook

Direct inspection of [cli.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/cli.py) (`[L7]`) and [swarm/SKILL.md](/Users/jeff/.gemini/config/skills/swarm/SKILL.md) (`[L8]`) confirms two critical CLI realities: **(1)** there is **no** `swarm room create` command (rooms initialize implicitly on the first `title` or `join` write, while `swarm room roll OLD NEW` rotates busy rooms), and **(2)** the posting subcommand is `swarm send` (there is **no** `swarm post` subcommand). Note also `verifier_vendor_penalty = 40` in [config.py](/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py) (`[L5]`) encourages cross-vendor verifier assignment (e.g., `codex` or `agy` verifying `claude` tracks).

```bash
# 1. Initialize room outside macOS Seatbelt (prevents spawn exit 4)
R="task_20261205_a1b2c3"
swarm --room "$R" title "Auth refactor: sessions + API + UI"
swarm --room "$R" join --as coordinator --role coordinator --harness claude --model claude-sonnet-5-5
swarm --room "$R" state --as coordinator waiting --doing "sharding 3 file-disjoint tracks"

# 2. Provision 2-6 file-disjoint IC-2 worktrees
git worktree add --lock --reason "swarm:${R}:track-db"  -b "swarm/${R}/track-db"  ".worktrees/${R}/track-db"  main
git worktree add --lock --reason "swarm:${R}:track-api" -b "swarm/${R}/track-api" ".worktrees/${R}/track-api" main
git worktree add --lock --reason "swarm:${R}:track-ui"  -b "swarm/${R}/track-ui"  ".worktrees/${R}/track-ui"  main

# 3. Spawn track workers + 1 verifier per 2-4 workers (verifier-lite for routine PRs; verifier for security/concurrency)
swarm spawn --room "$R" --as track-db --role worker --group workers --track "DB schema" \
  --workspace ".worktrees/${R}/track-db" --brief "briefs/track-db.md"
swarm spawn --room "$R" --as track-api --role worker --group workers --track "Auth API" \
  --workspace ".worktrees/${R}/track-api" --brief "briefs/track-api.md"
swarm spawn --room "$R" --as track-ui --role worker --group workers --track "Auth UI" \
  --workspace ".worktrees/${R}/track-ui" --brief "briefs/track-ui.md"
swarm spawn --room "$R" --as verifier-1 --role verifier --track "Auth API" \
  --workspace ".worktrees/${R}/track-api" --base main --brief "briefs/verifier.md"

# 4. Low-wakeup routing:
#    - `--to` supports max 2 recipients (>2 emits CLI lint warning) and wakes immediately.
#    - `--cc` and `--kind fyi|ack` NEVER wake; held messages ride along with next wake (100 posts / 200 KiB cap).
swarm send --room "$R" --from coordinator --to track-api --cc verifier-1 --kind msg --topic api-kickoff \
  "Contracts frozen in contracts.sha256; Prism mock live on :4010."

# 5. Verifier issues explicit verdict (or silent NO_REPLY if nothing requires action)
swarm send --room "$R" --from verifier-1 --to coordinator --cc track-api --kind verdict \
  --sha 9f3c1e7a4b2d8019c5e6f7a8b9c0d1e2f3a4b5c6 --status PASS \
  "18/18 pytest-bdd contract tests + Schemathesis fuzz + mutmut score 89% passed."

# 6. Coordinator waits quietly, rolls >1500 posts/24h rooms, verifies, and closes
swarm --room "$R" wait --as coordinator --wake-kinds question,verdict,done,system,blocked --timeout 1800
# If swarm rooms warns BUSY_DAY_POSTS (>1500/24h):
swarm room roll "$R" "${R}-2"
# Live terminal inspection:
swarm board --room "$R"    # or: swarm view hive --room "$R"
# Final verification & graceful worker stop:
swarm --room "$R" verify track-api
swarm --room "$R" stop track-api "verified and ready to restack"
swarm done --room "$R" --from coordinator "All tracks verified and stacked."
```

---

## 7. Stacked Branches, Cascading Rebase, Stack-Aware CI & Merge Queue (`R1-F7`, `R1-F8`)

### 7.1 The `git-rebase(1)` Linked-Worktree Exclusion & `IC-2` Park/Detach Protocol

Breaking large features into reviewable multi-stage PRs (`stack/epic/stage-1-db` → `stack/epic/stage-2-api` → `stack/epic/stage-3-ui`) requires cascading rebases whenever `main` advances or a reviewer requests edits on Stage 1. Local inspection of `git-rebase(1)` (`git 2.39.2`) reveals a hard constraint ([git-rebase(1)](https://git-scm.com/docs/git-rebase)):

> *"--update-refs, --no-update-refs: Automatically force-update any branches that point to commits that are being rebased. **Any branches that are checked out in a worktree are not updated in this way.**"*

If Swarm track branches remain checked out inside `.worktrees/<task_id>/<track>/`, running `git rebase --update-refs origin/main` silently skips updating those branch pointers—leaving PR #1 and PR #2 pointing at stale pre-rebase commits. Therefore, `IC-2` mandates a **two-phase separation** enforced by an explicit **Worktree Park/Detach Protocol** before any cascading rebase:

```bash
# 1. Confirm every Swarm worker is stopped and track trees are clean & pushed
git -C ".worktrees/${TASK_ID}/track-api" status --short

# 2. Park/detach EVERY linked worktree holding a swarm/* or stack/* branch (preserves files & container volumes)
git worktree list --porcelain \
  | awk '/^worktree /{wt=substr($0, 10)} /^branch refs\/heads\/(swarm|stack)\//{print wt}' \
  | xargs -I{} git -C "{}" switch --detach HEAD

# 3. Run cascading rebase in a single dedicated restack worktree (or main repo)
git fetch origin main
git checkout "stack/epic/stage-2-ui"
git rebase --update-refs origin/main

# 4. Push all updated stack branch pointers safely using lease protection
git push --force-with-lease origin \
  "stack/epic/stage-1-api" "stack/epic/stage-2-ui"

# 5. Clean up parked swarm track worktrees once stack PRs are submitted
git worktree unlock ".worktrees/${TASK_ID}/track-api" 2>/dev/null || true
git worktree remove --force ".worktrees/${TASK_ID}/track-api"
```

### 7.2 Stacking CLI Comparison

| Tool | Stack Creation | Cascading Restack | PR Submission | Sync & Cleanup | Linked-Worktree Handling |
|---|---|---|---|---|---|
| **Vanilla Git (`>=2.38`)** | `git checkout -b stack/s2` | `git rebase -i --update-refs origin/main` | `gh pr create --base stack/s1` | `git fetch && git branch -d` | Skips branches checked out in linked worktrees ([git-rebase(1)](https://git-scm.com/docs/git-rebase)) |
| **`git-spice` (`gs`)** | `gs branch create` (`gs bc`) | `gs stack restack` (`gs sr`) | `gs stack submit` (`gs ss`) | `gs repo sync` (`gs rs`) | `git config spice.repoSync.detachWorktrees true` auto-detaches worktrees holding merged branches ([git-spice](https://abhinav.github.io/git-spice/)) |
| **Graphite (`gt`)** | `gt create -am "msg"` | `gt restack` | `gt submit --stack` (`-s`) | `gt sync` | Single-worktree stack model; requires stack branches detached elsewhere ([Graphite](https://graphite.com/docs)) |
| **GitHub `gh-stack`** | `gh stack init --base main` + `gh stack add` | `gh stack rebase [--upstack\|--downstack]` | `gh stack submit [--auto\|--open]` + `gh stack push` | `gh stack sync` | Requires Git `>=2.36` & `gh` CLI; park linked worktrees before `gh stack rebase` ([gh-stack](https://github.com/github/gh-stack)) |

### 7.3 Stack-Aware CI Gating & GitHub Merge Queue (`R1-F8`)

To merge multi-stage stacks safely at high concurrency without broken intermediate commits on `main`, repository branch protection and GitHub Actions follow GitHub's stack-aware Merge Queue contract ([GitHub Stacked PRs](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-stacked-pull-requests), [GitHub Merge Queue](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-a-pull-request-with-a-merge-queue)):

1. **Dual CI Triggers (`pull_request` + `merge_group`):** GitHub Actions workflows **must** subscribe to both `pull_request` (fast author/verifier feedback on the branch diff) and `merge_group` (final merge-commit validation inside the Merge Queue against the live `main` + preceding queued PRs).
2. **In-Order Atomic Enqueue:** PR #1 (`stack/epic/stage-1-api` → `main`) and PR #2 (`stack/epic/stage-2-ui` → `stack/epic/stage-1-api`) are added to the Merge Queue contiguously in dependency order; PR #2 cannot bypass PR #1.
3. **+50% Merge-Group Size Buffer:** To keep a multi-stage stack atomic in a single merge group, GitHub Merge Queue permits a merge group to exceed its configured max PR count by up to **50%**; stacks larger than the +50% buffer are deferred atomically together to the next consecutive merge group ([GitHub Stacked PRs](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-stacked-pull-requests)).
4. **Linear History & Required Checks:** All PRs in the stack require green status checks, required human/verifier approvals, and linear history (squash or rebase merge) before entering the queue.
5. **Cascading Ejection:** If PR #1 fails `merge_group` checks, hits a merge conflict with `main`, or is manually dequeued, GitHub automatically ejects PR #2 (and every dependent PR above PR #1 in the stack) from the queue ([GitHub Stacked PRs](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-stacked-pull-requests), [GitHub Merge Queue](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-a-pull-request-with-a-merge-queue)).

### 7.4 Multi-Stage Stacked Branches, Worktree Park & Merge Queue Flow (`R4-F18`)

```mermaid
gitGraph
    commit id: "main-init"
    branch "swarm/task_20261205_a1b2c3/api"
    checkout "swarm/task_20261205_a1b2c3/api"
    commit id: "api-1-contract"
    commit id: "api-2-impl"
    branch "stack/epic/stage-1-api"
    checkout "stack/epic/stage-1-api"
    commit id: "pr1-ready" tag: "PR #35;1"
    branch "stack/epic/stage-2-ui"
    checkout "stack/epic/stage-2-ui"
    commit id: "ui-1-views"
    commit id: "pr2-ready" tag: "PR #35;2"
    checkout main
    commit id: "upstream-hotfix"
    checkout "stack/epic/stage-1-api"
    commit id: "review-fix-1"
    checkout "stack/epic/stage-2-ui"
    commit id: "restacked-update-refs" tag: "rebased"
    checkout main
    merge "stack/epic/stage-1-api" tag: "MQ-1"
    merge "stack/epic/stage-2-ui" tag: "MQ-2"
```

---

## Cited Sources

### Local Inspected Source Files, Specs & Manpages
- **`[L1]`** `/Users/jeff/.gemini/antigravity/scratch/teamwork/24dd53df-fc5f-43b6-abf5-c8450dda69b4/.agents/teamwork/PROJECT.md` (Cross-plane interface contracts `IC-1`..`IC-5` and feature inventory)
- **`[L2]`** `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/store.py` (`agent-swarm 0.1.0` Redis keys, `PRESENCE_TTL=90s`, `BLOCK_CHUNK_MS=1000ms`, `SOCKET_TIMEOUT=5s`, `RC_*`, `BUSY_DAY_POSTS=1500`, `roll_room`)
- **`[L3]`** `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/spawn.py` (`LOCK_LIFE=120s`, `LOCK_WAIT=50s`, `spawn_locks`, macOS `sandbox_check` exit `4`, duplicate worker exit `3`)
- **`[L4]`** `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/worker.py` (`WAKE_MAX_POSTS=100`, `WAKE_MAX_BYTES=200 KiB`, `COALESCE_MAX_SECS=10.0`, `IDLE_EXIT=124`, `AGY_NOTE`, `SNAPSHOT_LIMIT=60_000`, `AGY_ARGV_LIMIT=120_000`, `agy_seat`)
- **`[L5]`** `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/config.py` (`writes()`, `coalesce_seconds=3`, `cold_minutes=60`, `cold_context_tokens=150_000`, `compact_tokens=400_000`, `verifier_vendor_penalty=40`)
- **`[L6]`** `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/local.py` (`EXIT_REFUSED=5`)
- **`[L7]`** `/Users/jeff/.gemini/antigravity/scratch/swarm/src/swarm/cli.py` (`swarm send`, `swarm spawn`, `swarm wait`, `swarm room roll`, `swarm board`, `swarm view`, `--to` recipient cap warning)
- **`[L8]`** `/Users/jeff/.gemini/config/skills/swarm/SKILL.md` (2–6 disjoint tracks, 1:2–4 verifier ratio, `verifier-lite` vs `verifier`, low-wakeup conventions)
- **`[L9]`** Local `uv 0.11.13` CLI help (`uv help venv`, `uv sync --help` — `--link-mode clone|hardlink|copy|symlink`, `--locked`/`--frozen`) and local `git 2.39.2 (Apple Git-143)` manpages (`git-worktree(1)`, `git-stash(1)`, `git-rebase(1)`)

### External Official Documentation
- Vite Server Options (`server.ws`, `server.hmr`, `server.watch`, `server.allowedHosts`): https://vite.dev/config/server-options
- Vite HMR Client API (`import.meta.hot`): https://vite.dev/guide/api-hmr
- Tilt Live Update & Tiltfile Reference (`live_update`, `fall_back_on`, `restart_container`, `ext://restart_process`): https://docs.tilt.dev/
- Tilt `restart_process` Extension (`docker_build_with_restart`, `custom_build_with_restart`): https://github.com/tilt-dev/tilt-extensions/tree/master/restart_process
- Skaffold File Sync Documentation (`manual`, `infer`, `auto`, `tar`/UID constraints): https://skaffold.dev/docs/filesync/
- Skaffold YAML Configuration Reference (`skaffold/v4beta14`): https://skaffold.dev/docs/references/yaml/
- mirrord Configuration Getting Started (SIP caveat, `steal`/`mirror`): https://metalbear.com/mirrord/docs/config
- mirrord Configuration Reference (`http_filter`, `outgoing.filter`, `fs.mode`): https://metalbear.com/mirrord/docs/reference/configuration
- Git Worktree Reference (`git-worktree(1)` — `refs/worktree/*`, `extensions.worktreeConfig`, `--porcelain -z`, `--lock`, `remove`): https://git-scm.com/docs/git-worktree
- Git Stash Reference (`git-stash(1)` — `refs/stash`, `git stash create`): https://git-scm.com/docs/git-stash
- Git Update-Ref Reference (`git-update-ref(1)`): https://git-scm.com/docs/git-update-ref
- Git Reset Reference (`git-reset(1)`): https://git-scm.com/docs/git-reset
- Git Clean Reference (`git-clean(1)`): https://git-scm.com/docs/git-clean
- Git GC Reference (`git-gc(1)` — `gc.worktreePruneExpire`): https://git-scm.com/docs/git-gc
- Git Rebase Reference (`git-rebase(1)` — `--update-refs` linked-worktree exclusion): https://git-scm.com/docs/git-rebase
- `uv` Cache & Link Modes Documentation: https://docs.astral.sh/uv/concepts/cache/
- `pnpm` Symlinked `node_modules` & Content-Addressable Store: https://pnpm.io/symlinked-node-modules-structure
- GitHub Spec Kit (`specify-cli`, `.specify/`, `/speckit.*`, `[P]` tasks, `check-prerequisites`): https://github.com/github/spec-kit
- OpenSpec Documentation (`openspec init`, `validate`, `archive`, `config profile`, `/opsx:*`): https://openspec.dev/docs
- OpenSpec Source & Delta Spec Format (`ADDED`/`MODIFIED`/`REMOVED`/`RENAMED`, `bulk-archive`): https://github.com/Fission-AI/OpenSpec
- OpenAPI Specification v3.1.0 (`jsonSchemaDialect`, `webhooks`, Draft 2020-12 alignment): https://spec.openapis.org/oas/v3.1.0.html
- Redocly CLI Documentation: https://redocly.com/docs/cli/
- Stoplight Spectral Documentation: https://docs.stoplight.io/docs/spectral/674b27b261c3c-overview
- `openapi-typescript` Documentation: https://openapi-ts.dev/
- Stoplight Prism Mock Server Documentation: https://docs.stoplight.io/docs/prism/674b27b261c3c-overview
- Schemathesis Documentation (`uvx schemathesis run`, Docker): https://schemathesis.readthedocs.io/
- AsyncAPI Specification v3.1.0 (`channels`, `operations`, `messages`): https://www.asyncapi.com/docs/reference/specification/v3.1.0
- AsyncAPI CLI (`@asyncapi/cli`, `asyncapi validate`): https://github.com/asyncapi/cli
- JSON Schema Draft 2020-12 Specification: https://json-schema.org/specification
- Ajv JSON Schema Validator (`Ajv2020`, `ajv-cli --spec=draft2020`, `ajv-formats`): https://ajv.js.org/
- Python `jsonschema` (`Draft202012Validator`): https://python-jsonschema.readthedocs.io/
- Cucumber Gherkin Reference: https://cucumber.io/docs/gherkin/reference/
- Pytest-BDD Documentation: https://pytest-bdd.readthedocs.io/
- Redis Streams & Consumer Groups (`XGROUP CREATE`, `XREADGROUP`, `XACK`, `XAUTOCLAIM`): https://redis.io/docs/latest/develop/data-types/streams/
- `git-spice` (`gs`) Documentation & `spice.repoSync.detachWorktrees`: https://abhinav.github.io/git-spice/
- Graphite CLI (`gt`) Documentation: https://graphite.com/docs
- GitHub `gh-stack` CLI Extension: https://github.com/github/gh-stack
- GitHub Docs — Merging Stacked Pull Requests & Merge Queue: https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-stacked-pull-requests
- GitHub Docs — Managing a Merge Queue: https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-a-pull-request-with-a-merge-queue
