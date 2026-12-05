# R2 Antigravity Harness & Multi-Model Orchestration

This document specifies Requirements `R2-F1` through `R2-F14` detailing native Google Antigravity capabilities, multi-vendor `swarm` coordination, `swarm-headroom` quota routing, sidecar OpenAI-compatible gateways, and unified observability.

## Architecture Overview & ToS Boundary

The multi-model plane separates **native Antigravity execution** (`agy -p`, `agy acp`, Antigravity Python SDK) from **sibling multi-vendor `swarm` seats** (`claude`, `codex`, `omp`, `cmd`) coordinated over Redis Streams (`IC-3`). In strict compliance with Antigravity Terms of Service (`R2-F9`), this architecture **never extracts OAuth tokens** and **never wraps `agy` as a raw OpenAI-compatible proxy**; all Antigravity invocations execute unmodified `agy -p` / `agy acp` / SDK entrypoints [99].

## R2-F1 to R2-F9: Antigravity Harness Native Capabilities

Antigravity natively orchestrates Google Gemini 4 (`neon`, `carbon`, `hydrogen`, `argon`), Gemini 3.x, and Anthropic Claude 5.5 (`sonnet-5-5`, `opus-5-5`) with granular thinking/effort levels (`low`, `medium`, `high`, `xhigh`, `max`) while enforcing the platform boundary of zero native OpenAI GPT/Codex models and zero App/CLI BYOK (`R2-F1`). Dual-model **Orchestrator** mode (`R2-F2`) pairs Planner + Executor agents with automatic handoff on verification failure, respecting Enterprise/ADC constraints (`gemini-pro-orchestrator`: Carbon High + Hydrogen High; `/effort` limits).

For programmatic and local model workloads (`R2-F3`), the Antigravity Python SDK exposes `LiteRTAgentConfig` (on-device `.litertlm` via Metal/CUDA/NPU with 64k KV compaction) and `LocalOpenAIAgentConfig` (`base_url` + `model` targeting Ollama, LM Studio, vLLM, or sidecar gateways, accounting for GitHub Issue #127 auth header handling and `~` path expansion). Headless automation (`R2-F4`) uses `agy -p` with `--output-format stream-json`, `--input-format stream-json`, `--json-schema`, `--model`, `--effort`, and `--print-timeout`. IDE integration (`R2-F5`) runs `agy acp` as a JSON-RPC stdio server for Zed, JetBrains, Xcode, Android Studio, and VS Code with `agy acp --login` credential reuse.

Native agent workflows (`R2-F6`) combine `invoke_subagent` (max depth 10; `inherit`/`branch`/`share`), `/swarm` shared boards, `/run-workflow` Python `parallel()`/`pipeline()`, and `/teamwork` phase gates. External tools attach through `mcp_config.json` (`R2-F7`) using `stdio` and Streamable HTTP with lazy schema caching (`call_mcp_tool`) vs `eager: true`, OAuth PKCE/ADC, `ui://` MCP Apps, and `180s`/`300s` timeouts. Policy enforcement (`R2-F8`) hooks into `hooks.json` (`SessionStart`, `PreToolUse`, `PostToolUse`, `PreInvocation`, `PostInvocation`, `Stop`). Authentication (`R2-F9`) spans OAuth, `GEMINI_API_KEY`, Pay-As-You-Go, and Enterprise ADC (`AGY_ADC_AUTH=true`) with 5h/weekly quota meters.

```mermaid
C4Context
    title Antigravity Multi-Provider Harness Context
    Person(dev, "Developer", "Directs tasks via Antigravity or Discord")
    System_Boundary(harness, "Multi-Model Control Plane") {
        System(agy, "Antigravity Harness", "Native Gemini 4 and Claude 5.5 via agy -p / ACP")
        System(swarm, "Swarm Redis Bus", "Multi-vendor seat routing and headroom")
        System(gw, "Sidecar LLM Gateway", "LiteLLM or Bifrost with OTel and Langfuse")
    }
    System_Ext(providers, "External Providers", "OpenAI Codex, Anthropic, OpenRouter, Ollama")
    Rel(dev, agy, "Directs")
    Rel(agy, swarm, "Coordinates seats", "Redis Streams")
    Rel(swarm, gw, "Routes omp/cmd/SDK", "OpenAI HTTP")
    Rel(gw, providers, "Calls with cooldowns", "HTTPS")
```

## R2-F10 to R2-F14: Multi-Model Swarm Seats, Headroom & Sidecar Gateway

Cross-vendor orchestration bridges all five `agent-swarm` seat adapters (`claude`, `codex`, `omp`, `agy`, `cmd`) (`R2-F10`). When dispatching `agy` headlessly, the worker strictly enforces `SNAPSHOT_LIMIT=60_000` (60 KB snapshot cap) and `AGY_ARGV_LIMIT=120_000`, distinguishing read-only seats (`writes: false` / `--mode plan --sandbox`) from writable seats (`--dangerously-skip-permissions`).

Seat selection (`R2-F11`) maps tasks across intelligence bands (`simple: 24-40`, `worker: 41-55`, `deep: 56-62`, `verifier: 56-62`, `verifier-lite: 48-55`) tuned with `pareto_weight: 30`, `spread_penalty: 10`, and `verifier_vendor_penalty: 40`. Quota awareness (`R2-F12`) relies on `swarm-headroom` zero-token probes (`claude -p /usage`, `codex app-server`, `agy -p /quota`) scored by `free% - daily_pct * days_left`, triggering `failover: true` (1/hr) or spillover into `local: true` pools (`mlx-serve`, `Ollama`, `vLLM`, `LM Studio`, `llama.cpp`) scrubbed via `isolate.py`. Context hygiene (`R2-F13`) sets `cold_minutes: 60`, `cold_context_tokens: 150000`, `compact_tokens: 400000`, `idle_compact_tokens: 120000`, and `coalesce_seconds: 3`. Non-native seats route through **LiteLLM** / **Bifrost** + **OpenRouter** (`R2-F14`) with `cooldown_time`, `fallbacks`, `context_window_fallbacks`, and **OpenTelemetry** + **Langfuse** tracing.
