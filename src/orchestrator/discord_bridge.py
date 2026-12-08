"""IC-4: Discord Gateway v10 WebSocket Bot, Rate-Limit Coalescer, and Artifact Uploader."""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import re
import secrets
import shutil
import subprocess
import uuid
import sys
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import websockets

from orchestrator.config import OrchestratorConfig
from orchestrator.discovery import DiscoveryManager
from orchestrator.ic1 import (
    EventActor,
    EventPayload,
    RedisEventBus,
    TaskEventEnvelope,
    generate_task_id,
    infer_task_name,
    open_artifact_nofollow,
)
from orchestrator.mention_router import (
    RoutedIntent,
    is_plan_revision_intent,
    route_mention_intent,
    strip_bot_mention,
)
from orchestrator.ops_healer import OpsHealer
from orchestrator.planner import (
    TASK_PLANS_REDIS_KEY,
    THREAD_PLANS_REDIS_KEY,
    PlanManager,
    format_plan_card_markdown,
)
from orchestrator.preview import PREVIEWS_REDIS_KEY, PreviewManager, ensure_preview_config
from orchestrator.projects import ProjectConfig, ProjectRegistry

DISCORD_API_BASE = "https://discord.com/api/v10"
DISCORD_GATEWAY_URL = "wss://gateway.discord.gg/?v=10&encoding=json"
DISCORD_MAX_UPLOAD_BYTES = 20 * 1024 * 1024  # 20 MiB default cap (Sep 3, 2026)
ALLOWED_MENTIONS_NONE: dict[str, Any] = {"parse": [], "replied_user": False}

# Gateway Intents: GUILDS (1<<0) | GUILD_MESSAGES (1<<9) | GUILD_MESSAGE_REACTIONS (1<<10) | MESSAGE_CONTENT (1<<15)
DEFAULT_INTENTS = (1 << 0) | (1 << 9) | (1 << 10) | (1 << 15)

SLASH_COMMANDS: list[dict[str, Any]] = [
    {
        "name": "task",
        "description": "Start a new orchestrated AI development task",
        "options": [
            {"name": "prompt", "description": "What should the team build or fix?", "type": 3, "required": True},
            {
                "name": "runner",
                "description": "Execution harness (auto, claude, or agy)",
                "type": 3,
                "required": False,
                "choices": [
                    {"name": "Auto", "value": "auto"},
                    {"name": "Claude Code (claude)", "value": "claude"},
                    {"name": "Antigravity (agy)", "value": "agy"},
                ],
            },
            {
                "name": "mode",
                "description": "Single track or 2-track A/B experiment with Blind Verifier",
                "type": 3,
                "required": False,
                "choices": [
                    {"name": "Auto", "value": "auto"},
                    {"name": "Single track", "value": "single"},
                    {"name": "Competing experiment (2 tracks)", "value": "experiment"},
                ],
            },
            {"name": "parent_task_id", "description": "Optional parent task_id if this is a subtask", "type": 3, "required": False},
            {"name": "depends_on", "description": "Optional comma-separated task_ids this task depends on", "type": 3, "required": False},
            {
                "name": "browser_verify",
                "description": "Run live headless Chrome verification against the preview URL before review",
                "type": 5,
                "required": False,
            },
            {
                "name": "clarify",
                "description": "Ask clarifying questions before building (auto on empty repos)",
                "type": 5,
                "required": False,
            },
        ],
    },
    {
        "name": "plan",
        "description": "Draft a multi-stage Living Plan & ask clarifying questions before writing code",
        "options": [
            {
                "name": "goal",
                "description": "Initiative goal to decompose into a Living Task Graph",
                "type": 3,
                "required": True,
            },
            {
                "name": "project",
                "description": "Project name (defaults to channel project)",
                "type": 3,
                "required": False,
            },
            {
                "name": "auto_advance",
                "description": "Automatically start the next unblocked task after each stage merges",
                "type": 5,
                "required": False,
            },
        ],
    },
    {
        "name": "status",
        "description": "Get live status and latest screenshot for a task",
        "options": [
            {"name": "task_id", "description": "Canonical task ID (optional inside thread)", "type": 3, "required": False},
        ],
    },
    {
        "name": "steer",
        "description": "Send steering direction to a running task",
        "options": [
            {"name": "message", "description": "Direction or adjustment for the agents", "type": 3, "required": True},
            {"name": "task_id", "description": "Canonical task ID (optional inside thread)", "type": 3, "required": False},
        ],
    },
    {
        "name": "approve",
        "description": "Approve a spec or stacked PR gate for execution",
        "options": [
            {"name": "task_id", "description": "Canonical task ID (optional inside thread)", "type": 3, "required": False},
        ],
    },
    {
        "name": "abort",
        "description": "Abort a running task and park its worktrees",
        "options": [
            {"name": "task_id", "description": "Canonical task ID (optional inside thread)", "type": 3, "required": False},
        ],
    },
    {
        "name": "kill",
        "description": "Kill an unviable hypothesis, close its PR, remove worktree, and bank the lesson",
        "options": [
            {"name": "reason", "description": "Why this hypothesis is being killed and what we learned", "type": 3, "required": True},
            {"name": "task_id", "description": "Canonical task ID (optional inside thread)", "type": 3, "required": False},
        ],
    },
    {
        "name": "projects",
        "description": "List registered project channels and their repository roots",
    },
    {
        "name": "project-add",
        "description": "Create #proj-<name> with a local workspace (GitHub repo created only on first code PR)",
        "options": [
            {"name": "name", "description": "Short project name (e.g. webapp)", "type": 3, "required": True},
            {
                "name": "repo",
                "description": "Optional existing GitHub repo (owner/name or URL) or local path; omit to stay local during planning",
                "type": 3,
                "required": False,
            },
            {
                "name": "type",
                "description": "Channel type (default: text)",
                "type": 3,
                "required": False,
                "choices": [
                    {"name": "Text channel", "value": "text"},
                    {"name": "Forum channel", "value": "forum"},
                ],
            },
        ],
    },
    {
        "name": "help",
        "description": "Show available orchestrator commands and workflow tips",
    },
    {
        "name": "dashboard",
        "description": "Get the live public Workflow Dashboard URL",
    },
    {
        "name": "join",
        "description": "Request access to Orchestrator and the GitHub organization",
        "options": [
            {
                "name": "github",
                "description": "Your GitHub username (e.g. octocat)",
                "type": 3,
                "required": True,
            },
        ],
    },
    {
        "name": "preview",
        "description": "Start, check, or stop a live prototype preview URL",
        "options": [
            {
                "name": "target",
                "description": "Project name or task_id (defaults to current #proj-<name> or thread)",
                "type": 3,
                "required": False,
            },
            {
                "name": "action",
                "description": "Preview action (default: start)",
                "type": 3,
                "required": False,
                "choices": [
                    {"name": "Start", "value": "start"},
                    {"name": "Status", "value": "status"},
                    {"name": "Verify in Browser", "value": "verify"},
                    {"name": "Stop", "value": "stop"},
                ],
            },
        ],
    },
    {
        "name": "explore",
        "description": "Spin up 2 clickable throwaway prototypes on live URLs before production code",
        "options": [
            {"name": "goal", "description": "Product idea or UX flow to prototype", "type": 3, "required": True},
            {
                "name": "project",
                "description": "Optional project name (defaults to current #proj-<name>)",
                "type": 3,
                "required": False,
            },
        ],
    },
    {
        "name": "heal",
        "description": "Record an ops incident and trigger an auto-repro + regression-test + fix PR",
        "options": [
            {"name": "error", "description": "Error message, traceback, or failing symptom", "type": 3, "required": True},
            {
                "name": "project",
                "description": "Optional project name (defaults to current #proj-<name>)",
                "type": 3,
                "required": False,
            },
        ],
    },
    {
        "name": "reload",
        "description": "Merge an approved orchestrator task into main, run pytest, and hot-reload the bot",
        "options": [
            {"name": "task_id", "description": "Optional task_id to merge into main before reloading", "type": 3, "required": False},
        ],
    },
]

IC4_FORUM_TAGS: list[dict[str, Any]] = [
    {"name": "queued"},
    {"name": "spec"},
    {"name": "running"},
    {"name": "verifying"},
    {"name": "pr-open"},
    {"name": "blocked"},
    {"name": "done"},
]


def xml_escape(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def wrap_untrusted_input(text: str, user_id: str) -> str:
    """Wrap Discord user text in CSPRNG-nonce tags to mitigate prompt injection."""
    nonce = secrets.token_hex(8)
    escaped = xml_escape(text)
    return f'<discord_user_input trust="untrusted" user_id="{xml_escape(user_id)}" nonce="{nonce}">\n{escaped}\n</discord_user_input nonce="{nonce}">'


def clamp_text(text: str, limit: int = 2000) -> str:
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 15)] + "\n...[truncated]"


@dataclass
class BucketState:
    remaining: int = 5
    reset_at: float = 0.0


@dataclass
class RateLimitCoalescer:
    """Enforces Discord per-bucket headers, >=1500ms status debounce, <=45 req/s global pacer, and 4xx breaker."""

    status_debounce_sec: float = 1.5
    global_max_per_sec: int = 45
    circuit_breaker_limit: int = 1000
    circuit_window_sec: float = 600.0
    buckets: dict[str, BucketState] = field(default_factory=dict)
    last_status_edit: dict[str, float] = field(default_factory=dict)
    _global_timestamps: deque[float] = field(default_factory=deque)
    _non_shared_4xx: deque[float] = field(default_factory=deque)
    _acquire_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def should_debounce_status(self, task_id: str, now: float | None = None) -> bool:
        ts = now if now is not None else time.monotonic()
        last = self.last_status_edit.get(task_id)
        if last is not None and (ts - last) < self.status_debounce_sec:
            return True
        self.last_status_edit[task_id] = ts
        return False

    def record_response(self, bucket_key: str, status_code: int, headers: dict[str, str], now: float | None = None) -> float:
        ts = now if now is not None else time.monotonic()
        lower = {k.lower(): v for k, v in headers.items()}

        if 400 <= status_code < 500 and lower.get("x-ratelimit-scope", "").lower() != "shared":
            self._non_shared_4xx.append(ts)
            while self._non_shared_4xx and (ts - self._non_shared_4xx[0]) > self.circuit_window_sec:
                self._non_shared_4xx.popleft()
            if len(self._non_shared_4xx) >= self.circuit_breaker_limit:
                raise RuntimeError("Discord 4xx circuit breaker tripped (>=1000 non-shared 4xx in 10m)")

        retry_after = 0.0
        if status_code == 429 and "retry-after" in lower:
            retry_after = float(lower["retry-after"]) + 0.05
        elif "x-ratelimit-remaining" in lower and "x-ratelimit-reset-after" in lower:
            rem = int(float(lower["x-ratelimit-remaining"]))
            reset_after = float(lower["x-ratelimit-reset-after"]) + 0.05
            self.buckets[bucket_key] = BucketState(remaining=rem, reset_at=ts + reset_after)
            if rem <= 0:
                retry_after = reset_after
        return retry_after

    async def acquire(self, bucket_key: str) -> None:
        async with self._acquire_lock:
            now = time.monotonic()
            state = self.buckets.get(bucket_key)
            if state and state.remaining <= 0 and state.reset_at > now:
                await asyncio.sleep(state.reset_at - now)

            now = time.monotonic()
            while self._global_timestamps and (now - self._global_timestamps[0]) >= 1.0:
                self._global_timestamps.popleft()
            if len(self._global_timestamps) >= self.global_max_per_sec:
                sleep_for = 1.0 - (now - self._global_timestamps[0]) + 0.01
                if sleep_for > 0:
                    await asyncio.sleep(sleep_for)
            self._global_timestamps.append(time.monotonic())


class DiscordRestClient:
    """Async Discord REST v10 client with O_NOFOLLOW 20 MiB multipart uploads."""

    def __init__(
        self,
        bot_token: str,
        application_id: str,
        repo_root: Path,
        coalescer: RateLimitCoalescer | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.bot_token = bot_token
        self.application_id = application_id
        self.repo_root = repo_root
        self.coalescer = coalescer or RateLimitCoalescer()
        self._client = httpx.AsyncClient(
            base_url=DISCORD_API_BASE,
            headers={"Authorization": f"Bot {bot_token}"},
            transport=transport,
            timeout=30.0,
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def _request(self, method: str, path: str, bucket_key: str, **kwargs: Any) -> dict[str, Any]:
        for attempt in range(3):
            await self.coalescer.acquire(bucket_key)
            resp = await self._client.request(method, path, **kwargs)
            wait = self.coalescer.record_response(bucket_key, resp.status_code, dict(resp.headers))
            if resp.status_code == 429 and attempt < 2:
                await asyncio.sleep(wait or 1.0)
                continue
            resp.raise_for_status()
            if resp.status_code == 204 or not resp.content:
                return {}
            return dict(resp.json())
        raise RuntimeError(f"Discord REST {method} {path} exhausted retries")

    async def open_modal(
        self,
        interaction_id: str,
        interaction_token: str,
        custom_id: str,
        title: str,
        label: str,
        placeholder: str = "",
    ) -> None:
        """Open a Discord Type 9 Modal with one text input field."""
        await self._request(
            "POST",
            f"/interactions/{interaction_id}/{interaction_token}/callback",
            bucket_key="interaction_callback",
            json={
                "type": 9,
                "data": {
                    "custom_id": custom_id,
                    "title": title[:45],
                    "components": [
                        {
                            "type": 1,
                            "components": [
                                {
                                    "type": 4,
                                    "custom_id": "input_text",
                                    "style": 2,
                                    "label": label[:45],
                                    "required": True,
                                    "placeholder": placeholder[:100],
                                }
                            ],
                        }
                    ],
                },
            },
        )

    async def ack_interaction(self, interaction_id: str, interaction_token: str, ephemeral: bool = True) -> None:
        payload: dict[str, Any] = {"type": 5}
        if ephemeral:
            payload["data"] = {"flags": 64}
        await self._request(
            "POST",
            f"/interactions/{interaction_id}/{interaction_token}/callback",
            bucket_key="interaction_callback",
            json=payload,
        )

    async def edit_original_interaction(
        self,
        interaction_token: str,
        content: str,
        embeds: list[dict[str, Any]] | None = None,
        components: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "content": clamp_text(content),
            "allowed_mentions": ALLOWED_MENTIONS_NONE,
        }
        if embeds is not None:
            payload["embeds"] = embeds
        if components is not None:
            payload["components"] = components
        return await self._request(
            "PATCH",
            f"/webhooks/{self.application_id}/{interaction_token}/messages/@original",
            bucket_key="interaction_followup",
            json=payload,
        )

    async def get_current_user(self) -> dict[str, Any]:
        return await self._request("GET", "/users/@me", bucket_key="users_me")

    async def get_channel(self, channel_id: str) -> dict[str, Any]:
        return await self._request("GET", f"/channels/{channel_id}", bucket_key=f"channel:{channel_id}")

    async def register_guild_commands(self, guild_id: str, commands: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
        cmds = commands or SLASH_COMMANDS
        await self.coalescer.acquire("guild_commands")
        resp = await self._client.put(
            f"/applications/{self.application_id}/guilds/{guild_id}/commands",
            json=cmds,
        )
        self.coalescer.record_response("guild_commands", resp.status_code, dict(resp.headers))
        resp.raise_for_status()
        return list(resp.json())

    async def create_task_thread(
        self,
        channel_id: str,
        task_id: str,
        title: str,
        initial_message: str,
        is_forum: bool = True,
        message_id: str | None = None,
    ) -> dict[str, Any]:
        thread_name = f"[{task_id}] {title}"[:100]
        if is_forum:
            return await self._request(
                "POST",
                f"/channels/{channel_id}/threads",
                bucket_key=f"channel:{channel_id}",
                json={
                    "name": thread_name,
                    "message": {
                        "content": clamp_text(initial_message),
                        "allowed_mentions": ALLOWED_MENTIONS_NONE,
                    },
                },
            )
        if message_id:
            thread = await self._request(
                "POST",
                f"/channels/{channel_id}/messages/{message_id}/threads",
                bucket_key=f"channel:{channel_id}",
                json={"name": thread_name},
            )
        else:
            thread = await self._request(
                "POST",
                f"/channels/{channel_id}/threads",
                bucket_key=f"channel:{channel_id}",
                json={
                    "name": thread_name,
                    "type": 11,  # PUBLIC_THREAD
                },
            )
        await self.post_message(str(thread["id"]), initial_message)
        return thread

    async def create_forum_channel(
        self,
        guild_id: str,
        name: str,
        topic: str = "",
    ) -> dict[str, Any]:
        return await self._request(
            "POST",
            f"/guilds/{guild_id}/channels",
            bucket_key=f"guild:{guild_id}:channels",
            json={
                "name": name,
                "type": 15,  # GUILD_FORUM
                "topic": topic[:1024] if topic else None,
                "available_tags": IC4_FORUM_TAGS,
            },
        )

    async def create_text_channel(
        self,
        guild_id: str,
        name: str,
        topic: str = "",
    ) -> dict[str, Any]:
        return await self._request(
            "POST",
            f"/guilds/{guild_id}/channels",
            bucket_key=f"guild:{guild_id}:channels",
            json={
                "name": name,
                "type": 0,  # GUILD_TEXT
                "topic": topic[:1024] if topic else None,
            },
        )

    async def edit_message(
        self,
        channel_id: str,
        message_id: str,
        content: str = "",
        embeds: list[dict[str, Any]] | None = None,
        components: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"allowed_mentions": ALLOWED_MENTIONS_NONE}
        if content:
            payload["content"] = clamp_text(content)
        if embeds is not None:
            payload["embeds"] = embeds
        if components is not None:
            payload["components"] = components
        return await self._request(
            "PATCH",
            f"/channels/{channel_id}/messages/{message_id}",
            bucket_key=f"channel:{channel_id}",
            json=payload,
        )

    async def post_message(
        self,
        channel_id: str,
        content: str,
        artifact_paths: list[str] | None = None,
        embeds: list[dict[str, Any]] | None = None,
        repo_root: Path | None = None,
        allowed_mentions: dict[str, Any] | None = None,
        components: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "content": clamp_text(content) if content else "",
            "allowed_mentions": allowed_mentions if allowed_mentions is not None else ALLOWED_MENTIONS_NONE,
        }
        if embeds is not None:
            payload["embeds"] = embeds
        if components is not None:
            payload["components"] = components
        if not artifact_paths:
            return await self._request(
                "POST",
                f"/channels/{channel_id}/messages",
                bucket_key=f"channel:{channel_id}",
                json=payload,
            )

        target_root = repo_root or self.repo_root
        files: list[tuple[str, tuple[str, bytes, str]]] = []
        attachments_meta: list[dict[str, Any]] = []
        for idx, rel_path in enumerate(artifact_paths[:10]):
            raw = open_artifact_nofollow(target_root, rel_path, max_bytes=DISCORD_MAX_UPLOAD_BYTES)
            filename = Path(rel_path).name
            files.append((f"files[{idx}]", (filename, raw, "application/octet-stream")))
            attachments_meta.append({"id": idx, "filename": filename})

        payload["attachments"] = attachments_meta
        return await self._request(
            "POST",
            f"/channels/{channel_id}/messages",
            bucket_key=f"channel:{channel_id}",
            data={"payload_json": json.dumps(payload)},
            files=files,
        )


class DiscordGatewayClient:
    """Discord Gateway v10 WebSocket client routing commands & thread messages to IC-1."""

    def __init__(
        self,
        config: OrchestratorConfig,
        bus: RedisEventBus,
        rest: DiscordRestClient,
        gateway_url: str = DISCORD_GATEWAY_URL,
        projects: ProjectRegistry | None = None,
        on_inbound: Callable[[TaskEventEnvelope], Awaitable[None]] | None = None,
        mention_use_llm: bool = True,
    ) -> None:
        self.config = config
        self.bus = bus
        self.rest = rest
        self.gateway_url = gateway_url
        self.projects = projects or ProjectRegistry()
        self.on_inbound = on_inbound
        self.mention_use_llm = mention_use_llm
        self.bot_user_id: str = ""
        self.seq: int | None = None
        self.session_id: str | None = None
        self.tracked_threads: dict[str, str] = {}  # thread_id -> task_id
        self.task_threads: dict[str, str] = {}  # task_id -> thread_id
        self.task_repos: dict[str, Path] = {}  # task_id -> project repo_root
        self.task_projects: dict[str, str] = {}  # task_id -> project name
        self.task_titles: dict[str, str] = {}  # task_id -> human-readable inferred title
        self.task_modes: dict[str, str] = {}  # task_id -> task mode (single/standard/experiment/heal/auto)
        self.task_owners: dict[str, str] = {}  # task_id -> Discord user_id
        self.errors_channel_id: str | None = os.getenv("DISCORD_ERRORS_CHANNEL_ID") or None
        self._thread_403_counts: dict[str, int] = {}
        self._recent_error_times: dict[str, float] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self.status_message_ids: dict[str, str] = {}  # task_id -> live status embed message_id
        self.task_history: dict[str, list[str]] = {}  # task_id -> recent 1-line milestones
        self.channel_names: dict[str, str] = {}  # channel_id -> Discord channel name
        self.channel_types: dict[str, int] = {}  # channel_id -> Discord channel type
        self.dynamic_allowed_users: set[str] = set()  # Discord user_ids approved via /join

    def _spawn_bg(self, coro: Awaitable[Any]) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)  # type: ignore[arg-type]
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    def _is_admin_user(self, user_id: str) -> bool:
        allowed = self.config.allowed_user_ids
        return (not allowed) or (user_id in allowed)

    def _is_authorized_user(self, user_id: str) -> bool:
        allowed = self.config.allowed_user_ids
        return (not allowed) or (user_id in allowed) or (user_id in self.dynamic_allowed_users)

    @staticmethod
    def _lookup_github_user(handle: str) -> tuple[int | None, str | None, str | None]:
        """Resolve a GitHub username via `gh api users/<handle>`. Returns (id, login, error)."""
        cleaned = handle.strip().lstrip("@")
        if not re.match(r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?$", cleaned):
            return None, None, "Invalid GitHub username format."
        gh_bin = shutil.which("gh")
        if not gh_bin:
            return None, None, "`gh` CLI is not installed on the host."
        proc = subprocess.run(
            [gh_bin, "api", f"users/{cleaned}"],
            capture_output=True,
            text=True,
            check=False,
            timeout=15,
        )
        if proc.returncode != 0:
            return None, None, f"GitHub user `{cleaned}` was not found."
        try:
            payload = json.loads(proc.stdout)
        except json.JSONDecodeError:
            return None, None, "Could not parse GitHub user response."
        uid = payload.get("id")
        login = payload.get("login")
        if not isinstance(uid, int) or not login:
            return None, None, f"GitHub user `{cleaned}` returned unexpected metadata."
        return uid, str(login), None

    @staticmethod
    def _invite_github_org_member(org: str, github_id: int) -> tuple[bool, str]:
        """Send a GitHub Organization invite via `gh api`. Returns (ok, status_note)."""
        gh_bin = shutil.which("gh")
        if not gh_bin:
            return False, "`gh` CLI is not installed on the host."
        proc = subprocess.run(
            [
                gh_bin,
                "api",
                "-X",
                "POST",
                f"orgs/{org}/invitations",
                "-F",
                f"invitee_id={github_id}",
                "-f",
                "role=direct_member",
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=20,
        )
        combined = f"{proc.stdout}\n{proc.stderr}".strip()
        if proc.returncode == 0:
            return True, f"Sent GitHub org invite to `{org}`."
        lowered = combined.lower()
        if "already a part of this organization" in lowered or "already a member" in lowered:
            return True, f"Already a member of `{org}`."
        if "already been invited" in lowered or "invitation already" in lowered:
            return True, f"GitHub invite to `{org}` was already pending."
        return False, f"GitHub org invite failed: `{combined[:180]}`"

    async def _handle_join_command(
        self,
        interaction_id: str,
        interaction_token: str,
        channel_id: str,
        user: dict[str, Any],
        options: dict[str, Any],
    ) -> None:
        user_id = str(user.get("id", "unknown"))
        username = str(user.get("global_name") or user.get("username") or user_id)
        raw_github = str(options.get("github") or "").strip()
        await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=True)

        gh_id, gh_login, err = await asyncio.to_thread(self._lookup_github_user, raw_github)
        if err or gh_id is None or not gh_login:
            await self.rest.edit_original_interaction(interaction_token, f"❌ {err or 'Invalid GitHub handle.'}")
            return

        org = (getattr(self.config, "github_org", "") or os.environ.get("ORCHESTRATOR_GITHUB_ORG", "")).strip()
        req_id = uuid.uuid4().hex[:10]
        req_payload = {
            "req_id": req_id,
            "discord_user_id": user_id,
            "discord_username": username,
            "github_login": gh_login,
            "github_id": gh_id,
            "github_org": org,
            "channel_id": channel_id,
        }
        await self.bus.client.hset("discord:join_requests", req_id, json.dumps(req_payload))

        admin_mentions = " ".join(f"<@{aid}>" for aid in self.config.allowed_user_ids)
        org_line = f"\n• **GitHub Org:** `{org}`" if org else ""
        embed = {
            "title": f"👋 Join Request — {username}",
            "description": (
                f"• **Discord User:** <@{user_id}> (`{user_id}`)\n"
                f"• **GitHub Handle:** [`@{gh_login}`](https://github.com/{gh_login}){org_line}\n\n"
                "Approving adds them to the Orchestrator allowlist and sends a GitHub org invite."
            ),
            "color": 0x6366F1,
        }
        components = [
            {
                "type": 1,
                "components": [
                    {
                        "type": 2,
                        "style": 3,
                        "label": "Approve & Invite",
                        "custom_id": f"orch_join_approve:{req_id}",
                    },
                    {
                        "type": 2,
                        "style": 4,
                        "label": "Deny",
                        "custom_id": f"orch_join_deny:{req_id}",
                    },
                ],
            }
        ]
        target_chan = self.config.discord_channel_id or channel_id
        mentions_cfg = (
            {"parse": [], "users": list(self.config.allowed_user_ids)}
            if self.config.allowed_user_ids
            else ALLOWED_MENTIONS_NONE
        )
        await self.rest.post_message(
            target_chan,
            content=f"{admin_mentions} New access request from <@{user_id}>" if admin_mentions else "",
            embeds=[embed],
            components=components,
            allowed_mentions=mentions_cfg,
        )
        await self.rest.edit_original_interaction(
            interaction_token,
            f"✅ Join request submitted for GitHub **`@{gh_login}`**. An admin will approve it shortly.",
        )

    async def _handle_join_decision(
        self,
        interaction_id: str,
        interaction_token: str,
        channel_id: str,
        message_id: str,
        admin_user_id: str,
        req_id: str,
        approve: bool,
    ) -> None:
        await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=True)
        if not self._is_admin_user(admin_user_id):
            await self.rest.edit_original_interaction(
                interaction_token,
                "❌ Only server admins in `ORCHESTRATOR_ALLOWED_USER_IDS` can approve or deny join requests.",
            )
            return

        raw = await self.bus.client.hget("discord:join_requests", req_id)
        if not raw:
            await self.rest.edit_original_interaction(
                interaction_token,
                "⚠️ This join request was already handled or expired.",
            )
            return
        req = json.loads(raw)
        applicant_id = str(req["discord_user_id"])
        applicant_name = str(req.get("discord_username") or applicant_id)
        gh_login = str(req["github_login"])
        gh_id = int(req["github_id"])
        org = str(
            req.get("github_org")
            or getattr(self.config, "github_org", "")
            or os.environ.get("ORCHESTRATOR_GITHUB_ORG", "")
        ).strip()

        await self.bus.client.hdel("discord:join_requests", req_id)

        if not approve:
            if message_id:
                await self.rest.edit_message(
                    channel_id,
                    message_id,
                    content="",
                    embeds=[
                        {
                            "title": f"❌ Join Request Denied — {applicant_name}",
                            "description": f"Denied by <@{admin_user_id}> for GitHub `@{gh_login}`.",
                            "color": 0xEF4444,
                        }
                    ],
                    components=[],
                )
            await self.rest.edit_original_interaction(interaction_token, f"Denied join request for `{applicant_name}`.")
            return

        self.dynamic_allowed_users.add(applicant_id)
        await self.bus.client.sadd("discord:allowed_users", applicant_id)

        gh_note = "No GitHub org configured (`ORCHESTRATOR_GITHUB_ORG` unset)."
        if org:
            _ok, gh_note = await asyncio.to_thread(self._invite_github_org_member, org, gh_id)

        if message_id:
            await self.rest.edit_message(
                channel_id,
                message_id,
                content="",
                embeds=[
                    {
                        "title": f"✅ Approved & Invited — {applicant_name}",
                        "description": (
                            f"• **Discord:** <@{applicant_id}> added to Orchestrator allowlist\n"
                            f"• **GitHub (`@{gh_login}`):** {gh_note}\n"
                            f"• **Approved by:** <@{admin_user_id}>"
                        ),
                        "color": 0x10B981,
                    }
                ],
                components=[],
            )
        await self.rest.post_message(
            channel_id,
            content=(
                f"<@{applicant_id}> You're in! You can now run Orchestrator slash commands in Discord. "
                + (
                    f"Check your GitHub notifications/email to accept your **`{org}`** invite so you can view private PRs."
                    if org
                    else ""
                )
            ).strip(),
            allowed_mentions={"parse": [], "users": [applicant_id]},
        )
        await self.rest.edit_original_interaction(
            interaction_token,
            f"✅ Approved <@{applicant_id}> (`@{gh_login}`). {gh_note}",
        )

    @staticmethod
    def _is_feedback_channel_name(name: str) -> bool:
        lowered = name.strip().lower()
        return (
            lowered == "feedback"
            or lowered.startswith("feedback-")
            or lowered.endswith("-feedback")
            or lowered.endswith("_feedback")
        )

    async def _is_feedback_channel(self, channel_id: str, project: ProjectConfig | None = None) -> bool:
        if self.config.feedback_channel_id and channel_id == self.config.feedback_channel_id:
            return True
        if project is not None and (project.feedback_mode or self._is_feedback_channel_name(project.name)):
            return True
        if channel_id in self.channel_names:
            return self._is_feedback_channel_name(self.channel_names[channel_id])
        if channel_id not in self.tracked_threads:
            try:
                ch = await self.rest.get_channel(channel_id)
                self.channel_names[channel_id] = str(ch.get("name") or "")
                if ch.get("type") is not None:
                    self.channel_types[channel_id] = int(ch["type"])
            except Exception:
                self.channel_names[channel_id] = ""
            return self._is_feedback_channel_name(self.channel_names.get(channel_id, ""))
        return False

    def _bot_mention_ids(self) -> list[str]:
        ids: list[str] = []
        for candidate in (self.bot_user_id, self.config.discord_application_id):
            val = str(candidate or "").strip()
            if val and val not in ids:
                ids.append(val)
        return ids

    def _is_bot_mention(self, data: dict[str, Any]) -> bool:
        bot_ids = self._bot_mention_ids()
        if not bot_ids:
            return False
        for mention in data.get("mentions") or []:
            if isinstance(mention, dict) and str(mention.get("id") or "") in bot_ids:
                return True
        content = str(data.get("content") or "")
        for bid in bot_ids:
            if re.search(rf"<@!?{re.escape(bid)}>", content):
                return True
        return False

    @staticmethod
    def _format_help_text() -> str:
        return (
            "**Orchestrator Commands**\n"
            "- `/project-add name:<name> [repo:<path>]` — Create `#proj-<name>` channel & bind/init repo\n"
            "- `/projects` — List registered project channels and repo paths\n"
            "- `/explore goal:<idea> [project:<name>]` — Spin up 2 clickable throwaway prototypes (Option A vs B) on live URLs before production code\n"
            "- `/plan goal:<text> [project:<name>] [auto_advance:true|false]` — Decompose an initiative into a Living Task Graph and run stage-by-stage\n"
            "- `/task prompt:<text> [mode: experiment] [browser_verify: true]` — Create a task thread, isolated worktree, optional 2-track A/B experiment, and live UX/browser verification\n"
            "- `/heal error:<symptom> [project:<name>]` — Record an ops incident and trigger an auto-repro + regression-test + fix PR\n"
            "- `/status [task_id]` — Check active worktree and task status\n"
            "- `/steer message:<text> [task_id]` — Send new direction to a task (or reply in thread)\n"
            "- `/approve [task_id]` — Commit, push, and merge the task PR (+ post Visual Changelog)\n"
            "- `/kill reason:<text> [task_id]` — Kill an unviable hypothesis, close its PR, remove worktree, and bank the lesson\n"
            "- `/abort [task_id]` — Park task worktrees to detached `HEAD`\n"
            "- `/dashboard` — Get the live public Workflow Dashboard URL\n"
            "- `/preview [target] [action]` — Start, check, verify, or stop a live prototype preview URL\n"
            "- `/reload [task_id]` — Merge task into `main`, run `pytest`, and hot-reload the bot\n"
            "- `@orchestrator <natural language>` — Mention me in `#proj-<name>`, a task thread, or `#general` to route commands (e.g. `@orchestrator explore <goal>`, `@orchestrator heal <error>`, `@orchestrator build ... and verify in browser`)\n\n"
            "**Quick Demo Flow**\n"
            "1. `#proj-<name>`: `/explore goal: Redesign onboarding` — test Option A & Option B live, click **Build from Option A/B**\n"
            "2. `#proj-<name>`: `/task prompt: Build feature mode: experiment browser_verify: true`\n"
            "3. Watch live **Self-Heal**, **UX & Persona Audit**, and **Decision Brief** updates in the thread\n"
            "4. Reply in thread (or `/steer` / `/kill`), or click **Approve & Merge** to ship + post Visual Changelog"
        )

    def _format_projects_text(self) -> str:
        projs = self.projects.list_projects()
        lines = [f"- `{p.name}` (<#{p.channel_id}>, `{p.channel_type}`) -> `{p.repo_root}`" for p in projs]
        return "**Registered Projects:**\n" + ("\n".join(lines) if lines else "_None registered yet._")

    def _format_dashboard_text(self, channel_id: str) -> str:
        proj = self.projects.get_by_channel(channel_id)
        if not proj and channel_id in self.tracked_threads:
            tid_lookup = self.tracked_threads[channel_id]
            pname = self.task_projects.get(tid_lookup)
            if pname:
                url = f"{self.config.dashboard_url.rstrip('/')}/projects/{pname}"
                return f"**Project Dashboard (`{pname}`):** {url}"
        url = (
            f"{self.config.dashboard_url.rstrip('/')}/projects/{proj.name}"
            if proj
            else self.config.dashboard_url
        )
        return f"**Live Workflow Dashboard:** {url}"

    async def _execute_preview(
        self,
        channel_id: str,
        target_id: str = "",
        action: str = "start",
    ) -> tuple[str, list[dict[str, Any]] | None, list[dict[str, Any]] | None]:
        resolved_target = target_id.strip()
        resolved_action = (action or "start").strip().lower()
        if not resolved_target:
            if channel_id in self.tracked_threads:
                resolved_target = self.tracked_threads[channel_id]
            else:
                proj = self.projects.get_by_channel(channel_id)
                if proj:
                    resolved_target = proj.name
        if not resolved_target:
            return (
                "Specify `target` (project name or `task_id`), or run `/preview` inside a `#proj-<name>` channel or task thread.",
                None,
                None,
            )

        mgr = PreviewManager(self.config.redis_url, self.config)
        dash_base = (self.config.dashboard_url or "http://127.0.0.1:8765").rstrip("/")
        if resolved_action == "stop":
            stopped = await asyncio.to_thread(mgr.stop_preview, resolved_target)
            note = f"Stopped preview for `{resolved_target}`." if stopped else f"Preview `{resolved_target}` was already stopped."
            embed, components = self._build_preview_embed(resolved_target, None, dash_base=dash_base, note=note)
            return "", [embed], components

        if resolved_action == "status":
            info = await asyncio.to_thread(mgr.get_preview, resolved_target)
            active = info if (info and info.get("status") == "running") else None
            embed, components = self._build_preview_embed(resolved_target, active, dash_base=dash_base)
            return "", [embed], components

        if resolved_action == "verify":
            info = await asyncio.to_thread(mgr.get_preview, resolved_target)
            if not info or info.get("status") != "running":
                app_dir, proj_name, resolved_tid = await asyncio.to_thread(
                    mgr.resolve_target_dir, resolved_target, self.projects
                )
                if app_dir is None:
                    return f"Could not resolve a runnable app for `{resolved_target}`.", None, None
                try:
                    info = await asyncio.to_thread(
                        mgr.start_preview,
                        resolved_target,
                        app_dir,
                        project=proj_name,
                        task_id=resolved_tid,
                    )
                except Exception as exc:
                    return f"Failed to start preview for `{resolved_target}`: `{exc}`", None, None
            bv_res = await asyncio.to_thread(mgr.verify_preview, resolved_target)
            info = await asyncio.to_thread(mgr.get_preview, resolved_target) or info
            if isinstance(info, dict):
                info["browser_verification"] = bv_res
            embed, components = self._build_preview_embed(resolved_target, info, dash_base=dash_base)
            return "", [embed], components

        if resolved_action == "restart":
            await asyncio.to_thread(mgr.stop_preview, resolved_target)

        app_dir, proj_name, resolved_tid = await asyncio.to_thread(
            mgr.resolve_target_dir, resolved_target, self.projects
        )
        if app_dir is None:
            return f"Could not resolve a directory for `{resolved_target}`.", None, None
        try:
            info = await asyncio.to_thread(
                mgr.start_preview,
                resolved_target,
                app_dir,
                project=proj_name,
                task_id=resolved_tid,
            )
        except Exception as exc:
            return f"Failed to start preview for `{resolved_target}`: `{exc}`", None, None

        embed, components = self._build_preview_embed(resolved_target, info, dash_base=dash_base)
        return "", [embed], components

    def _resolve_project_for_command(
        self,
        channel_id: str,
        project_name: str | None = None,
    ) -> tuple[ProjectConfig | None, str, Path]:
        explicit = (project_name or "").strip().lower()
        if explicit:
            for item in self.projects.list_projects():
                if item.name.lower() == explicit:
                    return item, item.name, item.repo_path
        proj = self.projects.get_by_channel(channel_id)
        if proj is not None:
            return proj, proj.name, proj.repo_path
        if channel_id in self.tracked_threads:
            tid_lookup = self.tracked_threads[channel_id]
            pname = self.task_projects.get(tid_lookup)
            if pname:
                for item in self.projects.list_projects():
                    if item.name == pname:
                        return item, item.name, item.repo_path
        fallback_name = (project_name or "").strip() or self.config.repo_root.name or "default"
        return None, fallback_name, self.config.repo_root

    @staticmethod
    def _build_explore_embed(session: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Build an interactive Prototype Discovery Card embed and Option A/B action buttons."""
        explore_id = str(session.get("explore_id") or "exp-unknown")
        goal = str(session.get("goal") or "Product Prototype Exploration").strip()
        project = str(session.get("project") or "default").strip()
        raw_status = str(session.get("status") or "open").strip().lower()
        is_open = raw_status in {"open", "active"}
        promoted_opt = str(session.get("promoted_option") or "").strip().lower()
        spec_path = str(session.get("spec_path") or "").strip()

        options_map = session.get("options") if isinstance(session.get("options"), dict) else {}
        opt_a = options_map.get("a") if isinstance(options_map.get("a"), dict) else (
            session.get("option_a") if isinstance(session.get("option_a"), dict) else {}
        )
        opt_b = options_map.get("b") if isinstance(options_map.get("b"), dict) else (
            session.get("option_b") if isinstance(session.get("option_b"), dict) else {}
        )

        name_a = str(opt_a.get("name") or "High-Velocity Power Workspace")
        summary_a = str(
            opt_a.get("summary")
            or "Dark compact 3-pane, command-first layout with live search and inline inspector."
        )
        url_a = str(opt_a.get("public_url") or opt_a.get("url") or "").strip()

        name_b = str(opt_b.get("name") or "Calm Guided Editorial Experience")
        summary_b = str(
            opt_b.get("summary")
            or "Airy card-first split layout with guided stepper and tradeoff notes."
        )
        url_b = str(opt_b.get("public_url") or opt_b.get("url") or "").strip()

        questions = [str(q).strip() for q in (session.get("tradeoff_questions") or []) if str(q).strip()]
        questions_text = (
            "\n".join(f"{idx + 1}. {q}" for idx, q in enumerate(questions[:3]))
            or "1. Which interaction model fits your primary workflow best?"
        )

        if raw_status == "promoted":
            color = 0x3FB950
            status_badge = f"🚀 Promoted (Option {promoted_opt.upper() or '?'})"
            desc = f"**Goal:** {goal}\nPromoted **Option {promoted_opt.upper()}** to production build."
            if spec_path:
                desc += f" Spec saved to `{Path(spec_path).name}`."
        elif raw_status == "killed":
            color = 0x6E7681
            status_badge = "🛑 Killed"
            desc = f"**Goal:** {goal}\nBoth throwaway prototypes were stopped and discarded."
        else:
            color = 0x58A6FF
            status_badge = "🧪 Open"
            desc = (
                f"**Goal:** {goal}\n"
                "Click both live prototypes below to compare directions, then promote the winner into a production build."
            )

        val_a = summary_a + (f"\n[Try Option A ↗]({url_a})" if url_a else "")
        val_b = summary_b + (f"\n[Try Option B ↗]({url_b})" if url_b else "")

        fields: list[dict[str, Any]] = [
            {"name": "Status", "value": status_badge, "inline": True},
            {"name": "Project", "value": f"`{project}`", "inline": True},
            {"name": "Explore ID", "value": f"`{explore_id}`", "inline": True},
            {"name": f"Option A — {name_a}", "value": clamp_text(val_a, 1000), "inline": False},
            {"name": f"Option B — {name_b}", "value": clamp_text(val_b, 1000), "inline": False},
            {"name": "Tradeoff Questions", "value": clamp_text(questions_text, 1000), "inline": False},
        ]

        embed: dict[str, Any] = {
            "title": f"🧭 Prototype Discovery — {clamp_text(goal, 80)}",
            "description": clamp_text(desc, 1600),
            "color": color,
            "fields": fields,
            "footer": {"text": f"{explore_id} • status: {'open' if is_open else raw_status}"},
        }

        components: list[dict[str, Any]] = []
        if raw_status != "killed":
            link_buttons: list[dict[str, Any]] = []
            if url_a:
                link_buttons.append({"type": 2, "style": 5, "label": "Try Option A ↗", "url": url_a})
            if url_b:
                link_buttons.append({"type": 2, "style": 5, "label": "Try Option B ↗", "url": url_b})
            if link_buttons:
                components.append({"type": 1, "components": link_buttons})

        if is_open:
            components.append(
                {
                    "type": 1,
                    "components": [
                        {
                            "type": 2,
                            "style": 3,
                            "label": "Build from Option A",
                            "custom_id": f"orch_promote:{explore_id}:a",
                        },
                        {
                            "type": 2,
                            "style": 3,
                            "label": "Build from Option B",
                            "custom_id": f"orch_promote:{explore_id}:b",
                        },
                        {
                            "type": 2,
                            "style": 4,
                            "label": "Kill Both",
                            "custom_id": f"orch_explore_kill:{explore_id}",
                        },
                    ],
                }
            )

        return embed, components

    async def _execute_explore(
        self,
        channel_id: str,
        user_id: str,
        goal: str,
        project_name: str | None = None,
        repo_root: Path | None = None,
    ) -> tuple[str, list[dict[str, Any]] | None, list[dict[str, Any]] | None]:
        clean_goal = (goal or "").strip()
        if not clean_goal:
            return "Provide a `goal` describing the UX flow or feature to prototype.", None, None
        resolved_proj, resolved_proj_name, resolved_repo = self._resolve_project_for_command(channel_id, project_name)
        if resolved_proj is None and repo_root is not None:
            resolved_repo = repo_root
        mgr = DiscoveryManager(self.config.redis_url, self.config)
        raw_explore_llm = os.environ.get("ORCHESTRATOR_EXPLORE_USE_LLM", "").strip().lower()
        if raw_explore_llm in {"0", "false"}:
            use_llm = False
        elif raw_explore_llm in {"1", "true"}:
            use_llm = True
        else:
            use_llm = bool(getattr(self, "mention_use_llm", True))
        try:
            session = await asyncio.to_thread(
                mgr.create_and_build_prototypes,
                clean_goal,
                project=resolved_proj_name,
                repo_root=resolved_repo,
                channel_id=channel_id,
                user_id=user_id,
                use_llm=use_llm,
            )
        except Exception as exc:
            return f"Failed to build throwaway prototypes for `{resolved_proj_name}`: `{exc}`", None, None
        embed, components = self._build_explore_embed(session)
        return "", [embed], components

    async def _handle_explore_promote_button(
        self,
        *,
        interaction_id: str,
        interaction_token: str,
        channel_id: str,
        user_id: str,
        custom_id: str,
        message_id: str | None = None,
    ) -> TaskEventEnvelope | None:
        parts = custom_id.split(":")
        if len(parts) != 3 or parts[2].lower() not in {"a", "b"}:
            await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=True)
            await self.rest.edit_original_interaction(
                interaction_token,
                f"Invalid promote button payload: `{custom_id}`.",
            )
            return None
        explore_id, choice = parts[1], parts[2].lower()
        await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=False)

        mgr = DiscoveryManager(self.config.redis_url, self.config)
        try:
            promoted = await asyncio.to_thread(mgr.promote_option, explore_id, choice)
        except Exception as exc:
            await self.rest.edit_original_interaction(
                interaction_token,
                f"Failed to promote Option {choice.upper()} for `{explore_id}`: `{exc}`",
            )
            return None

        session = await asyncio.to_thread(mgr.get_explore, explore_id)
        embeds: list[dict[str, Any]] | None = None
        components: list[dict[str, Any]] | None = None
        if session is not None:
            embed, comps = self._build_explore_embed(session)
            embeds = [embed]
            components = comps
            if message_id:
                try:
                    await self.rest.edit_message(channel_id, message_id, embeds=embeds, components=components)
                except Exception:
                    pass

        prompt_text = str(promoted["prompt"])
        proj_name = str(promoted.get("project") or "")
        resolved_proj, resolved_proj_name, resolved_repo = self._resolve_project_for_command(channel_id, proj_name)
        if resolved_proj is None and promoted.get("repo_root"):
            resolved_repo = Path(str(promoted["repo_root"]))

        goal_text = str((session or {}).get("goal") or prompt_text)
        task_id = generate_task_id(prompt=goal_text)
        _, inferred_title = infer_task_name(goal_text)
        self.task_titles[task_id] = inferred_title
        await self.bus.client.hset("discord:task_titles", task_id, inferred_title)
        if user_id != "unknown":
            self.task_owners[task_id] = user_id
            await self.bus.client.hset("discord:task_owners", task_id, user_id)
        if resolved_proj_name:
            self.task_projects[task_id] = resolved_proj.name if resolved_proj else resolved_proj_name
            await self.bus.client.hset("discord:task_projects", task_id, self.task_projects[task_id])

        target_channel = resolved_proj.channel_id if resolved_proj else channel_id
        is_forum = (resolved_proj.channel_type == "forum") if resolved_proj else False
        thread = await self.rest.create_task_thread(
            channel_id=target_channel,
            task_id=task_id,
            title=f"{inferred_title} (Option {choice.upper()})",
            initial_message=(
                f"Promoting **Option {choice.upper()}** from `{explore_id}` into **{inferred_title}** "
                f"(`{task_id}`) for <@{user_id}>:\n> {prompt_text[:300]}"
            ),
            is_forum=is_forum,
        )
        tid_str = str(thread.get("id", ""))
        thread_link = ""
        if tid_str:
            self.tracked_threads[tid_str] = task_id
            self.task_threads[task_id] = tid_str
            await self.bus.client.hset("discord:threads", task_id, tid_str)
            thread_link = f" -> <#{tid_str}>"

        wrapped = wrap_untrusted_input(prompt_text, user_id=user_id)
        env = TaskEventEnvelope(
            task_id=task_id,
            track="coordinator",
            source="discord",
            kind="directive",
            actor=EventActor(type="human", id=user_id),
            payload=EventPayload(
                summary=wrapped,
                command="task",
                options={
                    "prompt": prompt_text,
                    "explore_id": explore_id,
                    "promoted_option": choice,
                    "spec_path": str(promoted.get("spec_path") or ""),
                    "browser_verify": True,
                },
                raw_action="explore_promote",
                project=resolved_proj.name if resolved_proj else (resolved_proj_name or None),
                repo_root=str(resolved_repo),
                runner="auto",
                mode="auto",
                browser_verify=True,
            ),
        )
        await self.bus.publish(self.bus.discord_inbound_stream(task_id), env)
        if self.on_inbound is not None:
            asyncio.create_task(self.on_inbound(env))
        await self.rest.edit_original_interaction(
            interaction_token,
            f"🚀 Promoted **Option {choice.upper()}** (`{explore_id}`) -> started production task `{task_id}`{thread_link}.",
            embeds=embeds,
            components=components,
        )
        return env

    async def _handle_explore_kill_button(
        self,
        *,
        interaction_id: str,
        interaction_token: str,
        channel_id: str,
        custom_id: str,
        message_id: str | None = None,
    ) -> None:
        explore_id = custom_id.split(":", 1)[1].strip() if ":" in custom_id else ""
        await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=False)
        if not explore_id:
            await self.rest.edit_original_interaction(interaction_token, "Missing `explore_id` to kill.")
            return
        mgr = DiscoveryManager(self.config.redis_url, self.config)
        await asyncio.to_thread(mgr.kill_explore, explore_id)
        session = await asyncio.to_thread(mgr.get_explore, explore_id)
        if session is not None:
            embed, components = self._build_explore_embed(session)
            if message_id:
                try:
                    await self.rest.edit_message(channel_id, message_id, embeds=[embed], components=components)
                except Exception:
                    pass
            await self.rest.edit_original_interaction(
                interaction_token,
                f"🛑 Killed throwaway prototypes for `{explore_id}`.",
                embeds=[embed],
                components=components,
            )
        else:
            await self.rest.edit_original_interaction(
                interaction_token,
                f"🛑 Stopped previews for `{explore_id}`.",
            )

    async def _handle_clarify_defaults_button(
        self,
        *,
        interaction_id: str,
        interaction_token: str,
        channel_id: str,
        user_id: str,
        custom_id: str,
        message_id: str | None = None,
    ) -> TaskEventEnvelope | None:
        target_tid = (
            custom_id.split(":", 1)[1].strip() if ":" in custom_id else ""
        ) or self.tracked_threads.get(channel_id, "")
        await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=True)
        if not target_tid:
            await self.rest.edit_original_interaction(
                interaction_token,
                "Could not determine which task to build with defaults.",
            )
            return None

        if message_id:
            try:
                await self.rest.edit_message(channel_id, message_id, components=[])
            except Exception:
                pass

        proj, resolved_repo = self._resolve_task_project_and_repo(target_tid, channel_id)
        proj_name = proj.name if proj else self.task_projects.get(target_tid)
        if not proj_name or resolved_repo == self.config.repo_root:
            meta = await self.bus.client.hgetall(f"discord:task_meta:{target_tid}")
            if not proj_name and meta.get("project"):
                proj_name = str(meta["project"])
            if meta.get("repo_root"):
                resolved_repo = Path(str(meta["repo_root"]))

        env = TaskEventEnvelope(
            task_id=target_tid,
            track="coordinator",
            source="discord",
            kind="directive",
            actor=EventActor(type="human", id=user_id),
            payload=EventPayload(
                summary="Build with Defaults",
                command="clarify_build_defaults",
                raw_action="clarify_defaults",
                project=proj_name,
                repo_root=str(resolved_repo),
            ),
        )
        await self.bus.publish(self.bus.discord_inbound_stream(target_tid), env)
        if self.on_inbound is not None:
            asyncio.create_task(self.on_inbound(env))
        await self.rest.edit_original_interaction(
            interaction_token,
            "Starting build with stated defaults...",
        )
        return env

    async def _handle_clarify_explore_button(
        self,
        *,
        interaction_id: str,
        interaction_token: str,
        channel_id: str,
        user_id: str,
        custom_id: str,
        message_id: str | None = None,
    ) -> None:
        target_tid = (
            custom_id.split(":", 1)[1].strip() if ":" in custom_id else ""
        ) or self.tracked_threads.get(channel_id, "")
        await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=False)
        if not target_tid:
            await self.rest.edit_original_interaction(
                interaction_token,
                "Could not determine which task to hand off to `/explore`.",
            )
            return

        meta = await self.bus.client.hgetall(f"discord:task_meta:{target_tid}")
        raw_goal = str(
            meta.get("original_prompt") or meta.get("title") or self.task_titles.get(target_tid) or ""
        ).strip()
        goal = self._sanitize_discord_text(raw_goal)
        proj_name = str(meta.get("project") or self.task_projects.get(target_tid) or "").strip() or None
        meta_repo = Path(str(meta["repo_root"])) if meta.get("repo_root") else None

        if not goal:
            await self.rest.edit_original_interaction(
                interaction_token,
                f"Could not find the original goal for `{target_tid}` to prototype.",
            )
            return

        await self.bus.client.hdel(f"discord:task_meta:{target_tid}", "clarify_pending")
        await self.bus.client.hset(
            f"discord:task_meta:{target_tid}",
            mapping={"stage": "killed", "clarify_handed_off": "explore"},
        )
        if message_id:
            try:
                await self.rest.edit_message(channel_id, message_id, components=[])
            except Exception:
                pass

        text, embeds, components = await self._execute_explore(
            channel_id,
            user_id,
            goal,
            project_name=proj_name,
            repo_root=meta_repo,
        )

        old_thread = self.task_threads.pop(target_tid, None)
        if old_thread:
            self.tracked_threads.pop(old_thread, None)
        if self.tracked_threads.get(channel_id) == target_tid:
            self.tracked_threads.pop(channel_id, None)
        await self.bus.client.hdel("discord:threads", target_tid)

        await self.rest.edit_original_interaction(
            interaction_token,
            text or f"🧭 Handed off `{target_tid}` to **Prototype 2 Directions**.",
            embeds=embeds,
            components=components,
        )

    async def _dispatch_heal(
        self,
        *,
        channel_id: str,
        user_id: str,
        error_text: str,
        project_name: str | None = None,
        raw_action: str | None = None,
    ) -> tuple[TaskEventEnvelope | None, str]:
        clean_error = (error_text or "").strip()
        if not clean_error:
            return None, "Provide an `error` message, traceback, or failing route to heal."
        resolved_proj, resolved_proj_name, resolved_repo = self._resolve_project_for_command(channel_id, project_name)
        healer = OpsHealer(self.config.redis_url, self.config)
        incident, _ = await asyncio.to_thread(
            healer.record_incident,
            resolved_proj_name,
            clean_error,
            source="discord_heal",
        )
        incident_id = str(incident["incident_id"])
        heal_prompt = healer.build_heal_prompt(incident)

        task_id = generate_task_id(prompt=f"heal {clean_error[:60]}")
        _, inferred_slug_title = infer_task_name(clean_error)
        inferred_title = f"Heal: {inferred_slug_title}"[:60]
        self.task_titles[task_id] = inferred_title
        await self.bus.client.hset("discord:task_titles", task_id, inferred_title)
        self.task_modes[task_id] = "heal"
        await self.bus.client.hset("discord:task_modes", task_id, "heal")
        if user_id != "unknown":
            self.task_owners[task_id] = user_id
            await self.bus.client.hset("discord:task_owners", task_id, user_id)
        if resolved_proj_name:
            self.task_projects[task_id] = resolved_proj.name if resolved_proj else resolved_proj_name
            await self.bus.client.hset("discord:task_projects", task_id, self.task_projects[task_id])

        await asyncio.to_thread(healer.update_incident, incident_id, heal_task_id=task_id)

        target_channel = resolved_proj.channel_id if resolved_proj else channel_id
        is_forum = (resolved_proj.channel_type == "forum") if resolved_proj else False
        thread = await self.rest.create_task_thread(
            channel_id=target_channel,
            task_id=task_id,
            title=f"{inferred_title} — {incident_id}",
            initial_message=(
                f"🩹 Starting ops self-heal for incident `{incident_id}` (`{task_id}`) for <@{user_id}>:\n"
                f"> {clean_error[:300]}"
            ),
            is_forum=is_forum,
        )
        tid_str = str(thread.get("id", ""))
        thread_link = ""
        if tid_str:
            self.tracked_threads[tid_str] = task_id
            self.task_threads[task_id] = tid_str
            await self.bus.client.hset("discord:threads", task_id, tid_str)
            thread_link = f" -> <#{tid_str}>"

        wrapped = wrap_untrusted_input(heal_prompt, user_id=user_id)
        payload_kwargs: dict[str, Any] = {
            "summary": wrapped,
            "command": "heal",
            "incident_id": incident_id,
            "options": {
                "error": clean_error,
                "project": resolved_proj_name,
                "incident_id": incident_id,
            },
            "project": resolved_proj.name if resolved_proj else resolved_proj_name,
            "repo_root": str(resolved_repo),
            "runner": "auto",
            "mode": "single",
        }
        if raw_action is not None:
            payload_kwargs["raw_action"] = raw_action

        env = TaskEventEnvelope(
            task_id=task_id,
            track="coordinator",
            source="discord",
            kind="directive",
            actor=EventActor(type="human", id=user_id),
            payload=EventPayload(**payload_kwargs),
        )
        await self.bus.publish(self.bus.discord_inbound_stream(task_id), env)
        if self.on_inbound is not None:
            asyncio.create_task(self.on_inbound(env))
        proj_label = f" (project `{resolved_proj_name}`)" if resolved_proj_name else ""
        return env, f"🩹 Recorded incident `{incident_id}` and started `/heal` (`{task_id}`){proj_label}{thread_link}."

    async def _get_plan(self, plan_id: str) -> dict[str, Any] | None:
        clean_pid = (plan_id or "").strip()
        if not clean_pid:
            return None
        try:
            mgr = PlanManager(self.config.redis_url)
            return await asyncio.to_thread(mgr.get_plan, clean_pid)
        except Exception:
            return None

    async def _find_plan_for_task(self, task_id: str) -> dict[str, Any] | None:
        clean_tid = (task_id or "").strip()
        if not clean_tid:
            return None
        try:
            plan_id = await self.bus.client.hget(TASK_PLANS_REDIS_KEY, clean_tid)
            if not plan_id:
                return None
            return await self._get_plan(str(plan_id))
        except Exception:
            return None

    async def _find_plan_for_thread(self, thread_id: str) -> dict[str, Any] | None:
        clean_th = (thread_id or "").strip()
        if not clean_th:
            return None
        try:
            plan_id = await self.bus.client.hget(THREAD_PLANS_REDIS_KEY, clean_th)
            if not plan_id:
                return None
            return await self._get_plan(str(plan_id))
        except Exception:
            return None

    @staticmethod
    def _select_plan_active_task_id(plan: dict[str, Any] | None) -> str | None:
        if not isinstance(plan, dict):
            return None
        raw_tasks = [t for t in (plan.get("tasks") or []) if isinstance(t, dict) and t.get("task_id")]
        if not raw_tasks:
            return None
        tasks = sorted(raw_tasks, key=lambda t: int(t.get("order") or 0))
        priority_buckets = (
            {"waiting_for_input"},
            {"in_review"},
            {"in_progress", "in_testing", "re_integrating", "pending"},
            {"blocked"},
            {"done"},
        )
        for bucket in priority_buckets:
            matched = [t for t in tasks if str(t.get("stage") or "").strip().lower() in bucket]
            if matched:
                return str(matched[-1]["task_id"])
        return None

    @staticmethod
    def _plan_has_planned_tasks(plan: dict[str, Any] | None) -> bool:
        if not isinstance(plan, dict):
            return False
        return any(
            isinstance(t, dict) and str(t.get("stage") or "").strip().lower() == "planned"
            for t in (plan.get("tasks") or [])
        )

    @staticmethod
    def _next_planned_stage_label(plan: dict[str, Any] | None, current_task_id: str) -> str | None:
        if not isinstance(plan, dict):
            return None
        tasks = sorted(
            [t for t in (plan.get("tasks") or []) if isinstance(t, dict)],
            key=lambda t: int(t.get("order") or 0),
        )
        stage_by_id = {str(t.get("task_id") or ""): str(t.get("stage") or "planned").strip().lower() for t in tasks}
        planned = [t for t in tasks if str(t.get("stage") or "").strip().lower() == "planned"]
        if not planned:
            return None
        chosen = planned[0]
        for cand in planned:
            deps = [str(d) for d in (cand.get("depends_on") or []) if str(d).strip()]
            if all(
                d == current_task_id or d not in stage_by_id or stage_by_id[d] in {"done", "abandoned"}
                for d in deps
            ):
                chosen = cand
                break
        order = chosen.get("order")
        title = str(chosen.get("title") or chosen.get("task_id") or "").strip()
        if order:
            return f"Stage {order}: {title}"
        return title or None

    async def _resolve_thread_context(self, channel_id: str) -> tuple[str | None, dict[str, Any] | None]:
        """Resolve (active_task_id, plan) for a Discord thread, supporting 1 thread -> N tasks."""
        plan = await self._find_plan_for_thread(channel_id)
        tracked_tid = self.tracked_threads.get(channel_id)
        if plan is None and tracked_tid:
            plan = await self._find_plan_for_task(tracked_tid)
        if plan is not None:
            resolved_tid = self._select_plan_active_task_id(plan) or tracked_tid
            if resolved_tid:
                self.task_threads[resolved_tid] = channel_id
                self.tracked_threads[channel_id] = resolved_tid
            return resolved_tid, plan
        return tracked_tid, None

    async def _dispatch_plan(
        self,
        *,
        channel_id: str,
        user_id: str,
        goal: str,
        project_name: str | None = None,
        auto_advance: bool = True,
        raw_action: str | None = None,
    ) -> tuple[TaskEventEnvelope | None, str]:
        clean_goal = (goal or "").strip()
        if not clean_goal:
            return None, "Provide a `goal` describing the initiative to decompose into a Living Plan."
        resolved_proj, resolved_proj_name, resolved_repo = self._resolve_project_for_command(channel_id, project_name)
        auto_advance_val = bool(auto_advance)

        task_id = generate_task_id(prompt=clean_goal)
        _, inferred_title = infer_task_name(clean_goal)
        self.task_titles[task_id] = inferred_title
        await self.bus.client.hset("discord:task_titles", task_id, inferred_title)
        if user_id != "unknown":
            self.task_owners[task_id] = user_id
            await self.bus.client.hset("discord:task_owners", task_id, user_id)
        if resolved_proj_name:
            proj_stored = resolved_proj.name if resolved_proj else resolved_proj_name
            self.task_projects[task_id] = proj_stored
            await self.bus.client.hset("discord:task_projects", task_id, proj_stored)

        target_channel = resolved_proj.channel_id if resolved_proj else channel_id
        is_forum = (resolved_proj.channel_type == "forum") if resolved_proj else False
        thread = await self.rest.create_task_thread(
            channel_id=target_channel,
            task_id=task_id,
            title=f"🗺️ Plan: {inferred_title}"[:100],
            initial_message=(
                f"🗺️ Drafting Living Plan & clarifying questions for **{inferred_title}** (`{task_id}`) for <@{user_id}> "
                f"(auto-advance: `{'on' if auto_advance_val else 'off'}`; no code will be written until you confirm):\n> {clean_goal[:300]}"
            ),
            is_forum=is_forum,
        )
        tid_str = str(thread.get("id", ""))
        thread_link = ""
        if tid_str:
            self.tracked_threads[tid_str] = task_id
            self.task_threads[task_id] = tid_str
            await self.bus.client.hset("discord:threads", task_id, tid_str)
            thread_link = f" -> <#{tid_str}>"

        wrapped = wrap_untrusted_input(clean_goal, user_id=user_id)
        plan_opts: dict[str, Any] = {
            "goal": clean_goal,
            "auto_advance": auto_advance_val,
        }
        if resolved_proj_name:
            plan_opts["project"] = resolved_proj.name if resolved_proj else resolved_proj_name

        payload_kwargs: dict[str, Any] = {
            "summary": wrapped,
            "command": "plan",
            "options": plan_opts,
            "project": resolved_proj.name if resolved_proj else (resolved_proj_name or None),
            "repo_root": str(resolved_repo),
            "runner": "auto",
            "mode": "auto",
        }
        if raw_action is not None:
            payload_kwargs["raw_action"] = raw_action

        env = TaskEventEnvelope(
            task_id=task_id,
            track="coordinator",
            source="discord",
            kind="directive",
            actor=EventActor(type="human", id=user_id),
            payload=EventPayload(**payload_kwargs),
        )
        await self.bus.publish(self.bus.discord_inbound_stream(task_id), env)
        if self.on_inbound is not None:
            asyncio.create_task(self.on_inbound(env))
        proj_label = f" (project `{resolved_proj.name}`)" if resolved_proj else (f" (project `{resolved_proj_name}`)" if resolved_proj_name else "")
        return env, f"🗺️ Drafting Living Plan (`{task_id}`){proj_label}{thread_link} — no code will be written until you confirm."

    async def _dispatch_plan_command(
        self,
        *,
        plan_id: str,
        command: str,
        user_id: str,
        channel_id: str,
        summary_text: str,
        feedback: str | None = None,
        raw_action: str | None = None,
        anchor_task_id: str | None = None,
    ) -> TaskEventEnvelope:
        plan = await self._get_plan(plan_id) if plan_id else None
        target_tid = (
            (anchor_task_id or "").strip()
            or self._select_plan_active_task_id(plan)
            or self.tracked_threads.get(channel_id, "")
            or generate_task_id(prompt=plan_id or command)
        )
        proj, resolved_repo = self._resolve_task_project_and_repo(target_tid, channel_id)
        proj_name = (
            (str(plan.get("project") or "").strip() if isinstance(plan, dict) else "")
            or (proj.name if proj else self.task_projects.get(target_tid))
            or None
        )
        if isinstance(plan, dict) and plan.get("repo_root"):
            resolved_repo = Path(str(plan["repo_root"]))

        opts: dict[str, Any] = {}
        if plan_id:
            opts["plan_id"] = plan_id
        if feedback is not None:
            opts["feedback"] = feedback

        payload_kwargs: dict[str, Any] = {
            "summary": summary_text,
            "command": command,
            "plan_id": plan_id or None,
            "options": opts,
            "project": proj_name,
            "repo_root": str(resolved_repo),
        }
        if raw_action is not None:
            payload_kwargs["raw_action"] = raw_action

        env = TaskEventEnvelope(
            task_id=target_tid,
            track="coordinator",
            source="discord",
            kind="directive",
            actor=EventActor(type="human", id=user_id),
            payload=EventPayload(**payload_kwargs),
        )
        await self.bus.publish(self.bus.discord_inbound_stream(target_tid), env)
        if self.on_inbound is not None:
            asyncio.create_task(self.on_inbound(env))
        return env

    async def _handle_plan_action_interaction(
        self,
        *,
        interaction_id: str,
        interaction_token: str,
        channel_id: str,
        user_id: str,
        plan_id: str,
        command: str,
        summary_text: str,
        feedback: str | None = None,
        raw_action: str | None = None,
        confirmation: str = "",
    ) -> TaskEventEnvelope | None:
        await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=True)
        clean_pid = (plan_id or "").strip()
        if not clean_pid:
            await self.rest.edit_original_interaction(
                interaction_token,
                f"Missing `plan_id` for `{command}`.",
            )
            return None
        env = await self._dispatch_plan_command(
            plan_id=clean_pid,
            command=command,
            user_id=user_id,
            channel_id=channel_id,
            summary_text=summary_text,
            feedback=feedback,
            raw_action=raw_action,
        )
        await self.rest.edit_original_interaction(
            interaction_token,
            confirmation or f"Dispatched `{command}` for `{clean_pid}` (`{env.task_id}`).",
        )
        return env

    async def _handle_thread_reply(
        self,
        data: dict[str, Any],
        channel_id: str,
        task_id: str,
        thread_plan: dict[str, Any] | None = None,
    ) -> TaskEventEnvelope | None:
        author = data.get("author", {})
        user_id = str(author.get("id", "unknown"))
        raw_content = str(data.get("content", ""))
        wrapped = wrap_untrusted_input(raw_content, user_id=user_id)

        clarify_pending = await self.bus.client.hget(f"discord:task_meta:{task_id}", "clarify_pending")
        is_clarify_pending = str(clarify_pending or "") == "1"

        if (
            not is_clarify_pending
            and self._plan_has_planned_tasks(thread_plan)
            and is_plan_revision_intent(raw_content)
        ):
            plan_id = str((thread_plan or {}).get("plan_id") or "")
            return await self._dispatch_plan_command(
                plan_id=plan_id,
                command="plan_revise",
                user_id=user_id,
                channel_id=channel_id,
                summary_text=wrapped,
                feedback=raw_content.strip(),
                raw_action="thread_reply",
                anchor_task_id=task_id,
            )

        proj, resolved_repo = self._resolve_task_project_and_repo(task_id, channel_id)
        plan_id_val = str(thread_plan.get("plan_id") or "") if isinstance(thread_plan, dict) else ""
        env = TaskEventEnvelope(
            task_id=task_id,
            track="coordinator",
            source="discord",
            kind="directive",
            actor=EventActor(type="human", id=user_id),
            payload=EventPayload(
                summary=wrapped,
                raw_action="thread_reply",
                plan_id=plan_id_val or None,
                project=proj.name if proj else self.task_projects.get(task_id),
                repo_root=str(resolved_repo),
            ),
        )
        await self.bus.publish(self.bus.discord_inbound_stream(task_id), env)
        if self.on_inbound is not None:
            asyncio.create_task(self.on_inbound(env))
        return env

    async def _handle_bot_mention(self, data: dict[str, Any]) -> TaskEventEnvelope | None:
        author = data.get("author", {})
        user_id = str(author.get("id", "unknown"))
        channel_id = str(data.get("channel_id", ""))
        if not self._is_authorized_user(user_id):
            await self.rest.post_message(
                channel_id,
                f"Unauthorized: Discord user `{user_id}` is not in `ORCHESTRATOR_ALLOWED_USER_IDS`.",
            )
            return None

        raw_content = str(data.get("content") or "")
        cleaned_text = strip_bot_mention(raw_content, self._bot_mention_ids())
        if not cleaned_text:
            await self.rest.post_message(
                channel_id,
                'Mention me with a request like "build ...", "approve", "preview", or "status".',
            )
            return None

        thread_task_id, thread_plan = await self._resolve_thread_context(channel_id)
        project = self.projects.get_by_channel(channel_id)
        if project is None and thread_task_id:
            pname = self.task_projects.get(thread_task_id) or (
                str(thread_plan.get("project") or "") if isinstance(thread_plan, dict) else ""
            )
            if pname:
                for item in self.projects.list_projects():
                    if item.name == pname:
                        project = item
                        break

        repo_path_for_ctx = project.repo_path if project is not None else self.config.repo_root
        repo_is_greenfield = False
        has_spec = False
        try:
            from orchestrator.clarify import has_spec_artifact, is_greenfield_repo

            if repo_path_for_ctx is not None:
                repo_is_greenfield = await asyncio.to_thread(is_greenfield_repo, repo_path_for_ctx)
                has_spec = await asyncio.to_thread(has_spec_artifact, repo_path_for_ctx, cleaned_text)
        except Exception:
            pass

        route_kwargs: dict[str, Any] = {
            "in_thread": bool(thread_task_id),
            "task_id": thread_task_id,
            "project_name": project.name if project else None,
            "use_llm": self.mention_use_llm,
        }
        try:
            sig_params = inspect.signature(route_mention_intent).parameters
            has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig_params.values())
            if has_var_kw or "repo_is_greenfield" in sig_params:
                route_kwargs["repo_is_greenfield"] = repo_is_greenfield
            if has_var_kw or "has_spec" in sig_params:
                route_kwargs["has_spec"] = has_spec
        except (TypeError, ValueError):
            pass

        intent: RoutedIntent = await asyncio.to_thread(
            route_mention_intent,
            cleaned_text,
            **route_kwargs,
        )
        cmd_name = intent.command
        options: dict[str, Any] = dict(intent.options or {})

        if cmd_name == "help":
            await self.rest.post_message(channel_id, self._format_help_text())
            return None
        if cmd_name == "projects":
            await self.rest.post_message(channel_id, self._format_projects_text())
            return None
        if cmd_name == "dashboard":
            await self.rest.post_message(channel_id, self._format_dashboard_text(channel_id))
            return None
        if cmd_name == "preview":
            target_id = str(options.get("target") or "").strip()
            action = str(options.get("action") or "start").strip().lower()
            text, embeds, components = await self._execute_preview(channel_id, target_id, action)
            await self.rest.post_message(channel_id, text, embeds=embeds, components=components)
            return None
        if cmd_name == "explore":
            goal = str(options.get("goal") or options.get("prompt") or cleaned_text).strip()
            proj_opt = str(options.get("project") or "").strip() or None
            text, embeds, components = await self._execute_explore(channel_id, user_id, goal, project_name=proj_opt)
            await self.rest.post_message(channel_id, text, embeds=embeds, components=components)
            return None
        if cmd_name == "heal":
            error_text = str(options.get("error") or options.get("prompt") or cleaned_text).strip()
            proj_opt = str(options.get("project") or "").strip() or None
            env, reply_text = await self._dispatch_heal(
                channel_id=channel_id,
                user_id=user_id,
                error_text=error_text,
                project_name=proj_opt,
                raw_action="bot_mention",
            )
            await self.rest.post_message(
                channel_id,
                f"🤖 Routed @mention -> `/heal` — {reply_text}" if env else reply_text,
            )
            return env
        if cmd_name == "plan":
            goal = str(options.get("goal") or options.get("prompt") or cleaned_text).strip()
            proj_opt = str(options.get("project") or "").strip() or None
            raw_aa = options.get("auto_advance")
            auto_advance = True if raw_aa is None else bool(raw_aa)
            env, reply_text = await self._dispatch_plan(
                channel_id=channel_id,
                user_id=user_id,
                goal=goal,
                project_name=proj_opt,
                auto_advance=auto_advance,
                raw_action="bot_mention",
            )
            await self.rest.post_message(
                channel_id,
                f"🤖 Routed @mention -> `/plan` — {reply_text}" if env else reply_text,
            )
            return env
        if cmd_name == "plan_revise" or (
            cmd_name == "steer"
            and self._plan_has_planned_tasks(thread_plan)
            and is_plan_revision_intent(cleaned_text)
        ):
            feedback_text = str(options.get("feedback") or options.get("message") or cleaned_text).strip()
            resolved_plan = thread_plan
            if resolved_plan is None and thread_task_id:
                resolved_plan = await self._find_plan_for_task(thread_task_id)
            plan_id = str((resolved_plan or {}).get("plan_id") or options.get("plan_id") or "").strip()
            env = await self._dispatch_plan_command(
                plan_id=plan_id,
                command="plan_revise",
                user_id=user_id,
                channel_id=channel_id,
                summary_text=wrap_untrusted_input(feedback_text, user_id=user_id),
                feedback=feedback_text,
                raw_action="bot_mention",
                anchor_task_id=str(options.get("task_id") or thread_task_id or "").strip() or None,
            )
            plan_note = f" on `{plan_id}`" if plan_id else ""
            await self.rest.post_message(
                channel_id,
                f"🤖 Routed @mention -> `plan_revise`{plan_note} (`{env.task_id}`).",
            )
            return env

        prompt_text = str(options.get("prompt") or options.get("message") or cleaned_text or cmd_name)
        task_id = str(options.get("task_id") or "").strip()
        if not task_id:
            if cmd_name == "task":
                task_id = generate_task_id(prompt=prompt_text)
            elif thread_task_id:
                task_id = thread_task_id
            elif cmd_name == "steer":
                task_id = generate_task_id(prompt=prompt_text)
            else:
                task_id = generate_task_id()

        resolved_proj, resolved_repo = self._resolve_task_project_and_repo(task_id, channel_id)
        if resolved_proj is None and project is not None:
            resolved_proj = project
            resolved_repo = project.repo_path

        wrapped = wrap_untrusted_input(prompt_text, user_id=user_id)
        thread_link = ""
        is_feedback = False
        if cmd_name in {"task", "steer"} and task_id not in self.task_threads:
            is_feedback = await self._is_feedback_channel(channel_id, resolved_proj)
            _, inferred_title = infer_task_name(prompt_text)
            self.task_titles[task_id] = inferred_title
            await self.bus.client.hset("discord:task_titles", task_id, inferred_title)
            target_channel = resolved_proj.channel_id if resolved_proj else channel_id
            is_forum = (resolved_proj.channel_type == "forum") if resolved_proj else False
            thread = await self.rest.create_task_thread(
                channel_id=target_channel,
                task_id=task_id,
                title=f"{inferred_title} — {prompt_text[:50]}",
                initial_message=f"Starting **{inferred_title}** (`{task_id}`) for <@{user_id}> — {prompt_text[:200]}",
                is_forum=is_forum,
            )
            tid_str = str(thread.get("id", ""))
            if tid_str:
                self.tracked_threads[tid_str] = task_id
                self.task_threads[task_id] = tid_str
                await self.bus.client.hset("discord:threads", task_id, tid_str)
                thread_link = f" -> <#{tid_str}>"

        if cmd_name in {"task", "steer"} and user_id != "unknown" and task_id not in self.task_owners:
            self.task_owners[task_id] = user_id
            await self.bus.client.hset("discord:task_owners", task_id, user_id)

        if resolved_proj:
            self.task_projects[task_id] = resolved_proj.name
            await self.bus.client.hset("discord:task_projects", task_id, resolved_proj.name)
        if cmd_name == "task":
            mode_val = str(options.get("mode") or "auto").strip().lower()
            self.task_modes[task_id] = mode_val
            await self.bus.client.hset("discord:task_modes", task_id, mode_val)

        deps_raw = options.get("depends_on")
        if isinstance(deps_raw, list):
            depends_on = [str(d).strip() for d in deps_raw if str(d).strip()]
        else:
            deps_str = str(deps_raw or "").strip()
            depends_on = [d.strip() for d in deps_str.split(",") if d.strip()] if deps_str else []
        parent_tid = str(options.get("parent_task_id") or "").strip() or None

        raw_bv = options.get("browser_verify")
        browser_verify_val: bool | None = raw_bv if isinstance(raw_bv, bool) else None
        raw_clarify = options.get("clarify_first") if "clarify_first" in options else options.get("clarify")
        clarify_first_val: bool | None = raw_clarify if isinstance(raw_clarify, bool) else None

        env = TaskEventEnvelope(
            task_id=task_id,
            track="coordinator",
            source="discord",
            kind="directive",
            actor=EventActor(type="human", id=user_id),
            payload=EventPayload(
                summary=wrapped,
                command=cmd_name,
                options=options,
                raw_action="bot_mention",
                feedback_mode=is_feedback,
                project=resolved_proj.name if resolved_proj else self.task_projects.get(task_id),
                repo_root=str(resolved_repo),
                parent_task_id=parent_tid,
                depends_on=depends_on,
                runner=str(options.get("runner") or "auto"),
                mode=str(options.get("mode") or "auto"),
                reason=str(options.get("reason") or ""),
                browser_verify=browser_verify_val,
                clarify_first=clarify_first_val,
            ),
        )
        await self.bus.publish(self.bus.discord_inbound_stream(task_id), env)
        if self.on_inbound is not None:
            asyncio.create_task(self.on_inbound(env))
        proj_label = f" (project `{resolved_proj.name}`)" if resolved_proj else ""
        await self.rest.post_message(
            channel_id,
            f"🤖 Routed @mention -> `/{cmd_name}` (`{task_id}`){proj_label}{thread_link}",
        )
        return env

    async def handle_dispatch(self, event_type: str, data: dict[str, Any]) -> TaskEventEnvelope | None:
        if event_type == "READY":
            self.session_id = data.get("session_id")
            bot_user = data.get("user") or {}
            if isinstance(bot_user, dict) and bot_user.get("id"):
                self.bot_user_id = str(bot_user["id"])
            return None

        if event_type == "GUILD_CREATE":
            for ch in data.get("channels") or []:
                cid = str(ch.get("id") or "")
                if cid:
                    self.channel_names[cid] = str(ch.get("name") or "")
                    if ch.get("type") is not None:
                        self.channel_types[cid] = int(ch["type"])
            return None

        if event_type in {"CHANNEL_CREATE", "CHANNEL_UPDATE"}:
            cid = str(data.get("id") or "")
            if cid:
                self.channel_names[cid] = str(data.get("name") or "")
                if data.get("type") is not None:
                    self.channel_types[cid] = int(data["type"])
            return None

        if event_type == "INTERACTION_CREATE":
            return await self._handle_interaction(data)

        if event_type == "MESSAGE_CREATE":
            author = data.get("author", {})
            if author.get("bot") or data.get("webhook_id"):
                return None
            if self._is_bot_mention(data):
                return await self._handle_bot_mention(data)
            channel_id = str(data.get("channel_id", ""))
            task_id, thread_plan = await self._resolve_thread_context(channel_id)
            if not task_id:
                content = str(data.get("content") or "").strip()
                if not content:
                    return None
                proj = self.projects.get_by_channel(channel_id)
                if not await self._is_feedback_channel(channel_id, proj):
                    return None
                if self.channel_types.get(channel_id) in {10, 11, 12}:
                    return None
                user_id = str(author.get("id", "unknown"))
                task_id = generate_task_id(prompt=content)
                _, inferred_title = infer_task_name(content)
                self.task_titles[task_id] = inferred_title
                await self.bus.client.hset("discord:task_titles", task_id, inferred_title)
                if user_id != "unknown":
                    self.task_owners[task_id] = user_id
                    await self.bus.client.hset("discord:task_owners", task_id, user_id)
                if proj:
                    self.task_projects[task_id] = proj.name
                    await self.bus.client.hset("discord:task_projects", task_id, proj.name)
                is_forum = (proj.channel_type == "forum") if proj else (self.channel_types.get(channel_id) == 15)
                msg_id = str(data.get("id") or "") or None
                thread = await self.rest.create_task_thread(
                    channel_id=channel_id,
                    task_id=task_id,
                    title=f"{inferred_title} — {content[:50]}",
                    initial_message=f"Reviewing feedback **{inferred_title}** (`{task_id}`) for <@{user_id}>:\n> {content[:300]}",
                    is_forum=is_forum,
                    message_id=msg_id,
                )
                tid_str = str(thread.get("id", ""))
                if tid_str:
                    self.tracked_threads[tid_str] = task_id
                    self.task_threads[task_id] = tid_str
                    await self.bus.client.hset("discord:threads", task_id, tid_str)
                wrapped = wrap_untrusted_input(content, user_id=user_id)
                resolved_repo = proj.repo_path if proj is not None else self.config.repo_root
                env = TaskEventEnvelope(
                    task_id=task_id,
                    track="coordinator",
                    source="discord",
                    kind="directive",
                    actor=EventActor(type="human", id=user_id),
                    payload=EventPayload(
                        summary=wrapped,
                        command="feedback",
                        raw_action="feedback_message",
                        feedback_mode=True,
                        project=proj.name if proj else None,
                        repo_root=str(resolved_repo),
                    ),
                )
                await self.bus.publish(self.bus.discord_inbound_stream(task_id), env)
                if self.on_inbound is not None:
                    asyncio.create_task(self.on_inbound(env))
                return env
            return await self._handle_thread_reply(data, channel_id, task_id, thread_plan)

        return None

    @staticmethod
    def _setup_project_repo(
        raw_name: str,
        raw_repo: str,
        *,
        create_github_repo: bool = False,
    ) -> tuple[Path, str]:
        """Connect an existing GitHub/local repo or initialize a local workspace (deferring GitHub until first PR)."""
        gh_bin = shutil.which("gh")
        is_remote = bool(
            raw_repo
            and (
                raw_repo.startswith(("https://", "http://", "git@", "ssh://"))
                or (
                    not raw_repo.startswith(("/", "~", "."))
                    and bool(re.match(r"^[\w.-]+/[\w.-]+$", raw_repo))
                )
            )
        )

        if is_remote:
            repo_path = (Path.home() / "teamwork_projects" / raw_name).resolve()
            if not (repo_path / ".git").exists():
                repo_path.parent.mkdir(parents=True, exist_ok=True)
                if gh_bin and not raw_repo.startswith(("https://", "http://", "git@", "ssh://")):
                    proc = subprocess.run(
                        [gh_bin, "repo", "clone", raw_repo, str(repo_path)],
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                else:
                    proc = subprocess.run(
                        ["git", "clone", raw_repo, str(repo_path)],
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                if proc.returncode != 0:
                    raise RuntimeError((proc.stderr or proc.stdout).strip()[:240] or f"Failed to clone {raw_repo}")
            return repo_path, f"Connected existing repo `{raw_repo}`"

        repo_path = (
            Path(raw_repo).expanduser().resolve()
            if raw_repo
            else (Path.home() / "teamwork_projects" / raw_name).resolve()
        )
        if not (repo_path / ".git").exists():
            repo_path.mkdir(parents=True, exist_ok=True)
            subprocess.run(["git", "init", "-b", "main"], cwd=str(repo_path), check=True, capture_output=True)
            gitignore = repo_path / ".gitignore"
            if not gitignore.exists():
                gitignore.write_text(".artifacts/\n.worktrees/\n.venv/\n__pycache__/\n", encoding="utf-8")
            readme = repo_path / "README.md"
            if not readme.exists():
                readme.write_text(f"# {raw_name}\n", encoding="utf-8")
            ensure_preview_config(repo_path, project_name=raw_name)
            subprocess.run(
                ["git", "add", ".gitignore", "README.md", ".orchestrator"],
                cwd=str(repo_path),
                check=True,
                capture_output=True,
            )
            subprocess.run(
                ["git", "commit", "-m", "Initial commit"],
                cwd=str(repo_path),
                check=True,
                capture_output=True,
            )

        origin_check = subprocess.run(
            ["git", "remote", "get-url", "origin"],
            cwd=str(repo_path),
            capture_output=True,
            text=True,
            check=False,
        )
        if origin_check.returncode == 0 and origin_check.stdout.strip():
            return repo_path, f"Connected local repo with origin `{origin_check.stdout.strip()}`"

        if not create_github_repo:
            return (
                repo_path,
                "Local workspace ready (GitHub repo deferred until first code PR — planning context stays in LLM/Redis)",
            )

        if gh_bin:
            github_org = (
                getattr(self.config, "github_org", "") or os.environ.get("ORCHESTRATOR_GITHUB_ORG", "")
            ).strip()
            target_repo = f"{github_org}/{raw_name}" if (github_org and "/" not in raw_name) else raw_name
            gh_create = subprocess.run(
                [gh_bin, "repo", "create", target_repo, "--private", "--source=.", "--remote=origin", "--push"],
                cwd=str(repo_path),
                capture_output=True,
                text=True,
                check=False,
            )
            if gh_create.returncode == 0:
                origin_after = subprocess.run(
                    ["git", "remote", "get-url", "origin"],
                    cwd=str(repo_path),
                    capture_output=True,
                    text=True,
                    check=False,
                )
                url = origin_after.stdout.strip() or gh_create.stdout.strip()
                return repo_path, f"Created private GitHub repo `{url}`"
            err = (gh_create.stderr or gh_create.stdout).strip()[:160]
            return repo_path, f"Local repo ready (GitHub repo skipped: `{err}`)"

        return repo_path, "Local repo ready (`gh` not installed; no GitHub remote created)"

    async def _handle_interaction(self, data: dict[str, Any]) -> TaskEventEnvelope | None:
        interaction_id = str(data["id"])
        interaction_token = str(data["token"])
        itype = int(data.get("type") or 2)
        cmd_data = data.get("data", {})
        member = data.get("member") or {}
        user = member.get("user") or data.get("user") or {}
        user_id = str(user.get("id", "unknown"))
        channel_id = str(data.get("channel_id", ""))
        options: dict[str, Any] = {opt["name"]: opt.get("value") for opt in cmd_data.get("options", [])}
        cmd_name = str(cmd_data.get("name", ""))

        # Allow any server member to submit /join before being allowlisted
        if itype == 2 and cmd_name == "join":
            await self._handle_join_command(interaction_id, interaction_token, channel_id, user, options)
            return None

        if itype == 3:
            cid_check = str(cmd_data.get("custom_id") or "")
            if cid_check.startswith("orch_join_approve:") or cid_check.startswith("orch_join_deny:"):
                req_id = cid_check.split(":", 1)[1]
                msg_id = str((data.get("message") or {}).get("id") or "")
                await self._handle_join_decision(
                    interaction_id,
                    interaction_token,
                    channel_id,
                    msg_id,
                    user_id,
                    req_id,
                    approve=cid_check.startswith("orch_join_approve:"),
                )
                return None

        if not self._is_authorized_user(user_id):
            await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=True)
            await self.rest.edit_original_interaction(
                interaction_token,
                f"Unauthorized: Discord user `{user_id}` is not authorized yet. Run `/join github:<your-username>` to request access.",
            )
            return None

        task_id = str(options.get("task_id") or "")

        if itype == 3:  # Button click (MESSAGE_COMPONENT)
            cid = str(cmd_data.get("custom_id") or "")
            if cid.startswith("orch_approve:"):
                task_id = cid.split(":", 1)[1]
                cmd_name = "approve"
            elif cid.startswith("orch_steer:"):
                target_tid = cid.split(":", 1)[1]
                await self.rest.open_modal(
                    interaction_id,
                    interaction_token,
                    custom_id=f"orch_modal_steer:{target_tid}",
                    title=f"Steer {target_tid[:30]}",
                    label="Feedback / Direction",
                    placeholder="Address PR comments, tweak UI, or answer question...",
                )
                return None
            elif cid.startswith("orch_kill:"):
                target_tid = cid.split(":", 1)[1]
                is_exp = (self.task_modes.get(target_tid) or "").strip().lower() == "experiment"
                await self.rest.open_modal(
                    interaction_id,
                    interaction_token,
                    custom_id=f"orch_modal_kill:{target_tid}",
                    title=(f"Kill Hypothesis {target_tid[:24]}" if is_exp else f"Discard Task {target_tid[:27]}"),
                    label=("Reason / Lesson Learned" if is_exp else "Reason for discarding"),
                    placeholder=(
                        "Why is this approach unviable?"
                        if is_exp
                        else "Optional note on why this change was discarded..."
                    ),
                )
                return None
            elif cid.startswith("orch_clarify_defaults:"):
                return await self._handle_clarify_defaults_button(
                    interaction_id=interaction_id,
                    interaction_token=interaction_token,
                    channel_id=channel_id,
                    user_id=user_id,
                    custom_id=cid,
                    message_id=str((data.get("message") or {}).get("id") or "") or None,
                )
            elif cid.startswith("orch_clarify_explore:"):
                await self._handle_clarify_explore_button(
                    interaction_id=interaction_id,
                    interaction_token=interaction_token,
                    channel_id=channel_id,
                    user_id=user_id,
                    custom_id=cid,
                    message_id=str((data.get("message") or {}).get("id") or "") or None,
                )
                return None
            elif cid.startswith("orch_promote:"):
                return await self._handle_explore_promote_button(
                    interaction_id=interaction_id,
                    interaction_token=interaction_token,
                    channel_id=channel_id,
                    user_id=user_id,
                    custom_id=cid,
                    message_id=str((data.get("message") or {}).get("id") or "") or None,
                )
            elif cid.startswith("orch_explore_kill:"):
                await self._handle_explore_kill_button(
                    interaction_id=interaction_id,
                    interaction_token=interaction_token,
                    channel_id=channel_id,
                    custom_id=cid,
                    message_id=str((data.get("message") or {}).get("id") or "") or None,
                )
                return None
            elif cid.startswith("orch_plan_advance:"):
                plan_id = cid.split(":", 1)[1].strip()
                return await self._handle_plan_action_interaction(
                    interaction_id=interaction_id,
                    interaction_token=interaction_token,
                    channel_id=channel_id,
                    user_id=user_id,
                    plan_id=plan_id,
                    command="plan_advance",
                    summary_text="Run next ready stage in Living Plan",
                    raw_action="plan_advance_button",
                    confirmation=f"▶️ Advancing Living Plan `{plan_id}` to the next ready stage...",
                )
            elif cid.startswith("orch_plan_revise:"):
                plan_id = cid.split(":", 1)[1].strip()
                await self.rest.open_modal(
                    interaction_id,
                    interaction_token,
                    custom_id=f"orch_plan_revise_modal:{plan_id}",
                    title="Revise Living Plan",
                    label="How should we revise the remaining stages?",
                    placeholder="Drop stage 3, add dark mode toggle or CSV export...",
                )
                return None
            elif cid.startswith("orch_plan_abandon:"):
                plan_id = cid.split(":", 1)[1].strip()
                return await self._handle_plan_action_interaction(
                    interaction_id=interaction_id,
                    interaction_token=interaction_token,
                    channel_id=channel_id,
                    user_id=user_id,
                    plan_id=plan_id,
                    command="plan_abandon_remaining",
                    summary_text="Abandon remaining planned stages via Discord button",
                    raw_action="plan_abandon_button",
                    confirmation=f"🛑 Abandoning remaining planned stages for `{plan_id}`...",
                )
            elif cid.startswith("orch_preview_"):
                prefix_action, target_val = cid.split(":", 1) if ":" in cid else (cid, "")
                action_map = {
                    "orch_preview_verify": "verify",
                    "orch_preview_restart": "restart",
                    "orch_preview_stop": "stop",
                    "orch_preview_start": "start",
                }
                if prefix_action in action_map and target_val:
                    cmd_name = "preview"
                    options = {"target": target_val, "action": action_map[prefix_action]}
        elif itype == 5:  # Modal submit (MODAL_SUBMIT)
            cid = str(cmd_data.get("custom_id") or "")
            modal_val = ""
            for row in cmd_data.get("components") or []:
                for comp in row.get("components") or []:
                    if comp.get("value"):
                        modal_val = str(comp["value"]).strip()
            if cid.startswith("orch_modal_steer:"):
                task_id = cid.split(":", 1)[1]
                cmd_name = "steer"
                options = {"message": modal_val, "task_id": task_id}
            elif cid.startswith("orch_modal_kill:"):
                task_id = cid.split(":", 1)[1]
                cmd_name = "kill"
                options = {"reason": modal_val or "Killed via Discord button", "task_id": task_id}
            elif cid.startswith("orch_plan_revise_modal:"):
                plan_id = cid.split(":", 1)[1].strip()
                feedback = modal_val or "Revise Living Plan"
                return await self._handle_plan_action_interaction(
                    interaction_id=interaction_id,
                    interaction_token=interaction_token,
                    channel_id=channel_id,
                    user_id=user_id,
                    plan_id=plan_id,
                    command="plan_revise",
                    summary_text=wrap_untrusted_input(feedback, user_id=user_id),
                    feedback=feedback,
                    raw_action="plan_revise_modal",
                    confirmation=f"🗺️ Revising Living Plan `{plan_id}` with your feedback...",
                )

        if not task_id and cmd_name not in {"help", "project-add", "dashboard", "preview", "explore", "heal", "plan", "projects"}:
            resolved_tid, _ = await self._resolve_thread_context(channel_id)
            task_id = resolved_tid or ""

        if cmd_name == "help":
            await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=True)
            await self.rest.edit_original_interaction(interaction_token, self._format_help_text())
            return None

        if cmd_name == "project-add":
            await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=True)
            raw_name = str(options.get("name") or "").strip().lower().replace("_", "-")
            if not re.match(r"^[a-z0-9][a-z0-9-]{0,30}$", raw_name):
                await self.rest.edit_original_interaction(
                    interaction_token,
                    "Invalid project name. Use lowercase letters, digits, and `-` (1–31 chars).",
                )
                return None

            raw_repo = str(options.get("repo") or "").strip()
            try:
                repo_path, repo_note = await asyncio.to_thread(self._setup_project_repo, raw_name, raw_repo)
            except Exception as exc:
                await self.rest.edit_original_interaction(
                    interaction_token,
                    f"Failed to set up repo for `{raw_name}`: `{exc}`",
                )
                return None

            ch_type = str(options.get("type") or "text").lower()
            if ch_type not in {"text", "forum"}:
                ch_type = "text"

            try:
                if ch_type == "forum":
                    ch = await self.rest.create_forum_channel(
                        guild_id=self.config.discord_guild_id,
                        name=f"proj-{raw_name}",
                        topic=f"Orchestrator tasks for {raw_name} ({repo_path})",
                    )
                else:
                    ch = await self.rest.create_text_channel(
                        guild_id=self.config.discord_guild_id,
                        name=f"proj-{raw_name}",
                        topic=f"Orchestrator tasks for {raw_name} ({repo_path})",
                    )
            except Exception as exc:
                await self.rest.edit_original_interaction(
                    interaction_token,
                    f"Failed to create `#proj-{raw_name}` in Discord: `{exc}`",
                )
                return None

            new_ch_id = str(ch["id"])
            proj = ProjectConfig(
                name=raw_name,
                channel_id=new_ch_id,
                repo_root=str(repo_path),
                channel_type=ch_type,
                feedback_mode=self._is_feedback_channel_name(raw_name),
            )
            self.projects.register(proj)
            _, preview_status = await asyncio.to_thread(
                ensure_preview_config, repo_path, project_name=raw_name
            )
            await self.rest.edit_original_interaction(
                interaction_token,
                f"Created <#{new_ch_id}> and registered project `{raw_name}` -> `{repo_path}` ({repo_note}; preview config: `{preview_status}`).",
            )
            return None

        if cmd_name == "dashboard":
            await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=True)
            await self.rest.edit_original_interaction(
                interaction_token,
                self._format_dashboard_text(channel_id),
            )
            return None

        if cmd_name == "preview":
            await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=False)
            target_id = str(options.get("target") or "").strip()
            action = str(options.get("action") or "start").strip().lower()
            text, embeds, components = await self._execute_preview(channel_id, target_id, action)
            await self.rest.edit_original_interaction(
                interaction_token, text, embeds=embeds, components=components
            )
            return None

        if cmd_name == "explore":
            await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=False)
            goal = str(options.get("goal") or "").strip()
            proj_opt = str(options.get("project") or "").strip() or None
            text, embeds, components = await self._execute_explore(channel_id, user_id, goal, project_name=proj_opt)
            await self.rest.edit_original_interaction(
                interaction_token, text, embeds=embeds, components=components
            )
            return None

        if cmd_name == "heal":
            await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=False)
            error_text = str(options.get("error") or "").strip()
            proj_opt = str(options.get("project") or "").strip() or None
            env, reply_text = await self._dispatch_heal(
                channel_id=channel_id,
                user_id=user_id,
                error_text=error_text,
                project_name=proj_opt,
            )
            await self.rest.edit_original_interaction(interaction_token, reply_text)
            return env

        if cmd_name == "plan":
            await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=False)
            goal = str(options.get("goal") or "").strip()
            proj_opt = str(options.get("project") or "").strip() or None
            raw_aa = options.get("auto_advance")
            auto_advance = True if raw_aa is None else bool(raw_aa)
            env, reply_text = await self._dispatch_plan(
                channel_id=channel_id,
                user_id=user_id,
                goal=goal,
                project_name=proj_opt,
                auto_advance=auto_advance,
            )
            await self.rest.edit_original_interaction(interaction_token, reply_text)
            return env

        if cmd_name == "reload":
            await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=False)
            target_tid = str(options.get("task_id") or self.tracked_threads.get(channel_id) or "").strip()
            repo = self.config.repo_root
            venv_pytest = repo / ".venv" / "bin" / "pytest"

            if target_tid:
                branch = f"swarm/{target_tid}/track-main"
                # Ensure clean commit on branch if worktree has uncommitted edits
                wt_path = repo / self.config.worktree_dir_name / target_tid / "track-main"
                if wt_path.is_dir():
                    await asyncio.to_thread(subprocess.run, ["git", "add", "-A"], cwd=str(wt_path), check=False, capture_output=True)
                    st = await asyncio.to_thread(subprocess.run, ["git", "status", "--porcelain"], cwd=str(wt_path), capture_output=True, text=True, check=False)
                    if st.stdout.strip():
                        await asyncio.to_thread(subprocess.run, ["git", "commit", "-m", f"feat({target_tid}): pre-reload commit"], cwd=str(wt_path), check=False, capture_output=True)

                merge = await asyncio.to_thread(
                    subprocess.run,
                    ["git", "merge", "--no-ff", branch, "-m", f"chore: merge {target_tid} via /reload"],
                    cwd=str(repo),
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if merge.returncode != 0:
                    await asyncio.to_thread(subprocess.run, ["git", "merge", "--abort"], cwd=str(repo), check=False, capture_output=True)
                    await self.rest.edit_original_interaction(
                        interaction_token,
                        f"Reload aborted: `git merge {branch}` failed:\n```text\n{(merge.stderr or merge.stdout)[:800]}\n```",
                    )
                    return None

            if venv_pytest.exists():
                test_run = await asyncio.to_thread(
                    subprocess.run,
                    [str(venv_pytest), "-q"],
                    cwd=str(repo),
                    capture_output=True,
                    text=True,
                    timeout=180,
                    check=False,
                )
                if test_run.returncode != 0:
                    if target_tid:
                        subprocess.run(["git", "reset", "--hard", "ORIG_HEAD"], cwd=str(repo), check=False, capture_output=True)
                    await self.rest.edit_original_interaction(
                        interaction_token,
                        f"Reload aborted (`pytest` failed and `main` was rolled back):\n```text\n{(test_run.stdout + test_run.stderr)[:800]}\n```",
                    )
                    return None

            if target_tid:
                subprocess.run(["git", "push", "origin", "main"], cwd=str(repo), check=False, capture_output=True)

            sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=str(repo), capture_output=True, text=True, check=False).stdout.strip()
            await self.rest.register_guild_commands(self.config.discord_guild_id)
            await self.rest.edit_original_interaction(
                interaction_token,
                f"Tests passed! Reloading `orchestrator` on `main` (`{sha}`)...",
            )

            async def _exec_reload() -> None:
                await asyncio.sleep(1.0)
                os.execv(
                    sys.executable,
                    [sys.executable, "-m", "orchestrator.cli", "--repo-root", str(repo), "discord-bridge"],
                )

            asyncio.create_task(_exec_reload())
            return None

        if cmd_name == "projects":
            await self.rest.ack_interaction(interaction_id, interaction_token, ephemeral=True)
            await self.rest.edit_original_interaction(interaction_token, self._format_projects_text())
            return None

        prompt_text = str(options.get("prompt") or options.get("message") or cmd_name)
        if not task_id:
            if channel_id in self.tracked_threads:
                task_id = self.tracked_threads[channel_id]
            elif cmd_name in {"task", "steer"}:
                task_id = generate_task_id(prompt=prompt_text)
            else:
                task_id = generate_task_id()

        project, resolved_repo = self._resolve_task_project_and_repo(task_id, channel_id)
        await self.rest.ack_interaction(
            interaction_id,
            interaction_token,
            ephemeral=(cmd_name in {"task", "steer"} and task_id not in self.task_threads),
        )
        wrapped = wrap_untrusted_input(prompt_text, user_id=user_id)

        thread_link = ""
        is_feedback = False
        if cmd_name in {"task", "steer"} and task_id not in self.task_threads:
            is_feedback = await self._is_feedback_channel(channel_id, project)
            _, inferred_title = infer_task_name(prompt_text)
            self.task_titles[task_id] = inferred_title
            await self.bus.client.hset("discord:task_titles", task_id, inferred_title)
            target_channel = project.channel_id if project else channel_id
            is_forum = (project.channel_type == "forum") if project else False
            thread = await self.rest.create_task_thread(
                channel_id=target_channel,
                task_id=task_id,
                title=f"{inferred_title} — {prompt_text[:50]}",
                initial_message=f"Starting **{inferred_title}** (`{task_id}`) for <@{user_id}> — {prompt_text[:200]}",
                is_forum=is_forum,
            )
            tid_str = str(thread.get("id", ""))
            if tid_str:
                self.tracked_threads[tid_str] = task_id
                self.task_threads[task_id] = tid_str
                await self.bus.client.hset("discord:threads", task_id, tid_str)
                thread_link = f" -> <#{tid_str}>"

        if cmd_name in {"task", "steer"} and user_id != "unknown" and task_id not in self.task_owners:
            self.task_owners[task_id] = user_id
            await self.bus.client.hset("discord:task_owners", task_id, user_id)

        if project:
            self.task_projects[task_id] = project.name
            await self.bus.client.hset("discord:task_projects", task_id, project.name)
        if cmd_name == "task":
            mode_val = str(options.get("mode") or "auto").strip().lower()
            self.task_modes[task_id] = mode_val
            await self.bus.client.hset("discord:task_modes", task_id, mode_val)

        deps_raw = str(options.get("depends_on") or "").strip()
        depends_on = [d.strip() for d in deps_raw.split(",") if d.strip()] if deps_raw else []
        parent_tid = str(options.get("parent_task_id") or "").strip() or None

        raw_bv = options.get("browser_verify")
        browser_verify_val: bool | None = raw_bv if isinstance(raw_bv, bool) else None
        raw_clarify = options.get("clarify") if "clarify" in options else options.get("clarify_first")
        clarify_first_val: bool | None = raw_clarify if isinstance(raw_clarify, bool) else None
        payload_options = dict(options)
        if clarify_first_val is not None:
            payload_options["clarify_first"] = clarify_first_val

        env = TaskEventEnvelope(
            task_id=task_id,
            track="coordinator",
            source="discord",
            kind="directive",
            actor=EventActor(type="human", id=user_id),
            payload=EventPayload(
                summary=wrapped,
                command=cmd_name,
                options=payload_options,
                feedback_mode=is_feedback,
                project=project.name if project else self.task_projects.get(task_id),
                repo_root=str(resolved_repo),
                parent_task_id=parent_tid,
                depends_on=depends_on,
                runner=str(options.get("runner") or "auto"),
                mode=str(options.get("mode") or "auto"),
                reason=str(options.get("reason") or ""),
                browser_verify=browser_verify_val,
                clarify_first=clarify_first_val,
            ),
        )
        await self.bus.publish(self.bus.discord_inbound_stream(task_id), env)
        if self.on_inbound is not None:
            asyncio.create_task(self.on_inbound(env))
        proj_label = f" (project `{project.name}`)" if project else ""
        await self.rest.edit_original_interaction(
            interaction_token,
            f"Accepted `/{cmd_name}` for `{task_id}`{proj_label}{thread_link}.",
        )
        return env

    @staticmethod
    def _sanitize_discord_text(text: str) -> str:
        cleaned = re.sub(r"<discord_user_input[^>]*>\s*|\s*</discord_user_input[^>]*>", "", text)
        cleaned = re.sub(r"\s*\[(?:thinking=\d+tok|out=\d+tok)[^\]]*\]", "", cleaned)
        cleaned = re.sub(r"\[([^\]]+)\]\(file://[^)]+\)", r"`\1`", cleaned)
        cleaned = re.sub(r"file://\S+/([^/\s)]+)", r"`\1`", cleaned)
        return cleaned.strip()

    @staticmethod
    def _truncate_words(text: str, max_len: int) -> str:
        """Truncate text cleanly at a word boundary, appending '…' when shortened."""
        cleaned = re.sub(r"\s+", " ", text).strip()
        if max_len <= 0:
            return ""
        if len(cleaned) <= max_len:
            return cleaned
        if max_len == 1:
            return "…"
        cutoff = max_len - 1
        head = cleaned[:cutoff]
        if cutoff < len(cleaned) and not cleaned[cutoff].isspace():
            last_space = head.rfind(" ")
            if last_space > 0:
                head = head[:last_space]
        head = head.rstrip(" ,;:-•·")
        return f"{head}…"

    @classmethod
    def _clean_progress_line(cls, text: str) -> str:
        stripped = cls._sanitize_discord_text(text)
        first = stripped.splitlines()[0] if stripped else ""
        return cls._truncate_words(first, 120)

    @staticmethod
    def _format_browser_verification(bv: dict[str, Any] | None) -> str:
        if not isinstance(bv, dict):
            return "⚪ Not verified yet — click **Verify in Browser**"
        if bv.get("passed"):
            status = bv.get("http_status", 200)
            ms = bv.get("latency_ms", 0)
            assets = bv.get("assets_checked", 0)
            controls = bv.get("interactive_elements", 0)
            mode = "Chrome" if bv.get("chrome_verified") else "HTTP"
            return f"✅ **PASS** ({mode}) · HTTP `{status}` · `{ms}ms` · `{assets}` assets · `{controls}` controls"
        errs = "; ".join(str(e) for e in (bv.get("errors") or [])[:2]) or f"HTTP {bv.get('http_status', 0)}"
        return f"❌ **FAIL** · {clamp_text(errs, 220)}"

    @classmethod
    def _build_preview_embed(
        cls,
        target_id: str,
        preview: dict[str, Any] | None,
        *,
        dash_base: str,
        note: str | None = None,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Build a richly formatted Discord Preview Status Card embed and interactive buttons."""
        is_running = isinstance(preview, dict) and preview.get("status") == "running"
        bv = preview.get("browser_verification") if isinstance(preview, dict) else None
        preview_url = f"{dash_base.rstrip('/')}/preview/{target_id}/"
        if isinstance(preview, dict) and preview.get("public_url"):
            preview_url = str(preview["public_url"])

        if not is_running:
            embed = {
                "title": f"⚫ Preview Stopped — {target_id}",
                "description": note or f"No live preview server is currently running for `{target_id}`.",
                "color": 0x6E7681,
                "fields": [
                    {"name": "Status", "value": "⚫ Stopped", "inline": True},
                    {"name": "Target", "value": f"`{target_id}`", "inline": True},
                ],
                "footer": {"text": f"{target_id} • Click Start Preview to launch external proxy"},
            }
            components = [
                {
                    "type": 1,
                    "components": [
                        {
                            "type": 2,
                            "style": 3,
                            "label": "Start Preview",
                            "custom_id": f"orch_preview_start:{target_id}",
                        }
                    ],
                }
            ]
            return embed, components

        if isinstance(bv, dict) and bv.get("passed"):
            color = 0x3FB950
            title = f"🟢 Live Preview — {target_id}"
        elif isinstance(bv, dict) and not bv.get("passed"):
            color = 0xF85149
            title = f"🔴 Preview Check Failed — {target_id}"
        else:
            color = 0x58A6FF
            title = f"🌐 Live Preview — {target_id}"

        port = preview.get("port", "?")
        pid = preview.get("pid", "?")
        fields: list[dict[str, Any]] = [
            {"name": "Status", "value": "🟢 Running", "inline": True},
            {"name": "External URL", "value": f"[Open Live App ↗]({preview_url})", "inline": True},
            {"name": "Runtime", "value": f"Port `{port}` · PID `{pid}`", "inline": True},
            {"name": "Browser Verification", "value": cls._format_browser_verification(bv), "inline": False},
        ]
        if isinstance(bv, dict) and bv.get("title"):
            fields.append({"name": "Rendered Title", "value": f"`{str(bv['title'])[:80]}`", "inline": True})
        if preview.get("project"):
            fields.append({"name": "Project", "value": f"`{preview['project']}`", "inline": True})

        embed = {
            "title": title,
            "description": note or f"Externally reachable via Mission Control reverse proxy:\n{preview_url}",
            "color": color,
            "fields": fields,
            "footer": {"text": f"{target_id} • Mission Control External Proxy"},
        }
        components = [
            {
                "type": 1,
                "components": [
                    {"type": 2, "style": 5, "label": "Open Live App ↗", "url": preview_url},
                    {
                        "type": 2,
                        "style": 1,
                        "label": "Verify in Browser",
                        "custom_id": f"orch_preview_verify:{target_id}",
                    },
                    {
                        "type": 2,
                        "style": 2,
                        "label": "Restart",
                        "custom_id": f"orch_preview_restart:{target_id}",
                    },
                    {
                        "type": 2,
                        "style": 4,
                        "label": "Stop",
                        "custom_id": f"orch_preview_stop:{target_id}",
                    },
                ],
            }
        ]
        return embed, components

    @staticmethod
    def _format_repair_history(repair_history: list[dict[str, Any]]) -> str:
        items = [item for item in repair_history if isinstance(item, dict)]
        if not items:
            return ""
        success_outcomes = {"passed", "repaired", "fixed", "ok", "success", "resolved"}
        last = items[-1]
        last_outcome = str(last.get("outcome") or "").strip().lower()
        succeeded = last_outcome in success_outcomes or bool(last.get("passed"))

        first = items[0]
        first_attempt = int(first.get("attempt") or 1)
        last_attempt = int(last.get("attempt") or len(items))
        trigger = str(last.get("trigger") or first.get("trigger") or "").strip()
        trigger_note = f" ({trigger})" if trigger else ""

        if succeeded:
            repaired_attempt = last_attempt if len(items) > 1 and last_attempt > first_attempt else first_attempt + 1
            return clamp_text(
                f"🩹 Attempt {first_attempt} failed{trigger_note} → Auto-repaired on Attempt {repaired_attempt} ✅",
                1000,
            )

        summary = str(last.get("summary") or "").strip()
        suffix = f" — {summary}" if summary else ""
        return clamp_text(
            f"🩹 Attempt {last_attempt} failed{trigger_note} ❌{suffix}",
            1000,
        )

    @staticmethod
    def _format_ux_audit(ux_audit: dict[str, Any]) -> str:
        visual = ux_audit.get("visual_polish", ux_audit.get("overall_score", "-"))
        layout = ux_audit.get("layout_contrast", "-")
        spec = ux_audit.get("spec_match", "-")
        personas = ux_audit.get("personas")
        persona_count = len(personas) if isinstance(personas, (list, dict)) and len(personas) > 0 else 3
        if ux_audit.get("passed"):
            return f"✅ Visual {visual}/10 · Layout {layout}/10 · Spec {spec}/10 ({persona_count} Personas)"
        defects = [str(d).strip() for d in (ux_audit.get("defects") or []) if str(d).strip()]
        defect_summary = "; ".join(defects[:3]) or "Visual/UX quality gate failed"
        return clamp_text(
            f"❌ Defects: {defect_summary} (Visual {visual}/10 · Layout {layout}/10 · Spec {spec}/10)",
            1000,
        )

    @staticmethod
    def _format_decision_brief(decision_brief: dict[str, Any]) -> str:
        lines: list[str] = []
        winner = str(decision_brief.get("winner_track") or "").strip()
        rationale = str(
            decision_brief.get("verdict_rationale") or decision_brief.get("evidence") or ""
        ).strip()
        if winner and rationale:
            lines.append(f"**Winner (`{winner}`):** {clamp_text(rationale, 320)}")
        elif winner:
            lines.append(f"**Winner:** `{winner}`")
        elif rationale:
            lines.append(clamp_text(rationale, 320))

        rubric = decision_brief.get("rubric")
        if isinstance(rubric, list) and rubric:
            parts: list[str] = []
            for row in rubric[:4]:
                if not isinstance(row, dict):
                    continue
                tname = str(row.get("track") or "?")
                total = row.get("total", "?")
                corr = row.get("correctness", "?")
                ux = row.get("ux_polish", "?")
                simp = row.get("simplicity", "?")
                mark = "🏆 " if row.get("selected") or (winner and tname == winner) else ""
                parts.append(f"{mark}`{tname}` {total}/30 (C:{corr} UX:{ux} S:{simp})")
            if parts:
                lines.append("**Rubric:** " + " · ".join(parts))

        risks = [str(r).strip() for r in (decision_brief.get("risks_for_human") or []) if str(r).strip()]
        if risks:
            lines.append("**Risks for Human:** " + "; ".join(risks[:2]))

        return clamp_text("\n".join(lines), 1000)

    @classmethod
    def _clean_learned_rule(cls, text: str) -> str:
        """Strip internal eval telemetry parentheticals and timestamps so only the crisp rule remains."""
        cleaned = cls._sanitize_discord_text(text)
        # Strip leading/inline ISO timestamps (e.g. [2026-12-06T20:10:00Z] or 2026-12-06 20:10:00+00:00)
        cleaned = re.sub(
            r"\[?\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2})?(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?\]?\s*",
            "",
            cleaned,
        )
        # Iteratively strip parentheticals containing internal telemetry (rubric, diff=..., duration, scores)
        telemetry_paren = re.compile(
            r"\s*\([^()]*?(?:\brubric\b|\bdiff=\d+L\b|\btests_passed=|\bduration_ms=|\bcost_usd=|\bexit_code=|\bUX=\d+(?:\.\d+)?/10\b|\b\d+(?:\.\d+)?/30\b|\b\d+(?:\.\d+)?s\b)[^()]*?\)",
            re.IGNORECASE,
        )
        for _ in range(3):
            updated = telemetry_paren.sub("", cleaned)
            if updated == cleaned:
                break
            cleaned = updated
        cleaned = re.sub(r"\(\s*\)", "", cleaned)
        cleaned = re.sub(r"\s{2,}", " ", cleaned)
        cleaned = re.sub(r"\s+([.,;:])", r"\1", cleaned)
        return cls._truncate_words(cleaned.strip(" -•·"), 180)

    @classmethod
    def _format_applied_learnings(cls, applied_learnings: list[Any]) -> str:
        bullets: list[str] = []
        for item in applied_learnings[:5]:
            raw_rule = ""
            if isinstance(item, dict):
                raw_rule = str(item.get("rule") or item.get("rule_learned") or "").strip()
            elif isinstance(item, str):
                raw_rule = item.strip()
            if not raw_rule:
                continue
            rule = cls._clean_learned_rule(raw_rule)
            if rule:
                bullets.append(f"• {rule}")
        return clamp_text("\n".join(bullets), 1000)

    @staticmethod
    def _build_changelog_embed(
        changelog: dict[str, Any],
        *,
        fallback_preview_url: str | None = None,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Build a crisp Stakeholder Visual Changelog embed + optional Open Live App button."""
        title = str(changelog.get("title") or changelog.get("task_id") or "Release Update").strip()
        headline = str(changelog.get("headline") or "").strip()
        raw_bullets = [str(b).strip() for b in (changelog.get("bullets") or []) if str(b).strip()][:3]
        pr_url = str(changelog.get("pr_url") or "").strip() or None
        preview_url = str(changelog.get("preview_url") or fallback_preview_url or "").strip() or None
        diff_stat = str(changelog.get("diff_stat") or "").strip()
        task_id = str(changelog.get("task_id") or "").strip()

        desc_parts: list[str] = []
        if headline:
            desc_parts.append(f"*{headline}*")
        if raw_bullets:
            desc_parts.append("\n".join(f"• {b}" for b in raw_bullets))
        description = "\n\n".join(desc_parts) or "Changes shipped and verified."

        fields: list[dict[str, Any]] = []
        if pr_url:
            fields.append({"name": "Review PR", "value": f"[Open PR ↗]({pr_url})", "inline": True})
        if preview_url:
            fields.append({"name": "Live Preview", "value": f"[Live Preview ↗]({preview_url})", "inline": True})
        if diff_stat:
            compact_stat = diff_stat.splitlines()[-1].strip()
            fields.append({"name": "Scope", "value": f"`{compact_stat[:120]}`", "inline": True})

        embed: dict[str, Any] = {
            "title": f"📢 Shipped — {clamp_text(title, 180)}",
            "description": clamp_text(description, 1600),
            "color": 0x3FB950,
            "fields": fields,
            "footer": {"text": f"{task_id} • Stakeholder Visual Changelog" if task_id else "Stakeholder Visual Changelog"},
        }
        components: list[dict[str, Any]] = []
        if preview_url:
            components.append(
                {
                    "type": 1,
                    "components": [
                        {"type": 2, "style": 5, "label": "Open Live App ↗", "url": preview_url},
                    ],
                }
            )
        return embed, components

    @classmethod
    def _format_clarify_questions(cls, clarify_plan: dict[str, Any] | None, fallback_summary: str = "") -> str:
        """Format clarifying questions and inline defaults as crisp Discord markdown."""
        if isinstance(clarify_plan, dict):
            questions = clarify_plan.get("questions")
            if isinstance(questions, list) and questions:
                blocks: list[str] = []
                goal_summary = cls._sanitize_discord_text(str(clarify_plan.get("goal_summary") or "").strip())
                if goal_summary:
                    blocks.append(f"**Goal:** {goal_summary}")
                q_blocks: list[str] = []
                for idx, item in enumerate(questions[:4], start=1):
                    if not isinstance(item, dict):
                        continue
                    qid = item.get("id") or idx
                    topic = cls._sanitize_discord_text(str(item.get("topic") or "").strip())
                    question = cls._sanitize_discord_text(str(item.get("question") or "").strip())
                    default = cls._sanitize_discord_text(str(item.get("default") or "").strip())
                    if not question:
                        continue
                    line = f"**{qid}. {topic}:** {question}" if topic else f"**{qid}.** {question}"
                    if default:
                        line += f"\n> *Default:* {default}"
                    q_blocks.append(line)
                if q_blocks:
                    blocks.append("\n".join(q_blocks))
                    return clamp_text("\n".join(blocks), 3200)
        return clamp_text(cls._sanitize_discord_text(fallback_summary), 3200)

    def _build_plan_embed(
        self,
        plan_snapshot: dict[str, Any],
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Build a Living Plan embed and interactive buttons (Run Next Stage, Revise Plan, Abandon Remaining)."""
        plan_id = str(plan_snapshot.get("plan_id") or "").strip()
        tasks = sorted(
            [t for t in (plan_snapshot.get("tasks") or []) if isinstance(t, dict)],
            key=lambda t: int(t.get("order") or 0),
        )
        non_abandoned = [t for t in tasks if str(t.get("stage") or "planned").strip().lower() != "abandoned"]
        done_count = sum(1 for t in non_abandoned if str(t.get("stage") or "").strip().lower() == "done")
        total_count = len(non_abandoned) if non_abandoned else len(tasks)
        abandoned_count = max(0, len(tasks) - len(non_abandoned))
        has_planned = any(str(t.get("stage") or "").strip().lower() == "planned" for t in tasks)
        stage_by_id = {
            str(t.get("task_id") or ""): str(t.get("stage") or "planned").strip().lower()
            for t in tasks
        }
        ready_count = 0
        for t in tasks:
            if str(t.get("stage") or "").strip().lower() != "planned":
                continue
            deps = [str(d).strip() for d in (t.get("depends_on") or []) if str(d).strip()]
            if all(d not in stage_by_id or stage_by_id[d] in {"done", "abandoned"} for d in deps):
                ready_count += 1
        plan_status = str(plan_snapshot.get("status") or "active").strip().lower()
        is_completed = plan_status == "completed" or (
            total_count > 0 and done_count == total_count and not has_planned
        )
        color = 0x3FB950 if is_completed else 0x6366F1

        markdown = format_plan_card_markdown(plan_snapshot)
        description = clamp_text(markdown, 4096)

        pname = str(plan_snapshot.get("project") or "").strip()
        dash_base = (self.config.dashboard_url or "http://127.0.0.1:8765").rstrip("/")
        dash_url = f"{dash_base}/projects/{pname}" if pname else dash_base
        auto_adv = bool(plan_snapshot.get("auto_advance", True))

        footer_parts = [
            part
            for part in (
                plan_id,
                f"auto-advance: {'on' if auto_adv else 'off'}",
                f"{abandoned_count} abandoned" if abandoned_count else "",
            )
            if part
        ]
        embed: dict[str, Any] = {
            "title": f"🗺️ Living Plan ({done_count}/{total_count} stages)",
            "description": description,
            "color": color,
            "fields": [
                {"name": "Project Dashboard", "value": f"[Mission Control ↗]({dash_url})", "inline": True},
                {"name": "Auto-Advance", "value": "On" if auto_adv else "Off", "inline": True},
            ],
            "footer": {"text": " • ".join(footer_parts) or "Living Plan"},
        }

        components: list[dict[str, Any]] = []
        if has_planned and plan_id:
            components = [
                {
                    "type": 1,
                    "components": [
                        {
                            "type": 2,
                            "style": 3,
                            "label": "Run Next Stage",
                            "custom_id": f"orch_plan_advance:{plan_id}",
                            "disabled": ready_count == 0,
                        },
                        {
                            "type": 2,
                            "style": 1,
                            "label": "Revise Plan",
                            "custom_id": f"orch_plan_revise:{plan_id}",
                        },
                        {
                            "type": 2,
                            "style": 4,
                            "label": "Abandon Remaining",
                            "custom_id": f"orch_plan_abandon:{plan_id}",
                        },
                    ],
                }
            ]
        return embed, components

    def _build_status_embed(
        self,
        task_id: str,
        track: str,
        kind: str,
        current_summary: str,
        history: list[str],
        workflow_status: str | None = None,
        pr_url: str | None = None,
        preview_url: str | None = None,
        browser_verification: dict[str, Any] | None = None,
        repair_history: list[dict[str, Any]] | None = None,
        ux_audit: dict[str, Any] | None = None,
        decision_brief: dict[str, Any] | None = None,
        applied_learnings: list[dict[str, Any]] | None = None,
        is_clarifying: bool = False,
        clarify_plan: dict[str, Any] | None = None,
        next_plan_stage: str | None = None,
    ) -> dict[str, Any]:
        if is_clarifying or (isinstance(clarify_plan, dict) and bool(clarify_plan)):
            pname = self.task_projects.get(task_id)
            dash_base = self.config.dashboard_url.rstrip("/")
            dash_url = f"{dash_base}/projects/{pname}" if pname else self.config.dashboard_url
            transcript_url = f"{dash_base}/tasks/{task_id}"
            clarify_desc = self._format_clarify_questions(clarify_plan, fallback_summary=current_summary)
            return {
                "title": "❓ Clarify Before Building",
                "description": clarify_desc or "Please clarify a few details before we start building.",
                "color": 0xF0883E,
                "fields": [
                    {"name": "Project Dashboard", "value": f"[Mission Control ↗]({dash_url})", "inline": True},
                    {"name": "Full Steps / Responses", "value": f"[Transcript ↗]({transcript_url})", "inline": True},
                ],
                "footer": {"text": "Reply in this thread to answer/override, or click Build with Defaults."},
            }
        status_key = workflow_status or (
            "waiting_for_input" if kind == "question"
            else "in_review" if kind == "verdict"
            else "blocked" if kind == "blocked"
            else "in_progress"
        )
        color_map = {
            "pending": 0x8B949E,
            "in_progress": 0xD29922,
            "in_testing": 0x58A6FF,
            "re_integrating": 0xA371F7,
            "in_review": 0x39C5CF,
            "waiting_for_input": 0xF0883E,
            "done": 0x3FB950,
            "blocked": 0xF85149,
            "killed": 0x6E7681,
        }
        badge_map = {
            "pending": "⏳ Pending",
            "in_progress": "🟡 In Progress",
            "in_testing": "🧪 In Testing",
            "re_integrating": "🔀 Re-integrating",
            "in_review": "👀 In Review",
            "waiting_for_input": "❓ Waiting for Input",
            "done": "🟢 Done",
            "blocked": "🔴 Blocked",
            "killed": "🛑 Killed",
        }
        recent_lines = [f"• {self._truncate_words(self._sanitize_discord_text(line), 120)}" for line in history[-6:] if line and line.strip()]
        recent = "\n".join(recent_lines) or "• Initializing..."
        if len(recent) > 1000:
            recent = self._truncate_words(recent, 1000)
        pname = self.task_projects.get(task_id)
        dash_base = self.config.dashboard_url.rstrip("/")
        dash_url = f"{dash_base}/projects/{pname}" if pname else self.config.dashboard_url
        transcript_url = f"{dash_base}/tasks/{task_id}"
        cleaned_summary = self._sanitize_discord_text(current_summary)
        fields = [
            {"name": "Recent Progress", "value": recent, "inline": False},
            {"name": "Project Dashboard", "value": f"[Mission Control ↗]({dash_url})", "inline": True},
            {"name": "Full Steps / Responses", "value": f"[Transcript ↗]({transcript_url})", "inline": True},
        ]
        if pr_url:
            fields.append({"name": "Review PR", "value": f"[Open PR ↗]({pr_url})", "inline": True})
        if preview_url:
            fields.append({"name": "Live Preview", "value": f"[Live Preview ↗]({preview_url})", "inline": True})
        if isinstance(browser_verification, dict):
            fields.append(
                {
                    "name": "Browser Verification",
                    "value": self._format_browser_verification(browser_verification),
                    "inline": False,
                }
            )
        if isinstance(repair_history, list) and repair_history:
            repair_text = self._format_repair_history(repair_history)
            if repair_text:
                fields.append({"name": "Self-Heal", "value": repair_text, "inline": False})
        if isinstance(ux_audit, dict) and ux_audit:
            fields.append(
                {
                    "name": "UX & Persona Audit",
                    "value": self._format_ux_audit(ux_audit),
                    "inline": False,
                }
            )
        if isinstance(decision_brief, dict) and decision_brief:
            brief_text = self._format_decision_brief(decision_brief)
            if brief_text:
                fields.append({"name": "Decision Brief", "value": brief_text, "inline": False})
        if isinstance(applied_learnings, list) and applied_learnings:
            rules_text = self._format_applied_learnings(applied_learnings)
            if rules_text:
                fields.append({"name": "Applied Learned Rules", "value": rules_text, "inline": False})
        if status_key == "in_review" and next_plan_stage:
            fields.append(
                {
                    "name": "Next Queued Stage",
                    "value": clamp_text(f"📋 {next_plan_stage}", 200),
                    "inline": False,
                }
            )
        task_title = self.task_titles.get(task_id)
        display_name = task_title if task_title else f"`{task_id}`"
        desc_text = self._clean_progress_line(cleaned_summary) if "\n" not in cleaned_summary else cleaned_summary
        desc_text = re.sub(r"^Runner `[^`]+` exited `[^`]+` on `[^`]+`\.\n?", "", desc_text).strip() or cleaned_summary
        footer_text = f"{task_id} • {track}"
        if status_key == "in_review" and next_plan_stage:
            footer_text = clamp_text(f"{footer_text} • Next: {next_plan_stage}", 200)
        return {
            "title": f"{badge_map.get(status_key, '🟡 In Progress')} — {display_name}",
            "description": clamp_text(desc_text, 1600),
            "color": color_map.get(status_key, 0x58A6FF),
            "fields": fields,
            "footer": {"text": footer_text},
        }

    @staticmethod
    def _build_action_components(
        task_id: str,
        status_key: str,
        preview_url: str | None = None,
        *,
        mode: str | None = None,
        is_experiment: bool = False,
        is_clarifying: bool = False,
        has_upcoming_plan_stages: bool = False,
    ) -> list[dict[str, Any]]:
        if is_clarifying:
            return [
                {
                    "type": 1,
                    "components": [
                        {
                            "type": 2,
                            "style": 3,
                            "label": "Build with Defaults",
                            "custom_id": f"orch_clarify_defaults:{task_id}",
                        },
                        {
                            "type": 2,
                            "style": 1,
                            "label": "Prototype 2 Directions",
                            "custom_id": f"orch_clarify_explore:{task_id}",
                        },
                        {
                            "type": 2,
                            "style": 4,
                            "label": "Discard",
                            "custom_id": f"orch_kill:{task_id}",
                        },
                    ],
                }
            ]
        buttons: list[dict[str, Any]] = []
        if status_key == "in_review":
            approve_label = "Approve & Advance Plan" if has_upcoming_plan_stages else "Approve & Merge"
            buttons.append(
                {"type": 2, "style": 3, "label": approve_label, "custom_id": f"orch_approve:{task_id}"}
            )
        if status_key in {"in_review", "waiting_for_input", "blocked"}:
            experiment_mode = is_experiment or (str(mode or "").strip().lower() == "experiment")
            discard_label = "Kill Hypothesis" if experiment_mode else "Discard"
            buttons.extend(
                [
                    {"type": 2, "style": 1, "label": "Steer / Revise", "custom_id": f"orch_steer:{task_id}"},
                    {"type": 2, "style": 4, "label": discard_label, "custom_id": f"orch_kill:{task_id}"},
                ]
            )
        if preview_url:
            buttons.append({"type": 2, "style": 5, "label": "Open Live App ↗", "url": preview_url})
        if not buttons:
            return []
        return [{"type": 1, "components": buttons[:5]}]

    def _resolve_task_project_and_repo(self, task_id: str, channel_id: str) -> tuple[Any | None, Path]:
        proj = self.projects.get_by_channel(channel_id)
        if proj is not None:
            return proj, proj.repo_path
        pname = self.task_projects.get(task_id)
        if pname:
            for item in self.projects.list_projects():
                if item.name == pname:
                    return item, item.repo_path
        return None, self._resolve_task_repo(task_id)

    def _resolve_task_repo(self, task_id: str) -> Path:
        if task_id in self.task_repos:
            return self.task_repos[task_id]
        for proj in self.projects.list_projects():
            if (proj.repo_path / ".worktrees" / task_id).is_dir():
                self.task_repos[task_id] = proj.repo_path
                return proj.repo_path
        return self.config.repo_root

    async def sync_tracked_threads_from_redis(self) -> int:
        """Merge newly registered task_id -> thread_id entries (e.g. Stage 2..N in an Initiative thread) from Redis."""
        mapping = await self.bus.client.hgetall("discord:threads")
        added = 0
        for raw_tid, raw_thread_id in mapping.items():
            tid_str = str(raw_tid)
            th_str = str(raw_thread_id)
            if self.task_threads.get(tid_str) != th_str:
                self.task_threads[tid_str] = th_str
                added += 1
            if th_str not in self.tracked_threads:
                self.tracked_threads[th_str] = tid_str
        titles = await self.bus.client.hgetall("discord:task_titles")
        for k, v in titles.items():
            k_str = str(k)
            val_str = str(v)
            if val_str:
                self.task_titles[k_str] = val_str
        if added > 0:
            for redis_key, target_dict in (
                ("discord:task_owners", self.task_owners),
                ("discord:task_projects", self.task_projects),
                ("discord:task_modes", self.task_modes),
                ("discord:status_msgs", self.status_message_ids),
            ):
                entries = await self.bus.client.hgetall(redis_key)
                for k, v in entries.items():
                    k_str = str(k)
                    if k_str not in target_dict:
                        target_dict[k_str] = str(v)
        allowed_members = await self.bus.client.smembers("discord:allowed_users")
        for uid in allowed_members:
            if uid:
                self.dynamic_allowed_users.add(str(uid))
        return added

    async def pump_outbound_once(self, task_id: str) -> int:
        """Consume pending discord:outbound:<task_id> events into a live-edited Status Embed + artifacts."""
        thread_id = self.task_threads.get(task_id)
        if not thread_id:
            await self.sync_tracked_threads_from_redis()
            thread_id = self.task_threads.get(task_id)
        if not thread_id:
            return 0
        stream = self.bus.discord_outbound_stream(task_id)
        entries = await self.bus.autoclaim_pending(stream, group="discord-bridge", consumer="bot-1", min_idle_ms=3000, count=10)
        entries.extend(await self.bus.read_group(stream, group="discord-bridge", consumer="bot-1", count=10, block_ms=0))
        task_repo = self._resolve_task_repo(task_id)
        posted = 0
        for msg_id, env in entries:
            extra = env.payload.model_extra or {}
            wf_status = str(extra.get("workflow_status")) if extra.get("workflow_status") else None
            pr_url = str(extra.get("pr_url")) if extra.get("pr_url") else None
            preview_url = env.payload.preview_url or (str(extra.get("preview_url")) if extra.get("preview_url") else None)
            browser_verification = env.payload.browser_verification
            repair_history = env.payload.repair_history or extra.get("repair_history")
            ux_audit = env.payload.ux_audit or extra.get("ux_audit")
            decision_brief = env.payload.decision_brief or extra.get("decision_brief")
            applied_learnings = env.payload.applied_learnings or extra.get("applied_learnings")
            changelog = env.payload.changelog or extra.get("changelog")
            raw_clarify_plan = getattr(env.payload, "clarify_plan", None)
            if not isinstance(raw_clarify_plan, dict):
                extra_plan = extra.get("clarify_plan")
                raw_clarify_plan = extra_plan if isinstance(extra_plan, dict) else None
            clarify_plan: dict[str, Any] | None = raw_clarify_plan

            raw_plan_snapshot = getattr(env.payload, "plan_snapshot", None)
            if not isinstance(raw_plan_snapshot, dict):
                extra_ps = extra.get("plan_snapshot")
                raw_plan_snapshot = extra_ps if isinstance(extra_ps, dict) else None
            plan_snapshot: dict[str, Any] | None = raw_plan_snapshot
            if isinstance(plan_snapshot, dict):
                for pt in plan_snapshot.get("tasks") or []:
                    if isinstance(pt, dict) and pt.get("task_id") and pt.get("title"):
                        self.task_titles[str(pt["task_id"])] = str(pt["title"]).strip()

            is_pure_plan_card = (
                isinstance(plan_snapshot, dict)
                and bool(plan_snapshot)
                and env.kind == "status"
                and not env.payload.artifacts
                and not pr_url
                and not ux_audit
                and not decision_brief
                and not clarify_plan
            )
            if is_pure_plan_card:
                plan_embed, plan_components = self._build_plan_embed(plan_snapshot)
                await self.rest.post_message(
                    thread_id,
                    "",
                    embeds=[plan_embed],
                    components=plan_components or None,
                )
                await self.bus.ack(stream, "discord-bridge", msg_id)
                posted += 1
                continue

            hist = self.task_history.setdefault(task_id, [])
            first_line = self._clean_progress_line(env.payload.summary)
            if first_line and not first_line.lower().startswith("received directive"):
                if not hist or hist[-1] != first_line:
                    hist.append(first_line)

            status_key = wf_status or (
                "waiting_for_input" if env.kind == "question"
                else "in_review" if env.kind == "verdict"
                else "blocked" if env.kind == "blocked"
                else "in_progress"
            )
            is_clarifying = isinstance(clarify_plan, dict) and bool(clarify_plan)
            if not is_clarifying and status_key == "waiting_for_input":
                clarify_pending = await self.bus.client.hget(f"discord:task_meta:{task_id}", "clarify_pending")
                if str(clarify_pending or "") == "1":
                    is_clarifying = True
                    raw_meta_plan = await self.bus.client.hget(f"discord:task_meta:{task_id}", "clarify_plan")
                    if raw_meta_plan:
                        try:
                            parsed_plan = json.loads(str(raw_meta_plan))
                            if isinstance(parsed_plan, dict):
                                clarify_plan = parsed_plan
                        except json.JSONDecodeError:
                            pass

            has_upcoming_plan_stages = False
            next_plan_stage: str | None = None
            if status_key == "in_review" and not is_clarifying:
                task_plan: dict[str, Any] | None = plan_snapshot if isinstance(plan_snapshot, dict) else None
                if task_plan is None:
                    raw_plan_id = getattr(env.payload, "plan_id", None) or extra.get("plan_id")
                    if raw_plan_id:
                        task_plan = await self._get_plan(str(raw_plan_id))
                    else:
                        task_plan = await self._find_plan_for_task(task_id)
                if self._plan_has_planned_tasks(task_plan):
                    has_upcoming_plan_stages = True
                    next_plan_stage = self._next_planned_stage_label(task_plan, task_id)

            if not preview_url:
                dash_base = (self.config.dashboard_url or "http://127.0.0.1:8765").rstrip("/")
                for candidate_id in (task_id, self.task_projects.get(task_id)):
                    if not candidate_id:
                        continue
                    raw_prev = await self.bus.client.hget(PREVIEWS_REDIS_KEY, candidate_id)
                    if raw_prev:
                        try:
                            prev_meta = json.loads(str(raw_prev))
                            if isinstance(prev_meta, dict) and prev_meta.get("status", "running") == "running":
                                preview_url = str(prev_meta.get("public_url") or f"{dash_base}/preview/{candidate_id}/")
                                if browser_verification is None and isinstance(prev_meta.get("browser_verification"), dict):
                                    browser_verification = prev_meta["browser_verification"]
                                break
                        except json.JSONDecodeError:
                            pass
            embed = self._build_status_embed(
                task_id,
                env.track,
                env.kind,
                env.payload.summary,
                hist,
                workflow_status=wf_status,
                pr_url=pr_url,
                preview_url=preview_url,
                browser_verification=browser_verification,
                repair_history=repair_history if isinstance(repair_history, list) else None,
                ux_audit=ux_audit if isinstance(ux_audit, dict) else None,
                decision_brief=decision_brief if isinstance(decision_brief, dict) else None,
                applied_learnings=applied_learnings if isinstance(applied_learnings, list) else None,
                is_clarifying=is_clarifying,
                clarify_plan=clarify_plan,
                next_plan_stage=next_plan_stage,
            )
            status_msg_id = self.status_message_ids.get(task_id)

            recorded_mode = (self.task_modes.get(task_id) or "").strip().lower()
            is_experiment = (
                recorded_mode == "experiment"
                or (isinstance(decision_brief, dict) and bool(decision_brief))
                or env.track in {"track-a", "track-b"}
                or "experiment mode:" in env.payload.summary.lower()
            )
            if is_experiment and recorded_mode != "experiment":
                self.task_modes[task_id] = "experiment"
                await self.bus.client.hset("discord:task_modes", task_id, "experiment")
            action_rows = self._build_action_components(
                task_id,
                status_key,
                preview_url=preview_url,
                mode=self.task_modes.get(task_id),
                is_experiment=is_experiment,
                is_clarifying=is_clarifying,
                has_upcoming_plan_stages=has_upcoming_plan_stages,
            )

            if env.kind == "status" and not env.payload.artifacts:
                if status_msg_id:
                    if not self.rest.coalescer.should_debounce_status(task_id):
                        await self.rest.edit_message(
                            thread_id, status_msg_id, embeds=[embed], components=action_rows or None
                        )
                else:
                    msg = await self.rest.post_message(
                        thread_id, "", embeds=[embed], components=action_rows or None
                    )
                    if msg.get("id"):
                        self.status_message_ids[task_id] = str(msg["id"])
                        await self.bus.client.hset("discord:status_msgs", task_id, str(msg["id"]))
            else:
                owner_id = self.task_owners.get(task_id)
                clarify_content = f"<@{owner_id}>" if (is_clarifying and owner_id) else ""
                clarify_mentions = (
                    {"parse": [], "users": [owner_id]} if (is_clarifying and owner_id) else ALLOWED_MENTIONS_NONE
                )
                if status_msg_id:
                    await self.rest.edit_message(
                        thread_id,
                        status_msg_id,
                        content=clarify_content,
                        embeds=[embed],
                        components=action_rows,
                    )
                else:
                    msg = await self.rest.post_message(
                        thread_id,
                        clarify_content,
                        embeds=[embed],
                        components=action_rows,
                        allowed_mentions=clarify_mentions,
                    )
                    if msg.get("id"):
                        self.status_message_ids[task_id] = str(msg["id"])
                        await self.bus.client.hset("discord:status_msgs", task_id, str(msg["id"]))

                should_ping = bool(owner_id and env.kind in {"verdict", "blocked", "question"})

                if env.payload.artifacts:
                    images = [a for a in env.payload.artifacts if Path(a).suffix.lower() in {".png", ".jpg", ".jpeg", ".webp", ".gif"}]
                    media_embeds = []
                    for img in images[:4]:
                        media_embeds.append({
                            "title": f"Visual Proof — {Path(img).name}",
                            "image": {"url": f"attachment://{Path(img).name}"},
                            "color": 0x3FB950 if env.kind == "verdict" else 0x58A6FF,
                        })
                    mention = f"<@{owner_id}> " if should_ping else ""
                    mentions_cfg = {"parse": [], "users": [owner_id]} if should_ping else ALLOWED_MENTIONS_NONE
                    attached_names = ", ".join(f"`{Path(a).name}`" for a in env.payload.artifacts[:10])
                    if env.kind == "verdict" and wf_status in {"done", "re_integrating"}:
                        summary_clean = self._sanitize_discord_text(env.payload.summary)
                        artifact_msg = f"{mention}{clamp_text(summary_clean, 1700)}\n• Attached: {attached_names}"
                    elif env.kind == "verdict":
                        pr_line = f"\n• **Review PR:** {pr_url}" if pr_url else ""
                        artifact_msg = (
                            f"{mention}**Ready for review (`{task_id}`)** — attached: {attached_names}{pr_line}\n"
                            "• Leave inline comments on the PR or open the attached file(s) above\n"
                            "• Reply in this thread (or `/steer`) to pull PR comments & revise\n"
                            "• Run `/approve` when ready to mark ready & merge"
                        )
                    elif env.kind == "question":
                        q_raw = str(extra.get("question_text") or "").strip()
                        q_clean = self._sanitize_discord_text(q_raw) if q_raw else ""
                        q_block = f"\n\n{clamp_text(q_clean, 1400)}\n" if q_clean else ""
                        artifact_msg = (
                            f"{mention}**Question for you (`{task_id}`):**{q_block}\n"
                            f"• Attached: {attached_names}\n"
                            "• **Just reply directly in this thread** to answer (no `/steer` needed)"
                        )
                    else:
                        artifact_msg = f"{mention}**Artifacts for `{task_id}`** ({attached_names})"
                    await self.rest.post_message(
                        thread_id,
                        artifact_msg,
                        artifact_paths=env.payload.artifacts,
                        embeds=media_embeds or None,
                        repo_root=task_repo,
                        allowed_mentions=mentions_cfg,
                    )
                elif should_ping and not is_clarifying:
                    if env.kind == "question":
                        q_raw = str(extra.get("question_text") or "").strip()
                        q_clean = self._sanitize_discord_text(q_raw) if q_raw else ""
                        q_block = f"\n\n{clamp_text(q_clean, 1500)}\n" if q_clean else " "
                        q_msg = (
                            f"<@{owner_id}> **Question for you (`{task_id}`):**{q_block}\n"
                            "*(Just reply directly in this thread to answer — no `/steer` needed.)*"
                        )
                        await self.rest.post_message(
                            thread_id,
                            q_msg,
                            allowed_mentions={"parse": [], "users": [owner_id]},
                        )
                    elif env.kind == "verdict" and wf_status in {"done", "re_integrating"}:
                        summary_clean = self._sanitize_discord_text(env.payload.summary)
                        await self.rest.post_message(
                            thread_id,
                            f"<@{owner_id}> {clamp_text(summary_clean, 1800)}",
                            allowed_mentions={"parse": [], "users": [owner_id]},
                        )
                    else:
                        label = (
                            "completed — ready for review (`/approve`)"
                            if env.kind == "verdict"
                            else "needs attention"
                        )
                        await self.rest.post_message(
                            thread_id,
                            f"<@{owner_id}> Task `{task_id}` {label}.",
                            allowed_mentions={"parse": [], "users": [owner_id]},
                        )

            if wf_status == "done" and isinstance(changelog, dict):
                cl_embed, cl_components = self._build_changelog_embed(
                    changelog,
                    fallback_preview_url=preview_url,
                )
                await self.rest.post_message(
                    thread_id,
                    "",
                    embeds=[cl_embed],
                    components=cl_components or None,
                )

            if isinstance(plan_snapshot, dict) and plan_snapshot:
                plan_embed, plan_components = self._build_plan_embed(plan_snapshot)
                await self.rest.post_message(
                    thread_id,
                    "",
                    embeds=[plan_embed],
                    components=plan_components or None,
                )

            if env.kind == "blocked":
                await self.report_error(
                    f"task:{task_id}",
                    f"Task `{task_id}` blocked: {first_line or env.payload.summary[:200]}\nThread: <#{thread_id}>",
                    dedup_key=f"blocked:{task_id}:{first_line[:60]}",
                )

            await self.bus.ack(stream, "discord-bridge", msg_id)
            posted += 1
        return posted

    async def load_tracked_threads(self) -> None:
        """Restore task_id <-> thread_id, owners, and project mappings from Redis on startup."""
        mapping = await self.bus.client.hgetall("discord:threads")
        for task_id, thread_id in mapping.items():
            self.task_threads[str(task_id)] = str(thread_id)
            self.tracked_threads[str(thread_id)] = str(task_id)
        owners = await self.bus.client.hgetall("discord:task_owners")
        for task_id, uid in owners.items():
            self.task_owners[str(task_id)] = str(uid)
        projs = await self.bus.client.hgetall("discord:task_projects")
        for task_id, pname in projs.items():
            self.task_projects[str(task_id)] = str(pname)
        titles = await self.bus.client.hgetall("discord:task_titles")
        for task_id, ttitle in titles.items():
            self.task_titles[str(task_id)] = str(ttitle)
        modes = await self.bus.client.hgetall("discord:task_modes")
        for task_id, tmode in modes.items():
            self.task_modes[str(task_id)] = str(tmode)
        status_msgs = await self.bus.client.hgetall("discord:status_msgs")
        for task_id, mid in status_msgs.items():
            self.status_message_ids[str(task_id)] = str(mid)

    async def ensure_errors_channel(self) -> str | None:
        """Locate or create the #errors text channel for runtime error reporting."""
        if self.errors_channel_id:
            return self.errors_channel_id
        try:
            cached = await self.bus.client.get("discord:errors_channel_id")
            if cached:
                self.errors_channel_id = str(cached)
                return self.errors_channel_id
        except Exception:
            pass
        if not self.config.discord_guild_id:
            return None
        try:
            channels = await self.rest._request(
                "GET",
                f"/guilds/{self.config.discord_guild_id}/channels",
                bucket_key=f"guild_channels:{self.config.discord_guild_id}",
            )
            if isinstance(channels, list):
                for ch in channels:
                    if str(ch.get("name") or "").lower() == "errors":
                        self.errors_channel_id = str(ch["id"])
                        await self.bus.client.set("discord:errors_channel_id", self.errors_channel_id)
                        return self.errors_channel_id
            created = await self.rest.create_text_channel(
                guild_id=self.config.discord_guild_id,
                name="errors",
                topic="Orchestrator runtime errors, blocked tasks, and dead-thread alerts",
            )
            if created.get("id"):
                self.errors_channel_id = str(created["id"])
                await self.bus.client.set("discord:errors_channel_id", self.errors_channel_id)
                return self.errors_channel_id
        except Exception:
            return None
        return None

    async def report_error(self, context: str, detail: str, dedup_key: str | None = None) -> None:
        """Post an error alert to #errors with 60s deduplication per error key."""
        key = dedup_key or f"{context}:{detail[:80]}"
        now = time.monotonic()
        last = self._recent_error_times.get(key)
        if last is not None and (now - last) < 60.0:
            return
        self._recent_error_times[key] = now
        ch_id = await self.ensure_errors_channel()
        if not ch_id:
            return
        try:
            await self.rest.post_message(
                ch_id,
                clamp_text(f"**[ERROR | `{context}`]**\n{detail}", 1800),
                allowed_mentions=ALLOWED_MENTIONS_NONE,
            )
        except Exception:
            pass

    async def run_outbound_pump(self, stop_event: asyncio.Event | None = None) -> None:
        await self.load_tracked_threads()
        await self.ensure_errors_channel()
        while not (stop_event and stop_event.is_set()):
            try:
                await self.sync_tracked_threads_from_redis()
            except Exception:
                pass
            for task_id in list(self.task_threads):
                try:
                    await self.pump_outbound_once(task_id)
                    self._thread_403_counts.pop(task_id, None)
                except httpx.HTTPStatusError as exc:
                    status = exc.response.status_code
                    if status in {403, 404}:
                        cnt = self._thread_403_counts.get(task_id, 0) + 1
                        self._thread_403_counts[task_id] = cnt
                        print(f"[outbound_pump] HTTP {status} ({cnt}/5) for {task_id}: {exc}")
                        if cnt >= 5:
                            dead_tid = self.task_threads.pop(task_id, None)
                            if dead_tid and dead_tid not in self.task_threads.values():
                                self.tracked_threads.pop(dead_tid, None)
                            self._thread_403_counts.pop(task_id, None)
                            await self.bus.client.hdel("discord:threads", task_id)
                            await self.report_error(
                                "outbound_pump",
                                f"Stopped polling `{task_id}` after {cnt} consecutive HTTP {status} errors (thread deleted or inaccessible).",
                                dedup_key=f"dead:{task_id}",
                            )
                        else:
                            await self.report_error(
                                "outbound_pump",
                                f"`{task_id}` returned HTTP {status} ({cnt}/5): {exc}",
                                dedup_key=f"pump:{task_id}:{status}",
                            )
                    else:
                        print(f"[outbound_pump] error for {task_id}: {exc}")
                        await self.report_error("outbound_pump", f"`{task_id}`: {exc}", dedup_key=f"pump:{task_id}:{status}")
                except Exception as exc:
                    print(f"[outbound_pump] error for {task_id}: {exc}")
                    await self.report_error(
                        "outbound_pump",
                        f"`{task_id}`: {exc}",
                        dedup_key=f"pump:{task_id}:{type(exc).__name__}",
                    )
            await asyncio.sleep(0.5)

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        backoff = 1.0
        while not (stop_event and stop_event.is_set()):
            try:
                async with websockets.connect(self.gateway_url) as ws:
                    backoff = 1.0
                    hello = json.loads(await ws.recv())
                    interval_sec = hello["d"]["heartbeat_interval"] / 1000.0

                    if self.session_id and self.seq is not None:
                        await ws.send(
                            json.dumps(
                                {
                                    "op": 6,
                                    "d": {
                                        "token": self.config.discord_bot_token,
                                        "session_id": self.session_id,
                                        "seq": self.seq,
                                    },
                                }
                            )
                        )
                    else:
                        await ws.send(
                            json.dumps(
                                {
                                    "op": 2,
                                    "d": {
                                        "token": self.config.discord_bot_token,
                                        "intents": DEFAULT_INTENTS,
                                        "properties": {"os": "darwin", "browser": "orchestrator", "device": "orchestrator"},
                                    },
                                }
                            )
                        )

                    async def heartbeat_loop() -> None:
                        while not (stop_event and stop_event.is_set()):
                            await asyncio.sleep(interval_sec)
                            await ws.send(json.dumps({"op": 1, "d": self.seq}))

                    hb_task = asyncio.create_task(heartbeat_loop())
                    try:
                        async for raw in ws:
                            if stop_event and stop_event.is_set():
                                break
                            msg = json.loads(raw)
                            if msg.get("s") is not None:
                                self.seq = msg["s"]
                            op = msg.get("op")
                            if op == 7:  # Reconnect requested by Discord
                                break
                            if op == 9:  # Invalid session
                                if not msg.get("d"):
                                    self.session_id = None
                                    self.seq = None
                                break
                            if op == 0 and msg.get("t"):
                                self._spawn_bg(self.handle_dispatch(msg["t"], msg.get("d") or {}))
                    finally:
                        hb_task.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                print(f"[gateway] disconnected ({exc}); reconnecting in {backoff:.1f}s...", flush=True)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 30.0)
