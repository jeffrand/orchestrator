"""IC-1: Normalized Task & Event Envelope and Redis Streams Event Bus."""

from __future__ import annotations

import os
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any, Literal

import jsonschema
import redis.asyncio as aioredis
from pydantic import BaseModel, Field, field_validator

TASK_ID_RE = re.compile(r"^(?:task_\d{8}_[a-f0-9]{6,12}|[a-z0-9][a-z0-9-]{1,36}-[a-f0-9]{4,8})$")
TRACK_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
SAFE_REL_PATH_RE = re.compile(r"^[A-Za-z0-9._/-]+$")

IC1_JSON_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": [
        "event_id",
        "task_id",
        "track",
        "source",
        "kind",
        "actor",
        "payload",
        "timestamp_utc",
    ],
    "additionalProperties": False,
    "properties": {
        "event_id": {"type": "string", "minLength": 1},
        "task_id": {"type": "string", "pattern": TASK_ID_RE.pattern},
        "track": {"type": "string", "pattern": r"^[a-z0-9][a-z0-9_-]{0,63}$"},
        "source": {"type": "string", "enum": ["discord", "swarm", "container", "antigravity"]},
        "kind": {
            "type": "string",
            "enum": ["directive", "status", "verdict", "question", "blocked", "artifact"],
        },
        "actor": {
            "type": "object",
            "required": ["type", "id"],
            "additionalProperties": False,
            "properties": {
                "type": {"type": "string", "enum": ["human", "agent"]},
                "id": {"type": "string", "minLength": 1},
                "model": {"type": ["string", "null"]},
            },
        },
        "payload": {
            "type": "object",
            "required": ["summary"],
            "additionalProperties": True,
            "properties": {
                "summary": {"type": "string", "minLength": 1},
                "details_path": {"type": ["string", "null"]},
                "artifacts": {"type": "array", "items": {"type": "string"}},
                "sha": {"type": ["string", "null"]},
                "preview_url": {"type": ["string", "null"]},
                "browser_verification": {"type": ["object", "null"]},
                "repair_history": {"type": ["array", "null"], "items": {"type": "object"}},
                "ux_audit": {"type": ["object", "null"]},
                "decision_brief": {"type": ["object", "null"]},
                "applied_learnings": {"type": ["array", "null"], "items": {"type": "object"}},
                "changelog": {"type": ["object", "null"]},
                "clarify_first": {"type": ["boolean", "null"]},
                "clarify_plan": {"type": ["object", "null"]},
                "plan_id": {"type": ["string", "null"]},
                "plan_snapshot": {"type": ["object", "null"]},
            },
        },
        "timestamp_utc": {"type": "string", "minLength": 10},
    },
}


_STOP_WORDS = {
    "a", "an", "the", "to", "for", "of", "in", "on", "with", "and", "or",
    "please", "can", "you", "i", "want", "need", "would", "like", "me",
    "build", "create", "make", "implement", "write", "add", "update", "fix",
    "this", "that", "new", "using", "into", "from", "by", "it", "my",
}


def infer_task_name(prompt: str) -> tuple[str, str]:
    """Infer a concise (slug, title) pair from a natural-language task prompt."""
    cleaned = re.sub(r"https?://\S+", " ", prompt or "")
    words = re.findall(r"[A-Za-z0-9]+", cleaned)
    meaningful = [w for w in words if w.lower() not in _STOP_WORDS]
    chosen = (meaningful or words)[:4]
    if not chosen:
        return "task", "Task"
    slug = "-".join(w.lower() for w in chosen)[:32].strip("-")
    if len(slug) < 2:
        slug = f"t-{slug or 'job'}"
    title = " ".join(w.upper() if w.isupper() and len(w) <= 5 else w.capitalize() for w in chosen)[:60]
    return slug, title


def generate_task_id(now: datetime | None = None, prompt: str | None = None) -> str:
    if prompt and prompt.strip():
        slug, _ = infer_task_name(prompt)
        candidate = f"{slug}-{uuid.uuid4().hex[:4]}"
        if TASK_ID_RE.match(candidate):
            return candidate
    dt = now or datetime.now(timezone.utc)
    return f"task_{dt.strftime('%Y%m%d')}_{uuid.uuid4().hex[:6]}"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def validate_safe_relative_path(rel_path: str) -> str:
    """Ensure path is host-relative with zero leading '/' and zero '..' segments."""
    if not rel_path or rel_path.startswith("/") or "\\" in rel_path:
        raise ValueError(f"Unsafe or non-relative path: {rel_path!r}")
    if not SAFE_REL_PATH_RE.match(rel_path):
        raise ValueError(f"Invalid characters in path: {rel_path!r}")
    posix = PurePosixPath(rel_path)
    if ".." in posix.parts:
        raise ValueError(f"Path traversal ('..') forbidden: {rel_path!r}")
    return str(posix)


def normalize_artifact_path(raw_path: str, task_id: str, track: str) -> str:
    """Normalize container-internal /workspace/.artifacts/... paths to host-relative .worktrees/..."""
    if not TASK_ID_RE.match(task_id):
        raise ValueError(f"Invalid task_id: {task_id!r}")
    if not TRACK_RE.match(track):
        raise ValueError(f"Invalid track: {track!r}")

    prefix = "/workspace/"
    if raw_path.startswith(prefix):
        inner = raw_path[len(prefix) :]
        candidate = f".worktrees/{task_id}/{track}/{inner}"
    else:
        candidate = raw_path

    return validate_safe_relative_path(candidate)


def open_artifact_nofollow(repo_root: Path, rel_path: str, max_bytes: int = 20 * 1024 * 1024) -> bytes:
    """Read a host-relative artifact safely using O_NOFOLLOW and enforce max_bytes (20 MiB default)."""
    safe_rel = validate_safe_relative_path(rel_path)
    root_resolved = repo_root.resolve()
    target = root_resolved / safe_rel

    # Walk parents to ensure no symlinked directory escape
    curr = root_resolved
    for part in Path(safe_rel).parts[:-1]:
        curr = curr / part
        if curr.is_symlink():
            raise PermissionError(f"Symlink directory forbidden in artifact path: {curr}")

    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(target, flags)
    try:
        st = os.fstat(fd)
        if st.st_size > max_bytes:
            raise ValueError(f"Artifact {safe_rel} exceeds {max_bytes} bytes ({st.st_size})")
        with os.fdopen(fd, "rb") as f:
            data = f.read(max_bytes + 1)
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        raise

    if len(data) > max_bytes:
        raise ValueError(f"Artifact {safe_rel} exceeds {max_bytes} bytes")
    return data


class EventActor(BaseModel):
    type: Literal["human", "agent"]
    id: str = Field(min_length=1)
    model: str | None = None


class EventPayload(BaseModel):
    model_config = {"extra": "allow"}

    summary: str = Field(min_length=1)
    details_path: str | None = None
    artifacts: list[str] = Field(default_factory=list)
    sha: str | None = None
    preview_url: str | None = None
    browser_verification: dict[str, Any] | None = None
    repair_history: list[dict[str, Any]] | None = None
    ux_audit: dict[str, Any] | None = None
    decision_brief: dict[str, Any] | None = None
    applied_learnings: list[dict[str, Any]] | None = None
    changelog: dict[str, Any] | None = None
    clarify_first: bool | None = None
    clarify_plan: dict[str, Any] | None = None
    plan_id: str | None = None
    plan_snapshot: dict[str, Any] | None = None

    @field_validator("details_path")
    @classmethod
    def _check_details_path(cls, v: str | None) -> str | None:
        if v is not None:
            return validate_safe_relative_path(v)
        return v

    @field_validator("artifacts")
    @classmethod
    def _check_artifacts(cls, v: list[str]) -> list[str]:
        return [validate_safe_relative_path(item) for item in v]


class TaskEventEnvelope(BaseModel):
    event_id: str = Field(default_factory=lambda: f"evt_{uuid.uuid4().hex[:12]}")
    task_id: str
    track: str = "coordinator"
    source: Literal["discord", "swarm", "container", "antigravity"]
    kind: Literal["directive", "status", "verdict", "question", "blocked", "artifact"]
    actor: EventActor
    payload: EventPayload
    timestamp_utc: str = Field(default_factory=utc_now_iso)

    @field_validator("task_id")
    @classmethod
    def _check_task_id(cls, v: str) -> str:
        if not TASK_ID_RE.match(v):
            raise ValueError(f"task_id must match {TASK_ID_RE.pattern}: {v!r}")
        return v

    @field_validator("track")
    @classmethod
    def _check_track(cls, v: str) -> str:
        if not TRACK_RE.match(v):
            raise ValueError(f"track must match {TRACK_RE.pattern}: {v!r}")
        return v

    def to_validated_dict(self) -> dict[str, Any]:
        data = self.model_dump(mode="json")
        jsonschema.validate(instance=data, schema=IC1_JSON_SCHEMA)
        return data

    def to_json(self) -> str:
        self.to_validated_dict()
        return self.model_dump_json()

    @classmethod
    def from_json(cls, raw: str | bytes) -> "TaskEventEnvelope":
        obj = cls.model_validate_json(raw)
        obj.to_validated_dict()
        return obj


class RedisEventBus:
    """Async Redis Streams client for IC-1 envelopes."""

    def __init__(self, redis_url: str = "redis://127.0.0.1:6379/0", maxlen: int = 10_000) -> None:
        self.redis_url = redis_url
        self.maxlen = maxlen
        self._client: aioredis.Redis | None = None

    @property
    def client(self) -> aioredis.Redis:
        if self._client is None:
            self._client = aioredis.from_url(self.redis_url, decode_responses=True)
        return self._client

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    @staticmethod
    def swarm_room_stream(room_id: str) -> str:
        return f"swarm:stream:{room_id}"

    @staticmethod
    def discord_inbound_stream(task_id: str) -> str:
        return f"discord:inbound:{task_id}"

    @staticmethod
    def discord_outbound_stream(task_id: str) -> str:
        return f"discord:outbound:{task_id}"

    async def publish(self, stream_key: str, envelope: TaskEventEnvelope) -> str:
        payload_json = envelope.to_json()
        msg_id = await self.client.xadd(
            stream_key,
            {"envelope": payload_json, "task_id": envelope.task_id, "kind": envelope.kind},
            maxlen=self.maxlen,
            approximate=True,
        )
        # Keep materialized index + Pub/Sub channel warm so dashboard/pumps avoid full SCAN+XRANGE.
        extra = envelope.payload.model_extra or {}
        wf_status = str(extra.get("workflow_status") or "")
        tid = envelope.task_id
        if stream_key.startswith("discord:"):
            if wf_status in {"done", "killed"}:
                await self.client.srem("discord:active_tasks", tid)
            else:
                await self.client.sadd("discord:active_tasks", tid)
            meta_updates: dict[str, str] = {
                "last_kind": envelope.kind,
                "last_summary": envelope.payload.summary[:400],
                "updated_at": envelope.timestamp_utc,
            }
            if wf_status:
                meta_updates["stage"] = wf_status
            if extra.get("project"):
                meta_updates["project"] = str(extra["project"])
            if extra.get("pr_url"):
                meta_updates["pr_url"] = str(extra["pr_url"])
            if envelope.payload.plan_id:
                meta_updates["plan_id"] = envelope.payload.plan_id
            await self.client.hset(f"discord:task_meta:{tid}", mapping=meta_updates)
            await self.client.publish(
                "orchestrator:events",
                f'{{"task_id":"{tid}","kind":"{envelope.kind}","stream":"{stream_key}"}}',
            )
        return str(msg_id)

    async def ensure_group(self, stream_key: str, group: str, start_id: str = "0") -> None:
        try:
            await self.client.xgroup_create(stream_key, group, id=start_id, mkstream=True)
        except aioredis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def read_group(
        self,
        stream_key: str,
        group: str,
        consumer: str,
        count: int = 10,
        block_ms: int = 1000,
    ) -> list[tuple[str, TaskEventEnvelope]]:
        try:
            resp = await self.client.xreadgroup(
                groupname=group,
                consumername=consumer,
                streams={stream_key: ">"},
                count=count,
                block=block_ms if block_ms > 0 else None,
            )
        except aioredis.ResponseError:
            await self.ensure_group(stream_key, group)
            resp = await self.client.xreadgroup(
                groupname=group,
                consumername=consumer,
                streams={stream_key: ">"},
                count=count,
                block=block_ms if block_ms > 0 else None,
            )
        return self._decode_stream_entries(resp)

    async def autoclaim_pending(
        self,
        stream_key: str,
        group: str,
        consumer: str,
        min_idle_ms: int = 30_000,
        count: int = 10,
    ) -> list[tuple[str, TaskEventEnvelope]]:
        try:
            res = await self.client.xautoclaim(
                name=stream_key,
                groupname=group,
                consumername=consumer,
                min_idle_time=min_idle_ms,
                start_id="0-0",
                count=count,
            )
        except aioredis.ResponseError:
            await self.ensure_group(stream_key, group)
            res = await self.client.xautoclaim(
                name=stream_key,
                groupname=group,
                consumername=consumer,
                min_idle_time=min_idle_ms,
                start_id="0-0",
                count=count,
            )
        # redis-py returns (next_start_id, [(msg_id, fields), ...], deleted_ids)
        entries = res[1] if isinstance(res, (list, tuple)) and len(res) >= 2 else []
        out: list[tuple[str, TaskEventEnvelope]] = []
        for msg_id, fields in entries:
            if fields and "envelope" in fields:
                out.append((str(msg_id), TaskEventEnvelope.from_json(fields["envelope"])))
        return out

    async def ack(self, stream_key: str, group: str, *msg_ids: str) -> int:
        if not msg_ids:
            return 0
        return int(await self.client.xack(stream_key, group, *msg_ids))

    @staticmethod
    def _decode_stream_entries(resp: Any) -> list[tuple[str, TaskEventEnvelope]]:
        out: list[tuple[str, TaskEventEnvelope]] = []
        if not resp:
            return out
        for _stream, entries in resp:
            for msg_id, fields in entries:
                if fields and "envelope" in fields:
                    out.append((str(msg_id), TaskEventEnvelope.from_json(fields["envelope"])))
        return out
