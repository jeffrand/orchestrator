"""Error-to-PR Self-Healing Ops Engine (Phase 4).

Computes stable error signatures (stripping volatile numbers/timestamps/UUIDs),
deduplicates incidents with Redis TTL cooldowns, probes running previews for
5xx/unreachable failures, and generates focused bug-repro + regression-test
healing prompts.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from datetime import datetime, timezone
from typing import Any

import httpx
import redis as sync_redis

from orchestrator.config import OrchestratorConfig
from orchestrator.preview import PreviewManager

INCIDENTS_REDIS_KEY = "discord:ops_incidents"
COOLDOWN_KEY_PREFIX = "discord:ops_cooldown:"

_POOLS: dict[str, sync_redis.ConnectionPool] = {}

_UUID_RE = re.compile(
    r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
    re.IGNORECASE,
)
_ISO_TS_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}[T\s]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:?\d{2})?\b",
    re.IGNORECASE,
)
_HEX_ADDR_RE = re.compile(r"\b0x[0-9a-f]+\b", re.IGNORECASE)
_NUM_RE = re.compile(r"\d+")


def _redis_client(redis_url: str) -> sync_redis.Redis:
    pool = _POOLS.get(redis_url)
    if pool is None:
        pool = sync_redis.ConnectionPool.from_url(
            redis_url, decode_responses=True, max_connections=16
        )
        _POOLS[redis_url] = pool
    return sync_redis.Redis(connection_pool=pool)


class OpsHealer:
    """Tracks runtime/preview incidents, deduplicates via Redis cooldowns, and builds heal prompts."""

    def __init__(self, redis_url: str, config: OrchestratorConfig | None = None) -> None:
        self.redis_url = redis_url
        self.config = config
        self._client = _redis_client(redis_url)

    @staticmethod
    def compute_signature(project: str, error_text: str) -> str:
        """Strip volatile numbers, timestamps, hex addresses, and UUIDs and return a 16-char SHA-256 hex digest."""
        norm_project = re.sub(r"\s+", " ", (project or "").strip().lower())
        cleaned = (error_text or "").strip().lower()
        cleaned = _UUID_RE.sub("<uuid>", cleaned)
        cleaned = _ISO_TS_RE.sub("<ts>", cleaned)
        cleaned = _HEX_ADDR_RE.sub("<hex>", cleaned)
        cleaned = _NUM_RE.sub("<n>", cleaned)
        cleaned = re.sub(r"\s+", " ", cleaned).strip()
        payload = f"{norm_project}::{cleaned}".encode("utf-8")
        return hashlib.sha256(payload).hexdigest()[:16]

    def _find_incident_by_signature(self, signature: str) -> dict[str, Any] | None:
        raw_all = self._client.hgetall(INCIDENTS_REDIS_KEY)
        matches: list[dict[str, Any]] = []
        for raw in raw_all.values():
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if isinstance(data, dict) and data.get("signature") == signature:
                matches.append(data)
        if not matches:
            return None
        matches.sort(key=lambda item: str(item.get("updated_at", "")), reverse=True)
        return matches[0]

    def get_incident(self, incident_id: str) -> dict[str, Any] | None:
        raw = self._client.hget(INCIDENTS_REDIS_KEY, incident_id)
        if not raw:
            return None
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return None
        return data if isinstance(data, dict) else None

    def record_incident(
        self,
        project: str,
        error_text: str,
        *,
        source: str = "runtime_error",
        url: str | None = None,
        cooldown_sec: int = 300,
    ) -> tuple[dict[str, Any], bool]:
        """Record an ops incident and deduplicate via Redis cooldown key `discord:ops_cooldown:<sig>`.

        Returns `(incident_dict, should_trigger_heal)`.
        """
        sig = self.compute_signature(project, error_text)
        now = datetime.now(timezone.utc).isoformat()
        cooldown_key = f"{COOLDOWN_KEY_PREFIX}{sig}"
        candidate_id = f"inc-{sig[:8]}-{uuid.uuid4().hex[:4]}"

        should_trigger = True
        if cooldown_sec > 0:
            acquired = bool(self._client.set(cooldown_key, candidate_id, nx=True, ex=int(cooldown_sec)))
            if not acquired:
                should_trigger = False
                existing_id = self._client.get(cooldown_key)
                existing = self.get_incident(existing_id) if existing_id else None
                if existing is None:
                    existing = self._find_incident_by_signature(sig)
                if existing is not None:
                    existing["occurrences"] = int(existing.get("occurrences") or 1) + 1
                    existing["updated_at"] = now
                    if url and not existing.get("url"):
                        existing["url"] = url
                    self._client.hset(
                        INCIDENTS_REDIS_KEY,
                        str(existing["incident_id"]),
                        json.dumps(existing),
                    )
                    return existing, False
                # Cooldown key existed without an incident hash entry; persist without triggering heal
                incident_id = existing_id or candidate_id
                incident: dict[str, Any] = {
                    "incident_id": incident_id,
                    "signature": sig,
                    "project": project,
                    "error_text": error_text,
                    "source": source,
                    "url": url,
                    "status": "deduplicated",
                    "heal_task_id": None,
                    "occurrences": 1,
                    "created_at": now,
                    "updated_at": now,
                }
                self._client.hset(INCIDENTS_REDIS_KEY, incident_id, json.dumps(incident))
                return incident, False

        incident = {
            "incident_id": candidate_id,
            "signature": sig,
            "project": project,
            "error_text": error_text,
            "source": source,
            "url": url,
            "status": "open",
            "heal_task_id": None,
            "occurrences": 1,
            "created_at": now,
            "updated_at": now,
        }
        self._client.hset(INCIDENTS_REDIS_KEY, candidate_id, json.dumps(incident))
        return incident, should_trigger

    @staticmethod
    def build_heal_prompt(incident: dict[str, Any]) -> str:
        """Build a focused bug-reproduction, regression-test, and minimal-fix prompt for an ops incident."""
        incident_id = str(incident.get("incident_id") or "unknown")
        project = str(incident.get("project") or "unknown")
        source = str(incident.get("source") or "runtime_error")
        sig = str(incident.get("signature") or "")
        url = incident.get("url")
        occurrences = int(incident.get("occurrences") or 1)
        error_text = str(incident.get("error_text") or "").strip()

        url_line = f"- Affected URL: {url}\n" if url else ""
        return (
            f"Self-healing incident response for `{project}` (incident `{incident_id}`, signature `{sig}`).\n\n"
            "Incident Context:\n"
            f"- Source: {source}\n"
            f"- Occurrences: {occurrences}\n"
            f"{url_line}"
            f"- Error Details:\n```\n{error_text}\n```\n\n"
            "Required Steps:\n"
            "1. Reproduce the failure locally using the error details/route above and isolate the root cause.\n"
            "2. Add a targeted regression test that fails before your fix and passes once fixed.\n"
            "3. Apply the smallest clean fix required to resolve the root cause without unrelated refactors.\n"
            "4. Run the test suite and confirm the affected endpoint/codepath returns healthy non-5xx behavior.\n"
        )

    def probe_previews(
        self,
        preview_mgr: PreviewManager,
        *,
        cooldown_sec: int = 300,
    ) -> list[tuple[dict[str, Any], bool]]:
        """Check all running previews via `httpx.get(local_url, timeout=4.0)` and record incidents on >=500 or unreachable."""
        incidents: list[tuple[dict[str, Any], bool]] = []
        for preview in preview_mgr.list_previews():
            if preview.get("status") != "running":
                continue
            local_url = str(preview.get("local_url") or "").strip()
            if not local_url:
                continue
            target_id = str(preview.get("target_id") or "unknown")
            project = str(preview.get("project") or target_id)
            public_url = str(preview.get("public_url") or local_url)

            try:
                resp = httpx.get(local_url, timeout=4.0)
            except (httpx.HTTPError, OSError) as exc:
                error_text = f"Preview `{target_id}` unreachable at {local_url}: {type(exc).__name__}: {exc}"
                incidents.append(
                    self.record_incident(
                        project,
                        error_text,
                        source="preview_probe",
                        url=public_url,
                        cooldown_sec=cooldown_sec,
                    )
                )
                continue

            if resp.status_code >= 500:
                snippet = re.sub(r"\s+", " ", (resp.text or "").strip())[:240]
                suffix = f": {snippet}" if snippet else ""
                error_text = f"Preview `{target_id}` returned HTTP {resp.status_code}{suffix}"
                incidents.append(
                    self.record_incident(
                        project,
                        error_text,
                        source="preview_probe",
                        url=public_url,
                        cooldown_sec=cooldown_sec,
                    )
                )

        return incidents

    def list_incidents(self, limit: int = 50) -> list[dict[str, Any]]:
        raw_all = self._client.hgetall(INCIDENTS_REDIS_KEY)
        items: list[dict[str, Any]] = []
        for raw in raw_all.values():
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if isinstance(data, dict):
                items.append(data)
        items.sort(
            key=lambda item: (str(item.get("updated_at", "")), str(item.get("created_at", ""))),
            reverse=True,
        )
        return items[: max(0, int(limit))]

    def update_incident(self, incident_id: str, **updates: Any) -> dict[str, Any] | None:
        existing = self.get_incident(incident_id)
        if existing is None:
            return None
        existing.update(updates)
        if "updated_at" not in updates:
            existing["updated_at"] = datetime.now(timezone.utc).isoformat()
        self._client.hset(INCIDENTS_REDIS_KEY, incident_id, json.dumps(existing))
        return existing
