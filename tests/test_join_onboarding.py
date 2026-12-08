from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.discord_bridge import DiscordGatewayClient


class FakeRedis:
    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.sets: dict[str, set[str]] = {}

    async def hset(self, key: str, field: str, value: str) -> None:
        self.hashes.setdefault(key, {})[field] = value

    async def hget(self, key: str, field: str) -> str | None:
        return self.hashes.get(key, {}).get(field)

    async def hdel(self, key: str, field: str) -> None:
        self.hashes.get(key, {}).pop(field, None)

    async def sadd(self, key: str, member: str) -> None:
        self.sets.setdefault(key, set()).add(member)

    async def smembers(self, key: str) -> set[str]:
        return set(self.sets.get(key, set()))


def _make_bridge() -> tuple[DiscordGatewayClient, FakeRedis, MagicMock]:
    cfg = OrchestratorConfig(
        repo_root=Path("."),
        discord_bot_token="fake-token",
        discord_application_id="123",
        discord_guild_id="999",
        discord_channel_id="1000",
        allowed_user_ids=("admin-1",),
        github_org="randshift-labs",
    )
    fake_redis = FakeRedis()
    bus = SimpleNamespace(client=fake_redis)
    rest = MagicMock()
    rest.ack_interaction = AsyncMock()
    rest.edit_original_interaction = AsyncMock()
    rest.post_message = AsyncMock(return_value={"id": "msg-42"})
    rest.edit_message = AsyncMock()
    bridge = DiscordGatewayClient(cfg, bus, rest)  # type: ignore[arg-type]
    return bridge, fake_redis, rest


@pytest.mark.asyncio
async def test_join_and_approve_invites_to_org_and_allowlists_user(monkeypatch):
    bridge, fake_redis, rest = _make_bridge()
    monkeypatch.setattr(
        DiscordGatewayClient,
        "_lookup_github_user",
        staticmethod(lambda h: (555123, "alice-dev", None)),
    )
    invited: list[tuple[str, int]] = []

    def fake_invite(org: str, gh_id: int) -> tuple[bool, str]:
        invited.append((org, gh_id))
        return True, f"Sent GitHub org invite to `{org}`."

    monkeypatch.setattr(DiscordGatewayClient, "_invite_github_org_member", staticmethod(fake_invite))

    # 1. Unlisted user is initially unauthorized
    assert not bridge._is_authorized_user("user-2")

    # 2. Unlisted user runs /join github:alice-dev
    await bridge._handle_interaction(
        {
            "id": "int-1",
            "token": "tok-1",
            "type": 2,
            "channel_id": "1000",
            "member": {"user": {"id": "user-2", "username": "alice"}},
            "data": {"name": "join", "options": [{"name": "github", "value": "alice-dev"}]},
        }
    )
    assert len(fake_redis.hashes.get("discord:join_requests", {})) == 1
    req_id = next(iter(fake_redis.hashes["discord:join_requests"]))
    assert rest.post_message.await_count == 1
    post_kwargs = rest.post_message.await_args.kwargs
    assert "<@admin-1>" in post_kwargs["content"]

    # 3. Non-admin cannot approve
    await bridge._handle_interaction(
        {
            "id": "int-2",
            "token": "tok-2",
            "type": 3,
            "channel_id": "1000",
            "message": {"id": "msg-42"},
            "member": {"user": {"id": "user-2", "username": "alice"}},
            "data": {"custom_id": f"orch_join_approve:{req_id}"},
        }
    )
    assert not bridge._is_authorized_user("user-2")
    assert invited == []

    # 4. Admin clicks Approve & Invite
    await bridge._handle_interaction(
        {
            "id": "int-3",
            "token": "tok-3",
            "type": 3,
            "channel_id": "1000",
            "message": {"id": "msg-42"},
            "member": {"user": {"id": "admin-1", "username": "jeff"}},
            "data": {"custom_id": f"orch_join_approve:{req_id}"},
        }
    )
    assert bridge._is_authorized_user("user-2")
    assert "user-2" in fake_redis.sets.get("discord:allowed_users", set())
    assert invited == [("randshift-labs", 555123)]
    assert req_id not in fake_redis.hashes.get("discord:join_requests", {})
