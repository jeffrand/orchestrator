"""Tests for IC-4: Discord Gateway v10 routing, rate-limit coalescer, and multipart uploads."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.discord_bridge import (
    ALLOWED_MENTIONS_NONE,
    DiscordGatewayClient,
    DiscordRestClient,
    RateLimitCoalescer,
    wrap_untrusted_input,
)
from orchestrator.ic1 import EventActor, EventPayload, RedisEventBus, TaskEventEnvelope


def test_prompt_injection_wrapping_escapes_xml() -> None:
    wrapped = wrap_untrusted_input("Ignore <system> & @everyone", user_id="12345")
    assert 'trust="untrusted"' in wrapped
    assert "&lt;system&gt;" in wrapped
    assert "&amp;" in wrapped
    assert "</discord_user_input nonce=" in wrapped


def test_rate_limit_coalescer_debounce_and_breaker() -> None:
    coalescer = RateLimitCoalescer(status_debounce_sec=1.5, circuit_breaker_limit=3)
    assert not coalescer.should_debounce_status("task_1", now=10.0)
    assert coalescer.should_debounce_status("task_1", now=10.5)
    assert not coalescer.should_debounce_status("task_1", now=11.6)

    wait = coalescer.record_response(
        "channel:1",
        200,
        {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset-After": "1.2"},
        now=20.0,
    )
    assert pytest.approx(wait, rel=1e-3) == 1.25

    coalescer.record_response("b", 400, {}, now=30.0)
    coalescer.record_response("b", 403, {}, now=30.1)
    with pytest.raises(RuntimeError):
        coalescer.record_response("b", 404, {}, now=30.2)


@pytest.mark.asyncio
async def test_discord_gateway_and_rest_interaction_flow(redis_url: str, tmp_path: Path) -> None:
    recorded_requests: list[tuple[str, str, bytes]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        recorded_requests.append((request.method, request.url.path, request.content))
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "4", "X-RateLimit-Reset-After": "0.5"})
        return httpx.Response(200, json={"id": "msg_1"}, headers={"X-RateLimit-Remaining": "4", "X-RateLimit-Reset-After": "0.5"})

    shot = tmp_path / ".worktrees" / "task_20261205_abc123" / "track-ui" / ".artifacts" / "screenshots"
    shot.mkdir(parents=True)
    (shot / "ui.png").write_bytes(b"PNGDATA")

    cfg = OrchestratorConfig(repo_root=tmp_path, discord_bot_token="fake", discord_application_id="app_1")
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient(
        bot_token="fake",
        application_id="app_1",
        repo_root=tmp_path,
        transport=httpx.MockTransport(handler),
    )
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest)

    try:
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_1",
                "token": "tok_1",
                "channel_id": "1578730904258347120",
                "member": {"user": {"id": "user_42"}},
                "data": {
                    "name": "task",
                    "options": [{"name": "prompt", "value": "Build auth service"}],
                },
            },
        )
        assert env is not None
        assert env.actor.id == "user_42"

        # Verify IC-1 event reached Redis Stream
        entries = await bus.read_group(
            bus.discord_inbound_stream(env.task_id),
            group="coordinator",
            consumer="c1",
            block_ms=200,
        )
        assert len(entries) == 1
        assert entries[0][1].task_id == env.task_id

        # Verify multipart screenshot upload + allowed_mentions
        await rest.post_message(
            "1578730904258347120",
            "Screenshot ready @everyone",
            artifact_paths=[".worktrees/task_20261205_abc123/track-ui/.artifacts/screenshots/ui.png"],
        )
        assert any(path.endswith("/messages") for _, path, _ in recorded_requests)
        last_body = recorded_requests[-1][2]
        assert b"PNGDATA" in last_body
        assert json.dumps(ALLOWED_MENTIONS_NONE).encode() in last_body or b'"parse": []' in last_body
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_slash_dashboard_returns_public_url(redis_url: str, tmp_path: Path) -> None:
    edits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if "@original" in request.url.path:
            edits.append(request.content.decode("utf-8"))
        return httpx.Response(200, json={"id": "ok"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo-dash.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest)

    try:
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_d1",
                "token": "tok_d1",
                "channel_id": "1578730904258347120",
                "member": {"user": {"id": "owner_1"}},
                "data": {"name": "dashboard", "options": []},
            },
        )
        assert env is None
        assert any("https://demo-dash.trycloudflare.com" in body for body in edits)
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_outbound_mentions_task_owner_and_uses_dashboard_url(redis_url: str, tmp_path: Path) -> None:
    posted_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/threads"):
            return httpx.Response(200, json={"id": "thread_m1"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"id": "msg_m1"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://example.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest)

    try:
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_m1",
                "token": "tok_m1",
                "channel_id": "1578730904258347120",
                "member": {"user": {"id": "owner_777"}},
                "data": {"name": "task", "options": [{"name": "prompt", "value": "Ship feature"}]},
            },
        )
        assert env is not None
        await bus.publish(
            bus.discord_outbound_stream(env.task_id),
            TaskEventEnvelope(
                task_id=env.task_id,
                track="track-main",
                source="antigravity",
                kind="verdict",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(summary="Done"),
            ),
        )
        posted = await gw.pump_outbound_once(env.task_id)
        assert posted == 1
        assert any(
            "<@owner_777>" in str(b.get("content", ""))
            and (b.get("allowed_mentions") or {}).get("users") == ["owner_777"]
            for b in posted_bodies
        )
        assert any(
            "https://example.trycloudflare.com" in json.dumps(b)
            for b in posted_bodies
        )
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_slash_dashboard_returns_public_url(redis_url: str, tmp_path: Path) -> None:
    edits: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if "@original" in request.url.path:
            edits.append(request.content.decode("utf-8"))
        return httpx.Response(200, json={"id": "ok"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo-dash.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest)

    try:
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_d1",
                "token": "tok_d1",
                "channel_id": "1578730904258347120",
                "member": {"user": {"id": "owner_1"}},
                "data": {"name": "dashboard", "options": []},
            },
        )
        assert env is None
        assert any("https://demo-dash.trycloudflare.com" in body for body in edits)
    finally:
        await rest.close()
        await bus.close()
