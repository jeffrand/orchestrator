"""Tests for IC-4: Discord Gateway v10 routing, rate-limit coalescer, and multipart uploads."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.discovery import DiscoveryManager
from orchestrator.discord_bridge import (
    ALLOWED_MENTIONS_NONE,
    SLASH_COMMANDS,
    DiscordGatewayClient,
    DiscordRestClient,
    RateLimitCoalescer,
    wrap_untrusted_input,
)
from orchestrator.ic1 import EventActor, EventPayload, RedisEventBus, TaskEventEnvelope
from orchestrator.ops_healer import OpsHealer
from orchestrator.planner import PlanManager
from orchestrator.preview import PREVIEWS_REDIS_KEY, PreviewManager
from orchestrator.projects import ProjectConfig, ProjectRegistry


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
async def test_slash_preview_start_status_stop(redis_url: str, tmp_path: Path) -> None:
    preview_cmd = next((c for c in SLASH_COMMANDS if c["name"] == "preview"), None)
    assert preview_cmd is not None
    opt_names = {o["name"] for o in preview_cmd["options"]}
    assert opt_names == {"target", "action"}

    app_dir = tmp_path / "chirp"
    app_dir.mkdir()
    (app_dir / "index.html").write_text("<h1>Chirp Live</h1>", encoding="utf-8")

    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(
        ProjectConfig(
            name="chirp",
            channel_id="chan_chirp",
            repo_root=str(app_dir),
        )
    )

    edits: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if "@original" in request.url.path:
            edits.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"id": "ok"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo-dash.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects)

    try:
        # 1. Start preview (defaults to current #proj-chirp channel)
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_p1",
                "token": "tok_p1",
                "channel_id": "chan_chirp",
                "member": {"user": {"id": "owner_1"}},
                "data": {"name": "preview", "options": []},
            },
        )
        assert env is None
        start_edit = edits[-1]
        expected_url = "https://demo-dash.trycloudflare.com/preview/chirp/"
        start_embed = start_edit["embeds"][0]  # type: ignore[index]
        assert expected_url in json.dumps(start_embed)
        assert any(f["name"] == "Browser Verification" for f in start_embed["fields"])
        comps = start_edit["components"]  # type: ignore[index]
        assert comps[0]["components"][0] == {
            "type": 2,
            "style": 5,
            "label": "Open Live App ↗",
            "url": expected_url,
        }
        assert comps[0]["components"][1]["custom_id"] == "orch_preview_verify:chirp"

        # 2. Status check
        await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_p2",
                "token": "tok_p2",
                "channel_id": "chan_chirp",
                "member": {"user": {"id": "owner_1"}},
                "data": {"name": "preview", "options": [{"name": "action", "value": "status"}]},
            },
        )
        assert expected_url in json.dumps(edits[-1]["embeds"])
        assert edits[-1]["components"][0]["components"][0]["style"] == 5  # type: ignore[index]

        # 3. Verify in Browser via button click
        await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_p_verify",
                "token": "tok_p_verify",
                "type": 3,
                "channel_id": "chan_chirp",
                "member": {"user": {"id": "owner_1"}},
                "data": {"custom_id": "orch_preview_verify:chirp"},
            },
        )
        verify_embed = edits[-1]["embeds"][0]  # type: ignore[index]
        assert "PASS" in json.dumps(verify_embed)

        # 4. Stop preview
        await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_p3",
                "token": "tok_p3",
                "channel_id": "chan_chirp",
                "member": {"user": {"id": "owner_1"}},
                "data": {"name": "preview", "options": [{"name": "action", "value": "stop"}]},
            },
        )
        assert "Stopped preview for `chirp`" in json.dumps(edits[-1]["embeds"])
        assert edits[-1]["components"][0]["components"][0]["custom_id"] == "orch_preview_start:chirp"  # type: ignore[index]
    finally:
        PreviewManager(redis_url, cfg).stop_preview("chirp")
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_outbound_status_embed_includes_preview_url_and_button(redis_url: str, tmp_path: Path) -> None:
    posted_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/threads"):
            return httpx.Response(200, json={"id": "thread_prev1"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"id": "msg_prev1"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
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
                "id": "int_prev1",
                "token": "tok_prev1",
                "channel_id": "1578730904258347120",
                "member": {"user": {"id": "owner_888"}},
                "data": {"name": "task", "options": [{"name": "prompt", "value": "Build web app"}]},
            },
        )
        assert env is not None
        preview_url = f"https://example.trycloudflare.com/preview/{env.task_id}/"
        await bus.publish(
            bus.discord_outbound_stream(env.task_id),
            TaskEventEnvelope(
                task_id=env.task_id,
                track="track-main",
                source="antigravity",
                kind="verdict",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(
                    summary="Ready for review",
                    preview_url=preview_url,
                    browser_verification={
                        "passed": True,
                        "http_status": 200,
                        "latency_ms": 35,
                        "assets_checked": 2,
                        "interactive_elements": 12,
                        "chrome_verified": True,
                    },
                ),
            ),
        )
        posted = await gw.pump_outbound_once(env.task_id)
        assert posted == 1

        embed_posts = [b for b in posted_bodies if b.get("embeds")]
        assert embed_posts
        embed = embed_posts[0]["embeds"][0]  # type: ignore[index]
        field_names = [f["name"] for f in embed["fields"]]
        assert "Live Preview" in field_names
        assert "Browser Verification" in field_names
        assert preview_url in json.dumps(embed)

        row_buttons = embed_posts[0]["components"][0]["components"]  # type: ignore[index]
        assert len(row_buttons) <= 5
        assert any(btn.get("style") == 5 and btn.get("url") == preview_url for btn in row_buttons)

        # Verify fallback to discord:previews hash when payload.preview_url is omitted
        redis_preview_url = f"https://example.trycloudflare.com/preview/{env.task_id}/"
        await bus.client.hset(
            PREVIEWS_REDIS_KEY,
            env.task_id,
            json.dumps({"target_id": env.task_id, "public_url": redis_preview_url, "status": "running"}),
        )
        embed_from_redis = gw._build_status_embed(
            env.task_id, "track-main", "verdict", "Done", [], preview_url=redis_preview_url
        )
        assert any(f["name"] == "Live Preview" for f in embed_from_redis["fields"])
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


@pytest.mark.asyncio
async def test_slash_preview_start_status_stop(redis_url: str, tmp_path: Path) -> None:
    preview_cmd = next((c for c in SLASH_COMMANDS if c["name"] == "preview"), None)
    assert preview_cmd is not None
    opt_names = {o["name"] for o in preview_cmd["options"]}
    assert opt_names == {"target", "action"}

    app_dir = tmp_path / "chirp"
    app_dir.mkdir()
    (app_dir / "index.html").write_text("<h1>Chirp Live</h1>", encoding="utf-8")

    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(
        ProjectConfig(
            name="chirp",
            channel_id="chan_chirp",
            repo_root=str(app_dir),
        )
    )

    edits: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if "@original" in request.url.path:
            edits.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"id": "ok"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo-dash.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects)

    try:
        # 1. Start preview (defaults to current #proj-chirp channel)
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_p1",
                "token": "tok_p1",
                "channel_id": "chan_chirp",
                "member": {"user": {"id": "owner_1"}},
                "data": {"name": "preview", "options": []},
            },
        )
        assert env is None
        start_edit = edits[-1]
        expected_url = "https://demo-dash.trycloudflare.com/preview/chirp/"
        start_embed = start_edit["embeds"][0]  # type: ignore[index]
        assert expected_url in json.dumps(start_embed)
        assert any(f["name"] == "Browser Verification" for f in start_embed["fields"])
        comps = start_edit["components"]  # type: ignore[index]
        assert comps[0]["components"][0] == {
            "type": 2,
            "style": 5,
            "label": "Open Live App ↗",
            "url": expected_url,
        }
        assert comps[0]["components"][1]["custom_id"] == "orch_preview_verify:chirp"

        # 2. Status check
        await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_p2",
                "token": "tok_p2",
                "channel_id": "chan_chirp",
                "member": {"user": {"id": "owner_1"}},
                "data": {"name": "preview", "options": [{"name": "action", "value": "status"}]},
            },
        )
        assert expected_url in json.dumps(edits[-1]["embeds"])
        assert edits[-1]["components"][0]["components"][0]["style"] == 5  # type: ignore[index]

        # 3. Verify in Browser via button click
        await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_p_verify",
                "token": "tok_p_verify",
                "type": 3,
                "channel_id": "chan_chirp",
                "member": {"user": {"id": "owner_1"}},
                "data": {"custom_id": "orch_preview_verify:chirp"},
            },
        )
        verify_embed = edits[-1]["embeds"][0]  # type: ignore[index]
        assert "PASS" in json.dumps(verify_embed)

        # 4. Stop preview
        await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_p3",
                "token": "tok_p3",
                "channel_id": "chan_chirp",
                "member": {"user": {"id": "owner_1"}},
                "data": {"name": "preview", "options": [{"name": "action", "value": "stop"}]},
            },
        )
        assert "Stopped preview for `chirp`" in json.dumps(edits[-1]["embeds"])
        assert edits[-1]["components"][0]["components"][0]["custom_id"] == "orch_preview_start:chirp"  # type: ignore[index]
    finally:
        PreviewManager(redis_url, cfg).stop_preview("chirp")
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_outbound_status_embed_includes_preview_url_and_button(redis_url: str, tmp_path: Path) -> None:
    posted_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/threads"):
            return httpx.Response(200, json={"id": "thread_prev1"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"id": "msg_prev1"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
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
                "id": "int_prev1",
                "token": "tok_prev1",
                "channel_id": "1578730904258347120",
                "member": {"user": {"id": "owner_888"}},
                "data": {"name": "task", "options": [{"name": "prompt", "value": "Build web app"}]},
            },
        )
        assert env is not None
        preview_url = f"https://example.trycloudflare.com/preview/{env.task_id}/"
        await bus.publish(
            bus.discord_outbound_stream(env.task_id),
            TaskEventEnvelope(
                task_id=env.task_id,
                track="track-main",
                source="antigravity",
                kind="verdict",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(
                    summary="Ready for review",
                    preview_url=preview_url,
                    browser_verification={
                        "passed": True,
                        "http_status": 200,
                        "latency_ms": 35,
                        "assets_checked": 2,
                        "interactive_elements": 12,
                        "chrome_verified": True,
                    },
                ),
            ),
        )
        posted = await gw.pump_outbound_once(env.task_id)
        assert posted == 1

        embed_posts = [b for b in posted_bodies if b.get("embeds")]
        assert embed_posts
        embed = embed_posts[0]["embeds"][0]  # type: ignore[index]
        field_names = [f["name"] for f in embed["fields"]]
        assert "Live Preview" in field_names
        assert "Browser Verification" in field_names
        assert preview_url in json.dumps(embed)

        row_buttons = embed_posts[0]["components"][0]["components"]  # type: ignore[index]
        assert len(row_buttons) <= 5
        assert any(btn.get("style") == 5 and btn.get("url") == preview_url for btn in row_buttons)

        # Verify fallback to discord:previews hash when payload.preview_url is omitted
        redis_preview_url = f"https://example.trycloudflare.com/preview/{env.task_id}/"
        await bus.client.hset(
            PREVIEWS_REDIS_KEY,
            env.task_id,
            json.dumps({"target_id": env.task_id, "public_url": redis_preview_url, "status": "running"}),
        )
        embed_from_redis = gw._build_status_embed(
            env.task_id, "track-main", "verdict", "Done", [], preview_url=redis_preview_url
        )
        assert any(f["name"] == "Live Preview" for f in embed_from_redis["fields"])
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_bot_mention_in_project_channel_routes_to_task_with_browser_verify(
    redis_url: str, tmp_path: Path
) -> None:
    app_dir = tmp_path / "chirp"
    app_dir.mkdir()

    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(ProjectConfig(name="chirp", channel_id="chan_chirp", repo_root=str(app_dir)))

    posted_bodies: list[dict[str, object]] = []
    thread_creations: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/threads"):
            thread_creations.append(request.url.path)
            return httpx.Response(
                200,
                json={"id": "thread_mention_1"},
                headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
            )
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={"id": "msg_m_task"},
            headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
        )

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects, mention_use_llm=False)

    try:
        # READY populates bot_user_id
        await gw.handle_dispatch("READY", {"session_id": "sess_1", "user": {"id": "bot_999"}})
        assert gw.bot_user_id == "bot_999"

        # Empty mention replies with usage hint
        empty_env = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_empty",
                "channel_id": "chan_chirp",
                "author": {"id": "user_1", "bot": False},
                "mentions": [{"id": "bot_999"}],
                "content": "<@bot_999>",
            },
        )
        assert empty_env is None
        assert any("Mention me with a request" in str(b.get("content", "")) for b in posted_bodies)

        # @mention in #proj-chirp with browser verification request -> /task
        env = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_task_1",
                "channel_id": "chan_chirp",
                "author": {"id": "user_1", "bot": False},
                "mentions": [{"id": "bot_999"}],
                "content": "<@bot_999> build a dark mode toggle and verify in browser",
            },
        )
        assert env is not None
        assert env.payload.command == "task"
        assert env.payload.project == "chirp"
        assert env.payload.browser_verify is True
        assert thread_creations == ["/api/v10/channels/chan_chirp/threads"]
        assert gw.tracked_threads["thread_mention_1"] == env.task_id
        assert gw.task_owners[env.task_id] == "user_1"
        assert any("Routed @mention -> `/task`" in str(b.get("content", "")) for b in posted_bodies)
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_bot_mention_in_tracked_thread_routes_to_approve_not_steer(
    redis_url: str, tmp_path: Path
) -> None:
    app_dir = tmp_path / "chirp"
    app_dir.mkdir()

    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(ProjectConfig(name="chirp", channel_id="chan_chirp", repo_root=str(app_dir)))

    posted_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={"id": "msg_ok"},
            headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
        )

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects, mention_use_llm=False)
    gw.bot_user_id = "bot_999"
    gw.tracked_threads["thread_42"] = "task_20261206_abc123"
    gw.task_threads["task_20261206_abc123"] = "thread_42"
    gw.task_projects["task_20261206_abc123"] = "chirp"

    try:
        env = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_approve",
                "channel_id": "thread_42",
                "author": {"id": "user_2", "bot": False},
                "mentions": [{"id": "bot_999"}],
                "content": "<@!bot_999> looks good, merge it",
            },
        )
        assert env is not None
        assert env.task_id == "task_20261206_abc123"
        assert env.payload.command == "approve"
        assert env.payload.raw_action == "bot_mention"
        assert any("Routed @mention -> `/approve`" in str(b.get("content", "")) for b in posted_bodies)

        # Plain non-mention thread reply still behaves identically (thread_reply -> steer)
        plain_env = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_plain",
                "channel_id": "thread_42",
                "author": {"id": "user_2", "bot": False},
                "mentions": [],
                "content": "please also add unit tests",
            },
        )
        assert plain_env is not None
        assert plain_env.task_id == "task_20261206_abc123"
        assert plain_env.payload.raw_action == "thread_reply"
        assert getattr(plain_env.payload, "command", None) is None
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_bot_mention_in_project_channel_preview_posts_embed_and_buttons(
    redis_url: str, tmp_path: Path
) -> None:
    app_dir = tmp_path / "chirp"
    app_dir.mkdir()
    (app_dir / "index.html").write_text("<h1>Chirp Live</h1>", encoding="utf-8")

    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(ProjectConfig(name="chirp", channel_id="chan_chirp", repo_root=str(app_dir)))

    posted_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={"id": "msg_prev"},
            headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
        )

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo-dash.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects, mention_use_llm=False)

    try:
        env = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_prev_1",
                "channel_id": "chan_chirp",
                "author": {"id": "user_3", "bot": False},
                "mentions": [{"id": "app_1"}],
                "content": "<@app_1> preview",
            },
        )
        assert env is None
        assert posted_bodies
        last_post = posted_bodies[-1]
        expected_url = "https://demo-dash.trycloudflare.com/preview/chirp/"
        embed = last_post["embeds"][0]  # type: ignore[index]
        assert expected_url in json.dumps(embed)
        assert any(f["name"] == "Browser Verification" for f in embed["fields"])
        comps = last_post["components"]  # type: ignore[index]
        assert comps[0]["components"][0] == {
            "type": 2,
            "style": 5,
            "label": "Open Live App ↗",
            "url": expected_url,
        }
        assert comps[0]["components"][1]["custom_id"] == "orch_preview_verify:chirp"
    finally:
        PreviewManager(redis_url, cfg).stop_preview("chirp")
        await rest.close()
        await bus.close()


def test_slash_commands_and_help_include_phase1_to_5_surfaces() -> None:
    by_name = {c["name"]: c for c in SLASH_COMMANDS}
    assert "explore" in by_name
    explore_opts = {o["name"]: o for o in by_name["explore"]["options"]}
    assert set(explore_opts.keys()) == {"goal", "project"}
    assert explore_opts["goal"]["required"] is True
    assert explore_opts["project"]["required"] is False

    assert "heal" in by_name
    heal_opts = {o["name"]: o for o in by_name["heal"]["options"]}
    assert set(heal_opts.keys()) == {"error", "project"}
    assert heal_opts["error"]["required"] is True
    assert heal_opts["project"]["required"] is False

    help_text = DiscordGatewayClient._format_help_text()
    for token in ("/explore", "/heal", "/kill", "mode: experiment", "browser_verify: true", "@orchestrator"):
        assert token in help_text


@pytest.mark.asyncio
async def test_slash_explore_promote_and_kill_flow(redis_url: str, tmp_path: Path) -> None:
    app_dir = tmp_path / "chirp"
    app_dir.mkdir()
    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(ProjectConfig(name="chirp", channel_id="chan_chirp", repo_root=str(app_dir)))

    edits: list[dict[str, object]] = []
    patched_msgs: list[dict[str, object]] = []
    thread_creations: list[str] = []
    posted_msgs: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if "@original" in request.url.path:
            edits.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"id": "msg_orig"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.method == "PATCH" and "/messages/" in request.url.path:
            patched_msgs.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"id": "msg_card"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/threads"):
            thread_creations.append(request.url.path)
            return httpx.Response(200, json={"id": "thread_promoted_1"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/messages"):
            posted_msgs.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"id": "msg_1"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo-dash.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects, mention_use_llm=False)
    created_explores: list[str] = []

    try:
        # 1. /explore creates 2 prototypes and posts Discovery Card
        res = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_exp_1",
                "token": "tok_exp_1",
                "channel_id": "chan_chirp",
                "member": {"user": {"id": "owner_1"}},
                "data": {
                    "name": "explore",
                    "options": [{"name": "goal", "value": "Redesign team inbox triage"}],
                },
            },
        )
        assert res is None
        card = edits[-1]
        embed = card["embeds"][0]  # type: ignore[index]
        embed_blob = json.dumps(embed)
        assert "Redesign team inbox triage" in embed_blob
        assert "High-Velocity Power Workspace" in embed_blob
        assert "Calm Guided Editorial Experience" in embed_blob
        assert any(f["name"] == "Tradeoff Questions" for f in embed["fields"])

        rows = card["components"]  # type: ignore[index]
        assert len(rows) == 2
        row1 = rows[0]["components"]
        assert [b["label"] for b in row1] == ["Try Option A ↗", "Try Option B ↗"]
        assert all(b["style"] == 5 for b in row1)
        row2 = rows[1]["components"]
        assert [b["label"] for b in row2] == ["Build from Option A", "Build from Option B", "Kill Both"]
        assert row2[0]["style"] == 3
        assert row2[1]["style"] == 3
        assert row2[2]["style"] == 4
        promote_a_cid = str(row2[0]["custom_id"])
        assert promote_a_cid.startswith("orch_promote:") and promote_a_cid.endswith(":a")
        explore_id = promote_a_cid.split(":")[1]
        created_explores.append(explore_id)

        # 2. Click "Build from Option A" -> promotes SPEC.md, updates card, creates thread, returns TaskEventEnvelope
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_prom_1",
                "token": "tok_prom_1",
                "type": 3,
                "channel_id": "chan_chirp",
                "message": {"id": "msg_card"},
                "member": {"user": {"id": "owner_1"}},
                "data": {"custom_id": promote_a_cid},
            },
        )
        assert env is not None
        assert env.payload.command == "task"
        assert env.payload.project == "chirp"
        assert "SPEC.md" in env.payload.summary
        assert env.payload.browser_verify is True
        assert thread_creations == ["/api/v10/channels/chan_chirp/threads"]
        assert gw.tracked_threads["thread_promoted_1"] == env.task_id

        # Card updated to promoted state (no Row 2 action buttons)
        assert patched_msgs
        promoted_rows = patched_msgs[-1]["components"]  # type: ignore[index]
        assert len(promoted_rows) == 1
        assert "Promoted" in json.dumps(patched_msgs[-1]["embeds"])

        # Inbound event published to Redis
        entries = await bus.read_group(
            bus.discord_inbound_stream(env.task_id),
            group="coordinator",
            consumer="c1",
            block_ms=200,
        )
        assert len(entries) == 1
        assert entries[0][1].payload.command == "task"

        # 3. @orchestrator explore <goal> + Kill Both button
        mention_res = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_m_exp",
                "channel_id": "chan_chirp",
                "author": {"id": "owner_1", "bot": False},
                "mentions": [{"id": "app_1"}],
                "content": "<@app_1> explore onboarding wizard",
            },
        )
        assert mention_res is None
        mention_card = posted_msgs[-1]
        kill_cid = str(mention_card["components"][1]["components"][2]["custom_id"])  # type: ignore[index]
        assert kill_cid.startswith("orch_explore_kill:")
        explore_id_2 = kill_cid.split(":", 1)[1]
        created_explores.append(explore_id_2)

        kill_res = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_kill_exp",
                "token": "tok_kill_exp",
                "type": 3,
                "channel_id": "chan_chirp",
                "message": {"id": "msg_card_2"},
                "member": {"user": {"id": "owner_1"}},
                "data": {"custom_id": kill_cid},
            },
        )
        assert kill_res is None
        assert "Killed" in json.dumps(edits[-1]["embeds"])
        assert edits[-1]["components"] == []
    finally:
        mgr = DiscoveryManager(redis_url, cfg)
        for eid in created_explores:
            mgr.kill_explore(eid)
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_slash_heal_and_mention_heal_record_incident_and_dispatch(redis_url: str, tmp_path: Path) -> None:
    app_dir = tmp_path / "chirp"
    app_dir.mkdir()
    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(ProjectConfig(name="chirp", channel_id="chan_chirp", repo_root=str(app_dir)))

    thread_creations: list[str] = []
    edits: list[dict[str, object]] = []
    posted_msgs: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if "@original" in request.url.path:
            edits.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"id": "msg_h_orig"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/threads"):
            thread_creations.append(request.url.path)
            return httpx.Response(200, json={"id": f"thread_heal_{len(thread_creations)}"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/messages"):
            posted_msgs.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"id": "msg_h"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects, mention_use_llm=False)

    try:
        # 1. /heal slash command
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_heal_1",
                "token": "tok_heal_1",
                "channel_id": "chan_chirp",
                "member": {"user": {"id": "ops_1"}},
                "data": {
                    "name": "heal",
                    "options": [{"name": "error", "value": "HTTP 500 ZeroDivisionError in /api/stats"}],
                },
            },
        )
        assert env is not None
        assert env.payload.command == "heal"
        assert env.payload.project == "chirp"
        incident_id = getattr(env.payload, "incident_id", None)
        assert incident_id and str(incident_id).startswith("inc-")
        assert "regression test" in env.payload.summary.lower()
        assert thread_creations == ["/api/v10/channels/chan_chirp/threads"]

        healer = OpsHealer(redis_url, cfg)
        stored = healer.get_incident(str(incident_id))
        assert stored is not None
        assert stored["heal_task_id"] == env.task_id

        # 2. @orchestrator heal <error> mention
        mention_env = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_m_heal",
                "channel_id": "chan_chirp",
                "author": {"id": "ops_2", "bot": False},
                "mentions": [{"id": "app_1"}],
                "content": "<@app_1> heal 500 crash on /api/checkout",
            },
        )
        assert mention_env is not None
        assert mention_env.payload.command == "heal"
        assert getattr(mention_env.payload, "incident_id", None)
        assert mention_env.payload.raw_action == "bot_mention"
        assert any("Routed @mention -> `/heal`" in str(b.get("content", "")) for b in posted_msgs)
    finally:
        await rest.close()
        await bus.close()


def test_action_components_hide_approve_button_when_blocked_or_waiting() -> None:
    review_rows = DiscordGatewayClient._build_action_components(
        "task-1234", "in_review", preview_url="https://example.com/preview/task-1234/"
    )
    review_labels = [b["label"] for b in review_rows[0]["components"]]
    assert review_labels == ["Approve & Merge", "Steer / Revise", "Discard", "Open Live App ↗"]

    blocked_rows = DiscordGatewayClient._build_action_components(
        "task-1234", "blocked", preview_url="https://example.com/preview/task-1234/"
    )
    blocked_labels = [b["label"] for b in blocked_rows[0]["components"]]
    assert "Approve & Merge" not in blocked_labels
    assert blocked_labels == ["Steer / Revise", "Discard", "Open Live App ↗"]

    waiting_rows = DiscordGatewayClient._build_action_components("task-1234", "waiting_for_input")
    waiting_labels = [b["label"] for b in waiting_rows[0]["components"]]
    assert "Approve & Merge" not in waiting_labels
    assert waiting_labels == ["Steer / Revise", "Discard"]

    exp_rows = DiscordGatewayClient._build_action_components(
        "task-exp-1", "in_review", mode="experiment", preview_url="https://example.com/preview/task-exp-1/"
    )
    exp_labels = [b["label"] for b in exp_rows[0]["components"]]
    assert exp_labels == ["Approve & Merge", "Steer / Revise", "Kill Hypothesis", "Open Live App ↗"]

    heal_rows = DiscordGatewayClient._build_action_components("heal-1", "in_review", mode="heal")
    heal_labels = [b["label"] for b in heal_rows[0]["components"]]
    assert heal_labels == ["Approve & Merge", "Steer / Revise", "Discard"]


@pytest.mark.asyncio
async def test_rich_status_embed_fields_and_visual_changelog_on_done(redis_url: str, tmp_path: Path) -> None:
    posted_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={"id": f"msg_{len(posted_bodies) + 1}"},
            headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
        )

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest)
    tid = "rich-embed-1234"
    gw.task_threads[tid] = "thread_rich"
    gw.tracked_threads["thread_rich"] = tid
    gw.task_projects[tid] = "chirp"
    gw.task_owners[tid] = "owner_9"

    try:
        # 1. Verify rich in_review embed fields & clean markdown links
        embed = gw._build_status_embed(
            tid,
            "track-a",
            "verdict",
            "Winner track-a passed all gates.",
            ["Tests failed on Attempt 1", "Auto-repaired on Attempt 2"],
            workflow_status="in_review",
            pr_url="https://github.com/org/repo/pull/99",
            preview_url="https://demo.trycloudflare.com/preview/rich-embed-1234/",
            repair_history=[{"attempt": 1, "trigger": "pytest", "outcome": "repaired", "summary": "Fixed assertion"}],
            ux_audit={
                "passed": True,
                "visual_polish": 9,
                "layout_contrast": 9,
                "spec_match": 9,
                "personas": [
                    {"name": "First-Time Mobile User", "passed": True},
                    {"name": "Power User", "passed": True},
                    {"name": "Accessibility & Design Critic", "passed": True},
                ],
            },
            decision_brief={
                "winner_track": "track-a",
                "verdict_rationale": "Cleaner API and zero layout shift on mobile.",
                "rubric": [
                    {"track": "track-a", "correctness": 10, "ux_polish": 9, "simplicity": 9, "total": 28, "selected": True},
                    {"track": "track-b", "correctness": 9, "ux_polish": 7, "simplicity": 8, "total": 24, "selected": False},
                ],
                "risks_for_human": ["Verify cache TTL in production Redis"],
            },
            applied_learnings=[
                {"id": "l1", "rule": "Always include mobile viewport meta tag on HTML prototypes."},
            ],
        )
        fields_by_name = {f["name"]: f["value"] for f in embed["fields"]}
        assert fields_by_name["Project Dashboard"] == "[Mission Control ↗](https://demo.trycloudflare.com/projects/chirp)"
        assert fields_by_name["Full Steps / Responses"] == f"[Transcript ↗](https://demo.trycloudflare.com/tasks/{tid})"
        assert fields_by_name["Review PR"] == "[Open PR ↗](https://github.com/org/repo/pull/99)"
        assert fields_by_name["Live Preview"] == "[Live Preview ↗](https://demo.trycloudflare.com/preview/rich-embed-1234/)"
        assert "Auto-repaired on Attempt 2" in fields_by_name["Self-Heal"]
        assert "Visual 9/10 · Layout 9/10 · Spec 9/10 (3 Personas)" in fields_by_name["UX & Persona Audit"]
        assert "track-a" in fields_by_name["Decision Brief"]
        assert "28/30" in fields_by_name["Decision Brief"]
        assert "Verify cache TTL in production Redis" in fields_by_name["Decision Brief"]
        assert "mobile viewport meta tag" in fields_by_name["Applied Learned Rules"]

        # Failing UX audit rendering
        fail_embed = gw._build_status_embed(
            tid,
            "track-a",
            "blocked",
            "UX audit failed",
            ["Audit failed"],
            ux_audit={"passed": False, "visual_polish": 4, "layout_contrast": 3, "spec_match": 6, "defects": ["Low contrast CTA", "Horizontal overflow"]},
        )
        fail_fields = {f["name"]: f["value"] for f in fail_embed["fields"]}
        assert "❌ Defects:" in fail_fields["UX & Persona Audit"]
        assert "Low contrast CTA" in fail_fields["UX & Persona Audit"]

        # 2. pump_outbound_once with workflow_status="done" + changelog posts Stakeholder Visual Changelog card
        await bus.publish(
            bus.discord_outbound_stream(tid),
            TaskEventEnvelope(
                task_id=tid,
                track="track-a",
                source="antigravity",
                kind="verdict",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(
                    summary="Merged PR #99.",
                    workflow_status="done",
                    pr_url="https://github.com/org/repo/pull/99",
                    preview_url="https://demo.trycloudflare.com/preview/rich-embed-1234/",
                    repair_history=[{"attempt": 1, "trigger": "pytest", "outcome": "repaired"}],
                    ux_audit={"passed": True, "visual_polish": 9, "layout_contrast": 9, "spec_match": 9, "personas": [{}, {}, {}]},
                    decision_brief={"winner_track": "track-a", "verdict_rationale": "Stronger UX."},
                    applied_learnings=[{"rule": "Keep diffs focused."}],
                    changelog={
                        "task_id": tid,
                        "title": "Team Inbox Triage",
                        "headline": "Shipped faster triage shortcuts and mobile drawer.",
                        "bullets": [
                            "Added keyboard shortcuts for instant triage.",
                            "Fixed mobile viewport contrast and overflow.",
                            "Added regression tests covering empty states.",
                        ],
                        "pr_url": "https://github.com/org/repo/pull/99",
                        "preview_url": "https://demo.trycloudflare.com/preview/rich-embed-1234/",
                        "diff_stat": "3 files changed, 120 insertions(+), 14 deletions(-)",
                    },
                ),
            ),
        )
        posted = await gw.pump_outbound_once(tid)
        assert posted == 1

        # Verify status embed got rich fields AND a separate Visual Changelog embed was posted
        changelog_posts = [
            b
            for b in posted_bodies
            if b.get("embeds") and str(b["embeds"][0].get("title", "")).startswith("📢 Shipped — ")  # type: ignore[index]
        ]
        assert len(changelog_posts) == 1
        cl_embed = changelog_posts[0]["embeds"][0]  # type: ignore[index]
        assert cl_embed["title"] == "📢 Shipped — Team Inbox Triage"
        assert "• Added keyboard shortcuts for instant triage." in cl_embed["description"]
        assert "• Fixed mobile viewport contrast and overflow." in cl_embed["description"]
        assert "• Added regression tests covering empty states." in cl_embed["description"]
        cl_buttons = changelog_posts[0]["components"][0]["components"]  # type: ignore[index]
        assert cl_buttons == [
            {
                "type": 2,
                "style": 5,
                "label": "Open Live App ↗",
                "url": "https://demo.trycloudflare.com/preview/rich-embed-1234/",
            }
        ]
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_discord_review_card_word_truncation_clean_rules_and_mode_buttons(
    redis_url: str, tmp_path: Path
) -> None:
    posted_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={"id": f"msg_{len(posted_bodies) + 1}"},
            headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
        )

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest)

    # 1. Word-boundary truncation never cuts mid-word
    long_line = (
        "Step 4 • Running automated headless browser verification across desktop and mobile "
        "viewports to ensure zero layout shift or contrast regressions"
    )
    truncated = DiscordGatewayClient._truncate_words(long_line, 34)
    assert truncated.endswith("…")
    assert len(truncated) <= 34
    assert "headle" not in truncated
    assert truncated == "Step 4 • Running automated…"

    clean_line = DiscordGatewayClient._clean_progress_line(long_line)
    assert clean_line.endswith("…")
    assert len(clean_line) <= 120
    # Must end at a full word boundary before '…'
    last_word = clean_line[:-1].split()[-1]
    assert last_word in long_line.split()

    # 2. Applied Learned Rules strips internal eval telemetry and timestamps
    formatted_rules = DiscordGatewayClient._format_applied_learnings(
        [
            {
                "rule": "[2026-12-06T20:10:00Z] Isolate preview ports per worktree (rubric 20.2/30, diff=1329L, 809.2s)."
            },
            {
                "rule": "Use semantic buttons for dialogs (rubric 27.0/30, tests_passed=True, UX=9.0/10, diff=45L, 12.1s)."
            },
        ]
    )
    assert "Isolate preview ports per worktree." in formatted_rules
    assert "Use semantic buttons for dialogs." in formatted_rules
    assert "rubric" not in formatted_rules
    assert "1329L" not in formatted_rules
    assert "809.2s" not in formatted_rules
    assert "2026-12-06T20:10:00Z" not in formatted_rules

    # 3. pump_outbound_once renders "Discard" for single-track/heal vs "Kill Hypothesis" for experiment
    try:
        gw.task_threads["std-task-1111"] = "thread_std"
        gw.task_modes["std-task-1111"] = "standard"
        await bus.publish(
            bus.discord_outbound_stream("std-task-1111"),
            TaskEventEnvelope(
                task_id="std-task-1111",
                track="track-main",
                source="antigravity",
                kind="verdict",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(summary="Implemented cleanly.", workflow_status="in_review"),
            ),
        )
        await gw.pump_outbound_once("std-task-1111")
        std_buttons = [b["label"] for b in posted_bodies[-1]["components"][0]["components"]]  # type: ignore[index]
        assert "Discard" in std_buttons
        assert "Kill Hypothesis" not in std_buttons

        posted_bodies.clear()
        gw.task_threads["exp-task-2222"] = "thread_exp"
        await bus.publish(
            bus.discord_outbound_stream("exp-task-2222"),
            TaskEventEnvelope(
                task_id="exp-task-2222",
                track="track-b",
                source="swarm",
                kind="verdict",
                actor=EventActor(type="agent", id="coordinator:blind-verifier"),
                payload=EventPayload(
                    summary="Selected track-b.",
                    workflow_status="in_review",
                    decision_brief={"winner_track": "track-b", "verdict_rationale": "Cleaner layout."},
                ),
            ),
        )
        await gw.pump_outbound_once("exp-task-2222")
        exp_buttons = [b["label"] for b in posted_bodies[-1]["components"][0]["components"]]  # type: ignore[index]
        assert "Kill Hypothesis" in exp_buttons
        assert "Discard" not in exp_buttons
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_clarify_gate_embed_buttons_and_meta_detection(redis_url: str, tmp_path: Path) -> None:
    # 1. Direct _build_action_components check when is_clarifying=True
    clarify_rows = DiscordGatewayClient._build_action_components(
        "prompt-replace-1234",
        "waiting_for_input",
        is_clarifying=True,
    )
    assert len(clarify_rows) == 1
    clarify_btns = clarify_rows[0]["components"]
    assert [(b["label"], b["style"], b["custom_id"]) for b in clarify_btns] == [
        ("Build with Defaults", 3, "orch_clarify_defaults:prompt-replace-1234"),
        ("Prototype 2 Directions", 1, "orch_clarify_explore:prompt-replace-1234"),
        ("Discard", 4, "orch_kill:prompt-replace-1234"),
    ]
    labels = [b["label"] for b in clarify_btns]
    assert "Approve & Merge" not in labels
    assert "Steer / Revise" not in labels

    # 2. Outbound pump with clarify_plan renders Clarify Before Building embed + 3 clarify buttons
    posted_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={"id": f"msg_c_{len(posted_bodies) + 1}"},
            headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
        )

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest)

    try:
        tid_plan = "clarify-plan-1111"
        gw.task_threads[tid_plan] = "thread_cp1"
        gw.tracked_threads["thread_cp1"] = tid_plan
        gw.task_owners[tid_plan] = "owner_1"
        gw.task_projects[tid_plan] = "prompt-replace"

        plan = {
            "goal_summary": "Web directory of prompts that replace existing apps with voting and canonical selection.",
            "questions": [
                {
                    "id": 1,
                    "topic": "Execution Model",
                    "question": "Should users copy prompts or run them live inside the app?",
                    "default": "Copy/share directory first with one-click copy and prompt templates.",
                },
                {
                    "id": 2,
                    "topic": "Canonical Rules",
                    "question": "How does a prompt become canonical for an app?",
                    "default": "Highest net-upvoted prompt automatically becomes canonical.",
                },
            ],
            "mode": "heuristic",
        }
        await bus.publish(
            bus.discord_outbound_stream(tid_plan),
            TaskEventEnvelope(
                task_id=tid_plan,
                track="coordinator",
                source="swarm",
                kind="question",
                actor=EventActor(type="agent", id="coordinator"),
                payload=EventPayload(
                    summary="Clarification needed",
                    workflow_status="waiting_for_input",
                    clarify_plan=plan,
                    question_text="Clarification needed",
                ),
            ),
        )
        posted = await gw.pump_outbound_once(tid_plan)
        assert posted == 1

        embed_posts = [b for b in posted_bodies if b.get("embeds")]
        assert len(embed_posts) == 1
        embed = embed_posts[0]["embeds"][0]  # type: ignore[index]
        assert embed["title"] == "❓ Clarify Before Building"
        assert embed["color"] == 0xF0883E
        assert "Execution Model" in embed["description"]
        assert "Copy/share directory first" in embed["description"]
        assert "Canonical Rules" in embed["description"]
        assert embed["footer"]["text"] == "Reply in this thread to answer/override, or click Build with Defaults."

        btns = embed_posts[0]["components"][0]["components"]  # type: ignore[index]
        assert [b["label"] for b in btns] == ["Build with Defaults", "Prototype 2 Directions", "Discard"]
        assert [b["custom_id"] for b in btns] == [
            f"orch_clarify_defaults:{tid_plan}",
            f"orch_clarify_explore:{tid_plan}",
            f"orch_kill:{tid_plan}",
        ]

        # 3. Also detects clarifying state via clarify_pending="1" in discord:task_meta:{tid}
        posted_bodies.clear()
        tid_meta = "clarify-meta-2222"
        gw.task_threads[tid_meta] = "thread_cp2"
        gw.tracked_threads["thread_cp2"] = tid_meta
        await bus.client.hset(
            f"discord:task_meta:{tid_meta}",
            mapping={"clarify_pending": "1", "original_prompt": "Build a prompt voting website"},
        )
        await bus.publish(
            bus.discord_outbound_stream(tid_meta),
            TaskEventEnvelope(
                task_id=tid_meta,
                track="coordinator",
                source="swarm",
                kind="question",
                actor=EventActor(type="agent", id="coordinator"),
                payload=EventPayload(
                    summary="1. **Auth:** Anonymous or accounts?\n   *Default:* Anonymous with local vote guard.",
                    workflow_status="waiting_for_input",
                ),
            ),
        )
        assert await gw.pump_outbound_once(tid_meta) == 1
        meta_embed_post = next(b for b in posted_bodies if b.get("embeds"))
        assert meta_embed_post["embeds"][0]["title"] == "❓ Clarify Before Building"  # type: ignore[index]
        meta_btns = [b["label"] for b in meta_embed_post["components"][0]["components"]]  # type: ignore[index]
        assert meta_btns == ["Build with Defaults", "Prototype 2 Directions", "Discard"]
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_tristate_browser_verify_and_slash_task_clarify_flag(
    redis_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    task_cmd = next(c for c in SLASH_COMMANDS if c["name"] == "task")
    task_opts = {o["name"]: o for o in task_cmd["options"]}
    assert "clarify" in task_opts
    assert task_opts["clarify"]["type"] == 5
    assert task_opts["clarify"]["required"] is False
    assert "browser_verify" in task_opts
    assert task_opts["browser_verify"]["type"] == 5
    assert task_opts["browser_verify"]["required"] is False

    app_dir = tmp_path / "prompt-replace"
    app_dir.mkdir()
    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(ProjectConfig(name="prompt-replace", channel_id="chan_pr", repo_root=str(app_dir)))

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/threads"):
            return httpx.Response(200, json={"id": "thread_tri_1"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        return httpx.Response(200, json={"id": "msg_tri"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects, mention_use_llm=False)

    try:
        # 1. /task without browser_verify or clarify preserves None for both
        env_unset = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_tri_1",
                "token": "tok_tri_1",
                "channel_id": "chan_pr",
                "member": {"user": {"id": "user_1"}},
                "data": {"name": "task", "options": [{"name": "prompt", "value": "Build a website for prompts"}]},
            },
        )
        assert env_unset is not None
        assert env_unset.payload.browser_verify is None
        assert env_unset.payload.clarify_first is None

        # 2. /task with clarify=True and browser_verify=False forwards exact booleans
        env_explicit = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_tri_2",
                "token": "tok_tri_2",
                "channel_id": "chan_pr",
                "member": {"user": {"id": "user_1"}},
                "data": {
                    "name": "task",
                    "options": [
                        {"name": "prompt", "value": "Build CLI tool"},
                        {"name": "browser_verify", "value": False},
                        {"name": "clarify", "value": True},
                    ],
                },
            },
        )
        assert env_explicit is not None
        assert env_explicit.payload.browser_verify is False
        assert env_explicit.payload.clarify_first is True
        assert env_explicit.payload.options["clarify_first"] is True

        # 3. @mention preserves browser_verify=None and passes repo context to route_mention_intent
        from orchestrator import discord_bridge as db_mod
        from orchestrator.mention_router import RoutedIntent

        captured_kwargs: dict[str, object] = {}

        def fake_router(text: str, **kwargs: object) -> RoutedIntent:
            captured_kwargs.update(kwargs)
            return RoutedIntent(
                command="task",
                options={"prompt": text, "mode": "auto", "browser_verify": None},
                confidence=0.9,
                method="heuristic",
            )

        monkeypatch.setattr(db_mod, "route_mention_intent", fake_router)
        gw.bot_user_id = "bot_999"
        mention_env = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_tri_m",
                "channel_id": "chan_pr",
                "author": {"id": "user_1", "bot": False},
                "mentions": [{"id": "bot_999"}],
                "content": "<@bot_999> build a CLI parser for YAML",
            },
        )
        assert mention_env is not None
        assert mention_env.payload.browser_verify is None
        assert captured_kwargs.get("repo_is_greenfield") is True
        assert captured_kwargs.get("has_spec") is False

        # 4. Real mention_router integration: non-web CLI task preserves None, website prompt sets True
        monkeypatch.undo()
        cli_env = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_tri_real_cli",
                "channel_id": "chan_pr",
                "author": {"id": "user_1", "bot": False},
                "mentions": [{"id": "bot_999"}],
                "content": "<@bot_999> build a Python CLI parser for YAML",
            },
        )
        assert cli_env is not None
        assert cli_env.payload.browser_verify is None

        web_env = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_tri_real_web",
                "channel_id": "chan_pr",
                "author": {"id": "user_1", "bot": False},
                "mentions": [{"id": "bot_999"}],
                "content": "<@bot_999> I would like to make a website where users write prompts to replace apps",
            },
        )
        assert web_env is not None
        assert web_env.payload.browser_verify is True
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_clarify_defaults_and_explore_button_handlers(redis_url: str, tmp_path: Path) -> None:
    app_dir = tmp_path / "prompt-replace"
    app_dir.mkdir()
    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(ProjectConfig(name="prompt-replace", channel_id="chan_pr", repo_root=str(app_dir)))

    edits: list[dict[str, object]] = []
    patched_msgs: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if "@original" in request.url.path:
            edits.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"id": "msg_orig"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.method == "PATCH" and "/messages/" in request.url.path:
            patched_msgs.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"id": "msg_card"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        return httpx.Response(200, json={"id": "msg_1"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo-dash.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects, mention_use_llm=False)
    created_explores: list[str] = []

    try:
        # 1. Click "Build with Defaults" -> publishes clarify_build_defaults directive
        tid_def = "clarify-def-3333"
        gw.task_threads[tid_def] = "thread_def"
        gw.tracked_threads["thread_def"] = tid_def
        gw.task_projects[tid_def] = "prompt-replace"

        def_env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_cdef_1",
                "token": "tok_cdef_1",
                "type": 3,
                "channel_id": "thread_def",
                "member": {"user": {"id": "owner_1"}},
                "data": {"custom_id": f"orch_clarify_defaults:{tid_def}"},
            },
        )
        assert def_env is not None
        assert def_env.task_id == tid_def
        assert def_env.payload.command == "clarify_build_defaults"
        assert def_env.payload.raw_action == "clarify_defaults"
        assert def_env.payload.summary == "Build with Defaults"
        assert def_env.payload.project == "prompt-replace"
        assert "Starting build with stated defaults..." in str(edits[-1].get("content", ""))

        entries = await bus.read_group(
            bus.discord_inbound_stream(tid_def),
            group="coordinator",
            consumer="c1",
            block_ms=200,
        )
        assert len(entries) == 1
        assert entries[0][1].payload.command == "clarify_build_defaults"
        assert entries[0][1].payload.raw_action == "clarify_defaults"

        # 2. Click "Prototype 2 Directions" -> clears clarify_pending and runs /explore in thread
        tid_exp = "clarify-exp-4444"
        gw.task_threads[tid_exp] = "thread_exp"
        gw.tracked_threads["thread_exp"] = tid_exp
        gw.task_projects[tid_exp] = "prompt-replace"
        await bus.client.hset("discord:threads", tid_exp, "thread_exp")
        await bus.client.hset(
            f"discord:task_meta:{tid_exp}",
            mapping={
                "clarify_pending": "1",
                "original_prompt": "Website where users submit prompts replacing existing apps with voting",
                "project": "prompt-replace",
                "repo_root": str(app_dir),
            },
        )

        exp_res = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_cexp_1",
                "token": "tok_cexp_1",
                "type": 3,
                "channel_id": "thread_exp",
                "message": {"id": "msg_clarify_card"},
                "member": {"user": {"id": "owner_1"}},
                "data": {"custom_id": f"orch_clarify_explore:{tid_exp}"},
            },
        )
        assert exp_res is None
        assert await bus.client.hget(f"discord:task_meta:{tid_exp}", "clarify_pending") is None
        assert await bus.client.hget(f"discord:task_meta:{tid_exp}", "clarify_handed_off") == "explore"
        assert tid_exp not in gw.task_threads
        assert "thread_exp" not in gw.tracked_threads
        assert patched_msgs and patched_msgs[-1].get("components") == []

        explore_reply = edits[-1]
        explore_embed = explore_reply["embeds"][0]  # type: ignore[index]
        assert "Prototype Discovery" in explore_embed["title"]
        assert "prompts replacing existing apps" in json.dumps(explore_embed)
        explore_rows = explore_reply["components"]  # type: ignore[index]
        promote_cid = str(explore_rows[1]["components"][0]["custom_id"])
        assert promote_cid.startswith("orch_promote:")
        created_explores.append(promote_cid.split(":")[1])
    finally:
        mgr = DiscoveryManager(redis_url, cfg)
        for eid in created_explores:
            mgr.kill_explore(eid)
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_slash_plan_registration_and_mention_plan_routing(redis_url: str, tmp_path: Path) -> None:
    plan_cmd = next((c for c in SLASH_COMMANDS if c["name"] == "plan"), None)
    assert plan_cmd is not None
    assert "clarifying questions" in plan_cmd["description"].lower()
    assert "before writing code" in plan_cmd["description"].lower()
    opt_map = {o["name"]: o for o in plan_cmd["options"]}
    assert opt_map["goal"]["type"] == 3 and opt_map["goal"]["required"] is True
    assert opt_map["project"]["type"] == 3 and opt_map["project"]["required"] is False
    assert opt_map["auto_advance"]["type"] == 5 and opt_map["auto_advance"]["required"] is False

    app_dir = tmp_path / "prompt-replace"
    app_dir.mkdir()
    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(ProjectConfig(name="prompt-replace", channel_id="chan_pr", repo_root=str(app_dir)))

    thread_counter = 0
    edits: list[dict[str, object]] = []
    posted_bodies: list[dict[str, object]] = []
    thread_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal thread_counter
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/threads"):
            thread_counter += 1
            thread_bodies.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(
                200,
                json={"id": f"thread_plan_{thread_counter}"},
                headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
            )
        if "@original" in request.url.path:
            edits.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"id": "msg_orig"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"id": "msg_ok"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects, mention_use_llm=False)
    gw.bot_user_id = "bot_999"

    try:
        # 1. /plan slash command creates initiative thread, binds tid -> thread_id, publishes command="plan"
        env_slash = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_plan_1",
                "token": "tok_plan_1",
                "channel_id": "chan_pr",
                "member": {"user": {"id": "user_1"}},
                "data": {
                    "name": "plan",
                    "options": [
                        {"name": "goal", "value": "Build prompt directory with voting and canonical prompts"},
                        {"name": "auto_advance", "value": False},
                    ],
                },
            },
        )
        assert env_slash is not None
        assert env_slash.payload.command == "plan"
        assert env_slash.payload.options["goal"] == "Build prompt directory with voting and canonical prompts"
        assert env_slash.payload.options["auto_advance"] is False
        assert env_slash.payload.project == "prompt-replace"
        assert gw.task_threads[env_slash.task_id] == "thread_plan_1"
        assert gw.tracked_threads["thread_plan_1"] == env_slash.task_id
        assert await bus.client.hget("discord:threads", env_slash.task_id) == "thread_plan_1"
        # Initial thread message and slash-command reply clearly state drafting / no code until confirmed
        initial_thread_msgs = [
            str(b.get("content", "")) for b in posted_bodies
        ] + [
            str((b.get("message") or {}).get("content", ""))  # type: ignore[union-attr]
            for b in thread_bodies
            if isinstance(b.get("message"), dict)
        ]
        assert any(
            "Drafting Living Plan" in msg
            and "no code will be written until you confirm" in msg
            and "auto-advance: `off`" in msg
            and env_slash.task_id in msg
            for msg in initial_thread_msgs
        )
        assert any(
            "Drafting Living Plan" in str(e.get("content", ""))
            and "no code will be written until you confirm" in str(e.get("content", ""))
            and env_slash.task_id in str(e.get("content", ""))
            and "prompt-replace" in str(e.get("content", ""))
            and "<#thread_plan_1>" in str(e.get("content", ""))
            for e in edits
        )

        entries = await bus.read_group(
            bus.discord_inbound_stream(env_slash.task_id),
            group="coordinator",
            consumer="c1",
            block_ms=200,
        )
        assert len(entries) == 1
        assert entries[0][1].payload.command == "plan"

        # 2. @orchestrator plan ... mention in channel routes to command="plan" with auto_advance=True
        env_mention = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_plan_m1",
                "channel_id": "chan_pr",
                "author": {"id": "user_2", "bot": False},
                "mentions": [{"id": "bot_999"}],
                "content": "<@bot_999> plan out a SaaS analytics dashboard with billing and CSV export",
            },
        )
        assert env_mention is not None
        assert env_mention.payload.command == "plan"
        assert env_mention.payload.options["auto_advance"] is True
        assert "SaaS analytics dashboard" in env_mention.payload.options["goal"]
        assert gw.task_threads[env_mention.task_id] == "thread_plan_2"
        assert any("Routed @mention -> `/plan`" in str(b.get("content", "")) for b in posted_bodies)
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_initiative_thread_plan_revise_and_active_stage_resolution(redis_url: str, tmp_path: Path) -> None:
    app_dir = tmp_path / "prompt-replace"
    app_dir.mkdir()
    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(ProjectConfig(name="prompt-replace", channel_id="chan_pr", repo_root=str(app_dir)))

    posted_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"id": "msg_ok"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects, mention_use_llm=False)
    gw.bot_user_id = "bot_999"

    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="Build prompt directory with voting and admin panel",
        project="prompt-replace",
        repo_root=str(app_dir),
        thread_id="thread_init_99",
        owner_id="user_1",
        tasks=[
            {"task_id": "stage1-a1b2", "title": "Core API", "prompt": "Build core API", "stage": "done"},
            {"task_id": "stage2-c3d4", "title": "Voting UI", "prompt": "Build voting UI", "stage": "in_progress", "depends_on": ["stage1-a1b2"]},
            {"task_id": "stage3-e5f6", "title": "Admin Panel", "prompt": "Build admin panel", "stage": "planned", "depends_on": ["stage2-c3d4"]},
        ],
    )
    plan_id = str(plan["plan_id"])
    # Simulate bridge only initially knowing Stage 1 in memory
    gw.tracked_threads["thread_init_99"] = "stage1-a1b2"
    gw.task_threads["stage1-a1b2"] = "thread_init_99"

    try:
        # 1. @mention plan revision in thread routes to command="plan_revise" with plan_id on active Stage 2 tid
        env_mention_rev = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_rev_1",
                "channel_id": "thread_init_99",
                "author": {"id": "user_1", "bot": False},
                "mentions": [{"id": "bot_999"}],
                "content": "<@bot_999> drop stage 3 and add CSV export",
            },
        )
        assert env_mention_rev is not None
        assert env_mention_rev.task_id == "stage2-c3d4"
        assert env_mention_rev.payload.command == "plan_revise"
        assert env_mention_rev.payload.plan_id == plan_id
        assert env_mention_rev.payload.options["plan_id"] == plan_id
        assert "drop stage 3 and add CSV export" in env_mention_rev.payload.summary

        # 2. Plain thread reply with plan revision intent routes to command="plan_revise" (not code steer)
        env_reply_rev = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_rev_2",
                "channel_id": "thread_init_99",
                "author": {"id": "user_1", "bot": False},
                "mentions": [],
                "content": "revise the plan: add a follow-up task for dark mode",
            },
        )
        assert env_reply_rev is not None
        assert env_reply_rev.task_id == "stage2-c3d4"
        assert env_reply_rev.payload.command == "plan_revise"
        assert env_reply_rev.payload.plan_id == plan_id
        assert env_reply_rev.payload.options["plan_id"] == plan_id

        # 3. Normal single-task thread reply routes to active Stage 2 (not stale Stage 1) as thread_reply
        env_steer = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_steer_2",
                "channel_id": "thread_init_99",
                "author": {"id": "user_1", "bot": False},
                "mentions": [],
                "content": "make the upvote button larger",
            },
        )
        assert env_steer is not None
        assert env_steer.task_id == "stage2-c3d4"
        assert env_steer.payload.raw_action == "thread_reply"
        assert getattr(env_steer.payload, "command", None) is None
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_living_plan_embed_buttons_and_review_card_advance_label(redis_url: str, tmp_path: Path) -> None:
    posted_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={"id": f"msg_plan_{len(posted_bodies) + 1}"},
            headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
        )

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest)

    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="Build fullstack notes app",
        project="notes",
        repo_root=str(tmp_path),
        thread_id="thread_lp_1",
        tasks=[
            {"task_id": "notes-api-1111", "title": "Core API", "prompt": "Build API", "stage": "done"},
            {"task_id": "notes-ui-2222", "title": "Editor UI", "prompt": "Build UI", "stage": "in_review", "depends_on": ["notes-api-1111"]},
            {"task_id": "notes-sync-3333", "title": "Offline Sync", "prompt": "Add sync", "stage": "planned", "depends_on": ["notes-ui-2222"]},
        ],
    )
    plan_id = str(plan["plan_id"])
    gw.task_threads["notes-ui-2222"] = "thread_lp_1"
    gw.tracked_threads["thread_lp_1"] = "notes-ui-2222"

    try:
        # 1. Outbound plan_snapshot (active with planned task) -> Indigo Living Plan embed + 3 buttons
        await bus.publish(
            bus.discord_outbound_stream("notes-ui-2222"),
            TaskEventEnvelope(
                task_id="notes-ui-2222",
                track="coordinator",
                source="swarm",
                kind="status",
                actor=EventActor(type="agent", id="coordinator"),
                payload=EventPayload(
                    summary="Living Plan updated",
                    plan_id=plan_id,
                    plan_snapshot=plan,
                ),
            ),
        )
        assert await gw.pump_outbound_once("notes-ui-2222") == 1
        plan_post = posted_bodies[-1]
        embed = plan_post["embeds"][0]  # type: ignore[index]
        assert embed["title"] == "🗺️ Living Plan (1/3 stages)"
        assert embed["color"] == 0x6366F1
        assert len(embed["description"]) <= 4096
        assert "Core API" in embed["description"]
        assert "Offline Sync" in embed["description"]
        btns = plan_post["components"][0]["components"]  # type: ignore[index]
        assert [(b["label"], b["style"], b["custom_id"]) for b in btns] == [
            ("Run Next Stage", 3, f"orch_plan_advance:{plan_id}"),
            ("Revise Plan", 1, f"orch_plan_revise:{plan_id}"),
            ("Abandon Remaining", 4, f"orch_plan_abandon:{plan_id}"),
        ]

        # 2. Completed plan_snapshot -> Green embed (0x3FB950) and no buttons
        completed_plan = dict(plan)
        completed_plan["status"] = "completed"
        completed_plan["tasks"] = [dict(t, stage="done") for t in plan["tasks"]]
        comp_embed, comp_rows = gw._build_plan_embed(completed_plan)
        assert comp_embed["title"] == "🗺️ Living Plan (3/3 stages)"
        assert comp_embed["color"] == 0x3FB950
        assert comp_rows == []

        # 3. Review card (in_review) for task in a Plan with upcoming planned stages -> "Approve & Advance Plan" + Next Queued Stage
        posted_bodies.clear()
        await bus.publish(
            bus.discord_outbound_stream("notes-ui-2222"),
            TaskEventEnvelope(
                task_id="notes-ui-2222",
                track="track-main",
                source="antigravity",
                kind="verdict",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(
                    summary="Editor UI ready for review",
                    workflow_status="in_review",
                    plan_id=plan_id,
                ),
            ),
        )
        assert await gw.pump_outbound_once("notes-ui-2222") == 1
        review_post = next(b for b in posted_bodies if b.get("embeds"))
        review_embed = review_post["embeds"][0]  # type: ignore[index]
        review_btns = review_post["components"][0]["components"]  # type: ignore[index]
        assert review_btns[0] == {
            "type": 2,
            "style": 3,
            "label": "Approve & Advance Plan",
            "custom_id": "orch_approve:notes-ui-2222",
        }
        next_field = next((f for f in review_embed["fields"] if f["name"] == "Next Queued Stage"), None)
        assert next_field is not None
        assert "Offline Sync" in next_field["value"]
        assert "Offline Sync" in review_embed["footer"]["text"]
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_plan_button_and_modal_interactions(redis_url: str, tmp_path: Path) -> None:
    callbacks: list[dict[str, object]] = []
    edits: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            callbacks.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if "@original" in request.url.path:
            edits.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"id": "msg_ok"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest)

    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="Build billing portal",
        project="billing",
        repo_root=str(tmp_path),
        thread_id="thread_bill_1",
        tasks=[
            {"task_id": "bill-s1-1111", "title": "Invoice Model", "prompt": "Model", "stage": "done"},
            {"task_id": "bill-s2-2222", "title": "Stripe Webhook", "prompt": "Webhook", "stage": "planned", "depends_on": ["bill-s1-1111"]},
        ],
    )
    plan_id = str(plan["plan_id"])

    try:
        # 1. Click "Run Next Stage" -> dispatches command="plan_advance"
        env_adv = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_adv_1",
                "token": "tok_adv_1",
                "type": 3,
                "channel_id": "thread_bill_1",
                "member": {"user": {"id": "user_1"}},
                "data": {"custom_id": f"orch_plan_advance:{plan_id}"},
            },
        )
        assert env_adv is not None
        assert env_adv.payload.command == "plan_advance"
        assert env_adv.payload.options["plan_id"] == plan_id
        assert env_adv.payload.plan_id == plan_id

        # 2. Click "Revise Plan" -> opens Type 9 modal "Revise Living Plan"
        res_modal = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_rev_btn",
                "token": "tok_rev_btn",
                "type": 3,
                "channel_id": "thread_bill_1",
                "member": {"user": {"id": "user_1"}},
                "data": {"custom_id": f"orch_plan_revise:{plan_id}"},
            },
        )
        assert res_modal is None
        modal_cb = callbacks[-1]
        assert modal_cb["type"] == 9
        assert modal_cb["data"]["custom_id"] == f"orch_plan_revise_modal:{plan_id}"  # type: ignore[index]
        assert modal_cb["data"]["title"] == "Revise Living Plan"  # type: ignore[index]

        # 3. Submit modal "orch_plan_revise_modal:{plan_id}" -> dispatches command="plan_revise"
        env_rev = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_rev_sub",
                "token": "tok_rev_sub",
                "type": 5,
                "channel_id": "thread_bill_1",
                "member": {"user": {"id": "user_1"}},
                "data": {
                    "custom_id": f"orch_plan_revise_modal:{plan_id}",
                    "components": [
                        {"type": 1, "components": [{"custom_id": "input_text", "value": "Drop stage 3, add dark mode toggle"}]}
                    ],
                },
            },
        )
        assert env_rev is not None
        assert env_rev.payload.command == "plan_revise"
        assert env_rev.payload.options["plan_id"] == plan_id
        assert "Drop stage 3, add dark mode toggle" in env_rev.payload.summary

        # 4. Click "Abandon Remaining" -> dispatches command="plan_abandon_remaining"
        env_ab = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_ab_1",
                "token": "tok_ab_1",
                "type": 3,
                "channel_id": "thread_bill_1",
                "member": {"user": {"id": "user_1"}},
                "data": {"custom_id": f"orch_plan_abandon:{plan_id}"},
            },
        )
        assert env_ab is not None
        assert env_ab.payload.command == "plan_abandon_remaining"
        assert env_ab.payload.options["plan_id"] == plan_id

        entries = await bus.read_group(
            bus.discord_inbound_stream(env_adv.task_id),
            group="coordinator",
            consumer="c1",
            count=10,
            block_ms=200,
        )
        cmds = [e[1].payload.command for e in entries]
        assert cmds == ["plan_advance", "plan_revise", "plan_abandon_remaining"]
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_multi_task_thread_sync_picks_up_stage2_in_same_thread(redis_url: str, tmp_path: Path) -> None:
    posted_paths: list[str] = []
    posted_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/messages"):
            posted_paths.append(request.url.path)
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={"id": f"msg_s2_{len(posted_bodies) + 1}"},
            headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
        )

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest)

    try:
        # Initially only Stage 1 is in memory
        gw.task_threads["stage1-1111"] = "thread_shared_42"
        gw.tracked_threads["thread_shared_42"] = "stage1-1111"
        await bus.client.hset("discord:threads", "stage1-1111", "thread_shared_42")

        # Coordinator auto-advances Stage 2 and writes stage2-2222 -> SAME thread_shared_42 into Redis
        await bus.client.hset("discord:threads", "stage2-2222", "thread_shared_42")
        await bus.client.hset("discord:task_titles", "stage2-2222", "Stage 2 Voting UI")
        await bus.client.hset("discord:task_projects", "stage2-2222", "prompt-replace")

        await bus.publish(
            bus.discord_outbound_stream("stage2-2222"),
            TaskEventEnvelope(
                task_id="stage2-2222",
                track="track-main",
                source="antigravity",
                kind="status",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(summary="Stage 2 started in shared Initiative thread"),
            ),
        )

        # Without restarting or manually mutating gw.task_threads, pump_outbound_once syncs from Redis and posts into thread_shared_42!
        assert "stage2-2222" not in gw.task_threads
        posted = await gw.pump_outbound_once("stage2-2222")
        assert posted == 1
        assert gw.task_threads["stage2-2222"] == "thread_shared_42"
        assert gw.task_titles["stage2-2222"] == "Stage 2 Voting UI"
        assert posted_paths[-1] == "/api/v10/channels/thread_shared_42/messages"
        assert "Stage 2 Voting UI" in posted_bodies[-1]["embeds"][0]["title"]  # type: ignore[index]
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_discord_hardening_plan_routing_disabled_button_ascii_links_titles_and_clarify_ux(
    redis_url: str,
    tmp_path: Path,
) -> None:
    posted_bodies: list[dict[str, object]] = []
    patched_msgs: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if "@original" in request.url.path:
            return httpx.Response(200, json={"id": "msg_orig"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.method == "PATCH" and "/messages/" in request.url.path:
            patched_msgs.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"id": "msg_patched"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={"id": f"msg_h_{len(posted_bodies) + 1}"},
            headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
        )

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
        dashboard_url="https://demo.trycloudflare.com",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest)

    try:
        # 1) _select_plan_active_task_id strict priority & never falls back to unstarted `planned` stage
        assert DiscordGatewayClient._select_plan_active_task_id(
            {
                "tasks": [
                    {"task_id": "t-done", "order": 1, "stage": "done"},
                    {"task_id": "t-prog", "order": 2, "stage": "in_progress"},
                    {"task_id": "t-rev", "order": 3, "stage": "in_review"},
                    {"task_id": "t-wait", "order": 4, "stage": "waiting_for_input"},
                    {"task_id": "t-plan", "order": 5, "stage": "planned"},
                ]
            }
        ) == "t-wait"
        assert DiscordGatewayClient._select_plan_active_task_id(
            {
                "tasks": [
                    {"task_id": "t-done", "order": 1, "stage": "done"},
                    {"task_id": "t-prog", "order": 2, "stage": "in_progress"},
                    {"task_id": "t-rev", "order": 3, "stage": "in_review"},
                    {"task_id": "t-plan", "order": 4, "stage": "planned"},
                ]
            }
        ) == "t-rev"
        assert DiscordGatewayClient._select_plan_active_task_id(
            {
                "tasks": [
                    {"task_id": "t-done", "order": 1, "stage": "done"},
                    {"task_id": "t-blk", "order": 2, "stage": "blocked"},
                    {"task_id": "t-pend", "order": 3, "stage": "pending"},
                    {"task_id": "t-plan", "order": 4, "stage": "planned"},
                ]
            }
        ) == "t-pend"
        assert DiscordGatewayClient._select_plan_active_task_id(
            {
                "tasks": [
                    {"task_id": "t-done", "order": 1, "stage": "done"},
                    {"task_id": "t-blk", "order": 2, "stage": "blocked"},
                    {"task_id": "t-plan", "order": 3, "stage": "planned"},
                ]
            }
        ) == "t-blk"
        assert DiscordGatewayClient._select_plan_active_task_id(
            {
                "tasks": [
                    {"task_id": "t-done-1", "order": 1, "stage": "done"},
                    {"task_id": "t-done-2", "order": 2, "stage": "done"},
                    {"task_id": "t-plan", "order": 3, "stage": "planned"},
                ]
            }
        ) == "t-done-2"
        assert DiscordGatewayClient._select_plan_active_task_id(
            {
                "tasks": [
                    {"task_id": "t-plan-1", "order": 1, "stage": "planned"},
                    {"task_id": "t-plan-2", "order": 2, "stage": "planned"},
                ]
            }
        ) is None

        # 2) _build_plan_embed disables Run Next Stage when ready_count == 0, enables when ready > 0, and uses ASCII space links
        blocked_plan = {
            "plan_id": "plan-ui-1111",
            "project": "beacon",
            "auto_advance": True,
            "tasks": [
                {"task_id": "s1", "order": 1, "title": "Core API", "stage": "in_progress", "depends_on": []},
                {"task_id": "s2", "order": 2, "title": "Frontend", "stage": "planned", "depends_on": ["s1"]},
            ],
        }
        embed_blocked, rows_blocked = gw._build_plan_embed(blocked_plan)
        assert embed_blocked["fields"][0]["value"] == "[Mission Control ↗](https://demo.trycloudflare.com/projects/beacon)"
        assert "\u00a0" not in json.dumps(embed_blocked)
        assert rows_blocked[0]["components"][0]["label"] == "Run Next Stage"
        assert rows_blocked[0]["components"][0]["disabled"] is True

        ready_plan = {
            "plan_id": "plan-ui-1111",
            "project": "beacon",
            "auto_advance": True,
            "tasks": [
                {"task_id": "s1", "order": 1, "title": "Core API", "stage": "done", "depends_on": []},
                {"task_id": "s2", "order": 2, "title": "Frontend", "stage": "planned", "depends_on": ["s1"]},
            ],
        }
        _, rows_ready = gw._build_plan_embed(ready_plan)
        assert rows_ready[0]["components"][0]["disabled"] is False

        # 3) sync_tracked_threads_from_redis unconditionally refreshes existing task_titles AND pump_outbound_once refreshes from plan_snapshot
        gw.task_threads["stage1-9999"] = "thread_title_1"
        gw.tracked_threads["thread_title_1"] = "stage1-9999"
        gw.task_titles["stage1-9999"] = "Generic Old Title"
        await bus.client.hset("discord:threads", "stage1-9999", "thread_title_1")
        await bus.client.hset("discord:task_titles", "stage1-9999", "Decomposed Stage 1 API")
        await gw.sync_tracked_threads_from_redis()
        assert gw.task_titles["stage1-9999"] == "Decomposed Stage 1 API"

        await bus.publish(
            bus.discord_outbound_stream("stage1-9999"),
            TaskEventEnvelope(
                task_id="stage1-9999",
                track="coordinator",
                source="swarm",
                kind="status",
                actor=EventActor(type="agent", id="coordinator:planner"),
                payload=EventPayload(
                    summary="Plan updated",
                    plan_id="plan-ui-1111",
                    plan_snapshot={
                        "plan_id": "plan-ui-1111",
                        "project": "beacon",
                        "tasks": [
                            {"task_id": "stage1-9999", "order": 1, "title": "Snapshot Real Stage 1 Title", "stage": "in_progress", "depends_on": []},
                        ],
                    },
                ),
            ),
        )
        await gw.pump_outbound_once("stage1-9999")
        assert gw.task_titles["stage1-9999"] == "Snapshot Real Stage 1 Title"

        # 4) Clarify card puts <@owner_id> on the card message itself (no redundant second ping!) and tightens spacing
        posted_bodies.clear()
        clarify_tid = "clarify-ux-8888"
        gw.task_threads[clarify_tid] = "thread_cux"
        gw.tracked_threads["thread_cux"] = clarify_tid
        gw.task_owners[clarify_tid] = "owner_cux"
        gw.task_projects[clarify_tid] = "beacon"
        await bus.publish(
            bus.discord_outbound_stream(clarify_tid),
            TaskEventEnvelope(
                task_id=clarify_tid,
                track="coordinator",
                source="swarm",
                kind="question",
                actor=EventActor(type="agent", id="coordinator:clarifier"),
                payload=EventPayload(
                    summary="Clarify",
                    workflow_status="waiting_for_input",
                    clarify_plan={
                        "goal_summary": "Beacon app",
                        "questions": [
                            {"id": 1, "topic": "DB", "question": "SQLite?", "default": "SQLite"},
                            {"id": 2, "topic": "UI", "question": "Dark mode?", "default": "Yes"},
                        ],
                    },
                ),
            ),
        )
        assert await gw.pump_outbound_once(clarify_tid) == 1
        assert len(posted_bodies) == 1  # No redundant second ping message!
        assert posted_bodies[0]["content"] == "<@owner_cux>"
        assert (posted_bodies[0].get("allowed_mentions") or {}).get("users") == ["owner_cux"]  # type: ignore[union-attr]
        desc = posted_bodies[0]["embeds"][0]["description"]  # type: ignore[index]
        assert "\n\n" not in desc
        assert "\u00a0" not in json.dumps(posted_bodies[0])

        # 5) Clicking Build with Defaults clears button row on clicked message
        patched_msgs.clear()
        await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_cdef_clear",
                "token": "tok_cdef_clear",
                "type": 3,
                "channel_id": "thread_cux",
                "message": {"id": "msg_clarify_8888"},
                "member": {"user": {"id": "owner_cux"}},
                "data": {"custom_id": f"orch_clarify_defaults:{clarify_tid}"},
            },
        )
        assert patched_msgs and patched_msgs[-1].get("components") == []
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_plan_thread_reply_respects_clarify_pending_gate(redis_url: str, tmp_path: Path) -> None:
    app_dir = tmp_path / "clarify-plan-app"
    app_dir.mkdir()
    projects = ProjectRegistry(tmp_path / "projects.json")
    projects.register(ProjectConfig(name="clarify-plan-app", channel_id="chan_cp", repo_root=str(app_dir)))

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"id": "msg_ok"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=projects, mention_use_llm=False)
    gw.bot_user_id = "bot_999"

    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="Build collaborative docs with auth and exports",
        project="clarify-plan-app",
        repo_root=str(app_dir),
        thread_id="thread_clarify_plan_1",
        owner_id="user_1",
        tasks=[
            {"task_id": "plan-stage1-1111", "title": "Core API", "prompt": "Build core API", "stage": "waiting_for_input"},
            {"task_id": "plan-stage2-2222", "title": "Export UI", "prompt": "Build export UI", "stage": "planned", "depends_on": ["plan-stage1-1111"]},
        ],
    )
    plan_id = str(plan["plan_id"])
    gw.tracked_threads["thread_clarify_plan_1"] = "plan-stage1-1111"
    gw.task_threads["plan-stage1-1111"] = "thread_clarify_plan_1"

    try:
        # 1. With clarify_pending="1", a reply with revision-like words must NOT hijack into plan_revise
        await bus.client.hset("discord:task_meta:plan-stage1-1111", "clarify_pending", "1")
        env_clarify = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_clarify_ans_1",
                "channel_id": "thread_clarify_plan_1",
                "author": {"id": "user_1", "bot": False},
                "mentions": [],
                "content": "revise the plan: add a follow-up task for dark mode and change auth to magic links",
            },
        )
        assert env_clarify is not None
        assert env_clarify.task_id == "plan-stage1-1111"
        assert env_clarify.payload.raw_action == "thread_reply"
        assert getattr(env_clarify.payload, "command", None) is None
        assert env_clarify.payload.plan_id == plan_id

        # 2. Once clarify_pending is cleared, revision intent routes normally to plan_revise
        await bus.client.hdel("discord:task_meta:plan-stage1-1111", "clarify_pending")
        env_revise = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "msg_clarify_ans_2",
                "channel_id": "thread_clarify_plan_1",
                "author": {"id": "user_1", "bot": False},
                "mentions": [],
                "content": "revise the plan: add a follow-up task for dark mode and change auth to magic links",
            },
        )
        assert env_revise is not None
        assert env_revise.task_id == "plan-stage1-1111"
        assert env_revise.payload.command == "plan_revise"
        assert env_revise.payload.plan_id == plan_id
        assert env_revise.payload.options["plan_id"] == plan_id
    finally:
        await rest.close()
        await bus.close()

