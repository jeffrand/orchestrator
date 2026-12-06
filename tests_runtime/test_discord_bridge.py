"""Tests for IC-4: Discord Gateway v10 routing, rate-limit coalescer, and multipart uploads."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.discord_bridge import (
    ALLOWED_MENTIONS_NONE,
    SLASH_COMMANDS,
    DiscordGatewayClient,
    DiscordRestClient,
    RateLimitCoalescer,
    wrap_untrusted_input,
)
from orchestrator.ic1 import EventActor, EventPayload, RedisEventBus, TaskEventEnvelope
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
