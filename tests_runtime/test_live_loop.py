"""End-to-end test for the live Discord -> HostCoordinator -> Outbound Pump loop."""

from __future__ import annotations

import asyncio
from pathlib import Path

import httpx
import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.coordinator import HostCoordinator
from orchestrator.discord_bridge import DiscordGatewayClient, DiscordRestClient
from orchestrator.ic1 import RedisEventBus
from orchestrator.projects import ProjectConfig, ProjectRegistry


@pytest.mark.asyncio
async def test_live_discord_to_coordinator_outbound_loop(
    redis_url: str,
    temp_git_repo: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: False))
    monkeypatch.setattr(HostCoordinator, "gemini_cli_available", staticmethod(lambda: None))
    posted_messages: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/threads"):
            return httpx.Response(200, json={"id": "thread_999"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/messages"):
            posted_messages.append((request.url.path, request.content.decode("utf-8", errors="ignore")))
        return httpx.Response(200, json={"id": "msg_1"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    reg = ProjectRegistry(tmp_path / "projects.json")
    reg.register(ProjectConfig(name="orchestrator", channel_id="chan_1", repo_root=str(temp_git_repo), channel_type="text"))

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url, discord_bot_token="fake", discord_application_id="app_1")
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    rest = DiscordRestClient("fake", "app_1", temp_git_repo, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=reg, on_inbound=coord.handle_inbound_event)

    try:
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_live",
                "token": "tok_live",
                "channel_id": "chan_1",
                "member": {"user": {"id": "user_7"}},
                "data": {"name": "task", "options": [{"name": "prompt", "value": "Build healthcheck"}]},
            },
        )
        assert env is not None
        assert gw.task_threads[env.task_id] == "thread_999"

        # Allow async coordinator task to publish outbound updates, then pump them
        await asyncio.sleep(0.4)
        posted = await gw.pump_outbound_once(env.task_id)
        assert posted >= 1
        assert any(path.endswith("/channels/thread_999/messages") for path, _ in posted_messages)
    finally:
        await rest.close()
        await bus.close()
