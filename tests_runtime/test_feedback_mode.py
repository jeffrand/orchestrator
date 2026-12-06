"""Tests for #feedback channel clarify-first flow and Direct LLM questions + inline thread replies."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.coordinator import FEEDBACK_CLARIFY_PROMPT_NOTE, HostCoordinator
from orchestrator.discord_bridge import DiscordGatewayClient, DiscordRestClient
from orchestrator.ic1 import RedisEventBus
from orchestrator.projects import ProjectConfig, ProjectRegistry


def test_output_asks_question_handles_markdown_and_quotes() -> None:
    assert HostCoordinator._output_asks_question("Should I proceed?")
    assert HostCoordinator._output_asks_question("Should I proceed?**  \n")
    assert HostCoordinator._output_asks_question('Should I proceed?"')
    assert not HostCoordinator._output_asks_question("Implemented the change.")


def test_project_registry_feedback_mode_backwards_compat(tmp_path: Path) -> None:
    reg_file = tmp_path / "projects.json"
    reg_file.write_text(
        json.dumps(
            {
                "projects": [
                    {
                        "name": "legacy",
                        "channel_id": "111",
                        "repo_root": str(tmp_path / "legacy"),
                        "channel_type": "text",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    reg = ProjectRegistry(reg_file)
    legacy = reg.get_by_channel("111")
    assert legacy is not None
    assert legacy.feedback_mode is False

    reg.register(
        ProjectConfig(
            name="feedback",
            channel_id="222",
            repo_root=str(tmp_path / "orch"),
            channel_type="text",
            feedback_mode=True,
        )
    )
    reloaded = ProjectRegistry(reg_file)
    fb = reloaded.get_by_channel("222")
    assert fb is not None
    assert fb.feedback_mode is True


@pytest.mark.asyncio
async def test_plain_message_in_feedback_channel_starts_feedback_thread_and_ignores_other_channels(
    redis_url: str,
    tmp_path: Path,
) -> None:
    requests_seen: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests_seen.append((request.method, request.url.path))
        if request.url.path.endswith("/threads"):
            return httpx.Response(
                200,
                json={"id": "thread_fb_1"},
                headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
            )
        return httpx.Response(
            200,
            json={"id": "msg_1", "name": "general", "type": 0},
            headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
        )

    cfg = OrchestratorConfig(repo_root=tmp_path, discord_bot_token="fake", discord_application_id="app_1")
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=ProjectRegistry(tmp_path / "projects.json"))

    try:
        await gw.handle_dispatch(
            "GUILD_CREATE",
            {
                "channels": [
                    {"id": "chan_fb", "name": "feedback", "type": 0},
                    {"id": "chan_gen", "name": "general", "type": 0},
                ]
            },
        )

        # Plain message in #general is ignored
        ignored = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "m_gen",
                "channel_id": "chan_gen",
                "author": {"id": "user_1", "bot": False},
                "content": "hello world",
            },
        )
        assert ignored is None

        # Plain message in #feedback spawns a thread attached to the message and sets feedback_mode=True
        env = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "m_fb_1",
                "channel_id": "chan_fb",
                "author": {"id": "user_42", "bot": False},
                "content": "Please make status cards shorter",
            },
        )
        assert env is not None
        assert env.payload.model_extra["command"] == "feedback"
        assert env.payload.model_extra["feedback_mode"] is True
        assert gw.task_threads[env.task_id] == "thread_fb_1"
        assert gw.tracked_threads["thread_fb_1"] == env.task_id
        assert gw.task_owners[env.task_id] == "user_42"
        assert any(path.endswith("/channels/chan_fb/messages/m_fb_1/threads") for _, path in requests_seen)
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_slash_steer_in_feedback_channel_sets_feedback_mode(redis_url: str, tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/threads"):
            return httpx.Response(
                200,
                json={"id": "thread_steer_fb"},
                headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
            )
        return httpx.Response(200, json={"id": "ok"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        discord_bot_token="fake",
        discord_application_id="app_1",
        feedback_channel_id="chan_fb_env",
    )
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=ProjectRegistry(tmp_path / "projects.json"))

    try:
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_fb",
                "token": "tok_fb",
                "channel_id": "chan_fb_env",
                "member": {"user": {"id": "user_9"}},
                "data": {"name": "steer", "options": [{"name": "message", "value": "Add dark mode toggle"}]},
            },
        )
        assert env is not None
        assert env.payload.model_extra["feedback_mode"] is True
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_feedback_clarify_first_turn_then_inline_reply_implements(
    redis_url: str,
    temp_git_repo: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    posted_bodies: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/threads"):
            return httpx.Response(
                200,
                json={"id": "thread_e2e_fb"},
                headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
            )
        if request.url.path.endswith("/messages"):
            posted_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"id": "msg_fb"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    calls: list[dict[str, Any]] = []
    draft_pr_calls: list[str] = []

    async def fake_run_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        calls.append({"prompt": prompt, "resume_session_id": resume_session_id})
        sid = resume_session_id or "sess_fb_1"
        await self.bus.client.hset("discord:task_sessions", task_id, sid)
        if resume_session_id is None:
            return (
                0,
                "**Understanding:** You want clarify-first replies.\n**Proposed Solution:** Add feedback_mode.\n\nShould I proceed?",
                sid,
            )
        return (0, "Implemented feedback_mode and added tests.", sid)

    async def fake_draft_pr(self: HostCoordinator, _wt_mgr: Any, tid: str, *_args: Any, **_kwargs: Any) -> dict[str, str]:
        draft_pr_calls.append(tid)
        return {"url": f"https://github.com/example/repo/pull/1"}

    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/usr/local/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_run_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _repo, _wt: None)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    reg = ProjectRegistry(tmp_path / "projects.json")
    reg.register(
        ProjectConfig(
            name="feedback",
            channel_id="chan_fb",
            repo_root=str(temp_git_repo),
            channel_type="text",
            feedback_mode=True,
        )
    )
    cfg = OrchestratorConfig(
        repo_root=temp_git_repo,
        redis_url=redis_url,
        discord_bot_token="fake",
        discord_application_id="app_1",
    )
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    rest = DiscordRestClient("fake", "app_1", temp_git_repo, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=reg, on_inbound=coord.handle_inbound_event)

    try:
        # Turn 1: user posts plain feedback in #feedback
        env1 = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "m_1",
                "channel_id": "chan_fb",
                "author": {"id": "owner_42", "bot": False},
                "content": "Always confirm understanding before editing",
            },
        )
        assert env1 is not None
        for _ in range(30):
            if await bus.client.xlen(bus.discord_outbound_stream(env1.task_id)) >= 2:
                break
            await asyncio.sleep(0.1)

        assert len(calls) == 1
        assert calls[0]["resume_session_id"] is None
        assert FEEDBACK_CLARIFY_PROMPT_NOTE.strip() in calls[0]["prompt"]
        assert draft_pr_calls == []  # No Draft PR opened on turn 1

        posted = await gw.pump_outbound_once(env1.task_id)
        assert posted >= 1
        assert any(
            "<@owner_42>" in str(b.get("content", ""))
            and "Question for you" in str(b.get("content", ""))
            and "Should I proceed?" in str(b.get("content", ""))
            and "reply directly in this thread" in str(b.get("content", "")).lower()
            for b in posted_bodies
        )

        # Turn 2: user replies inline in the thread -> resumes session & implements
        env2 = await gw.handle_dispatch(
            "MESSAGE_CREATE",
            {
                "id": "m_2",
                "channel_id": "thread_e2e_fb",
                "author": {"id": "owner_42", "bot": False},
                "content": "Correct, proceed",
            },
        )
        assert env2 is not None
        for _ in range(30):
            if draft_pr_calls:
                break
            await asyncio.sleep(0.1)

        assert len(calls) == 2
        assert calls[1]["resume_session_id"] == "sess_fb_1"
        assert FEEDBACK_CLARIFY_PROMPT_NOTE.strip() not in calls[1]["prompt"]
        assert draft_pr_calls == [env1.task_id]  # Draft PR opened after implementation
    finally:
        await rest.close()
        await bus.close()
