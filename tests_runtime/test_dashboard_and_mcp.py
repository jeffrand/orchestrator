"""Tests for Workflow Dashboard, Antigravity Sidecar MCP App, and worktree commit_and_push."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from orchestrator.ic1 import EventActor, EventPayload, RedisEventBus, TaskEventEnvelope
from orchestrator.coordinator import HostCoordinator
from orchestrator.mcp_app import APP_URI, handle_mcp_request
from orchestrator.web_dashboard import DASHBOARD_HTML, fetch_dashboard_state
from orchestrator.worktree import WorktreeManager


@pytest.mark.asyncio
async def test_dashboard_state_and_mcp_app(redis_url: str) -> None:
    bus = RedisEventBus(redis_url)
    tid = "task_20261205_998877"
    try:
        await bus.publish(
            bus.discord_outbound_stream(tid),
            TaskEventEnvelope(
                task_id=tid,
                track="track-main",
                source="antigravity",
                kind="verdict",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(summary="All green"),
            ),
        )
    finally:
        await bus.close()

    state = fetch_dashboard_state(redis_url)
    assert any(t["task_id"] == tid and t["stage"] == "in_review" for t in state["tasks"])
    assert "Dependency DAG" in DASHBOARD_HTML

    # Per-project filtering + dependency tracking
    tid_proj = "task_20261205_776655"
    bus2 = RedisEventBus(redis_url)
    try:
        await bus2.publish(
            bus2.discord_outbound_stream(tid_proj),
            TaskEventEnvelope(
                task_id=tid_proj,
                track="track-main",
                source="antigravity",
                kind="status",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(
                    summary="Running pytest",
                    project="link-shortener",
                    parent_task_id=tid,
                    depends_on=[tid],
                    workflow_status="in_testing",
                ),
            ),
        )
    finally:
        await bus2.close()

    scoped = fetch_dashboard_state(redis_url, project_name="link-shortener")
    assert len(scoped["tasks"]) == 1
    assert scoped["tasks"][0]["task_id"] == tid_proj
    assert scoped["tasks"][0]["stage"] == "in_testing"
    assert scoped["tasks"][0]["parent_task_id"] == tid
    assert scoped["tasks"][0]["depends_on"] == [tid]

    init_resp = handle_mcp_request({"jsonrpc": "2.0", "id": 1, "method": "initialize"}, redis_url)
    assert init_resp is not None
    assert init_resp["result"]["serverInfo"]["name"] == "orchestrator-swarm-monitor"

    tools_resp = handle_mcp_request({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}, redis_url)
    assert tools_resp is not None
    tools = tools_resp["result"]["tools"]
    assert tools[0]["_meta"]["ui"]["resourceUri"] == APP_URI
    assert tools[0]["_meta"]["com.google.antigravity/ui"]["entrypoints"][0]["type"] == "aux_pane"

    res_resp = handle_mcp_request(
        {"jsonrpc": "2.0", "id": 3, "method": "resources/read", "params": {"uri": APP_URI}},
        redis_url,
    )
    assert res_resp is not None
    assert res_resp["result"]["contents"][0]["mimeType"] == "text/html;profile=mcp-app"


def test_worktree_commit_and_push_to_bare_remote(tmp_path: Path) -> None:
    bare = tmp_path / "remote.git"
    subprocess.run(["git", "init", "--bare", str(bare)], check=True, capture_output=True)

    repo = tmp_path / "local"
    subprocess.run(["git", "clone", str(bare), str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Tester"], cwd=repo, check=True, capture_output=True)
    (repo / "README.md").write_text("# Hello\n", encoding="utf-8")
    subprocess.run(["git", "add", "README.md"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "push", "-u", "origin", "HEAD"], cwd=repo, check=True, capture_output=True)

    mgr = WorktreeManager(repo)
    handle = mgr.create_worktree("task_20261205_aa11bb", "track-main")
    (handle.path / "feature.py").write_text("x = 1\n", encoding="utf-8")
    sha, pushed = mgr.commit_and_push("task_20261205_aa11bb", "track-main", "feat: add feature")
    assert sha is not None
    assert pushed is True


def test_format_step_update_includes_tool_and_response_details() -> None:
    tool_msg = HostCoordinator.format_step_update(
        {
            "step_index": 2,
            "step_type": "tool",
            "tool_name": "run_command",
            "duration_seconds": 1.2,
            "tool_info": {"parameters": {"CommandLine": "pytest -q"}, "output": "16 passed"},
        }
    )
    assert "run_command" in tool_msg
    assert "pytest -q" in tool_msg

    resp_msg = HostCoordinator.format_step_update(
        {
            "step_index": 3,
            "step_type": "agent_response",
            "duration_seconds": 2.5,
            "usage": {"thinking_tokens": 49, "output_tokens": 108},
        },
        full_text="Added endpoint and verified tests.",
    )
    assert "thinking=" not in resp_msg
    assert "out=" not in resp_msg
    assert "Added endpoint and verified tests." in resp_msg


def test_discord_sanitize_strips_tokens_and_file_urls() -> None:
    from orchestrator.discord_bridge import DiscordGatewayClient

    raw = (
        "Step `3` (1.2s) [thinking=164tok, out=1313tok]: "
        "Draft ready in [SPEC.md](file:///Users/jeff/teamwork_projects/free-pdf-editor/SPEC.md) "
        "and file:///Users/jeff/tmp/notes.txt"
    )
    cleaned = DiscordGatewayClient._sanitize_discord_text(raw)
    assert "thinking=" not in cleaned
    assert "out=" not in cleaned
    assert "file://" not in cleaned
    assert "`SPEC.md`" in cleaned
    assert "`notes.txt`" in cleaned


def test_status_embed_includes_review_pr_field(tmp_path: Path) -> None:
    from orchestrator.config import OrchestratorConfig
    from orchestrator.discord_bridge import DiscordGatewayClient, DiscordRestClient
    from orchestrator.ic1 import RedisEventBus

    cfg = OrchestratorConfig(repo_root=tmp_path, dashboard_url="https://dash.example.test")
    bus = RedisEventBus("redis://127.0.0.1:6379/0")
    rest = DiscordRestClient("tok", "app", tmp_path)
    gw = DiscordGatewayClient(cfg, bus, rest)
    embed = gw._build_status_embed(
        "task_20261206_aa11bb",
        "track-main",
        "verdict",
        "Ready for review",
        ["Draft PR opened"],
        workflow_status="in_review",
        pr_url="https://github.com/jeffrand/orchestrator/pull/42",
    )
    field_map = {f["name"]: f["value"] for f in embed["fields"]}
    assert field_map["Review PR"] == "https://github.com/jeffrand/orchestrator/pull/42"
    assert field_map["Full Steps / Responses"] == "https://dash.example.test/tasks/task_20261206_aa11bb"


def test_format_step_update_falls_back_to_thinking_when_text_empty() -> None:
    msg = HostCoordinator.format_step_update(
        {"step_index": 57, "step_type": "agent_response", "duration_seconds": 67.9},
        full_text="",
        full_thinking="Analyzing backend/manage.py test failure in api/views.py.",
    )
    assert "Analyzing backend/manage.py test failure" in msg
    empty_msg = HostCoordinator.format_step_update(
        {"step_index": 62, "step_type": "agent_response", "duration_seconds": 34.1},
        full_text="",
        full_thinking="",
    )
    assert empty_msg == ""


def test_fetch_task_transcript_reads_steps(redis_url: str) -> None:
    import json
    import redis
    from orchestrator.web_dashboard import fetch_task_transcript

    r = redis.from_url(redis_url, decode_responses=True)
    r.rpush(
        "discord:task_steps:task_20261206_t1",
        json.dumps({"step_index": 57, "step_type": "agent_response", "text": "All 12 tests passed."}),
    )
    r.hset("discord:task_projects", "task_20261206_t1", "demo")
    data = fetch_task_transcript(redis_url, "task_20261206_t1")
    assert data["project"] == "demo"
    assert len(data["steps"]) == 1
    assert data["steps"][0]["text"] == "All 12 tests passed."


def test_infer_task_name_and_semantic_task_id() -> None:
    from orchestrator.ic1 import TASK_ID_RE, generate_task_id, infer_task_name

    slug, title = infer_task_name("Please build a free PDF editor with WASM")
    assert slug == "free-pdf-editor-wasm"
    assert title == "Free PDF Editor WASM"
    tid = generate_task_id(prompt="Please build a free PDF editor with WASM")
    assert tid.startswith("free-pdf-editor-wasm-")
    assert TASK_ID_RE.match(tid)


def test_resolve_task_project_and_repo_from_thread_id(tmp_path: Path) -> None:
    from orchestrator.config import OrchestratorConfig
    from orchestrator.discord_bridge import DiscordGatewayClient, DiscordRestClient
    from orchestrator.ic1 import RedisEventBus
    from orchestrator.projects import ProjectConfig, ProjectRegistry

    other_repo = tmp_path / "prompt-instead"
    other_repo.mkdir()
    reg = ProjectRegistry(tmp_path / "projects.json")
    reg.register(ProjectConfig(name="prompt-instead", channel_id="chan-1", repo_root=str(other_repo)))

    cfg = OrchestratorConfig(repo_root=tmp_path / "orchestrator")
    gw = DiscordGatewayClient(cfg, RedisEventBus("redis://127.0.0.1:6379/0"), DiscordRestClient("t", "a", cfg.repo_root), projects=reg)
    gw.task_projects["created-project-past-goal-93b0"] = "prompt-instead"

    proj, repo = gw._resolve_task_project_and_repo("created-project-past-goal-93b0", "thread-999")
    assert proj is not None
    assert proj.name == "prompt-instead"
    assert repo == other_repo.resolve()


def test_question_outbound_posts_direct_question_text(redis_url: str, tmp_path: Path) -> None:
    import asyncio
    from orchestrator.config import OrchestratorConfig
    from orchestrator.discord_bridge import DiscordGatewayClient
    from orchestrator.ic1 import EventActor, EventPayload, RedisEventBus, TaskEventEnvelope

    class FakeRest:
        def __init__(self) -> None:
            self.posted: list[tuple[str, str]] = []

        async def post_message(self, channel_id: str, content: str, **_kwargs: object) -> dict[str, str]:
            self.posted.append((channel_id, content))
            return {"id": "msg-1"}

        async def edit_message(self, *_args: object, **_kwargs: object) -> dict[str, str]:
            return {"id": "msg-1"}

    async def _run() -> list[tuple[str, str]]:
        bus = RedisEventBus(redis_url)
        await bus.ensure_group(bus.discord_outbound_stream("q-test-1234"), "discord-bridge")
        rest = FakeRest()
        gw = DiscordGatewayClient(OrchestratorConfig(repo_root=tmp_path), bus, rest)  # type: ignore[arg-type]
        gw.task_threads["q-test-1234"] = "thread-q"
        gw.task_owners["q-test-1234"] = "12345"
        await bus.publish(
            bus.discord_outbound_stream("q-test-1234"),
            TaskEventEnvelope(
                task_id="q-test-1234",
                track="track-main",
                source="antigravity",
                kind="question",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(
                    summary="Runner exited 0",
                    question_text="Should we use SQLite or Postgres?",
                    workflow_status="waiting_for_input",
                ),
            ),
        )
        await gw.pump_outbound_once("q-test-1234")
        await bus.close()
        return rest.posted

    posted = asyncio.run(_run())
    assert any("Should we use SQLite or Postgres?" in msg for _, msg in posted)
    assert any("reply directly in this thread" in msg.lower() for _, msg in posted)


def test_mission_control_html_and_discord_action_components() -> None:
    from orchestrator.discord_bridge import DiscordGatewayClient
    from orchestrator.mcp_app import MCP_SIDECAR_HTML, build_mcp_app_html
    from orchestrator.web_dashboard import DASHBOARD_HTML, TASK_TRANSCRIPT_HTML

    assert "Mission Control" in DASHBOARD_HTML
    assert "EventSource('/api/events')" in DASHBOARD_HTML
    assert "Task Run Inspector" in TASK_TRANSCRIPT_HTML
    assert build_mcp_app_html() == MCP_SIDECAR_HTML
    assert "app_get_swarm_state" in MCP_SIDECAR_HTML

    btns = DiscordGatewayClient._build_action_components("demo-1234", "in_review")
    assert len(btns) == 1
    labels = [c["label"] for c in btns[0]["components"]]
    assert labels == ["Approve & Merge", "Steer / Revise", "Kill Hypothesis"]
    assert DiscordGatewayClient._build_action_components("demo-1234", "done") == []


def test_dead_thread_circuit_breaker_and_errors_channel(redis_url: str, tmp_path: Path) -> None:
    import asyncio
    import httpx
    from orchestrator.config import OrchestratorConfig
    from orchestrator.discord_bridge import DiscordGatewayClient
    from orchestrator.ic1 import RedisEventBus

    class FakeRest:
        def __init__(self) -> None:
            self.posted: list[tuple[str, str]] = []

        async def post_message(self, channel_id: str, content: str, **_kwargs: object) -> dict[str, str]:
            self.posted.append((channel_id, content))
            return {"id": "err-1"}

    async def _run() -> tuple[bool, bool, list[tuple[str, str]]]:
        bus = RedisEventBus(redis_url)
        await bus.client.flushdb()
        await bus.client.hset("discord:threads", "dead-task-0001", "thread-dead")
        await bus.client.sadd("discord:active_tasks", "dead-task-0001")
        rest = FakeRest()
        gw = DiscordGatewayClient(OrchestratorConfig(repo_root=tmp_path), bus, rest)  # type: ignore[arg-type]
        gw.errors_channel_id = "errors-chan-1"
        gw.task_threads["dead-task-0001"] = "thread-dead"
        gw.tracked_threads["thread-dead"] = "dead-task-0001"

        req = httpx.Request("POST", "https://discord.com/api/v10/channels/thread-dead/messages")
        resp = httpx.Response(403, request=req)

        async def _always_403(_tid: str) -> int:
            raise httpx.HTTPStatusError("403 Forbidden", request=req, response=resp)

        gw.pump_outbound_once = _always_403  # type: ignore[method-assign]
        stop = asyncio.Event()
        task = asyncio.create_task(gw.run_outbound_pump(stop))
        for _ in range(30):
            if "dead-task-0001" not in gw.task_threads:
                break
            await asyncio.sleep(0.1)
        stop.set()
        await task
        still_in_redis = await bus.client.hexists("discord:threads", "dead-task-0001")
        await bus.close()
        return ("dead-task-0001" in gw.task_threads), bool(still_in_redis), rest.posted

    in_mem, in_redis, posted = asyncio.run(_run())
    assert in_mem is False
    assert in_redis is False
    assert any(ch == "errors-chan-1" and "Stopped polling `dead-task-0001`" in msg for ch, msg in posted)


def test_setup_project_repo_connects_local_and_origin(tmp_path: Path) -> None:
    from orchestrator.discord_bridge import DiscordGatewayClient

    bare = tmp_path / "remote.git"
    subprocess.run(["git", "init", "--bare", str(bare)], check=True, capture_output=True)

    local = tmp_path / "myproj"
    subprocess.run(["git", "clone", str(bare), str(local)], check=True, capture_output=True)
    path, note = DiscordGatewayClient._setup_project_repo("myproj", str(local))
    assert path == local.resolve()
    assert "origin" in note
