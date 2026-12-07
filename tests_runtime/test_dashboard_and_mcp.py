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
    assert field_map["Review PR"].replace("\u00a0", " ") == "[Open PR ↗](https://github.com/jeffrand/orchestrator/pull/42)"
    assert field_map["Full Steps / Responses"].replace("\u00a0", " ") == "[Transcript ↗](https://dash.example.test/tasks/task_20261206_aa11bb)"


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
    assert labels == ["Approve & Merge", "Steer / Revise", "Discard"]
    exp_btns = DiscordGatewayClient._build_action_components("demo-1234", "in_review", is_experiment=True)
    assert [c["label"] for c in exp_btns[0]["components"]] == ["Approve & Merge", "Steer / Revise", "Kill Hypothesis"]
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


def test_dashboard_preview_proxy_api_html_rewrite_and_ui_buttons(redis_url: str, tmp_path: Path) -> None:
    import json
    import threading
    import httpx
    import redis as sync_redis
    from orchestrator.preview import PreviewManager
    from orchestrator.projects import ProjectConfig, ProjectRegistry
    from orchestrator.web_dashboard import (
        DASHBOARD_HTML,
        TASK_TRANSCRIPT_HTML,
        _QuietThreadingHTTPServer,
        make_handler,
    )

    assert "Live Preview ↗" in DASHBOARD_HTML
    assert "Live Preview ↗" in TASK_TRANSCRIPT_HTML

    r = sync_redis.from_url(redis_url, decode_responses=True)
    r.flushdb()

    app_dir = tmp_path / "chirp-demo"
    app_dir.mkdir()
    (app_dir / "app.py").write_text(
        '''import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path, _, query = self.path.partition("?")
        if path == "/":
            body = b"<!doctype html><html><head><title>Chirp</title></head><body><h1>Chirp</h1></body></html>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif path == "/redirect-me":
            self.send_response(302)
            self.send_header("Location", "/after-login")
            self.send_header("Content-Length", "0")
            self.end_headers()
        elif path == "/static/app.js":
            body = b"console.log('chirp-static');"
            self.send_response(200)
            self.send_header("Content-Type", "application/javascript")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif path == "/api/echo":
            body = json.dumps({"method": "GET", "query": query}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        else:
            self.send_error(404)

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or "0")
        raw = self.rfile.read(length) if length else b""
        payload = json.loads(raw.decode() or "{}")
        path, _, query = self.path.partition("?")
        body = json.dumps({"method": "POST", "path": path, "query": query, "echo": payload}).encode()
        self.send_response(201)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        return

port = int(os.environ.get("PORT", "0"))
ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()
''',
        encoding="utf-8",
    )

    reg = ProjectRegistry(tmp_path / "projects.json")
    reg.register(ProjectConfig(name="chirp-demo", channel_id="chan-chirp", repo_root=str(app_dir)))
    mgr = PreviewManager(redis_url)

    server = _QuietThreadingHTTPServer(("127.0.0.1", 0), make_handler(redis_url, registry=reg, preview_manager=mgr))
    dash_port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{dash_port}"

    try:
        with httpx.Client(follow_redirects=False, timeout=10.0) as client:
            # 1. Redirect /preview/<target_id> -> /preview/<target_id>/
            redir_slash = client.get(f"{base}/preview/chirp-demo")
            assert redir_slash.status_code == 307
            assert redir_slash.headers["location"] == "/preview/chirp-demo/"

            # 2. Auto-start + HTML rewrite on GET /preview/<target_id>/
            html_resp = client.get(f"{base}/preview/chirp-demo/")
            assert html_resp.status_code == 200
            assert '<base href="/preview/chirp-demo/">' in html_resp.text
            assert 'data-preview-shim="1"' in html_resp.text
            assert "window.fetch" in html_resp.text

            # 3. GET /api/previews lists running preview
            list_resp = client.get(f"{base}/api/previews")
            assert list_resp.status_code == 200
            previews = list_resp.json()["previews"]
            assert any(p["target_id"] == "chirp-demo" and p["status"] == "running" for p in previews)

            # 4. POST proxied through /preview/<target_id>/api/items with query string
            post_resp = client.post(
                f"{base}/preview/chirp-demo/api/items?tag=v1",
                json={"text": "hello world"},
            )
            assert post_resp.status_code == 201
            assert post_resp.json() == {
                "method": "POST",
                "path": "/api/items",
                "query": "tag=v1",
                "echo": {"text": "hello world"},
            }

            # 5. Location header rewrite on upstream redirect
            loc_resp = client.get(f"{base}/preview/chirp-demo/redirect-me")
            assert loc_resp.status_code == 302
            assert loc_resp.headers["location"] == "/preview/chirp-demo/after-login"

            # 6. Referer-based fallback for /static/... and non-MC /api/...
            ref_headers = {"Referer": f"{base}/preview/chirp-demo/"}
            static_resp = client.get(f"{base}/static/app.js", headers=ref_headers)
            assert static_resp.status_code == 200
            assert "chirp-static" in static_resp.text

            api_ref_resp = client.post(
                f"{base}/api/chirps",
                json={"msg": "via-referer"},
                headers=ref_headers,
            )
            assert api_ref_resp.status_code == 201
            assert api_ref_resp.json()["echo"] == {"msg": "via-referer"}

            # Mission Control's own /api/tasks is NOT hijacked by Referer
            mc_resp = client.get(f"{base}/api/tasks", headers=ref_headers)
            assert mc_resp.status_code == 200
            assert "tasks" in mc_resp.json()

            # 7. Explicit stop + start API endpoints
            stop_resp = client.post(f"{base}/api/previews/chirp-demo/stop")
            assert stop_resp.status_code == 200
            assert stop_resp.json()["ok"] is True

            start_resp = client.post(f"{base}/api/previews/chirp-demo/start")
            assert start_resp.status_code == 200
            start_data = start_resp.json()
            assert start_data["ok"] is True
            assert start_data["preview"]["target_id"] == "chirp-demo"
            assert start_data["preview"]["status"] == "running"
    finally:
        mgr.stop_preview("chirp-demo")
        server.shutdown()
        server.server_close()


def test_dashboard_explores_and_ops_api_endpoints(redis_url: str, tmp_path: Path) -> None:
    import threading
    import httpx
    import redis as sync_redis
    from orchestrator.discovery import DiscoveryManager
    from orchestrator.preview import PreviewManager
    from orchestrator.projects import ProjectConfig, ProjectRegistry
    from orchestrator.web_dashboard import _QuietThreadingHTTPServer, make_handler

    r = sync_redis.from_url(redis_url, decode_responses=True)
    r.flushdb()

    repo = tmp_path / "ops-demo"
    repo.mkdir()
    reg = ProjectRegistry(tmp_path / "projects.json")
    reg.register(ProjectConfig(name="ops-demo", channel_id="chan-ops", repo_root=str(repo)))
    mgr = PreviewManager(redis_url)
    disc = DiscoveryManager(redis_url)

    session = disc.create_and_build_prototypes(
        "Build a sleek billing settings workspace",
        project="ops-demo",
        repo_root=repo,
        channel_id="chan-ops",
        user_id="user-1",
        use_llm=False,
    )
    explore_id = session["explore_id"]

    server = _QuietThreadingHTTPServer(("127.0.0.1", 0), make_handler(redis_url, registry=reg, preview_manager=mgr))
    dash_port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{dash_port}"

    try:
        with httpx.Client(timeout=10.0) as client:
            # 1. GET /api/explores returns active explore session (even with preview Referer header)
            ref_headers = {"Referer": f"{base}/preview/ops-demo/"}
            exp_resp = client.get(f"{base}/api/explores", headers=ref_headers)
            assert exp_resp.status_code == 200
            explores = exp_resp.json()["explores"]
            assert any(e["explore_id"] == explore_id and "a" in e["options"] and "b" in e["options"] for e in explores)

            # 2. POST /api/ops/report-error records incident and triggers heal on first occurrence
            first = client.post(
                f"{base}/api/ops/report-error",
                json={
                    "project": "ops-demo",
                    "error": "500 Internal Server Error at 2026-12-06T12:00:01Z req=11111111-1111-1111-1111-111111111111",
                    "source": "preview_probe",
                    "url": "https://dash.example.test/preview/ops-demo/checkout",
                },
            )
            assert first.status_code == 200
            first_data = first.json()
            assert first_data["ok"] is True
            assert first_data["should_trigger_heal"] is True
            assert first_data["incident"]["occurrences"] == 1
            inc_id = first_data["incident"]["incident_id"]

            # 3. Second report with volatile timestamp/UUID changes deduplicates within cooldown
            second = client.post(
                f"{base}/api/ops/report-error",
                json={
                    "project": "ops-demo",
                    "error": "500 Internal Server Error at 2026-12-06T12:00:45Z req=22222222-2222-2222-2222-222222222222",
                    "source": "preview_probe",
                },
            )
            assert second.status_code == 200
            second_data = second.json()
            assert second_data["ok"] is True
            assert second_data["should_trigger_heal"] is False
            assert second_data["incident"]["incident_id"] == inc_id
            assert second_data["incident"]["occurrences"] == 2

            # 4. Bad request validation
            bad = client.post(f"{base}/api/ops/report-error", json={"project": "ops-demo"})
            assert bad.status_code == 400
            assert bad.json()["ok"] is False

            # 5. GET /api/ops/incidents lists deduplicated incident
            inc_resp = client.get(f"{base}/api/ops/incidents", headers=ref_headers)
            assert inc_resp.status_code == 200
            incidents = inc_resp.json()["incidents"]
            assert any(i["incident_id"] == inc_id and i["occurrences"] == 2 for i in incidents)
    finally:
        disc.kill_explore(explore_id)
        server.shutdown()
        server.server_close()


def test_dashboard_eval_screenshots_and_security(redis_url: str, tmp_path: Path) -> None:
    import threading
    import httpx
    from orchestrator.preview import PreviewManager
    from orchestrator.projects import ProjectConfig, ProjectRegistry
    from orchestrator.web_dashboard import _QuietThreadingHTTPServer, make_handler

    repo = tmp_path / "eval-proj"
    tid = "task_20261206_aa22bb"
    eval_dir = repo / ".artifacts" / "evals" / tid
    eval_dir.mkdir(parents=True)
    png_bytes = b"\x89PNG\r\n\x1a\nfake-track-a"
    (eval_dir / "track-a_preview.png").write_bytes(png_bytes)

    secret = tmp_path / "secret.txt"
    secret.write_text("top-secret", encoding="utf-8")
    (eval_dir / "symlink_escape.png").symlink_to(secret)

    reg = ProjectRegistry(tmp_path / "projects.json")
    reg.register(ProjectConfig(name="eval-proj", channel_id="chan-eval", repo_root=str(repo)))
    mgr = PreviewManager(redis_url)

    server = _QuietThreadingHTTPServer(("127.0.0.1", 0), make_handler(redis_url, registry=reg, preview_manager=mgr))
    dash_port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{dash_port}"

    try:
        with httpx.Client(timeout=10.0) as client:
            ok_resp = client.get(f"{base}/api/eval-screenshots/{tid}/track-a_preview.png")
            assert ok_resp.status_code == 200
            assert ok_resp.headers["content-type"].startswith("image/png")
            assert ok_resp.content == png_bytes

            missing = client.get(f"{base}/api/eval-screenshots/{tid}/does-not-exist.png")
            assert missing.status_code == 404

            traversal = client.get(f"{base}/api/eval-screenshots/{tid}/..%2F..%2Fsecret.txt")
            assert traversal.status_code == 404

            bad_tid = client.get(f"{base}/api/eval-screenshots/not_valid_tid!/track-a_preview.png")
            assert bad_tid.status_code == 404

            symlink_resp = client.get(f"{base}/api/eval-screenshots/{tid}/symlink_escape.png")
            assert symlink_resp.status_code == 404
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.asyncio
async def test_dashboard_enriched_tasks_and_ui_proof_contracts(redis_url: str, tmp_path: Path) -> None:
    import json
    import threading
    import httpx
    import redis as sync_redis
    from orchestrator.preview import PREVIEWS_REDIS_KEY, PreviewManager
    from orchestrator.projects import ProjectConfig, ProjectRegistry
    from orchestrator.web_dashboard import (
        DASHBOARD_HTML,
        TASK_TRANSCRIPT_HTML,
        _QuietThreadingHTTPServer,
        make_handler,
    )

    r = sync_redis.from_url(redis_url, decode_responses=True)
    r.flushdb()

    tid_rich = "task_20261206_cc33dd"
    tid_plain = "task_20261206_ee44ff"

    ux_audit = {
        "passed": True,
        "overall_score": 9.0,
        "visual_polish": 9,
        "layout_contrast": 9,
        "spec_match": 9,
        "personas": [
            {"persona": "First-Time Mobile User", "status": "PASS", "finding": "Clear mobile layout"},
            {"persona": "Power User", "status": "PASS", "finding": "Fast keyboard controls"},
            {"persona": "Accessibility & Design Critic", "status": "WARN", "finding": "Check muted label contrast"},
        ],
        "defects": [],
        "repair_instructions": "",
        "mode": "vlm",
        "http_status": 200,
        "latency_ms": 42,
    }
    repair_history = [
        {"attempt": 1, "trigger": "pytest", "outcome": "failed", "summary": "1 failing assertion"},
        {"attempt": 2, "trigger": "pytest", "outcome": "passed", "summary": "All 12 tests passed"},
    ]
    decision_brief = {
        "decision": "SHIP track-b",
        "winner_track": "track-b",
        "loser_tracks": ["track-a"],
        "verdict_rationale": "Track B passed mobile UX audit with stronger contrast.",
        "rubric": [
            {
                "track": "track-a",
                "runner": "claude",
                "correctness": 8.5,
                "ux_polish": 7.0,
                "simplicity": 9.0,
                "total": 24.5,
                "tests_passed": True,
                "diff_lines": 45,
                "duration_sec": 12.1,
                "selected": False,
            },
            {
                "track": "track-b",
                "runner": "agy",
                "correctness": 9.5,
                "ux_polish": 9.2,
                "simplicity": 8.8,
                "total": 27.5,
                "tests_passed": True,
                "diff_lines": 62,
                "duration_sec": 14.4,
                "selected": True,
            },
        ],
        "risks_for_human": ["Verify OAuth redirect URL in staging."],
        "screenshots": {
            "track-a": f".artifacts/evals/{tid_rich}/track-a_preview.png",
            "track-b": f".artifacts/evals/{tid_rich}/track-b_preview.png",
        },
        "rule_learned": "Always include viewport meta and responsive touch targets.",
    }
    applied_learnings = [
        {"id": "lrn-1", "task_id": "prev-1234", "decision": "SHIP", "rule": "Prefer mobile-first grids", "source": "eval", "tags": ["ui"]}
    ]
    changelog = {
        "task_id": tid_rich,
        "title": "Checkout Polish",
        "headline": "Shipped responsive checkout with mobile UX verification",
        "bullets": ["Added responsive grid", "Auto-repaired validation test", "Verified desktop + mobile views"],
        "diff_stat": "3 files changed, 62 insertions(+)",
    }

    bus = RedisEventBus(redis_url)
    try:
        await bus.publish(
            bus.discord_outbound_stream(tid_rich),
            TaskEventEnvelope(
                task_id=tid_rich,
                track="track-b",
                source="antigravity",
                kind="verdict",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(
                    summary="Ready for review",
                    project="demo-app",
                    workflow_status="in_review",
                    ux_audit=ux_audit,
                    repair_history=repair_history,
                    decision_brief=decision_brief,
                    applied_learnings=applied_learnings,
                    changelog=changelog,
                ),
            ),
        )
        await bus.publish(
            bus.discord_outbound_stream(tid_plain),
            TaskEventEnvelope(
                task_id=tid_plain,
                track="track-main",
                source="antigravity",
                kind="status",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(summary="Working", project="demo-app", workflow_status="in_progress"),
            ),
        )
    finally:
        await bus.close()

    r.hset(
        PREVIEWS_REDIS_KEY,
        tid_rich,
        json.dumps({"target_id": tid_rich, "task_id": tid_rich, "project": "demo-app", "status": "running", "port": 18080}),
    )

    reg = ProjectRegistry(tmp_path / "projects.json")
    mgr = PreviewManager(redis_url)
    server = _QuietThreadingHTTPServer(("127.0.0.1", 0), make_handler(redis_url, registry=reg, preview_manager=mgr))
    dash_port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{dash_port}"

    try:
        with httpx.Client(timeout=10.0) as client:
            tasks_resp = client.get(f"{base}/api/tasks")
            assert tasks_resp.status_code == 200
            tasks_by_id = {t["task_id"]: t for t in tasks_resp.json()["tasks"]}

            rich = tasks_by_id[tid_rich]
            assert rich["ux_audit"] == ux_audit
            assert rich["repair_history"] == repair_history
            assert rich["decision_brief"] == decision_brief
            assert rich["applied_learnings"] == applied_learnings
            assert rich["changelog"] == changelog
            assert rich["has_preview"] is True

            plain = tasks_by_id[tid_plain]
            assert plain["ux_audit"] is None
            assert plain["repair_history"] == []
            assert plain["decision_brief"] is None
            assert plain["applied_learnings"] == []
            assert plain["changelog"] is None
            assert plain["has_preview"] is False

            tr_resp = client.get(f"{base}/api/tasks/{tid_rich}/transcript")
            assert tr_resp.status_code == 200
            tr = tr_resp.json()
            assert tr["ux_audit"] == ux_audit
            assert tr["decision_brief"] == decision_brief
            assert tr["repair_history"] == repair_history
            assert tr["applied_learnings"] == applied_learnings
            assert tr["changelog"] == changelog
            assert tr["has_preview"] is True
    finally:
        server.shutdown()
        server.server_close()

    # Verify Mission Control UI contracts
    assert "defaultInspectorTab" in DASHBOARD_HTML
    assert "/api/eval-screenshots/" in DASHBOARD_HTML
    assert "Rubric Matrix" in DASHBOARD_HTML
    assert "Risks for Human" in DASHBOARD_HTML
    assert "Multi-Viewport UX &amp; Persona Audit" in DASHBOARD_HTML
    assert "Self-Heal Attempt Timeline" in DASHBOARD_HTML
    assert "Applied Learned Rules" in DASHBOARD_HTML
    assert "Visual Changelog" in DASHBOARD_HTML
    assert "Explores / Ops" in DASHBOARD_HTML
    assert "Option A ↗" in DASHBOARD_HTML
    assert "Option B ↗" in DASHBOARD_HTML
    assert "/api/explores" in DASHBOARD_HTML
    assert "/api/ops/incidents" in DASHBOARD_HTML
    # Verify setFilter in TASK_TRANSCRIPT_HTML only toggles .filter-btn (never clearing #preview-link)
    assert "querySelectorAll('.filter-btn')" in TASK_TRANSCRIPT_HTML
    assert "querySelectorAll('.btn')" not in TASK_TRANSCRIPT_HTML


def _raw_http_request(port: int, raw: bytes) -> tuple[int, str]:
    import socket

    with socket.create_connection(("127.0.0.1", port), timeout=5.0) as sock:
        sock.sendall(raw)
        chunks: list[bytes] = []
        while True:
            data = sock.recv(4096)
            if not data:
                break
            chunks.append(data)
            if b"\r\n\r\n" in b"".join(chunks):
                break
    text = b"".join(chunks).decode("latin1", errors="replace")
    status_line = text.splitlines()[0] if text else ""
    parts = status_line.split()
    code = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 0
    return code, text


def test_dashboard_security_content_length_redirect_cooldown_and_header_stripping(
    redis_url: str, tmp_path: Path
) -> None:
    import json
    import threading
    import httpx
    import redis as sync_redis
    from orchestrator.ops_healer import COOLDOWN_KEY_PREFIX, OpsHealer
    from orchestrator.preview import PreviewManager
    from orchestrator.projects import ProjectConfig, ProjectRegistry
    from orchestrator.web_dashboard import _QuietThreadingHTTPServer, make_handler

    r = sync_redis.from_url(redis_url, decode_responses=True)
    r.flushdb()

    app_dir = tmp_path / "header-demo"
    app_dir.mkdir()
    (app_dir / "app.py").write_text(
        '''import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        hdrs = {k.lower(): v for k, v in self.headers.items()}
        body = json.dumps({"headers": hdrs}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.do_GET()

    def log_message(self, format, *args):
        return

port = int(os.environ.get("PORT", "0"))
ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()
''',
        encoding="utf-8",
    )

    reg = ProjectRegistry(tmp_path / "projects.json")
    reg.register(ProjectConfig(name="header-demo", channel_id="chan-hdr", repo_root=str(app_dir)))
    mgr = PreviewManager(redis_url)
    server = _QuietThreadingHTTPServer(("127.0.0.1", 0), make_handler(redis_url, registry=reg, preview_manager=mgr))
    dash_port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{dash_port}"

    try:
        # 1. Invalid / negative / oversized Content-Length on /api/ops/report-error
        code_bad, _ = _raw_http_request(
            dash_port,
            b"POST /api/ops/report-error HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: notanint\r\nConnection: close\r\n\r\n",
        )
        assert code_bad == 400

        code_neg, _ = _raw_http_request(
            dash_port,
            b"POST /api/ops/report-error HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: -5\r\nConnection: close\r\n\r\n",
        )
        assert code_neg == 400

        oversize = 5 * 1024 * 1024 + 1
        code_big, _ = _raw_http_request(
            dash_port,
            f"POST /api/ops/report-error HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {oversize}\r\nConnection: close\r\n\r\n".encode(),
        )
        assert code_big == 413

        # Oversized & invalid Content-Length on preview proxy endpoint
        code_proxy_bad, _ = _raw_http_request(
            dash_port,
            b"POST /preview/header-demo/echo HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: xyz\r\nConnection: close\r\n\r\n",
        )
        assert code_proxy_bad == 400

        code_proxy_big, _ = _raw_http_request(
            dash_port,
            f"POST /preview/header-demo/echo HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {oversize}\r\nConnection: close\r\n\r\n".encode(),
        )
        assert code_proxy_big == 413

        with httpx.Client(follow_redirects=False, timeout=10.0) as client:
            # 2. Safe redirect target validation (reject CRLF, open-redirect, traversal)
            for bad_target in (
                "foo%0d%0aSet-Cookie:%20pwn=1",
                "%2F%2Fevil.com",
                "%2e%2e",
                "bad%20space",
                "evil@host",
            ):
                resp = client.get(f"{base}/preview/{bad_target}")
                assert resp.status_code == 400, f"Expected 400 for {bad_target}, got {resp.status_code}"

            # 3. cooldown_sec clamping (>= 30, <= 86400) on /api/ops/report-error
            err_msg = "ZeroDivisionError: division by zero in billing/calc.py"
            r1 = client.post(
                f"{base}/api/ops/report-error",
                json={"project": "header-demo", "error": err_msg, "cooldown_sec": 0},
            )
            assert r1.status_code == 200
            assert r1.json()["should_trigger_heal"] is True

            # Second immediate call with cooldown_sec=0 must still deduplicate because cooldown was clamped >= 30
            r2 = client.post(
                f"{base}/api/ops/report-error",
                json={"project": "header-demo", "error": err_msg, "cooldown_sec": 0},
            )
            assert r2.status_code == 200
            assert r2.json()["should_trigger_heal"] is False
            assert r2.json()["incident"]["occurrences"] == 2

            sig = OpsHealer.compute_signature("header-demo", err_msg)
            ttl = r.ttl(f"{COOLDOWN_KEY_PREFIX}{sig}")
            assert 1 <= ttl <= 30

            # Upper bound clamping (<= 86400) and boolean rejection
            r_hi = client.post(
                f"{base}/api/ops/report-error",
                json={"project": "header-demo", "error": "KeyError: upper-bound-test", "cooldown_sec": 999999},
            )
            assert r_hi.status_code == 200
            sig_hi = OpsHealer.compute_signature("header-demo", "KeyError: upper-bound-test")
            assert 86000 <= r.ttl(f"{COOLDOWN_KEY_PREFIX}{sig_hi}") <= 86400

            r_bool = client.post(
                f"{base}/api/ops/report-error",
                json={"project": "header-demo", "error": "ValueError: bool test", "cooldown_sec": False},
            )
            assert r_bool.status_code == 400

            # 4. Strip Cookie, Authorization, Proxy-Authorization headers when proxying to previews
            hdr_resp = client.get(
                f"{base}/preview/header-demo/headers",
                headers={
                    "Cookie": "mc_session=supersecret; orchestrator_preview_target=header-demo",
                    "Authorization": "Bearer secret-token",
                    "Proxy-Authorization": "Basic dXNlcjpwYXNz",
                    "X-Custom-Forward": "preserve-me",
                },
            )
            assert hdr_resp.status_code == 200
            forwarded = hdr_resp.json()["headers"]
            assert forwarded.get("x-custom-forward") == "preserve-me"
            assert "cookie" not in forwarded
            assert "authorization" not in forwarded
            assert "proxy-authorization" not in forwarded
    finally:
        mgr.stop_preview("header-demo")
        server.shutdown()
        server.server_close()


def test_dashboard_screenshot_deduplication(tmp_path: Path) -> None:
    import struct
    from orchestrator.projects import ProjectConfig, ProjectRegistry
    from orchestrator.web_dashboard import _find_task_screenshots

    repo = tmp_path / "shot-proj"
    tid_same = "task_20261207_aa1100"
    sdir_same = repo / ".worktrees" / tid_same / "track-main" / ".artifacts" / "screenshots"
    sdir_same.mkdir(parents=True)
    shared_png = b"\x89PNG\r\n\x1a\nidentical-desktop-capture"
    (sdir_same / "app_preview.png").write_bytes(shared_png)
    (sdir_same / "desktop_preview.png").write_bytes(shared_png)
    (sdir_same / "mobile_preview.png").write_bytes(b"\x89PNG\r\n\x1a\nmobile-capture")
    (sdir_same / "track-a_preview.png").write_bytes(b"\x89PNG\r\n\x1a\ntrack-a-capture")

    tid_diff = "task_20261207_bb2200"
    sdir_diff = repo / ".worktrees" / tid_diff / "track-main" / ".artifacts" / "screenshots"
    sdir_diff.mkdir(parents=True)
    (sdir_diff / "app_preview.png").write_bytes(b"\x89PNG\r\n\x1a\ndistinct-app-view")
    (sdir_diff / "desktop_preview.png").write_bytes(b"\x89PNG\r\n\x1a\ndistinct-desktop-view")

    tid_1280 = "task_20261207_cc3300"
    sdir_1280 = repo / ".worktrees" / tid_1280 / "track-main" / ".artifacts" / "screenshots"
    sdir_1280.mkdir(parents=True)
    ihdr_1280 = b"\x89PNG\r\n\x1a\n" + struct.pack(">I", 13) + b"IHDR" + struct.pack(">II", 1280, 800) + b"\x08\x02\x00\x00\x00"
    (sdir_1280 / "app_preview.png").write_bytes(ihdr_1280 + b"A" * 2000)
    (sdir_1280 / "desktop_preview.png").write_bytes(ihdr_1280 + b"B" * 2005)

    reg = ProjectRegistry(tmp_path / "projects.json")
    reg.register(ProjectConfig(name="shot-proj", channel_id="chan-shot", repo_root=str(repo)))

    # Identical SHA-256 omits app_preview.png while keeping desktop, mobile, and track shots
    shots_same = _find_task_screenshots(tid_same, registry=reg)
    assert "app_preview.png" not in shots_same
    assert shots_same == ["desktop_preview.png", "mobile_preview.png", "track-a_preview.png"]

    # Distinct captures keep both
    shots_diff = _find_task_screenshots(tid_diff, registry=reg)
    assert shots_diff == ["app_preview.png", "desktop_preview.png"]

    # Near-identical 1280x800 desktop captures also omit duplicate app_preview.png
    shots_1280 = _find_task_screenshots(tid_1280, registry=reg)
    assert shots_1280 == ["desktop_preview.png"]


def test_dashboard_ops_polish_judge_mode_dag_badges_and_header_contracts() -> None:
    import re
    import shutil
    from orchestrator.web_dashboard import DASHBOARD_HTML, TASK_TRANSCRIPT_HTML

    # Static HTML/CSS/JS contracts
    assert "Promoted &amp; Completed Explores" in DASHBOARD_HTML
    assert "LLM Blind Judge" in DASHBOARD_HTML
    assert "Empirical Fallback" in DASHBOARD_HTML
    assert "LLM Blind Judge" in TASK_TRANSCRIPT_HTML
    assert "Empirical Fallback" in TASK_TRANSCRIPT_HTML
    assert "formatDagBadge" in DASHBOARD_HTML
    assert "incidentStatusMeta" in DASHBOARD_HTML
    assert "truncateText" in DASHBOARD_HTML
    assert "renderTimestamp" in DASHBOARD_HTML
    assert ".header-top" in DASHBOARD_HTML
    assert "overflow-x:auto" in DASHBOARD_HTML

    # Execute embedded JS renderers in Node when available to verify actual DOM HTML output
    if shutil.which("node"):
        script = re.search(r"<script>(.*?)</script>", DASHBOARD_HTML, re.S)
        assert script is not None
        fns = script.group(1).split("async function refresh()")[0]
        probe = (
            'const window = { location: { pathname: "/" } };\n'
            + fns
            + """
const longErr = "Traceback failure in checkout flow " + "token ".repeat(60) + "regression testing tail";
const trunc = truncateText(longErr, 260);
if (!trunc.endsWith("…") || trunc.length > 261) throw new Error("Bad ellipsis truncation: " + trunc);
if (/\\bregre…$/.test(trunc)) throw new Error("Mid-word truncation: " + trunc);

const iso = "2026-12-07T01:00:25.654212+00:00";
const tsOut = renderTimestamp(iso);
if (!tsOut.includes('title="' + iso + '"') || tsOut.includes(">2026-12-07T")) {
  throw new Error("Raw ISO shown instead of human-readable timestamp: " + tsOut);
}

latestExplores = [
  { explore_id: "exp-active", project: "demo", goal: "Active UX", status: "active", options: { a: { preview_path: "/preview/exp-active-a/" } } },
  { explore_id: "exp-done", project: "demo", goal: "Promoted UX", status: "promoted", promoted_option: "a", options: { a: { preview_path: "/preview/exp-done-a/" } } },
];
latestIncidents = [
  { incident_id: "inc-res", project: "demo", status: "resolved", pr_url: "https://github.com/org/repo/pull/77", heal_task_id: "heal-1", error_text: longErr, updated_at: iso, occurrences: 2, source: "preview_probe" },
  { incident_id: "inc-pr", project: "demo", status: "pr_ready", error_text: "Ready", updated_at: iso },
  { incident_id: "inc-heal", project: "demo", status: "healing", error_text: "Healing", updated_at: iso },
  { incident_id: "inc-ab", project: "demo", status: "aborted", error_text: "Aborted", updated_at: iso },
  { incident_id: "inc-cl", project: "demo", status: "closed", error_text: "Closed", updated_at: iso },
];
const opsHtml = renderOpsView();
if (!opsHtml.includes("Active /explore Prototypes (1)")) throw new Error("Missing active explores count");
if (!opsHtml.includes("Promoted &amp; Completed Explores (1)")) throw new Error("Missing promoted explores subsection");
if (!opsHtml.includes('tag-ship">RESOLVED')) throw new Error("Missing RESOLVED green badge");
if (!opsHtml.includes('tag-cyan">PR READY')) throw new Error("Missing PR READY badge");
if (!opsHtml.includes('tag-orange">HEALING')) throw new Error("Missing HEALING badge");
if (!opsHtml.includes('tag-muted">ABORTED')) throw new Error("Missing ABORTED muted badge");
if (!opsHtml.includes('tag-muted">CLOSED')) throw new Error("Missing CLOSED muted badge");
if (!opsHtml.includes('href="https://github.com/org/repo/pull/77"') || !opsHtml.includes(">PR ↗</a>")) {
  throw new Error("Missing PR link chip on incident");
}

const llmBrief = renderEvalBrief({ task_id: "t-llm", stage: "in_review", decision_brief: { decision: "SHIP track-a", judge_mode: "llm" } });
if (!llmBrief.includes("LLM Blind Judge")) throw new Error("Missing LLM Blind Judge pill");
const empBrief = renderEvalBrief({ task_id: "t-emp", stage: "in_review", decision_brief: { decision: "SHIP track-a", judge_mode: "empirical", judge_fallback_reason: "judge timeout" } });
if (!empBrief.includes("Empirical Fallback") || !empBrief.includes("judge timeout")) throw new Error("Missing Empirical Fallback pill/tooltip");

if (formatDagBadge({ task_id: "heal-500-abcd", title: "Heal: 500 error", stage: "done", eval: { decision: "SHIP" }, tracks: ["track-main"] }) !== "Healed") {
  throw new Error("Expected Healed badge");
}
if (formatDagBadge({ task_id: "feat-1234", title: "Add button", stage: "done", pr_url: "https://github.com/a/b/pull/1", eval: { decision: "SHIP" }, tracks: ["track-main"] }) !== "Merged") {
  throw new Error("Expected Merged badge");
}
if (formatDagBadge({ task_id: "feat-5678", title: "Cleanup", stage: "done", eval: { decision: "SHIP" }, tracks: ["track-main"] }) !== "Done") {
  throw new Error("Expected Done badge");
}
if (formatDagBadge({ task_id: "exp-1234", title: "A/B Test", stage: "done", decision_brief: { decision: "SHIP track-b", rubric: [{}, {}] }, tracks: ["track-a", "track-b"] }) !== "SHIP track-b") {
  throw new Error("Expected SHIP track-b badge");
}
"""
        )
        res = subprocess.run(["node", "-e", probe], capture_output=True, text=True)
        assert res.returncode == 0, f"Node UI check failed: {res.stderr}"


@pytest.mark.asyncio
async def test_dashboard_archive_and_restore_projects_and_tasks(redis_url: str, tmp_path: Path) -> None:
    """Verify archive/unarchive API endpoints, registry persistence, filtering, and UI contracts."""
    import re
    import shutil
    import threading
    from http.server import ThreadingHTTPServer

    import httpx

    from orchestrator.projects import ProjectConfig, ProjectRegistry
    from orchestrator.web_dashboard import DASHBOARD_HTML, TASK_TRANSCRIPT_HTML, make_handler

    reg_path = tmp_path / "projects.json"
    reg = ProjectRegistry(reg_path)
    repo_a = tmp_path / "alpha"
    repo_b = tmp_path / "beta"
    repo_a.mkdir()
    repo_b.mkdir()
    reg.register(ProjectConfig(name="alpha", channel_id="1001", repo_root=str(repo_a)))
    reg.register(ProjectConfig(name="beta", channel_id="1002", repo_root=str(repo_b)))

    bus = RedisEventBus(redis_url)
    tid_a = "task_20261206_aa1122"
    tid_b = "task_20261206_bb3344"
    try:
        for tid, proj in ((tid_a, "alpha"), (tid_b, "beta")):
            await bus.publish(
                bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track="track-main",
                    source="antigravity",
                    kind="verdict",
                    actor=EventActor(type="agent", id="coordinator:agy"),
                    payload=EventPayload(summary="Ready for review", project=proj, workflow_status="in_review"),
                ),
            )
    finally:
        await bus.close()

    stopped_targets: list[str] = []

    class _StubPreviewMgr:
        def stop_preview(self, target_id: str) -> bool:
            stopped_targets.append(target_id)
            return True

        def list_previews(self) -> list[dict]:
            return []

    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(redis_url, registry=reg, preview_manager=_StubPreviewMgr()))
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        with httpx.Client(base_url=base, timeout=10.0) as client:
            # Initially both projects & tasks visible
            r0 = client.get("/api/tasks")
            assert r0.status_code == 200
            d0 = r0.json()
            assert {p["name"] for p in d0["projects"]} == {"alpha", "beta"}
            assert {t["task_id"] for t in d0["tasks"]} >= {tid_a, tid_b}
            assert d0["archived_task_count"] == 0

            # Invalid task_id rejected with 400
            r_bad = client.post("/api/tasks/bad..id/archive")
            assert r_bad.status_code == 400

            # Archive tid_a
            r_arch = client.post(f"/api/tasks/{tid_a}/archive")
            assert r_arch.status_code == 200
            assert r_arch.json() == {"ok": True, "task_id": tid_a, "archived": True}
            assert tid_a in stopped_targets

            # Default /api/tasks hides tid_a; ?include_archived=1 reveals it
            d1 = client.get("/api/tasks").json()
            assert tid_a not in {t["task_id"] for t in d1["tasks"]}
            assert tid_b in {t["task_id"] for t in d1["tasks"]}
            assert d1["archived_task_count"] >= 1

            d1_all = client.get("/api/tasks?include_archived=1").json()
            t_a_obj = next(t for t in d1_all["tasks"] if t["task_id"] == tid_a)
            assert t_a_obj["archived"] is True

            # Transcript exposes archived=True
            tr = client.get(f"/api/tasks/{tid_a}/transcript").json()
            assert tr["archived"] is True

            # Restore tid_a
            r_un = client.post(f"/api/tasks/{tid_a}/unarchive")
            assert r_un.status_code == 200
            assert r_un.json()["archived"] is False
            assert tid_a in {t["task_id"] for t in client.get("/api/tasks").json()["tasks"]}

            # Unknown project returns 404
            assert client.post("/api/projects/does-not-exist/archive").status_code == 404

            # Archive project "beta"
            r_pa = client.post("/api/projects/beta/archive")
            assert r_pa.status_code == 200
            assert r_pa.json() == {"ok": True, "project": "beta", "archived": True}
            assert "beta" in stopped_targets

            # Persisted in projects.json on disk
            reloaded = ProjectRegistry(reg_path)
            assert reloaded.get_by_name("beta") is not None
            assert reloaded.get_by_name("beta").archived is True
            assert [p.name for p in reloaded.list_projects(include_archived=False)] == ["alpha"]

            # All Projects view hides beta and beta's tasks by default; ?include_archived=1 reveals both
            d2 = client.get("/api/tasks").json()
            assert [p["name"] for p in d2["projects"]] == ["alpha"]
            assert [p["name"] for p in d2["archived_projects"]] == ["beta"]
            assert tid_b not in {t["task_id"] for t in d2["tasks"]}
            assert tid_a in {t["task_id"] for t in d2["tasks"]}

            d2_all = client.get("/api/tasks?include_archived=1").json()
            assert {p["name"] for p in d2_all["projects"]} == {"alpha", "beta"}
            assert tid_b in {t["task_id"] for t in d2_all["tasks"]}

            # Restore project "beta"
            r_pu = client.post("/api/projects/beta/unarchive")
            assert r_pu.status_code == 200
            assert r_pu.json()["archived"] is False
            d3 = client.get("/api/tasks").json()
            assert {p["name"] for p in d3["projects"]} == {"alpha", "beta"}
            assert tid_b in {t["task_id"] for t in d3["tasks"]}
    finally:
        server.shutdown()
        server.server_close()

    # Static Modern Web Guidance + UI archive contracts
    assert '<dialog id="projects-dialog"' in DASHBOARD_HTML
    assert '<dialog id="archive-confirm-dialog"' in DASHBOARD_HTML
    assert "overscroll-behavior:contain" in DASHBOARD_HTML
    assert 'value="cancel" autofocus' in DASHBOARD_HTML
    assert 'id="toggle-archived-btn"' in DASHBOARD_HTML
    assert 'aria-pressed="false"' in DASHBOARD_HTML
    assert 'role="status" aria-live="polite"' in DASHBOARD_HTML
    assert 'id="archive-task-btn"' in TASK_TRANSCRIPT_HTML

    if shutil.which("node"):
        script = re.search(r"<script>(.*?)</script>", DASHBOARD_HTML, re.S)
        assert script is not None
        fns = script.group(1).split("async function refresh()")[0]
        probe = (
            'const window = { location: { pathname: "/", search: "" } };\n'
            + fns
            + """
const insp = renderInspector({
  task_id: "t-arch-1",
  title: "Fix User's Auth",
  project: "alpha",
  stage: "done",
  archived: true,
  runner: "agy",
  steps: [],
  screenshots: [],
});
if (!insp.includes('data-task-id="t-arch-1"') || !insp.includes("Restore Task")) {
  throw new Error("Expected Restore Task button with data-task-id in inspector");
}
const inspActive = renderInspector({
  task_id: "t-act-1",
  title: "Ship Feature",
  project: "alpha",
  stage: "in_review",
  archived: false,
  runner: "agy",
  steps: [],
  screenshots: [],
});
if (!inspActive.includes("Archive Task")) {
  throw new Error("Expected Archive Task button in inspector");
}
"""
        )
        res = subprocess.run(["node", "-e", probe], capture_output=True, text=True)
        assert res.returncode == 0, f"Node archive UI check failed: {res.stderr}"


@pytest.mark.asyncio
async def test_living_plans_api_state_surfacing_and_ui(redis_url: str, tmp_path: Path) -> None:
    """Verify Living Plans REST APIs, planned/abandoned state surfacing before streams, and Node UI renderers."""
    import json
    import re
    import shutil
    import threading
    from http.server import ThreadingHTTPServer

    import httpx
    import redis as sync_redis

    from orchestrator.planner import PlanManager
    from orchestrator.projects import ProjectConfig, ProjectRegistry
    from orchestrator.web_dashboard import (
        DASHBOARD_HTML,
        WORKFLOW_STATUSES,
        archive_task,
        fetch_dashboard_state,
        make_handler,
    )

    assert "planned" in WORKFLOW_STATUSES
    assert "abandoned" in WORKFLOW_STATUSES

    r = sync_redis.from_url(redis_url, decode_responses=True)
    r.flushdb()

    reg = ProjectRegistry(tmp_path / "projects.json")
    repo_main = tmp_path / "roadmap-app"
    repo_arch = tmp_path / "old-app"
    repo_main.mkdir()
    repo_arch.mkdir()
    reg.register(ProjectConfig(name="roadmap-app", channel_id="2001", repo_root=str(repo_main)))
    reg.register(ProjectConfig(name="old-app", channel_id="2002", repo_root=str(repo_arch), archived=True))

    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="Build a collaborative feedback board with voting and analytics",
        project="roadmap-app",
        repo_root=str(repo_main),
        tasks=[
            {
                "key": "stage-1",
                "title": "Core API & Schema",
                "prompt": "Build REST API and SQLite schema for feedback posts.",
                "mode": "single",
                "rationale": "Foundation required by all features.",
            },
            {
                "key": "stage-2",
                "title": "Voting Engine",
                "prompt": "Add upvoting endpoints and live vote counter UI.",
                "depends_on": ["stage-1"],
                "mode": "single",
                "rationale": "Let users rank top feature requests.",
            },
            {
                "key": "stage-3",
                "title": "Dashboard Polish",
                "prompt": "Polish feedback board layout and filtering.",
                "depends_on": ["stage-2"],
                "mode": "experiment",
                "rationale": "Compare two UX layouts.",
            },
        ],
    )
    archived_plan = pm.create_plan(
        goal="Legacy migration",
        project="old-app",
        repo_root=str(repo_arch),
        tasks=[{"title": "Legacy Step", "prompt": "Migrate old records"}],
    )

    plan_id = plan["plan_id"]
    t1_id, t2_id, t3_id = [t["task_id"] for t in plan["tasks"]]
    old_tid = archived_plan["tasks"][0]["task_id"]

    # 1. Surface planned tasks in fetch_dashboard_state BEFORE any worktree or Redis stream exists
    state0 = fetch_dashboard_state(redis_url, registry=reg, include_archived=False)
    assert any(p["plan_id"] == plan_id for p in state0["plans"])
    assert all(p["plan_id"] != archived_plan["plan_id"] for p in state0["plans"])
    by_id0 = {t["task_id"]: t for t in state0["tasks"]}
    assert {t1_id, t2_id, t3_id}.issubset(by_id0.keys())
    assert old_tid not in by_id0
    assert by_id0[t2_id]["stage"] == "planned"
    assert by_id0[t2_id]["plan_id"] == plan_id
    assert by_id0[t2_id]["plan_goal"] == plan["goal"]
    assert by_id0[t2_id]["plan_order"] == 2
    assert by_id0[t2_id]["depends_on"] == [t1_id]
    assert by_id0[t2_id]["events"] == []
    assert by_id0[t2_id]["steps"] == []
    assert by_id0[t2_id]["screenshots"] == []
    assert "upvoting" in by_id0[t2_id]["prompt"]

    # Stream-backed task gets enriched with plan_id, plan_goal, plan_order, and merged depends_on
    bus = RedisEventBus(redis_url)
    try:
        await bus.publish(
            bus.discord_outbound_stream(t1_id),
            TaskEventEnvelope(
                task_id=t1_id,
                track="track-main",
                source="antigravity",
                kind="status",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(summary="Working on API", project="roadmap-app", workflow_status="in_progress"),
            ),
        )
    finally:
        await bus.close()
    pm.sync_task_stage(t1_id, "in_progress")

    state_stream = fetch_dashboard_state(redis_url, registry=reg)
    t1_entry = next(t for t in state_stream["tasks"] if t["task_id"] == t1_id)
    assert t1_entry["stage"] == "in_progress"
    assert t1_entry["plan_id"] == plan_id
    assert t1_entry["plan_goal"] == plan["goal"]
    assert t1_entry["plan_order"] == 1

    # Archive filtering still works on planned tasks
    archive_task(redis_url, t3_id, archived=True)
    state_arch_hidden = fetch_dashboard_state(redis_url, registry=reg, include_archived=False)
    assert t3_id not in {t["task_id"] for t in state_arch_hidden["tasks"]}
    state_arch_shown = fetch_dashboard_state(redis_url, registry=reg, include_archived=True)
    assert t3_id in {t["task_id"] for t in state_arch_shown["tasks"]}
    assert any(p["plan_id"] == archived_plan["plan_id"] for p in state_arch_shown["plans"])
    archive_task(redis_url, t3_id, archived=False)

    # 2. Test all Plan Management REST APIs via live HTTP server
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(redis_url, registry=reg))
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        with httpx.Client(base_url=base, timeout=10.0) as client:
            # GET /api/plans and GET /api/projects/<name>/plans
            r_plans = client.get("/api/plans")
            assert r_plans.status_code == 200
            assert [p["plan_id"] for p in r_plans.json()["plans"]] == [plan_id]

            r_proj_plans = client.get("/api/projects/roadmap-app/plans")
            assert r_proj_plans.status_code == 200
            assert len(r_proj_plans.json()["plans"]) == 1

            # Validation guards
            assert client.get("/api/plans/not-a-valid-plan").status_code == 400
            assert client.post(f"/api/plans/{plan_id}/tasks/bad..tid/abandon").status_code == 400
            assert client.post("/api/plans/plan-missing-abcd/advance").status_code == 404

            # POST /api/plans/<id>/tasks -> add_task
            r_add = client.post(
                f"/api/plans/{plan_id}/tasks",
                json={
                    "title": "Email Digests",
                    "prompt": "Send weekly digest emails for top posts.",
                    "depends_on": [t3_id],
                    "mode": "single",
                    "browser_verify": False,
                    "rationale": "Keep stakeholders engaged.",
                },
            )
            assert r_add.status_code == 200
            add_data = r_add.json()
            assert add_data["ok"] is True
            added_task = next(t for t in add_data["plan"]["tasks"] if t["title"] == "Email Digests")
            t4_id = added_task["task_id"]
            assert added_task["depends_on"] == [t3_id]
            assert added_task["browser_verify"] is False

            # PATCH /api/plans/<id>/tasks/<tid> -> update_task
            r_patch = client.patch(
                f"/api/plans/{plan_id}/tasks/{t4_id}",
                json={
                    "title": "Weekly Digest Notifications",
                    "prompt": "Send weekly Slack + email digests.",
                    "mode": "auto",
                },
            )
            assert r_patch.status_code == 200
            patched_task = next(t for t in r_patch.json()["plan"]["tasks"] if t["task_id"] == t4_id)
            assert patched_task["title"] == "Weekly Digest Notifications"
            assert "Slack + email" in patched_task["prompt"]

            # POST /api/plans/<id>/tasks/<tid>/abandon -> abandons t2 AND rewires t3 depends_on from [t2] -> [t1]!
            r_ab = client.post(
                f"/api/plans/{plan_id}/tasks/{t2_id}/abandon",
                json={"reason": "Voting deprioritized for v1"},
            )
            assert r_ab.status_code == 200
            ab_tasks = {t["task_id"]: t for t in r_ab.json()["plan"]["tasks"]}
            assert ab_tasks[t2_id]["stage"] == "abandoned"
            assert ab_tasks[t2_id]["abandoned_reason"] == "Voting deprioritized for v1"
            assert ab_tasks[t3_id]["depends_on"] == [t1_id], f"Expected rewiring to [{t1_id}], got {ab_tasks[t3_id]['depends_on']}"

            # fetch_dashboard_state surfaces the abandoned task cleanly even with no stream
            state_after_ab = fetch_dashboard_state(redis_url, registry=reg)
            t2_dash = next(t for t in state_after_ab["tasks"] if t["task_id"] == t2_id)
            assert t2_dash["stage"] == "abandoned"
            assert t2_dash["abandoned_reason"] == "Voting deprioritized for v1"

            # POST /api/plans/<id>/tasks/<tid>/run -> blocked with 409 while upstream t1 is still in_progress
            r_run_blocked = client.post(f"/api/plans/{plan_id}/tasks/{t3_id}/run")
            assert r_run_blocked.status_code == 409
            blk_data = r_run_blocked.json()
            assert blk_data["ok"] is False
            assert any(d["task_id"] == t1_id for d in blk_data["unmet_dependencies"])

            # POST /api/plans/<id>/tasks/<tid>/run with force=True -> publishes command="plan_run_task" with force=True
            r_run = client.post(f"/api/plans/{plan_id}/tasks/{t3_id}/run", json={"force": True})
            assert r_run.status_code == 200
            assert r_run.json()["command"] == "plan_run_task"
            assert r_run.json()["force"] is True
            inbound_t3 = r.xrange(f"discord:inbound:{t3_id}", "-", "+")
            assert len(inbound_t3) == 1
            env_t3 = json.loads(inbound_t3[0][1]["envelope"])
            assert env_t3["kind"] == "directive"
            assert env_t3["payload"]["command"] == "plan_run_task"
            assert env_t3["payload"]["plan_id"] == plan_id
            assert env_t3["payload"]["target_task_id"] == t3_id
            assert env_t3["payload"]["project"] == "roadmap-app"
            assert env_t3["payload"]["force"] is True

            # Mark t1 done so t3 is ready, then POST /api/plans/<id>/advance
            pm.sync_task_stage(t1_id, "done")
            r_adv = client.post(f"/api/plans/{plan_id}/advance")
            assert r_adv.status_code == 200
            adv_data = r_adv.json()
            assert adv_data["command"] == "plan_advance"
            assert adv_data["task_id"] == t3_id
            inbound_adv = r.xrange(f"discord:inbound:{t3_id}", "-", "+")
            assert any(json.loads(f["envelope"])["payload"].get("command") == "plan_advance" for _, f in inbound_adv)

            # POST /api/plans/<id>/replan (heuristic mode so test is fast & deterministic)
            r_rep = client.post(
                f"/api/plans/{plan_id}/replan",
                json={"feedback": "Drop digest notifications and add CSV export", "use_llm": False},
            )
            assert r_rep.status_code == 200
            rep_data = r_rep.json()
            assert rep_data["ok"] is True
            assert rep_data["applied_mutations"]
            rep_titles = [t["title"].lower() for t in rep_data["plan"]["tasks"]]
            assert any("csv" in title for title in rep_titles)
            rep_t4 = next(t for t in rep_data["plan"]["tasks"] if t["task_id"] == t4_id)
            assert rep_t4["stage"] == "abandoned"

            # Auto-advance toggle
            r_auto = client.post(f"/api/plans/{plan_id}/auto-advance", json={"auto_advance": False})
            assert r_auto.status_code == 200
            assert r_auto.json()["plan"]["auto_advance"] is False
    finally:
        server.shutdown()
        server.server_close()

    # 3. Static Modern Web Guidance + Living Plans HTML contracts
    assert 'data-view="plans"' in DASHBOARD_HTML
    assert 'id="plans-badge"' in DASHBOARD_HTML
    assert '<dialog id="replan-dialog"' in DASHBOARD_HTML
    assert '<dialog id="edit-plan-task-dialog"' in DASHBOARD_HTML
    assert '<dialog id="add-plan-task-dialog"' in DASHBOARD_HTML
    assert "overscroll-behavior:contain" in DASHBOARD_HTML
    assert "aria-labelledby" in DASHBOARD_HTML
    assert "autofocus" in DASHBOARD_HTML
    assert 'role="status" aria-live="polite"' in DASHBOARD_HTML

    # 4. Node JS verification of renderPlansView(), renderDag(), renderInspector(), formatDagBadge()
    if shutil.which("node"):
        script = re.search(r"<script>(.*?)</script>", DASHBOARD_HTML, re.S)
        assert script is not None
        fns = script.group(1).split("async function refresh()")[0]
        probe = (
            'const window = { location: { pathname: "/", search: "" } };\n'
            + fns
            + """
if (formatDagBadge({ task_id: "p-1", stage: "planned" }) !== "Planned") {
  throw new Error("Expected formatDagBadge planned -> Planned");
}
if (formatDagBadge({ task_id: "a-1", stage: "abandoned" }) !== "Abandoned") {
  throw new Error("Expected formatDagBadge abandoned -> Abandoned");
}

const samplePlan = {
  plan_id: "plan-feedback-1234",
  goal: "Build feedback board with CSV export",
  project: "roadmap-app",
  status: "active",
  auto_advance: true,
  updated_at: "2026-12-07T02:00:00Z",
  tasks: [
    { task_id: "core-api-1111", title: "Core API", prompt: "Build API", stage: "done", depends_on: [], mode: "single", order: 1, rationale: "Base layer" },
    { task_id: "voting-2222", title: "Voting", prompt: "Add votes", stage: "abandoned", depends_on: ["core-api-1111"], mode: "single", order: 2, abandoned_reason: "Dropped by user" },
    { task_id: "csv-export-3333", title: "CSV Export", prompt: "Export feedback rows as CSV", stage: "planned", depends_on: ["core-api-1111"], mode: "experiment", order: 3, rationale: "Requested by PM" },
  ],
  revisions: [
    { version: 1, timestamp_utc: "2026-12-07T01:00:00Z", actor: "planner", reason: "Initial plan", applied_mutations: [{ op: "add_task", title: "Core API" }] },
    { version: 2, timestamp_utc: "2026-12-07T02:00:00Z", actor: "human+planner", reason: "Drop voting and add CSV export", applied_mutations: [{ op: "abandon_task", task_id: "voting-2222", reason: "Dropped by user" }, { op: "add_task", title: "CSV Export" }] },
  ],
};

latestData = {
  projects: [{ name: "roadmap-app", archived: false }],
  all_projects: [{ name: "roadmap-app", archived: false }],
  archived_projects: [],
  archived_task_count: 0,
  plans: [samplePlan],
  tasks: [
    { task_id: "core-api-1111", title: "Core API", project: "roadmap-app", stage: "done", runner: "agy", plan_id: samplePlan.plan_id, plan_goal: samplePlan.goal, plan_order: 1, depends_on: [], steps: [], events: [], screenshots: [] },
    { task_id: "voting-2222", title: "Voting", project: "roadmap-app", stage: "abandoned", runner: "agy", plan_id: samplePlan.plan_id, plan_goal: samplePlan.goal, plan_order: 2, depends_on: ["core-api-1111"], abandoned_reason: "Dropped by user", steps: [], events: [], screenshots: [] },
    { task_id: "csv-export-3333", title: "CSV Export", project: "roadmap-app", stage: "planned", runner: "agy", plan_id: samplePlan.plan_id, plan_goal: samplePlan.goal, plan_order: 3, depends_on: ["core-api-1111"], prompt: "Export feedback rows as CSV", rationale: "Requested by PM", mode: "experiment", steps: [], events: [], screenshots: [] },
  ],
};

const plansHtml = renderPlansView();
for (const expected of [
  "Build feedback board with CSV export",
  "1 / 2 done",
  "ACTIVE",
  "Auto-Advance: ON",
  "Run Next Ready",
  "+ Add Task",
  "Re-plan with AI",
  "Abandon Remaining",
  "Run Now",
  "Edit",
  "Abandon",
  "Inspect ↗",
  "Plan Revision History (2 revisions)",
  "+ add_task: CSV Export",
  "✕ abandon_task: voting-2222",
  "Dropped by user",
]) {
  if (!plansHtml.includes(expected)) {
    throw new Error("renderPlansView missing expected text: " + expected);
  }
}

const dagHtml = renderDag(latestData.tasks);
if (!dagHtml.includes('stroke-dasharray="5 3"') || !dagHtml.includes('#6366f1')) {
  throw new Error("renderDag missing dashed indigo stroke for planned node");
}
if (!dagHtml.includes('stroke-dasharray="4 4"') || !dagHtml.includes(">Abandoned<")) {
  throw new Error("renderDag missing muted dashed stroke / Abandoned label for abandoned node");
}
if (!dagHtml.includes(">Planned<")) {
  throw new Error("renderDag missing Planned label");
}

const plannedInsp = renderInspector(latestData.tasks[2]);
for (const expected of [
  "Initiative:",
  "Build feedback board with CSV export",
  "View Plan",
  "Export feedback rows as CSV",
  "Requested by PM",
  "Run Now",
  "Edit Scope",
  "Abandon Task",
  "Core API (Done)",
]) {
  if (!plannedInsp.includes(expected)) {
    throw new Error("Planned Task Inspector missing expected content: " + expected);
  }
}

const doneInsp = renderInspector(latestData.tasks[0]);
if (!doneInsp.includes("Initiative:") || !doneInsp.includes("View Plan")) {
  throw new Error("Active/Done task missing Initiative breadcrumb bar");
}
"""
        )
        res = subprocess.run(["node", "-e", probe], capture_output=True, text=True)
        assert res.returncode == 0, f"Node Living Plans UI check failed: {res.stderr}"


def test_dashboard_plans_hardening_security_validation_and_ui_polish(redis_url: str, tmp_path: Path) -> None:
    """Verify 409 unmet-deps/skipped-mutations, 403 CSRF Origin/Sec-Fetch-Site, 400 validation/bounds, and UI polish."""
    import re
    import shutil
    import threading
    from http.server import ThreadingHTTPServer

    import httpx
    import redis as sync_redis

    from orchestrator.planner import PlanManager
    from orchestrator.projects import ProjectConfig, ProjectRegistry
    from orchestrator.web_dashboard import (
        DASHBOARD_HTML,
        TASK_TRANSCRIPT_HTML,
        _REPLAN_SEMAPHORE,
        make_handler,
    )

    assert _REPLAN_SEMAPHORE is not None

    r = sync_redis.from_url(redis_url, decode_responses=True)
    r.flushdb()

    repo = tmp_path / "hardened-app"
    repo.mkdir()
    reg = ProjectRegistry(tmp_path / "projects.json")
    reg.register(ProjectConfig(name="hardened-app", channel_id="3001", repo_root=str(repo)))

    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="Build hardened billing portal",
        project="hardened-app",
        repo_root=str(repo),
        tasks=[
            {"key": "s1", "title": "Auth & Schema", "prompt": "Build auth and schema"},
            {"key": "s2", "title": "Invoices UI", "prompt": "Build invoices view", "depends_on": ["s1"]},
            {"key": "s3", "title": "Export CSV", "prompt": "Build CSV export", "depends_on": ["s2"]},
        ],
    )
    plan_id = plan["plan_id"]
    t1_id, t2_id, t3_id = [t["task_id"] for t in plan["tasks"]]
    pm.sync_task_stage(t1_id, "in_progress")

    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(redis_url, registry=reg))
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        with httpx.Client(base_url=base, timeout=10.0) as client:
            # 1. CSRF Origin / Sec-Fetch-Site protection on mutating /api/* routes
            r_evil_origin = client.post(
                f"/api/plans/{plan_id}/auto-advance",
                json={"auto_advance": False},
                headers={"Origin": "https://evil.example.com"},
            )
            assert r_evil_origin.status_code == 403
            assert r_evil_origin.json()["ok"] is False

            r_null_origin = client.post(
                f"/api/plans/{plan_id}/auto-advance",
                json={"auto_advance": False},
                headers={"Origin": "null"},
            )
            assert r_null_origin.status_code == 403

            r_cross_site = client.patch(
                f"/api/plans/{plan_id}/tasks/{t2_id}",
                json={"title": "Hijacked"},
                headers={"Sec-Fetch-Site": "cross-site"},
            )
            assert r_cross_site.status_code == 403

            # Same-origin & localhost origins succeed
            r_same_origin = client.post(
                f"/api/plans/{plan_id}/auto-advance",
                json={"auto_advance": False},
                headers={"Origin": base, "Sec-Fetch-Site": "same-origin"},
            )
            assert r_same_origin.status_code == 200
            r_localhost_origin = client.post(
                f"/api/plans/{plan_id}/auto-advance",
                json={"auto_advance": True},
                headers={"Origin": f"http://localhost:{port}", "Sec-Fetch-Site": "same-site"},
            )
            assert r_localhost_origin.status_code == 200

            # 2. Strict type & length validation (400 on non-strings and oversized fields)
            assert client.post(
                f"/api/plans/{plan_id}/tasks",
                json={"title": {"nested": "bad"}, "prompt": "valid"},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/tasks",
                json={"title": "valid", "prompt": ["not", "a", "str"]},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/tasks",
                json={"title": "x" * 161, "prompt": "valid"},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/tasks",
                json={"title": "valid", "prompt": "p" * 8001},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/tasks",
                json={"title": "valid", "prompt": "valid", "rationale": "r" * 2001},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/tasks",
                json={"title": "valid", "prompt": "valid", "rationale": 12345},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/tasks",
                json={"title": "valid", "prompt": "valid", "depends_on": [123]},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/tasks",
                json={"title": "valid", "prompt": "valid", "depends_on": [t1_id] * 21},
            ).status_code == 400
            assert client.patch(
                f"/api/plans/{plan_id}/tasks/{t2_id}",
                json={"title": ["bad"]},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/tasks/{t2_id}/abandon",
                json={"reason": {"bad": True}},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/tasks/{t2_id}/abandon",
                json={"reason": "z" * 2001},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/replan",
                json={"feedback": ["bad"], "use_llm": False},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/replan",
                json={"feedback": "f" * 2001, "use_llm": False},
            ).status_code == 400
            assert client.post(
                f"/api/plans/{plan_id}/tasks/{t2_id}/run",
                json={"force": "yes"},
            ).status_code == 400

            # 3. DAG dependency guard on /run: 409 on unmet deps, 409 on non-planned, 200 on force=True
            r_unmet = client.post(f"/api/plans/{plan_id}/tasks/{t2_id}/run")
            assert r_unmet.status_code == 409
            u_body = r_unmet.json()
            assert u_body["ok"] is False
            assert len(u_body["unmet_dependencies"]) == 1
            assert u_body["unmet_dependencies"][0]["task_id"] == t1_id

            # Running already in_progress task returns 409 even with force=True
            r_inprog = client.post(f"/api/plans/{plan_id}/tasks/{t1_id}/run", json={"force": True})
            assert r_inprog.status_code == 409
            assert r_inprog.json()["ok"] is False

            # force=True on planned task with unmet deps succeeds
            r_force = client.post(f"/api/plans/{plan_id}/tasks/{t2_id}/run", json={"force": True})
            assert r_force.status_code == 200
            assert r_force.json()["ok"] is True

            # 4. Honest 409 Conflict on skipped mutations (PATCH on in_progress/done, abandon on done/abandoned)
            r_patch_active = client.patch(
                f"/api/plans/{plan_id}/tasks/{t1_id}",
                json={"title": "Cannot Edit Running"},
            )
            assert r_patch_active.status_code == 409
            assert r_patch_active.json()["ok"] is False

            pm.sync_task_stage(t1_id, "done")
            r_ab_done = client.post(f"/api/plans/{plan_id}/tasks/{t1_id}/abandon")
            assert r_ab_done.status_code == 409
            assert r_ab_done.json()["ok"] is False

            # First abandon succeeds (200), second abandon on already-abandoned task returns 409
            r_ab_ok = client.post(f"/api/plans/{plan_id}/tasks/{t3_id}/abandon", json={"reason": "Skip CSV"})
            assert r_ab_ok.status_code == 200
            r_ab_dup = client.post(f"/api/plans/{plan_id}/tasks/{t3_id}/abandon", json={"reason": "Skip again"})
            assert r_ab_dup.status_code == 409
            assert r_ab_dup.json()["ok"] is False

            # Now t1 is done, so t2 can run without force=True
            r_ready_run = client.post(f"/api/plans/{plan_id}/tasks/{t2_id}/run")
            assert r_ready_run.status_code == 200
            assert r_ready_run.json()["force"] is False
    finally:
        server.shutdown()
        server.server_close()

    # 5. Static HTML/CSS/JS polish & security contracts
    assert ".stage-hdr { display:flex; justify-content:space-between; align-items:flex-start; flex-wrap:nowrap; gap:8px; }" in DASHBOARD_HTML
    assert ".stage-hdr .tag { white-space:nowrap; flex-shrink:0; }" in DASHBOARD_HTML
    assert ".stage-hdr .dot { margin-top:5px; }" in DASHBOARD_HTML
    assert 'id="add-task-deps-list"' in DASHBOARD_HTML
    assert 'id="edit-task-deps-list"' in DASHBOARD_HTML
    assert 'id="add-task-deps-input"' not in DASHBOARD_HTML
    assert 'id="replan-status"' in DASHBOARD_HTML
    assert "Re-planning..." in DASHBOARD_HTML
    assert "function safeHttpUrl(" in DASHBOARD_HTML
    assert "function safeHttpUrl(" in TASK_TRANSCRIPT_HTML

    # Autofocus moved to primary input on form dialogs, kept on Cancel ONLY in archive-confirm-dialog
    assert 'id="replan-feedback-input"' in DASHBOARD_HTML
    assert 'autofocus required></textarea>' in DASHBOARD_HTML
    assert 'id="edit-task-title-input" class="dlg-input" type="text" maxlength="160" autofocus required' in DASHBOARD_HTML
    assert 'id="add-task-title-input" class="dlg-input" type="text" maxlength="160" placeholder="e.g. CSV Export &amp; Analytics" autofocus required' in DASHBOARD_HTML
    assert DASHBOARD_HTML.count('value="cancel" autofocus') == 1

    # Left-rail Planned group has no inline Run / Abandon buttons
    assert 'onclick="runPlannedTask(event, this)">Run<' not in DASHBOARD_HTML
    assert 'onclick="abandonPlannedTask(event, this)">Abandon</button>\n             </span>' not in DASHBOARD_HTML

    # 6. Node JS verification of numeric stage ordering, unmet dep blocking, dep checklist, and safeHttpUrl
    if shutil.which("node"):
        script = re.search(r"<script>(.*?)</script>", DASHBOARD_HTML, re.S)
        assert script is not None
        fns = script.group(1).split("async function refresh()")[0]
        probe = (
            'const window = { location: { pathname: "/", search: "" } };\n'
            + fns
            + """
// safeHttpUrl blocks javascript:/data: and allows http/https
if (safeHttpUrl("javascript:alert(1)") !== "") throw new Error("safeHttpUrl must reject javascript:");
if (safeHttpUrl("data:text/html,<h1>x</h1>") !== "") throw new Error("safeHttpUrl must reject data:");
if (safeHttpUrl("https://github.com/org/repo/pull/1") !== "https://github.com/org/repo/pull/1") {
  throw new Error("safeHttpUrl must allow https://");
}
const xssInsp = renderInspector({
  task_id: "xss-1", title: "XSS Test", project: "demo", stage: "done", runner: "agy",
  pr_url: "javascript:alert(1)", steps: [], events: [], screenshots: [],
});
if (xssInsp.includes("javascript:alert")) throw new Error("renderInspector rendered unsafe javascript: href");

// Numeric Stage 1, 2, 3, 4 ordering even when Stage 4 has no dependencies (not root-first topoSort!)
const fourStagePlan = {
  plan_id: "plan-order-1234",
  goal: "Four-stage rollout",
  project: "demo",
  status: "active",
  auto_advance: true,
  tasks: [
    { task_id: "st-4", title: "Docs & Guide", prompt: "Write docs", stage: "planned", depends_on: [], order: 4 },
    { task_id: "st-2", title: "Voting UI", prompt: "Add voting", stage: "planned", depends_on: ["st-1"], order: 2 },
    { task_id: "st-1", title: "Core API", prompt: "Build API", stage: "in_progress", depends_on: [], order: 1 },
    { task_id: "st-3", title: "Analytics", prompt: "Add charts", stage: "planned", depends_on: ["st-2"], order: 3 },
  ],
  revisions: [],
};
latestData = {
  projects: [{ name: "demo", archived: false }],
  all_projects: [{ name: "demo", archived: false }],
  archived_projects: [],
  archived_task_count: 0,
  plans: [fourStagePlan],
  tasks: fourStagePlan.tasks.map(t => ({
    ...t, project: "demo", runner: "agy", plan_id: fourStagePlan.plan_id,
    plan_goal: fourStagePlan.goal, plan_order: t.order, steps: [], events: [], screenshots: [],
  })),
};

const cardHtml = renderPlanCard(fourStagePlan);
const i1 = cardHtml.indexOf("Stage 1");
const i2 = cardHtml.indexOf("Stage 2");
const i3 = cardHtml.indexOf("Stage 3");
const i4 = cardHtml.indexOf("Stage 4");
if (!(i1 >= 0 && i1 < i2 && i2 < i3 && i3 < i4)) {
  throw new Error(`Stages out of numeric order: ${i1}, ${i2}, ${i3}, ${i4}`);
}

// Blocked by Stage 1 pill + disabled Run Now on Stage 2 in BOTH plan card and Planned Task Inspector
if (!cardHtml.includes("Blocked by Stage 1")) {
  throw new Error("renderPlanCard missing Blocked by Stage 1 pill");
}
if (!cardHtml.includes('data-task-id="st-2" data-task-title="Voting UI" disabled title="Cannot run yet')) {
  throw new Error("renderPlanCard did not disable Run Now with tooltip on blocked Stage 2");
}
const blockedInsp = renderInspector(latestData.tasks.find(t => t.task_id === "st-2"));
if (!blockedInsp.includes("Blocked by Stage 1")) {
  throw new Error("renderInspector missing Blocked by Stage 1 pill");
}
if (!blockedInsp.includes('disabled title="Cannot run yet')) {
  throw new Error("renderInspector did not disable Run Now with tooltip on blocked Stage 2");
}

// Stage Dependency Checklist for Add (auto-checks latest non-abandoned stage: st-4) & Edit (excludes self)
const addChecklist = renderStageDepsChecklist(fourStagePlan, { autoCheckLatest: true });
if (!addChecklist.includes('type="checkbox" value="st-4" checked')) {
  throw new Error("Add checklist did not auto-check latest non-abandoned stage st-4");
}
if (!addChecklist.includes("Stage 1:") || !addChecklist.includes("Stage 2:")) {
  throw new Error("Add checklist missing Stage labels");
}
const editChecklist = renderStageDepsChecklist(fourStagePlan, { excludeTaskId: "st-2", checkedIds: ["st-1"] });
if (editChecklist.includes('value="st-2"')) {
  throw new Error("Edit checklist must exclude self task st-2");
}
if (!editChecklist.includes('type="checkbox" value="st-1" checked')) {
  throw new Error("Edit checklist did not check existing dependency st-1");
}
"""
        )
        res = subprocess.run(["node", "-e", probe], capture_output=True, text=True)
        assert res.returncode == 0, f"Node hardening UI check failed: {res.stderr}"


def test_preview_proxy_streams_sse_without_buffering(redis_url: str, tmp_path: Path) -> None:
    import json
    import os
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    import httpx
    import redis as sync_redis

    from orchestrator.preview import PREVIEWS_REDIS_KEY, PreviewManager
    from orchestrator.projects import ProjectRegistry
    from orchestrator.web_dashboard import _QuietThreadingHTTPServer, make_handler

    assert _QuietThreadingHTTPServer.daemon_threads is True

    r = sync_redis.from_url(redis_url, decode_responses=True)
    r.flushdb()

    got_first_chunk = threading.Event()
    release_stream = threading.Event()

    class SSEUpstreamHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/api/events":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                try:
                    self.wfile.write(b'data: {"status":"connected"}\n\n')
                    self.wfile.flush()
                    # Wait until the client confirms receipt of chunk 1 BEFORE sending chunk 2,
                    # proving the proxy streamed chunk 1 immediately without buffering until EOF.
                    got_first_chunk.wait(timeout=5.0)
                    self.wfile.write(b'data: {"status":"tick","seq":2}\n\n')
                    self.wfile.flush()
                    # Keep the upstream open until the test finishes reading both chunks.
                    release_stream.wait(timeout=5.0)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    return
                return
            if self.path == "/":
                body = b"<!doctype html><html><head><title>Orbit</title></head><body><h1>Orbit</h1></body></html>"
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_error(404)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    upstream = ThreadingHTTPServer(("127.0.0.1", 0), SSEUpstreamHandler)
    upstream.daemon_threads = True
    upstream_port = upstream.server_address[1]
    upstream_thread = threading.Thread(target=upstream.serve_forever, daemon=True)
    upstream_thread.start()

    # Register the running upstream directly in Redis so _proxy_preview_request forwards to it.
    r.hset(
        PREVIEWS_REDIS_KEY,
        "orbit-sse",
        json.dumps(
            {
                "target_id": "orbit-sse",
                "project": "orbit-sse",
                "status": "running",
                "pid": os.getpid(),
                "port": upstream_port,
            }
        ),
    )

    reg = ProjectRegistry(tmp_path / "projects.json")
    mgr = PreviewManager(redis_url)
    dash = _QuietThreadingHTTPServer(
        ("127.0.0.1", 0),
        make_handler(redis_url, registry=reg, preview_manager=mgr),
    )
    dash_port = dash.server_address[1]
    dash_thread = threading.Thread(target=dash.serve_forever, daemon=True)
    dash_thread.start()
    base = f"http://127.0.0.1:{dash_port}"

    try:
        with httpx.Client(timeout=5.0) as client:
            with client.stream(
                "GET",
                f"{base}/preview/orbit-sse/api/events",
                headers={"Accept": "text/event-stream"},
            ) as resp:
                assert resp.status_code == 200
                assert "text/event-stream" in resp.headers.get("content-type", "").lower()
                assert resp.headers.get("cache-control") == "no-cache"
                assert resp.headers.get("x-accel-buffering") == "no"
                assert "content-length" not in resp.headers
                assert "orchestrator_preview_target=orbit-sse" in resp.headers.get("set-cookie", "")

                lines = resp.iter_lines()
                first_data = ""
                for line in lines:
                    if line.startswith("data:"):
                        first_data = line
                        break
                assert first_data == 'data: {"status":"connected"}'

                # Verify a concurrent non-SSE HTML request succeeds while SSE is open
                with httpx.Client(timeout=5.0) as other_client:
                    html_resp = other_client.get(f"{base}/preview/orbit-sse/")
                    assert html_resp.status_code == 200
                    assert '<base href="/preview/orbit-sse/">' in html_resp.text
                    assert int(html_resp.headers["content-length"]) == len(html_resp.content)

                # Signal upstream to send the second SSE chunk now that chunk 1 arrived live
                got_first_chunk.set()
                second_data = ""
                for line in lines:
                    if line.startswith("data:"):
                        second_data = line
                        break
                assert second_data == 'data: {"status":"tick","seq":2}'
                release_stream.set()
    finally:
        got_first_chunk.set()
        release_stream.set()
        dash.shutdown()
        dash.server_close()
        upstream.shutdown()
        upstream.server_close()


def test_dashboard_plan_crumb_wrap_and_self_heal_before_after_ui() -> None:
    import re
    import shutil

    from orchestrator.web_dashboard import DASHBOARD_HTML, TASK_TRANSCRIPT_HTML

    # 1. CSS guards preventing View Plan clipping in Initiative breadcrumb bar
    assert ".mc-layout > *, .main-grid > * { min-width:0; }" in DASHBOARD_HTML
    assert ".panel { background:var(--surface); border:1px solid var(--border); border-radius:10px; padding:14px 16px; min-width:0; max-width:100%; }" in DASHBOARD_HTML
    assert ".plan-crumb {" in DASHBOARD_HTML and "min-width:0;" in DASHBOARD_HTML
    assert ".plan-crumb > span { flex:1 1 220px; min-width:0; overflow-wrap:anywhere;" in DASHBOARD_HTML
    assert ".plan-crumb button { flex-shrink:0; white-space:nowrap; }" in DASHBOARD_HTML

    # 2. Self-Heal Before -> After comparison & timeline contracts
    assert "Before → After Self-Heal" in DASHBOARD_HTML
    assert "BEFORE HEAL" in DASHBOARD_HTML
    assert "AFTER HEAL" in DASHBOARD_HTML
    assert "Healed on Attempt" in DASHBOARD_HTML
    assert "Healed on Attempt" in TASK_TRANSCRIPT_HTML

    if shutil.which("node"):
        script = re.search(r"<script>(.*?)</script>", DASHBOARD_HTML, re.S)
        assert script is not None
        fns = script.group(1).split("async function refresh()")[0]
        probe = (
            'const window = { location: { pathname: "/", search: "" } };\n'
            + fns
            + """
// A. Attempt 1 -> Attempt 2 with diff_stat, defects, and before_heal_* visual comparison
const healedTask = {
  task_id: "orbit-heal-1234",
  title: "Orbit Telemetry Live UI",
  project: "orbit",
  stage: "in_review",
  runner: "agy",
  screenshots: [
    "before_heal_desktop.png",
    "before_heal_mobile.png",
    "desktop.png",
    "mobile.png",
  ],
  repair_history: [
    {
      attempt: 1,
      trigger: "ux_audit_failed",
      outcome: "failed",
      summary: "Status pill stuck on CONNECTING and mobile header overflowed.",
      defects: ["Status badge stuck on CONNECTING", "Horizontal overflow at 390px"],
      before_screenshots: [".artifacts/screenshots/before_heal_desktop.png"],
    },
    {
      attempt: 2,
      trigger: "ux_audit_failed",
      outcome: "passed",
      summary: "Fixed SSE streaming and wrapped mobile header controls.",
      diff_stat: "2 files changed, 28 insertions(+), 6 deletions(-)",
    },
  ],
  steps: [],
  events: [],
};

const proofHtml = renderVisualProof(healedTask);
if (!proofHtml.includes("2 attempts")) throw new Error("Expected '2 attempts' header label");
if (!proofHtml.includes("Attempt 1") || !proofHtml.includes("Attempt 2")) throw new Error("Missing Attempt 1/2 tags");
if (!proofHtml.includes("tag-kill")) throw new Error("Missing red tag-kill for failed attempt");
if (!proofHtml.includes("tag-ship")) throw new Error("Missing green tag-ship for passed attempt");
if (!proofHtml.includes("2 files changed, 28 insertions(+), 6 deletions(-)")) throw new Error("Missing diff_stat pill");
if (!proofHtml.includes("<li>Status badge stuck on CONNECTING</li>")) throw new Error("Missing defects bullet list");
if (!proofHtml.includes("Before → After Self-Heal")) throw new Error("Missing Before -> After Self-Heal block");
if (!proofHtml.includes("BEFORE HEAL") || !proofHtml.includes("AFTER HEAL")) throw new Error("Missing BEFORE/AFTER HEAL badges");

// Verify before_heal_* screenshots are NOT duplicated in main Live Browser Captures grid
const capturesStart = proofHtml.indexOf("Live Browser Captures");
const healStart = proofHtml.indexOf("Self-Heal Attempt Timeline");
if (!(capturesStart >= 0 && healStart > capturesStart)) throw new Error("Expected Live Browser Captures before Self-Heal section");
const mainCapturesSlice = proofHtml.slice(capturesStart, healStart);
if (mainCapturesSlice.includes("before_heal_")) {
  throw new Error("before_heal_* screenshots must be excluded from main Live Browser Captures grid");
}
if (!mainCapturesSlice.includes("2 screenshots")) {
  throw new Error("Main Live Browser Captures grid should show only the 2 final screenshots");
}
const healSlice = proofHtml.slice(healStart);
if (!healSlice.includes("before_heal_desktop.png") || !healSlice.includes("before_heal_mobile.png")) {
  throw new Error("Self-Heal comparison block missing before_heal_* screenshots");
}
if (!healSlice.includes("desktop.png") || !healSlice.includes("mobile.png")) {
  throw new Error("Self-Heal comparison block missing paired after-heal screenshots");
}

// B. Legacy single-entry Attempt 2 shows 'Healed on Attempt 2' instead of '1 attempt'
const legacyTask = {
  task_id: "legacy-heal-5678",
  title: "Legacy Self-Heal",
  project: "orbit",
  stage: "in_review",
  runner: "agy",
  screenshots: ["desktop.png"],
  repair_history: [
    { attempt: 2, trigger: "pytest_failed", outcome: "passed", summary: "Attempt 2 resolved pytest_failed." },
  ],
  steps: [],
  events: [],
};
const legacyProof = renderVisualProof(legacyTask);
if (!legacyProof.includes("Healed on Attempt 2")) {
  throw new Error("Legacy Attempt 2 task should show 'Healed on Attempt 2'");
}
if (legacyProof.includes(">1 attempt<")) {
  throw new Error("Legacy Attempt 2 task must not show confusing '1 attempt'");
}
const legacyInsp = renderInspector(legacyTask);
if (!legacyInsp.includes("🩹 Healed on Attempt 2")) {
  throw new Error("Inspector badge should show '🩹 Healed on Attempt 2' for legacy Attempt 2");
}
"""
        )
        res = subprocess.run(["node", "-e", probe], capture_output=True, text=True)
        assert res.returncode == 0, f"Node self-heal UI check failed: {res.stderr}"





