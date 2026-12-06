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
    assert field_map["Review PR"] == "[Open PR ↗](https://github.com/jeffrand/orchestrator/pull/42)"
    assert field_map["Full Steps / Responses"] == "[Transcript ↗](https://dash.example.test/tasks/task_20261206_aa11bb)"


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
