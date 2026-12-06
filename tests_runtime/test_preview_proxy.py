"""Unit tests for PreviewManager, detect_preview_command, rewrite_html_for_preview, and EventPayload.preview_url."""

from __future__ import annotations

import json
import os
import urllib.request
from pathlib import Path

import pytest
import redis as sync_redis

from orchestrator.config import OrchestratorConfig
from orchestrator.ic1 import EventActor, EventPayload, TaskEventEnvelope, generate_task_id
from orchestrator.preview import (
    PREVIEWS_REDIS_KEY,
    PreviewManager,
    detect_preview_command,
    rewrite_html_for_preview,
    should_browser_verify,
    verify_preview_in_browser,
)
from orchestrator.projects import ProjectConfig, ProjectRegistry


def test_event_payload_preview_url_roundtrip() -> None:
    tid = generate_task_id()
    env = TaskEventEnvelope(
        task_id=tid,
        track="coordinator",
        source="swarm",
        kind="verdict",
        actor=EventActor(type="agent", id="coordinator"),
        payload=EventPayload(
            summary="Ready for review",
            preview_url="https://demo.trycloudflare.com/preview/chirp/",
        ),
    )
    assert env.payload.preview_url == "https://demo.trycloudflare.com/preview/chirp/"
    roundtrip = TaskEventEnvelope.from_json(env.to_json())
    assert roundtrip.payload.preview_url == "https://demo.trycloudflare.com/preview/chirp/"

    default_payload = EventPayload(summary="No preview")
    assert default_payload.preview_url is None


def test_detect_preview_command_priority_and_variants(tmp_path: Path) -> None:
    # Empty directory -> None
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    assert detect_preview_command(empty_dir, 9001) is None

    # 1. .orchestrator/preview.json takes highest priority
    custom_dir = tmp_path / "custom"
    (custom_dir / ".orchestrator").mkdir(parents=True)
    (custom_dir / "app.py").write_text("print('ignored')\n", encoding="utf-8")
    (custom_dir / ".orchestrator" / "preview.json").write_text(
        json.dumps({"cmd": ["uvicorn", "main:app", "--port", "{port}"], "env": {"FOO": "bar_{port}"}}),
        encoding="utf-8",
    )
    detected = detect_preview_command(custom_dir, 9123)
    assert detected is not None
    cmd, env = detected
    assert cmd == ["uvicorn", "main:app", "--port", "9123"]
    assert env["FOO"] == "bar_9123"
    assert env["PORT"] == "9123"

    # 2a. app.py delegating to <pkg>/__main__.py with --port
    chirp_like = tmp_path / "chirp_like"
    (chirp_like / "chirp").mkdir(parents=True)
    (chirp_like / "app.py").write_text("from chirp.__main__ import main\nmain()\n", encoding="utf-8")
    (chirp_like / "chirp" / "__main__.py").write_text("parser.add_argument('--port')\n", encoding="utf-8")
    detected_app = detect_preview_command(chirp_like, 9222)
    assert detected_app is not None
    cmd_app, env_app = detected_app
    assert str(chirp_like / "app.py") in cmd_app
    assert "--port" in cmd_app and "9222" in cmd_app
    assert env_app["CHIRP_PORT"] == "9222"

    # 2b. <pkg>/__main__.py without app.py
    pkg_only = tmp_path / "pkg_only"
    (pkg_only / "myapp").mkdir(parents=True)
    (pkg_only / "myapp" / "__main__.py").write_text("print('hi')\n", encoding="utf-8")
    detected_pkg = detect_preview_command(pkg_only, 9333)
    assert detected_pkg is not None
    cmd_pkg, _ = detected_pkg
    assert "-m" in cmd_pkg and "myapp" in cmd_pkg
    assert "--port" not in cmd_pkg

    # 3. package.json (dev preferred over start)
    node_dir = tmp_path / "node_app"
    node_dir.mkdir()
    (node_dir / "package.json").write_text(
        json.dumps({"scripts": {"start": "node server.js", "dev": "vite"}}),
        encoding="utf-8",
    )
    detected_node = detect_preview_command(node_dir, 9444)
    assert detected_node is not None
    cmd_node, env_node = detected_node
    assert cmd_node[1:] == ["run", "dev"]
    assert env_node["PORT"] == "9444"

    # 4. static/index.html and index.html
    static_dir = tmp_path / "static_app"
    (static_dir / "static").mkdir(parents=True)
    (static_dir / "static" / "index.html").write_text("<h1>Hi</h1>", encoding="utf-8")
    detected_static = detect_preview_command(static_dir, 9555)
    assert detected_static is not None
    assert "http.server" in detected_static[0]
    assert str(static_dir / "static") in detected_static[0]

    root_html_dir = tmp_path / "root_html"
    root_html_dir.mkdir()
    (root_html_dir / "index.html").write_text("<h1>Root</h1>", encoding="utf-8")
    detected_root = detect_preview_command(root_html_dir, 9666)
    assert detected_root is not None
    assert "http.server" in detected_root[0]
    assert str(root_html_dir) in detected_root[0]


def test_rewrite_html_for_preview() -> None:
    raw = b"<!doctype html><html><HEAD><title>Chirp</title></HEAD><body></body></html>"
    rewritten = rewrite_html_for_preview(raw, "/preview/chirp")
    text = rewritten.decode("utf-8")
    assert '<HEAD><base href="/preview/chirp/">' in text
    assert 'data-preview-shim="1"' in text
    assert '"/preview/chirp"' in text
    assert "XMLHttpRequest.prototype.open" in text
    assert "window.EventSource" in text

    # Idempotent if called again
    assert rewrite_html_for_preview(rewritten, "/preview/chirp/") == rewritten

    # Fallback when <head> is missing
    no_head = b"<div>Hello</div>"
    rewritten_no_head = rewrite_html_for_preview(no_head, "preview/demo/")
    assert rewritten_no_head.decode("utf-8").startswith('<base href="/preview/demo/">')


def test_preview_manager_lifecycle_and_reuse(redis_url: str, tmp_path: Path) -> None:
    app1 = tmp_path / "app1"
    app1.mkdir()
    (app1 / "index.html").write_text("<h1>App One</h1>", encoding="utf-8")

    app2 = tmp_path / "app2"
    app2.mkdir()
    (app2 / "index.html").write_text("<h1>App Two</h1>", encoding="utf-8")

    cfg = OrchestratorConfig(
        repo_root=tmp_path,
        redis_url=redis_url,
        dashboard_url="https://tunnel.trycloudflare.com",
    )
    mgr = PreviewManager(redis_url, config=cfg)

    try:
        meta1 = mgr.start_preview("chirp", app1, project="chirp")
        assert meta1["target_id"] == "chirp"
        assert meta1["status"] == "running"
        assert meta1["preview_path"] == "/preview/chirp/"
        assert meta1["public_url"] == "https://tunnel.trycloudflare.com/preview/chirp/"
        assert meta1["local_url"] == f"http://127.0.0.1:{meta1['port']}"

        # Verify HTTP server actually responds
        with urllib.request.urlopen(meta1["local_url"] + "/index.html", timeout=2.0) as resp:
            assert resp.status == 200
            assert b"App One" in resp.read()

        # Verify Redis hash entry
        r = sync_redis.from_url(redis_url, decode_responses=True)
        stored = json.loads(r.hget(PREVIEWS_REDIS_KEY, "chirp") or "{}")
        assert stored["pid"] == meta1["pid"]

        # Reuse existing healthy process for same target_id & app_dir
        meta1_again = mgr.start_preview("chirp", app1, project="chirp")
        assert meta1_again["pid"] == meta1["pid"]
        assert meta1_again["port"] == meta1["port"]

        # get_preview and list_previews
        got = mgr.get_preview("chirp")
        assert got is not None and got["status"] == "running"
        listed = mgr.list_previews()
        assert any(item["target_id"] == "chirp" for item in listed)

        # Different app_dir replaces running process
        meta2 = mgr.start_preview("chirp", app2, project="chirp")
        assert meta2["pid"] != meta1["pid"]
        with pytest.raises(OSError):
            os.kill(meta1["pid"], 0)

        assert mgr.stop_preview("chirp") is True
        assert mgr.stop_preview("chirp") is False
        assert mgr.get_preview("chirp") is None
    finally:
        mgr.stop_preview("chirp")


def test_resolve_target_dir(redis_url: str, tmp_path: Path) -> None:
    repo = tmp_path / "chirp"
    repo.mkdir()
    wt_coord = repo / ".worktrees" / "chirp-api-1234" / "coordinator"
    wt_win = repo / ".worktrees" / "chirp-api-1234" / "track-b"
    wt_coord.mkdir(parents=True)
    wt_win.mkdir(parents=True)

    reg_path = tmp_path / "projects.json"
    registry = ProjectRegistry(reg_path)
    registry.register(ProjectConfig(name="chirp", channel_id="111", repo_root=str(repo)))

    mgr = PreviewManager(redis_url)

    # Project name lookup
    p_dir, p_name, t_id = mgr.resolve_target_dir("chirp", registry)
    assert p_dir == repo.resolve()
    assert p_name == "chirp"
    assert t_id is None

    # Task lookup with winning track in Redis
    r = sync_redis.from_url(redis_url, decode_responses=True)
    r.hset("discord:task_projects", "chirp-api-1234", "chirp")
    r.hset("discord:task_winning_track", "chirp-api-1234", "track-b")
    t_dir, tp_name, tt_id = mgr.resolve_target_dir("chirp-api-1234", registry)
    assert t_dir == wt_win.resolve()
    assert tp_name == "chirp"
    assert tt_id == "chirp-api-1234"

    # Unknown target
    assert mgr.resolve_target_dir("nonexistent-id", registry) == (None, None, None)


def test_should_browser_verify_flags_and_keywords() -> None:
    assert should_browser_verify("Build API", explicit_flag=True) is True
    assert should_browser_verify("Build API", explicit_flag=False) is False
    assert should_browser_verify("Build UI and verify in browser") is True
    assert should_browser_verify("Run live browser verification on feed") is True
    assert should_browser_verify("Add SQLite index") is False


def test_verify_preview_in_browser_live_local_server(redis_url: str, tmp_path: Path) -> None:
    app_dir = tmp_path / "demo_site"
    app_dir.mkdir()
    (app_dir / "style.css").write_text("body { color: white; }", encoding="utf-8")
    (app_dir / "index.html").write_text(
        "<!doctype html><html><head><title>Chirp Test</title>"
        '<link rel="stylesheet" href="/style.css"></head>'
        "<body><h1>Hello Chirp</h1><button>Post</button></body></html>",
        encoding="utf-8",
    )

    cfg = OrchestratorConfig(repo_root=tmp_path, redis_url=redis_url)
    mgr = PreviewManager(redis_url, config=cfg)
    try:
        meta = mgr.start_preview("demo-site", app_dir, project="demo-site")
        shot = tmp_path / "verify_shot.png"
        res = mgr.verify_preview("demo-site", screenshot_path=shot)
        assert res["passed"] is True
        assert res["http_status"] == 200
        assert res["title"] == "Chirp Test"
        assert res["assets_checked"] == 1
        assert res["failed_assets"] == []
        assert res["interactive_elements"] >= 1
        assert res["dom_text_len"] > 0

        stored = mgr.get_preview("demo-site")
        assert stored is not None
        assert stored["browser_verification"]["passed"] is True
    finally:
        mgr.stop_preview("demo-site")
