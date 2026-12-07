from __future__ import annotations

import http.server
import json
import re
import socketserver
import subprocess
import threading
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
import redis as sync_redis

from orchestrator.config import OrchestratorConfig
from orchestrator.discovery import EXPLORES_REDIS_KEY, DiscoveryManager
from orchestrator.mention_router import SUPPORTED_COMMANDS, route_mention_intent
from orchestrator.ops_healer import COOLDOWN_KEY_PREFIX, INCIDENTS_REDIS_KEY, OpsHealer
from orchestrator.preview import PreviewManager


def _flush_redis(redis_url: str) -> None:
    client = sync_redis.Redis.from_url(redis_url, decode_responses=True)
    client.flushdb()


def test_discovery_tradeoff_questions():
    questions = DiscoveryManager.generate_tradeoff_questions("real-time analytics dashboard for support ops")
    assert len(questions) == 3
    assert all(isinstance(q, str) and q.endswith("?") for q in questions)
    assert any("analytics dashboard" in q.lower() for q in questions)


def test_discovery_full_lifecycle_live_previews_promote_and_kill(redis_url: str, tmp_path: Path):
    _flush_redis(redis_url)
    repo_root = tmp_path / "demo_repo"
    repo_root.mkdir()
    cfg = OrchestratorConfig(
        repo_root=repo_root,
        redis_url=redis_url,
        dashboard_url="http://127.0.0.1:8765",
    )
    mgr = DiscoveryManager(redis_url, config=cfg)
    preview_mgr = PreviewManager(redis_url, config=cfg)

    explore_id: str | None = None
    try:
        session = mgr.create_and_build_prototypes(
            "interactive billing usage explorer",
            project="billing-web",
            repo_root=repo_root,
            channel_id="123456789",
            user_id="987654321",
            use_llm=False,
        )
        explore_id = session["explore_id"]
        assert re.match(r"^exp-[a-z0-9-]+-[a-f0-9]{4}$", explore_id)
        assert session["status"] == "active"
        assert session["promoted_option"] is None
        assert len(session["tradeoff_questions"]) == 3

        opt_a = session["options"]["a"]
        opt_b = session["options"]["b"]
        index_a = Path(opt_a["index_path"])
        index_b = Path(opt_b["index_path"])
        assert index_a.is_file()
        assert index_b.is_file()
        assert index_a == repo_root / ".orchestrator" / "explores" / explore_id / "option-a" / "index.html"
        assert index_b == repo_root / ".orchestrator" / "explores" / explore_id / "option-b" / "index.html"

        html_a = index_a.read_text(encoding="utf-8")
        html_b = index_b.read_text(encoding="utf-8")
        assert html_a != html_b
        assert "High-Velocity Power Workspace" in html_a
        assert "Calm Guided Editorial" in html_b
        assert "<script>" in html_a and "<script>" in html_b

        assert opt_a["preview_target_id"] == f"{explore_id}-a"
        assert opt_b["preview_target_id"] == f"{explore_id}-b"
        assert opt_a["public_url"] == f"http://127.0.0.1:8765/preview/{explore_id}-a/"
        assert opt_b["public_url"] == f"http://127.0.0.1:8765/preview/{explore_id}-b/"

        # Both previews are live and serve distinct interactive HTML over HTTP
        resp_a = httpx.get(opt_a["local_url"], timeout=4.0)
        resp_b = httpx.get(opt_b["local_url"], timeout=4.0)
        assert resp_a.status_code == 200
        assert resp_b.status_code == 200
        assert "High-Velocity Power Workspace" in resp_a.text
        assert "Calm Guided Editorial" in resp_b.text

        # Stored in Redis hash discord:explores
        fetched = mgr.get_explore(explore_id)
        assert fetched is not None
        assert fetched["explore_id"] == explore_id
        listed = mgr.list_explores()
        assert any(item["explore_id"] == explore_id for item in listed)

        client = sync_redis.Redis.from_url(redis_url, decode_responses=True)
        assert client.hexists(EXPLORES_REDIS_KEY, explore_id)

        # Promote Option A -> writes SPEC.md and stops BOTH throwaway previews (no orphaned winner preview)
        promoted = mgr.promote_option(explore_id, "a")
        assert promoted["explore_id"] == explore_id
        assert promoted["choice"] == "a"
        assert promoted["project"] == "billing-web"
        assert Path(promoted["repo_root"]) == repo_root.resolve()
        spec_path = Path(promoted["spec_path"])
        assert spec_path.is_file()
        spec_text = spec_path.read_text(encoding="utf-8")
        assert "Option A" in spec_text
        assert "interactive billing usage explorer" in spec_text
        assert "SPEC.md" in promoted["prompt"]

        assert preview_mgr.get_preview(f"{explore_id}-b") is None
        assert preview_mgr.get_preview(f"{explore_id}-a") is None

        updated = mgr.get_explore(explore_id)
        assert updated is not None
        assert updated["promoted_option"] == "a"
        assert updated["status"] == "promoted"

        # Re-promoting an already-promoted explore raises ValueError and preserves SPEC.md
        with pytest.raises(ValueError, match="promoted"):
            mgr.promote_option(explore_id, "b")
        assert spec_path.read_text(encoding="utf-8") == spec_text

        # Invalid choice / unknown explore_id
        with pytest.raises(ValueError):
            mgr.promote_option(explore_id, "c")
        with pytest.raises(KeyError):
            mgr.promote_option("exp-missing-0000", "a")

        # Kill marks session killed and prevents subsequent promotion
        assert mgr.kill_explore(explore_id) is True
        assert preview_mgr.get_preview(f"{explore_id}-a") is None
        assert preview_mgr.get_preview(f"{explore_id}-b") is None
        killed = mgr.get_explore(explore_id)
        assert killed is not None and killed["status"] == "killed"
        with pytest.raises(ValueError, match="killed"):
            mgr.promote_option(explore_id, "a")
        assert mgr.kill_explore("exp-nonexistent-0000") is False
    finally:
        if explore_id:
            mgr.kill_explore(explore_id)


def test_discovery_llm_customization_and_timeout_fallback(
    redis_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _flush_redis(redis_url)
    repo_root = tmp_path / "llm_repo"
    repo_root.mkdir()
    mgr = DiscoveryManager(redis_url)

    monkeypatch.setattr("orchestrator.discovery.shutil.which", lambda name: "/usr/local/bin/agy" if name == "agy" else None)

    custom_html = "<!DOCTYPE html><html><head><meta name='viewport' content='width=device-width,initial-scale=1'><title>Custom LLM A</title></head><body><h1>Custom Power Proto</h1><button onclick='alert(1)'>Go</button><script>window.__demo=1;</script></body></html>"
    call_count = {"n": 0}
    seen_cmds: list[list[str]] = []

    def fake_run(cmd, **kwargs):
        call_count["n"] += 1
        seen_cmds.append(cmd)
        if call_count["n"] == 1:
            return MagicMock(returncode=0, stdout=json.dumps({"result": custom_html}), stderr="")
        raise subprocess.TimeoutExpired(cmd=cmd, timeout=kwargs.get("timeout", 12.0))

    monkeypatch.setattr("orchestrator.discovery.subprocess.run", fake_run)

    explore_id: str | None = None
    try:
        session = mgr.create_and_build_prototypes(
            "team incident timeline",
            project="ops-ui",
            repo_root=repo_root,
            channel_id="111",
            user_id="222",
            use_llm=True,
        )
        explore_id = session["explore_id"]
        assert call_count["n"] == 2
        for cmd in seen_cmds:
            assert "/usr/local/bin/agy" in cmd
            assert "--mode" in cmd and "auto" in cmd
            assert "--dangerously-skip-permissions" in cmd
            assert "--effort" in cmd and "low" in cmd
        html_a = Path(session["options"]["a"]["index_path"]).read_text(encoding="utf-8")
        html_b = Path(session["options"]["b"]["index_path"]).read_text(encoding="utf-8")
        assert "Custom Power Proto" in html_a
        # Option B fell back seamlessly to the tailored editorial template on timeout
        assert "Calm Guided Editorial" in html_b
    finally:
        if explore_id:
            mgr.kill_explore(explore_id)


def test_discovery_prototype_html_escapes_xss_and_avoids_innerhtml() -> None:
    from orchestrator.discovery import _render_option_a_html, _render_option_b_html

    xss_goal = '</script><img src=x onerror="alert(1)"> & live <script>evil()</script>'
    xss_questions = ['How should </script><svg onload=alert(2)> render?']

    html_a = _render_option_a_html(
        explore_id="exp-xss-1234",
        goal=xss_goal,
        project="proj<script>",
        questions=xss_questions,
    )
    html_b = _render_option_b_html(
        explore_id="exp-xss-1234",
        goal=xss_goal,
        project="proj<script>",
        questions=xss_questions,
    )

    for rendered in (html_a, html_b):
        # Raw script breakout or HTML tag injection must never appear unescaped
        assert "<img src=x" not in rendered
        assert "<script>evil()" not in rendered
        assert "<svg onload=" not in rendered
        # JSON embedded inside <script> escapes '<' as \u003c
        assert "\\u003c/script\\u003e" in rendered
        # Client JS must use textContent/DOM nodes, never innerHTML
        assert "innerHTML" not in rendered
        assert "textContent" in rendered


def test_ops_healer_signature_dedup_cooldown_and_updates(redis_url: str):
    _flush_redis(redis_url)
    healer = OpsHealer(redis_url)

    err1 = "2026-12-06T23:44:13.123Z KeyError 'user_id' at 0x7f1a2b3c req=550e8400-e29b-41d4-a716-446655440000 port 51234"
    err2 = "2026-12-06T23:49:55.987Z KeyError 'user_id' at 0x9c8d7e6f req=123e4567-e89b-12d3-a456-426614174000 port 60991"
    sig1 = healer.compute_signature("chirp", err1)
    sig2 = healer.compute_signature("chirp", err2)
    sig_other = healer.compute_signature("chirp", "ZeroDivisionError in billing.py")
    sig_other_proj = healer.compute_signature("other-app", err1)

    assert len(sig1) == 16
    assert re.fullmatch(r"[0-9a-f]{16}", sig1)
    assert sig1 == sig2
    assert sig1 != sig_other
    assert sig1 != sig_other_proj

    # First occurrence triggers heal
    inc1, should_heal1 = healer.record_incident(
        "chirp",
        err1,
        source="runtime_error",
        url="http://127.0.0.1:8765/preview/chirp/",
        cooldown_sec=300,
    )
    assert should_heal1 is True
    assert inc1["signature"] == sig1
    assert inc1["occurrences"] == 1
    assert inc1["status"] == "open"
    assert inc1["heal_task_id"] is None

    # Second occurrence within cooldown is deduplicated and increments occurrences
    inc2, should_heal2 = healer.record_incident(
        "chirp",
        err2,
        source="runtime_error",
        url="http://127.0.0.1:8765/preview/chirp/",
        cooldown_sec=300,
    )
    assert should_heal2 is False
    assert inc2["incident_id"] == inc1["incident_id"]
    assert inc2["occurrences"] == 2

    # Build heal prompt
    prompt = healer.build_heal_prompt(inc2)
    assert inc2["incident_id"] in prompt
    assert "chirp" in prompt
    assert "regression test" in prompt.lower()
    assert "http://127.0.0.1:8765/preview/chirp/" in prompt

    # Update incident status & heal_task_id
    updated = healer.update_incident(inc1["incident_id"], status="healing", heal_task_id="heal-chirp-1234")
    assert updated is not None
    assert updated["status"] == "healing"
    assert updated["heal_task_id"] == "heal-chirp-1234"
    assert healer.update_incident("inc-missing", status="resolved") is None

    # List incidents
    listed = healer.list_incidents(limit=10)
    assert len(listed) == 1
    assert listed[0]["incident_id"] == inc1["incident_id"]

    # Clearing cooldown key allows triggering a fresh heal incident
    client = sync_redis.Redis.from_url(redis_url, decode_responses=True)
    assert client.exists(f"{COOLDOWN_KEY_PREFIX}{sig1}")
    assert client.hexists(INCIDENTS_REDIS_KEY, inc1["incident_id"])
    client.delete(f"{COOLDOWN_KEY_PREFIX}{sig1}")

    inc3, should_heal3 = healer.record_incident("chirp", err2, cooldown_sec=300)
    assert should_heal3 is True
    assert inc3["incident_id"] != inc1["incident_id"]
    assert len(healer.list_incidents(limit=10)) == 2


class _StatusHandler(http.server.BaseHTTPRequestHandler):
    status_code = 200
    body = b"ok"

    def do_GET(self) -> None:  # noqa: N802
        self.send_response(self.status_code)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(self.body)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return


def _start_test_http_server(status_code: int, body: bytes) -> tuple[socketserver.TCPServer, int]:
    handler_cls = type(
        f"_Handler{status_code}",
        (_StatusHandler,),
        {"status_code": status_code, "body": body},
    )
    server = socketserver.TCPServer(("127.0.0.1", 0), handler_cls)
    port = int(server.server_address[1])
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, port


def test_ops_healer_probe_previews_detects_500_and_unreachable(redis_url: str):
    _flush_redis(redis_url)
    healer = OpsHealer(redis_url)

    ok_server, ok_port = _start_test_http_server(200, b"healthy")
    err_server, err_port = _start_test_http_server(500, b"Internal Server Error: db connection failed")

    # Allocate a closed port for unreachable test
    dead_server, dead_port = _start_test_http_server(200, b"bye")
    dead_server.shutdown()
    dead_server.server_close()

    try:
        fake_preview_mgr = MagicMock(spec=PreviewManager)
        fake_preview_mgr.list_previews.return_value = [
            {
                "target_id": "ok-app",
                "project": "ok-app",
                "status": "running",
                "local_url": f"http://127.0.0.1:{ok_port}",
                "public_url": "http://127.0.0.1:8765/preview/ok-app/",
            },
            {
                "target_id": "broken-app",
                "project": "broken-app",
                "status": "running",
                "local_url": f"http://127.0.0.1:{err_port}",
                "public_url": "http://127.0.0.1:8765/preview/broken-app/",
            },
            {
                "target_id": "dead-app",
                "project": "dead-app",
                "status": "running",
                "local_url": f"http://127.0.0.1:{dead_port}",
                "public_url": "http://127.0.0.1:8765/preview/dead-app/",
            },
            {
                "target_id": "stopped-app",
                "project": "stopped-app",
                "status": "stopped",
                "local_url": f"http://127.0.0.1:{dead_port}",
                "public_url": "http://127.0.0.1:8765/preview/stopped-app/",
            },
        ]

        first_probe = healer.probe_previews(fake_preview_mgr)
        assert len(first_probe) == 2
        by_project = {inc["project"]: (inc, trig) for inc, trig in first_probe}
        assert "ok-app" not in by_project
        assert "stopped-app" not in by_project

        broken_inc, broken_trig = by_project["broken-app"]
        assert broken_trig is True
        assert broken_inc["source"] == "preview_probe"
        assert "500" in broken_inc["error_text"]

        dead_inc, dead_trig = by_project["dead-app"]
        assert dead_trig is True
        assert dead_inc["source"] == "preview_probe"
        assert "unreachable" in dead_inc["error_text"].lower()

        # Re-probing immediately deduplicates both via Redis cooldown
        second_probe = healer.probe_previews(fake_preview_mgr)
        assert len(second_probe) == 2
        assert all(trig is False for _, trig in second_probe)
        assert all(inc["occurrences"] == 2 for inc, _ in second_probe)
    finally:
        ok_server.shutdown()
        ok_server.server_close()
        err_server.shutdown()
        err_server.server_close()


@pytest.mark.parametrize(
    ("text", "expected_goal"),
    [
        ("explore dark-mode team inbox", "dark-mode team inbox"),
        ("explore: onboarding checklist", "onboarding checklist"),
        ("prototype 2 directions for mobile checkout", "mobile checkout"),
        ("prototype two directions for an analytics workspace", "an analytics workspace"),
        ("throwaway prototypes for billing settings", "billing settings"),
    ],
)
def test_mention_router_explore_intent(text: str, expected_goal: str):
    assert "explore" in SUPPORTED_COMMANDS
    intent = route_mention_intent(text, in_thread=False, project_name="chirp", use_llm=False)
    assert intent.command == "explore"
    assert intent.options == {"goal": expected_goal}
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9


@pytest.mark.parametrize(
    ("text", "expected_error"),
    [
        ("heal TypeError: cannot read property 'id' of undefined", "TypeError: cannot read property 'id' of undefined"),
        ("heal 500 on /api/orders", "500 on /api/orders"),
        ("auto-fix error ZeroDivisionError in pricing.py", "ZeroDivisionError in pricing.py"),
        ("auto-fix 502 gateway failure on /checkout", "502 gateway failure on /checkout"),
        ("fix 500 error on /api/checkout", "500 error on /api/checkout"),
        ("fix runtime error KeyError in worker", "runtime error KeyError in worker"),
    ],
)
def test_mention_router_heal_intent(text: str, expected_error: str):
    assert "heal" in SUPPORTED_COMMANDS
    intent = route_mention_intent(text, in_thread=False, project_name="chirp", use_llm=False)
    assert intent.command == "heal"
    assert intent.options == {"error": expected_error}
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9


def test_mention_router_does_not_hijack_regular_tasks():
    t1 = route_mention_intent("fix typo in README", in_thread=False, use_llm=False)
    assert t1.command == "task"
    t2 = route_mention_intent("fix server layout spacing", in_thread=False, use_llm=False)
    assert t2.command == "task"
    t3 = route_mention_intent(
        "try two competing approaches for feed ranking",
        in_thread=False,
        use_llm=False,
    )
    assert t3.command == "task"
    assert t3.options["mode"] == "experiment"


def test_mention_router_llm_normalization_explore_and_heal(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("orchestrator.mention_router.shutil.which", lambda _: "/usr/local/bin/agy")

    explore_proc = MagicMock(
        returncode=0,
        stdout=json.dumps({"command": "explore", "options": {"goal": "settings IA"}, "rationale": "Discovery request"}),
        stderr="",
    )
    monkeypatch.setattr("orchestrator.mention_router.subprocess.run", lambda *a, **kw: explore_proc)
    i1 = route_mention_intent("let's brainstorm two clickable mockups for settings IA", in_thread=False, use_llm=True)
    assert i1.command == "explore"
    assert i1.options == {"goal": "settings IA"}
    assert i1.method == "llm"

    heal_proc = MagicMock(
        returncode=0,
        stdout=json.dumps({"command": "heal", "options": {}, "rationale": "Ops incident"}),
        stderr="",
    )
    monkeypatch.setattr("orchestrator.mention_router.subprocess.run", lambda *a, **kw: heal_proc)
    i2 = route_mention_intent("production checkout page is throwing unhandled exceptions", in_thread=False, use_llm=True)
    assert i2.command == "heal"
    assert i2.options == {"error": "production checkout page is throwing unhandled exceptions"}
    assert i2.method == "llm"
