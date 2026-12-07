"""Unit tests for Phase 1 UX Vision & Persona Audit engine and IC-1 EventPayload extensions."""

from __future__ import annotations

import json
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from orchestrator import ux_audit
from orchestrator.ic1 import (
    EventActor,
    EventPayload,
    TaskEventEnvelope,
    generate_task_id,
)
from orchestrator.preview import _find_chrome_binary


def _start_test_server(routes: dict[str, tuple[int, str, str]]) -> tuple[ThreadingHTTPServer, str]:
    """Start an ephemeral local HTTP server returning `(status, content_type, body)` per path."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            status, ctype, body = routes.get(self.path, (404, "text/plain; charset=utf-8", "Not Found"))
            encoded = body.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{port}"


_GOOD_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Sprint Task Board</title>
  <link rel="stylesheet" href="/app.css" />
</head>
<body>
  <header>
    <nav><a href="#tasks">Tasks</a></nav>
  </header>
  <main>
    <h1>Sprint Task Board</h1>
    <p>Organize engineering tasks, track velocity, and ship faster.</p>
    <form>
      <label for="task-title">Task title</label>
      <input id="task-title" type="text" placeholder="Add a sprint task" />
      <button type="submit">Create Task</button>
    </form>
  </main>
  <script src="/app.js"></script>
</body>
</html>
"""

_BROKEN_HTML = """<!doctype html>
<html>
<head>
  <link rel="stylesheet" href="/broken.css" />
  <script src="/missing.js"></script>
</head>
<body>
  <div style="width: 1200px">Static broken card with no controls or viewport</div>
</body>
</html>
"""

_ERROR_HTML = """<!doctype html>
<html>
<head><title>500 Internal Server Error</title></head>
<body>
  <pre>Traceback (most recent call last):
  File "app.py", line 42, in index
    raise RuntimeError("database connection failed")
RuntimeError: database connection failed</pre>
</body>
</html>
"""


def test_ic1_event_payload_extended_fields_roundtrip() -> None:
    tid = generate_task_id()
    env = TaskEventEnvelope(
        task_id=tid,
        track="track-a",
        source="swarm",
        kind="verdict",
        actor=EventActor(type="agent", id="ux-vision-auditor"),
        payload=EventPayload(
            summary="UX audit and decision brief complete",
            repair_history=[{"attempt": 1, "fixed": "viewport meta"}],
            ux_audit={"passed": True, "overall_score": 8.7, "mode": "vlm"},
            decision_brief={"decision": "SHIP", "winner_track": "track-a"},
            applied_learnings=[{"id": "lrn-1", "rule": "Always include viewport meta"}],
            changelog={"task_id": tid, "headline": "Added responsive task board"},
        ),
    )
    roundtrip = TaskEventEnvelope.from_json(env.to_json())
    assert roundtrip.payload.repair_history == [{"attempt": 1, "fixed": "viewport meta"}]
    assert roundtrip.payload.ux_audit == {"passed": True, "overall_score": 8.7, "mode": "vlm"}
    assert roundtrip.payload.decision_brief == {"decision": "SHIP", "winner_track": "track-a"}
    assert roundtrip.payload.applied_learnings == [{"id": "lrn-1", "rule": "Always include viewport meta"}]
    assert roundtrip.payload.changelog == {"task_id": tid, "headline": "Added responsive task board"}

    minimal = TaskEventEnvelope(
        task_id=tid,
        source="swarm",
        kind="status",
        actor=EventActor(type="agent", id="coord"),
        payload=EventPayload(summary="Backward compatible envelope"),
    )
    minimal_rt = TaskEventEnvelope.from_json(minimal.to_json())
    assert minimal_rt.payload.repair_history is None
    assert minimal_rt.payload.ux_audit is None
    assert minimal_rt.payload.decision_brief is None
    assert minimal_rt.payload.applied_learnings is None
    assert minimal_rt.payload.changelog is None


def test_passing_app_multi_viewport_and_empirical_audit(tmp_path: Path) -> None:
    server, base_url = _start_test_server(
        {
            "/": (200, "text/html; charset=utf-8", _GOOD_HTML),
            "/app.css": (200, "text/css; charset=utf-8", "body { font-family: sans-serif; margin: 0; }"),
            "/app.js": (200, "application/javascript; charset=utf-8", "console.log('ready');"),
        }
    )
    try:
        out_dir = tmp_path / "good_audit"
        result = ux_audit.run_ux_and_persona_audit(
            f"{base_url}/",
            "Build a Sprint Task Board web app with task creation form",
            out_dir=out_dir,
            use_llm=False,
            timeout_sec=20.0,
        )

        expected_keys = {
            "passed",
            "overall_score",
            "visual_polish",
            "layout_contrast",
            "spec_match",
            "personas",
            "defects",
            "repair_instructions",
            "desktop_screenshot",
            "mobile_screenshot",
            "http_status",
            "latency_ms",
            "assets_checked",
            "failed_assets",
            "interactive_elements",
            "mode",
            "checked_at",
        }
        assert expected_keys.issubset(result.keys())
        assert result["passed"] is True
        assert result["mode"] == "empirical"
        assert result["vlm_fallback_reason"] == ""
        assert result["http_status"] == 200
        assert result["assets_checked"] == 2
        assert result["failed_assets"] == []
        assert result["interactive_elements"] >= 3
        assert result["visual_polish"] <= ux_audit.EMPIRICAL_SCORE_CAP
        assert result["layout_contrast"] <= ux_audit.EMPIRICAL_SCORE_CAP
        assert result["spec_match"] <= ux_audit.EMPIRICAL_SCORE_CAP
        assert result["overall_score"] == 7.0
        assert result["defects"] == []
        assert result["repair_instructions"] == ""
        assert [p["persona"] for p in result["personas"]] == list(ux_audit.CRITICAL_PERSONAS)
        assert all(p["status"] == "PASS" for p in result["personas"])
        assert all(ux_audit.EMPIRICAL_AUDIT_NOTE in p["finding"] for p in result["personas"])

        if _find_chrome_binary():
            assert result["desktop_screenshot"] is not None
            assert Path(result["desktop_screenshot"]).is_file()
            assert result["mobile_screenshot"] is not None
            assert Path(result["mobile_screenshot"]).is_file()
    finally:
        server.shutdown()
        server.server_close()


def test_broken_assets_and_mobile_defects_fail_with_concrete_repairs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Avoid slow headless Chrome launches when testing empirical defect synthesis
    monkeypatch.setattr(ux_audit, "_find_chrome_binary", lambda: None)
    monkeypatch.setattr("orchestrator.preview._find_chrome_binary", lambda: None)

    server, base_url = _start_test_server(
        {
            "/": (200, "text/html; charset=utf-8", _BROKEN_HTML),
        }
    )
    try:
        result = ux_audit.run_ux_and_persona_audit(
            f"{base_url}/",
            "Build an interactive dashboard",
            out_dir=tmp_path / "broken_audit",
            use_llm=False,
        )
        assert result["passed"] is False
        assert result["mode"] == "empirical"
        assert result["http_status"] == 200
        assert len(result["failed_assets"]) == 2
        assert any("/missing.js" in a for a in result["failed_assets"])
        assert any("/broken.css" in a for a in result["failed_assets"])
        assert result["interactive_elements"] == 0

        persona_map = {p["persona"]: p for p in result["personas"]}
        assert persona_map["First-Time Mobile User"]["status"] == "FAIL"
        assert persona_map["Power User"]["status"] == "FAIL"
        assert persona_map["Accessibility & Design Critic"]["status"] == "FAIL"

        defects_joined = "\n".join(result["defects"]).lower()
        assert "viewport" in defects_joined
        assert "broken assets" in defects_joined
        assert "interactive" in defects_joined
        assert "overflow" in defects_joined

        repairs = result["repair_instructions"]
        assert repairs.strip()
        assert 'meta name="viewport"' in repairs
        assert "/missing.js" in repairs or "broken static assets" in repairs.lower()
        assert "interactive" in repairs.lower()
    finally:
        server.shutdown()
        server.server_close()


def test_http_500_server_error_fails_and_skips_vlm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ux_audit, "_find_chrome_binary", lambda: None)
    monkeypatch.setattr("orchestrator.preview._find_chrome_binary", lambda: None)
    agy_called = False

    def fake_which(name: str) -> str | None:
        return "/usr/local/bin/agy" if name == "agy" else None

    def fake_run(*args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        nonlocal agy_called
        agy_called = True
        raise AssertionError("agy must not be called when HTTP status != 200")

    monkeypatch.setattr(ux_audit.shutil, "which", fake_which)
    monkeypatch.setattr(ux_audit.subprocess, "run", fake_run)

    server, base_url = _start_test_server(
        {
            "/": (500, "text/html; charset=utf-8", _ERROR_HTML),
        }
    )
    try:
        result = ux_audit.run_ux_and_persona_audit(
            f"{base_url}/",
            "Build a status page",
            out_dir=tmp_path / "error_500",
            use_llm=True,
        )
        assert agy_called is False
        assert result["passed"] is False
        assert result["mode"] == "empirical"
        assert result["http_status"] == 500
        assert result["overall_score"] == 1.0
        assert all(p["status"] == "FAIL" for p in result["personas"])
        assert any("HTTP 500" in d for d in result["defects"])
        assert "HTTP 500" in result["repair_instructions"]
    finally:
        server.shutdown()
        server.server_close()


def test_mocked_vlm_json_response_passing_and_failing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ux_audit, "_find_chrome_binary", lambda: None)
    monkeypatch.setattr("orchestrator.preview._find_chrome_binary", lambda: None)
    monkeypatch.setattr(ux_audit.shutil, "which", lambda name: "/usr/local/bin/agy" if name == "agy" else None)

    server, base_url = _start_test_server(
        {
            "/": (200, "text/html; charset=utf-8", _GOOD_HTML),
            "/app.css": (200, "text/css; charset=utf-8", "body { color: #111; }"),
            "/app.js": (200, "application/javascript; charset=utf-8", "window.ok = true;"),
        }
    )
    try:
        captured_cmd: list[str] = []
        captured_kwargs: dict[str, Any] = {}

        vlm_pass_payload = {
            "visual_polish": 9,
            "layout_contrast": 8,
            "spec_match": 10,
            "personas": [
                {
                    "persona": "First-Time Mobile User",
                    "status": "PASS",
                    "finding": "Crisp mobile typography and zero horizontal scroll.",
                },
                {
                    "persona": "Power User",
                    "status": "PASS",
                    "finding": "Task input and submit action are immediately keyboard-accessible.",
                },
                {
                    "persona": "Accessibility & Design Critic",
                    "status": "PASS",
                    "finding": "Strong heading hierarchy, explicit labels, and clean contrast.",
                },
            ],
            "defects": [],
            "repair_instructions": "",
        }
        wrapped_stdout = json.dumps(
            {"result": {"response": f"```json\n{json.dumps(vlm_pass_payload)}\n```"}}
        )

        def fake_run_pass(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            captured_cmd[:] = cmd
            captured_kwargs.update(kwargs)
            return subprocess.CompletedProcess(cmd, 0, stdout=wrapped_stdout, stderr="")

        monkeypatch.setattr(ux_audit.subprocess, "run", fake_run_pass)

        out_dir = tmp_path / "vlm_pass"
        res_pass = ux_audit.run_ux_and_persona_audit(
            f"{base_url}/",
            "Build a Sprint Task Board",
            out_dir=out_dir,
            use_llm=True,
            timeout_sec=15.0,
        )
        if captured_cmd[:2] == ["/usr/bin/arch", "-arm64"]:
            agy_idx = 2
        else:
            agy_idx = 0
        assert captured_cmd[agy_idx] == "/usr/local/bin/agy"
        assert "-p" in captured_cmd
        prompt_arg = captured_cmd[captured_cmd.index("-p") + 1]
        assert "--mode" in captured_cmd and "auto" in captured_cmd
        assert "--dangerously-skip-permissions" in captured_cmd
        assert "--effort" in captured_cmd and "low" in captured_cmd
        assert "--output-format" in captured_cmd and "json" in captured_cmd
        assert "--add-dir" in captured_cmd
        assert str(out_dir.resolve()) in captured_cmd
        assert captured_kwargs["stdin"] == subprocess.DEVNULL
        assert captured_kwargs["timeout"] == 15.0
        assert "Sprint Task Board" in prompt_arg
        assert "dom_summary" in prompt_arg

        assert res_pass["mode"] == "vlm"
        assert res_pass["vlm_fallback_reason"] == ""
        assert res_pass["passed"] is True
        assert res_pass["visual_polish"] == 9
        assert res_pass["layout_contrast"] == 8
        assert res_pass["spec_match"] == 10
        assert res_pass["overall_score"] == 9.0
        assert res_pass["defects"] == []
        assert res_pass["repair_instructions"] == ""
        assert all(p["status"] == "PASS" for p in res_pass["personas"])

        # Now mock a VLM critique that identifies low contrast / CTA defect
        vlm_fail_payload = {
            "visual_polish": 4,
            "layout_contrast": 3,
            "spec_match": 6,
            "personas": [
                {
                    "persona": "First-Time Mobile User",
                    "status": "WARN",
                    "finding": "Primary button is cramped at 390px width.",
                },
                {
                    "persona": "Power User",
                    "status": "PASS",
                    "finding": "Form submits cleanly.",
                },
                {
                    "persona": "Accessibility & Design Critic",
                    "status": "FAIL",
                    "finding": "Low contrast gray text on dark surface fails WCAG AA.",
                },
            ],
            "defects": ["Low text contrast on primary CTA button"],
            "repair_instructions": "Increase button text contrast to >= 4.5:1 and add 12px padding on mobile.",
        }

        def fake_run_fail(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(vlm_fail_payload), stderr="")

        monkeypatch.setattr(ux_audit.subprocess, "run", fake_run_fail)

        res_fail = ux_audit.run_ux_and_persona_audit(
            f"{base_url}/",
            "Build a Sprint Task Board",
            out_dir=tmp_path / "vlm_fail",
            use_llm=True,
        )
        assert res_fail["mode"] == "vlm"
        assert res_fail["passed"] is False
        assert res_fail["overall_score"] == 4.3
        assert res_fail["defects"] == ["Low text contrast on primary CTA button"]
        assert "4.5:1" in res_fail["repair_instructions"]
    finally:
        server.shutdown()
        server.server_close()


def test_vlm_timeout_gracefully_falls_back_to_empirical(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ux_audit, "_find_chrome_binary", lambda: None)
    monkeypatch.setattr("orchestrator.preview._find_chrome_binary", lambda: None)
    monkeypatch.setattr(ux_audit.shutil, "which", lambda name: "/usr/local/bin/agy" if name == "agy" else None)

    def fake_timeout(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(cmd=cmd, timeout=kwargs.get("timeout", 10))

    monkeypatch.setattr(ux_audit.subprocess, "run", fake_timeout)

    server, base_url = _start_test_server(
        {
            "/": (200, "text/html; charset=utf-8", _GOOD_HTML),
            "/app.css": (200, "text/css; charset=utf-8", "body { margin: 0; }"),
            "/app.js": (200, "application/javascript; charset=utf-8", "console.log(1);"),
        }
    )
    try:
        result = ux_audit.run_ux_and_persona_audit(
            f"{base_url}/",
            "Build a Sprint Task Board",
            out_dir=tmp_path / "vlm_timeout",
            use_llm=True,
            timeout_sec=5.0,
        )
        assert result["mode"] == "empirical"
        assert result["passed"] is True
        assert result["overall_score"] == 7.0
        assert "timed out" in result["vlm_fallback_reason"].lower()
        assert all(ux_audit.EMPIRICAL_AUDIT_NOTE in p["finding"] for p in result["personas"])
    finally:
        server.shutdown()
        server.server_close()


def test_ux_audit_default_timeout_result_dataclass_and_mobile_heuristics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import inspect

    sig = inspect.signature(ux_audit.run_ux_and_persona_audit)
    assert sig.parameters["timeout_sec"].default == 65.0

    # UXAuditResult dataclass roundtrip includes vlm_fallback_reason
    res_obj = ux_audit.UXAuditResult(
        passed=True,
        overall_score=7.0,
        visual_polish=7,
        layout_contrast=7,
        spec_match=7,
        mode="empirical",
        vlm_fallback_reason="VLM exited with code 1",
    )
    res_dict = res_obj.to_dict()
    assert res_dict["vlm_fallback_reason"] == "VLM exited with code 1"
    assert res_dict["mode"] == "empirical"

    # Mobile overflow heuristics detect fixed viewport meta, uncollapsed sidebar, and rigid CSS grid
    fixed_vp_issues = ux_audit._detect_mobile_overflow(
        '<html><head><meta name="viewport" content="width=1024"></head><body>Hi</body></html>'
    )
    assert any("viewport" in i.lower() and "1024" in i for i in fixed_vp_issues)

    sidebar_issues = ux_audit._detect_mobile_overflow(
        '<html><head><style>.sidebar { width: 320px; }</style></head><body><aside class="sidebar">Nav</aside></body></html>'
    )
    assert any("sidebar" in i.lower() and "320px" in i for i in sidebar_issues)

    rigid_grid_issues = ux_audit._detect_mobile_overflow(
        '<html><head><style>.layout { display: grid; grid-template-columns: 240px 1fr 260px; }</style></head><body></body></html>'
    )
    assert any("grid-template-columns" in i.lower() for i in rigid_grid_issues)

    # Responsive @media grid does NOT false-positive
    responsive_grid_issues = ux_audit._detect_mobile_overflow(
        '<html><head><style>.layout { display: grid; grid-template-columns: 240px 1fr 260px; } '
        '@media (max-width: 900px) { .layout { grid-template-columns: 1fr; } }</style></head><body></body></html>'
    )
    assert responsive_grid_issues == []

    # VLM prompt resolves relative screenshot paths into absolute paths
    rel_shot = tmp_path / "shots" / "desktop_preview.png"
    rel_shot.parent.mkdir(parents=True, exist_ok=True)
    rel_shot.write_bytes(b"png")
    vlm_prompt = ux_audit._build_vlm_audit_prompt(
        "http://127.0.0.1:8000/",
        "Test prompt",
        {
            "http_status": 200,
            "desktop_screenshot": str(rel_shot),
            "mobile_screenshot": None,
            "dom_summary": {},
            "mobile": {},
        },
    )
    assert str(rel_shot.resolve()) in vlm_prompt

    # VLM non-zero exit records fallback reason cleanly
    monkeypatch.setattr(ux_audit, "_find_chrome_binary", lambda: None)
    monkeypatch.setattr("orchestrator.preview._find_chrome_binary", lambda: None)
    monkeypatch.setattr(ux_audit.shutil, "which", lambda name: "/usr/local/bin/agy" if name == "agy" else None)
    monkeypatch.setattr(
        ux_audit.subprocess,
        "run",
        lambda cmd, **kw: subprocess.CompletedProcess(cmd, 2, stdout="", stderr="permission denied"),
    )
    server, base_url = _start_test_server(
        {
            "/": (200, "text/html; charset=utf-8", _GOOD_HTML),
            "/app.css": (200, "text/css; charset=utf-8", "body { margin: 0; }"),
            "/app.js": (200, "application/javascript; charset=utf-8", "console.log(1);"),
        }
    )
    try:
        err_result = ux_audit.run_ux_and_persona_audit(
            f"{base_url}/",
            "Build a Sprint Task Board",
            out_dir=tmp_path / "vlm_err",
            use_llm=True,
        )
        assert err_result["mode"] == "empirical"
        assert "code 2" in err_result["vlm_fallback_reason"]
        assert "permission denied" in err_result["vlm_fallback_reason"]
    finally:
        server.shutdown()
        server.server_close()
