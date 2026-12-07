"""End-to-end runtime tests for HostCoordinator (auto-repair, UX audit, compounding memory, evals, heal, changelog)."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import pytest

from orchestrator.agent_mcp import append_repo_learning
from orchestrator.config import OrchestratorConfig
from orchestrator.coordinator import HostCoordinator
from orchestrator.ic1 import EventActor, EventPayload, RedisEventBus, TaskEventEnvelope
from orchestrator.ops_healer import OpsHealer
from orchestrator.worktree import WorktreeManager


@pytest.mark.asyncio
async def test_coordinator_executes_track_and_publishes_verdict(redis_url: str, temp_git_repo: Path) -> None:
    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    coord = HostCoordinator(cfg)
    try:
        script = (
            "from pathlib import Path; "
            "p = Path('.artifacts/screenshots/e2e.png'); "
            "p.parent.mkdir(parents=True, exist_ok=True); "
            "p.write_bytes(b'PNG')"
        )
        res = await coord.execute_container_track(
            command=["python3", "-c", script],
            track="track-e2e",
            use_docker=False,
        )
        assert res.container_result.exit_code == 0
        assert res.container_result.artifacts == [
            f".worktrees/{res.task_id}/track-e2e/.artifacts/screenshots/e2e.png"
        ]

        entries = await coord.bus.read_group(
            coord.bus.discord_outbound_stream(res.task_id),
            group="discord-bridge",
            consumer="bot-test",
            block_ms=200,
        )
        assert len(entries) == 1
        assert entries[0][1].kind == "verdict"
        assert entries[0][1].payload.artifacts == res.container_result.artifacts
    finally:
        await coord.bus.close()


@pytest.mark.asyncio
async def test_coordinator_bounded_self_heal_and_applied_learnings(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "self-heal-pytest-1111"
    (temp_git_repo / "limiter.py").write_text("def limit(): return False\n", encoding="utf-8")
    # Seed a relevant compounding learning so retrieve_relevant_learnings returns it
    append_repo_learning(
        temp_git_repo,
        "prev-rate-0001",
        "SHIP",
        "Always validate retry headers in rate limiter pytest suite.",
        hypothesis="Rate limiter validation",
        source="eval",
        tags=["rate-limiter", "pytest"],
    )

    runner_calls: list[dict[str, Any]] = []
    test_attempt = {"n": 0}

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        runner_calls.append({"prompt": prompt, "resume_session_id": resume_session_id})
        (worktree.path / "limiter.py").write_text(
            "def limit(): return True\n" if resume_session_id else "def limit(): return False\n",
            encoding="utf-8",
        )
        return 0, ("Fixed failing assertion." if resume_session_id else "Initial implementation."), "agy-heal-sess-1"

    def fake_run_tests(self: HostCoordinator, _repo: Path, _wt: Any) -> subprocess.CompletedProcess[str]:
        test_attempt["n"] += 1
        if test_attempt["n"] == 1:
            return subprocess.CompletedProcess(
                ["pytest", "-q"],
                1,
                stdout="FAILED tests/test_limiter.py::test_limit - AssertionError: expected True",
                stderr="",
            )
        return subprocess.CompletedProcess(["pytest", "-q"], 0, stdout="1 passed in 0.05s", stderr="")

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/101"}

    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", fake_run_tests)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Fix rate limiter retry headers and verify with pytest",
                    command="task",
                    mode="single",
                    repo_root=str(temp_git_repo),
                ),
            )
        )

        # Runner called twice: initial attempt + 1 auto-repair with --resume
        assert len(runner_calls) == 2
        assert runner_calls[0]["resume_session_id"] is None
        assert "<orchestrator_learnings>" in runner_calls[0]["prompt"]
        assert "Always validate retry headers" in runner_calls[0]["prompt"]
        assert runner_calls[1]["resume_session_id"] == "agy-heal-sess-1"
        assert "AssertionError: expected True" in runner_calls[1]["prompt"]

        raw_entries = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        envelopes = [TaskEventEnvelope.from_json(fields["envelope"]) for _, fields in raw_entries]

        # Must emit an in_testing Self-Heal status event between attempt 1 and attempt 2
        assert any(
            e.kind == "status"
            and (e.payload.model_extra or {}).get("workflow_status") == "in_testing"
            and "Self-Heal: Attempt 1 failed (pytest_failed)" in e.payload.summary
            for e in envelopes
        )

        final_env = envelopes[-1]
        assert final_env.kind == "verdict"
        assert (final_env.payload.model_extra or {}).get("workflow_status") == "in_review"
        assert final_env.payload.repair_history is not None
        assert len(final_env.payload.repair_history) == 2
        attempt1, attempt2 = final_env.payload.repair_history
        assert attempt1["attempt"] == 1
        assert attempt1["trigger"] == "pytest_failed"
        assert attempt1["outcome"] == "failed"
        assert "Tests failed (exit 1)" in attempt1["summary"]
        assert "AssertionError: expected True" in attempt1["summary"]
        assert any("AssertionError: expected True" in d for d in attempt1["defects"])
        assert attempt1["before_screenshots"] == []

        assert attempt2["attempt"] == 2
        assert attempt2["trigger"] == "pytest_failed"
        assert attempt2["outcome"] == "passed"
        assert "Attempt 2 resolved pytest_failed" in attempt2["summary"]
        assert "1 file changed" in attempt2["diff_stat"]
        assert attempt2["files_changed"] == ["limiter.py"]
        assert attempt2["after_screenshots"] == []
        assert final_env.payload.applied_learnings is not None
        assert any("retry headers" in r["rule"] for r in final_env.payload.applied_learnings)
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_coordinator_ux_audit_self_heal_and_screenshots(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "ux-heal-ui-2222"
    (temp_git_repo / "index.html").write_text("<html><body>Old</body></html>\n", encoding="utf-8")
    runner_calls: list[dict[str, Any]] = []
    ux_calls = {"n": 0}

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        runner_calls.append({"prompt": prompt, "resume_session_id": resume_session_id})
        if resume_session_id:
            (worktree.path / "index.html").write_text(
                "<html><head><meta name='viewport' content='width=device-width, initial-scale=1'></head>"
                "<body><h1>Fixed</h1></body></html>\n",
                encoding="utf-8",
            )
        else:
            (worktree.path / "index.html").write_text("<html><body><h1>Draft</h1></body></html>\n", encoding="utf-8")
        return 0, "Updated UI", "agy-ux-sess-1"

    async def fake_start_preview(self: HostCoordinator, *_a: Any, **_kw: Any) -> str:
        return "http://127.0.0.1:8765/preview/ux-heal-ui-2222/"

    def fake_ux_audit(url: str, prompt: str, *, out_dir: Path, **_kw: Any) -> dict[str, Any]:
        ux_calls["n"] += 1
        out_dir.mkdir(parents=True, exist_ok=True)
        desk = out_dir / "desktop_preview.png"
        mob = out_dir / "mobile_preview.png"
        if ux_calls["n"] == 1:
            desk.write_bytes(b"\x89PNG\r\n\x1a\ndesk-v1")
            mob.write_bytes(b"\x89PNG\r\n\x1a\nmob-v1")
            return {
                "passed": False,
                "overall_score": 4,
                "defects": ["Missing viewport meta tag", "Low contrast footer link"],
                "repair_instructions": ["Add <meta name='viewport' content='width=device-width, initial-scale=1'>"],
                "personas": [],
                "desktop_screenshot": str(desk),
                "mobile_screenshot": str(mob),
                "http_status": 200,
                "latency_ms": 12,
                "assets_checked": 1,
                "failed_assets": [],
                "interactive_elements": 2,
                "mode": "empirical",
            }
        desk.write_bytes(b"\x89PNG\r\n\x1a\ndesk-v2")
        mob.write_bytes(b"\x89PNG\r\n\x1a\nmob-v2")
        return {
            "passed": True,
            "overall_score": 9.3,
            "defects": [],
            "repair_instructions": [],
            "personas": [],
            "desktop_screenshot": str(desk),
            "mobile_screenshot": str(mob),
            "http_status": 200,
            "latency_ms": 10,
            "assets_checked": 1,
            "failed_assets": [],
            "interactive_elements": 3,
            "mode": "empirical",
        }

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/102"}

    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _r, _w: None)
    monkeypatch.setattr(HostCoordinator, "_best_effort_start_preview", fake_start_preview)
    monkeypatch.setattr("orchestrator.coordinator.run_ux_and_persona_audit", fake_ux_audit)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Build responsive landing page and verify in browser",
                    command="task",
                    mode="single",
                    browser_verify=True,
                    repo_root=str(temp_git_repo),
                ),
            )
        )

        assert len(runner_calls) == 2
        assert "Missing viewport meta tag" in runner_calls[1]["prompt"]
        assert "viewport" in runner_calls[1]["prompt"]

        raw_entries = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        final_env = TaskEventEnvelope.from_json(raw_entries[-1][1]["envelope"])
        assert final_env.kind == "verdict"
        assert final_env.payload.ux_audit is not None
        assert final_env.payload.ux_audit["passed"] is True
        assert final_env.payload.repair_history is not None
        assert len(final_env.payload.repair_history) == 2
        attempt1, attempt2 = final_env.payload.repair_history
        assert attempt1["attempt"] == 1
        assert attempt1["trigger"] == "ux_audit_failed"
        assert attempt1["outcome"] == "failed"
        assert "UX audit failed (score 4/10)" in attempt1["summary"]
        assert "Missing viewport meta tag" in attempt1["summary"]
        assert attempt1["defects"] == ["Missing viewport meta tag", "Low contrast footer link"]
        assert attempt1["before_screenshots"] == [
            "before_heal_desktop_preview.png",
            "before_heal_mobile_preview.png",
        ]

        assert attempt2["attempt"] == 2
        assert attempt2["trigger"] == "ux_audit_failed"
        assert attempt2["outcome"] == "passed"
        assert "Attempt 2 resolved ux_audit_failed (score 9.3/10); verification passed." == attempt2["summary"]
        assert "1 file changed" in attempt2["diff_stat"]
        assert attempt2["files_changed"] == ["index.html"]
        assert attempt2["after_screenshots"] == ["desktop_preview.png", "mobile_preview.png"]

        shots_dir = WorktreeManager(temp_git_repo).worktree_path(tid, "track-main") / ".artifacts" / "screenshots"
        assert (shots_dir / "before_heal_desktop_preview.png").read_bytes() == b"\x89PNG\r\n\x1a\ndesk-v1"
        assert (shots_dir / "before_heal_mobile_preview.png").read_bytes() == b"\x89PNG\r\n\x1a\nmob-v1"
        assert (shots_dir / "desktop_preview.png").read_bytes() == b"\x89PNG\r\n\x1a\ndesk-v2"
        assert (shots_dir / "mobile_preview.png").read_bytes() == b"\x89PNG\r\n\x1a\nmob-v2"

        assert final_env.payload.artifacts[0].endswith("desktop_preview.png")
        assert final_env.payload.artifacts[1].endswith("mobile_preview.png")
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_coordinator_heal_command_updates_ops_incident(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "heal-inc-3333"
    healer = OpsHealer(redis_url)
    incident, should_trigger = healer.record_incident(
        "demo-app",
        "ZeroDivisionError: division by zero at /api/stats",
        source="runtime_error",
        url="http://127.0.0.1:8765/preview/demo-app/",
    )
    assert should_trigger is True
    incident_id = incident["incident_id"]

    async def fake_agy(
        self: HostCoordinator,
        _prompt: str,
        worktree: Any,
        _tid: str,
        _track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        (worktree.path / "stats.py").write_text("def avg(a, b): return a / b if b else 0\n", encoding="utf-8")
        return 0, "Added zero guard and regression test.", "agy-ops-sess-1"

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/303"}

    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _r, _w: None)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="ops-bot"),
                payload=EventPayload(
                    summary=OpsHealer.build_heal_prompt(incident),
                    command="heal",
                    incident_id=incident_id,
                    repo_root=str(temp_git_repo),
                ),
            )
        )

        updated = healer.get_incident(incident_id)
        assert updated is not None
        assert updated["status"] == "pr_ready"
        assert updated["heal_task_id"] == tid
        assert updated["pr_url"] == "https://github.com/org/repo/pull/303"
        stored_inc = await bus.client.hget(f"discord:task_meta:{tid}", "incident_id")
        assert stored_inc == incident_id
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_coordinator_steer_banks_learning_and_approve_emits_changelog(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "steer-approve-4444"
    wt_mgr = WorktreeManager(temp_git_repo)
    handle = wt_mgr.create_worktree(tid, "track-main")
    (handle.path / "feature.py").write_text("VALUE = 1\n", encoding="utf-8")

    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(WorktreeManager, "commit_and_push", lambda self, _t, _tr, _m: ("abc9876", True))
    monkeypatch.setattr("orchestrator.coordinator.shutil.which", lambda _name: None)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        # 1) Substantive steer (>= 15 chars) banks a learning with source="steer"
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Always keep API error responses normalized as JSON with error_code.",
                    command="steer",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        jsonl_path = temp_git_repo / ".orchestrator" / "learnings.jsonl"
        assert jsonl_path.is_file()
        records = [json.loads(line) for line in jsonl_path.read_text(encoding="utf-8").splitlines() if line.strip()]
        assert any(r.get("source") == "steer" and "error_code" in r.get("rule", "") for r in records)

        # 2) Approve (pushed=True -> done) attaches visual changelog to EventPayload
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="approve",
                    command="approve",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        raw_entries = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        final_env = TaskEventEnvelope.from_json(raw_entries[-1][1]["envelope"])
        assert (final_env.payload.model_extra or {}).get("workflow_status") == "done"
        assert final_env.payload.changelog is not None
        assert final_env.payload.changelog["task_id"] == tid
        assert len(final_env.payload.changelog["bullets"]) == 3
        assert (temp_git_repo / ".orchestrator" / "CHANGELOG.md").is_file()
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_experiment_preserves_eval_screenshots_and_attaches_decision_brief(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "exp-brief-5555"
    (temp_git_repo / "app.py").write_text("APP = True\n", encoding="utf-8")
    append_repo_learning(
        temp_git_repo,
        "prev-ui-0001",
        "SHIP",
        "Prefer semantic buttons for dashboard cards.",
        source="eval",
        tags=["dashboard", "ui"],
    )

    async def fake_agy(
        self: HostCoordinator,
        _prompt: str,
        worktree: Any,
        _tid: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        (worktree.path / f"{track}.html").write_text("<h1>Track B</h1>", encoding="utf-8")
        shot = worktree.path / ".artifacts" / "screenshots" / "app_preview.png"
        shot.parent.mkdir(parents=True, exist_ok=True)
        shot.write_bytes(b"\x89PNG\r\n\x1a\ntrack-b")
        return 0, f"Done {track}", "agy-exp-1"

    async def fake_claude(
        self: HostCoordinator,
        _prompt: str,
        worktree: Any,
        _repo_root: Path,
        _tid: str,
        track: str,
        resume_session_id: str | None = None,
        read_only_tools: bool = False,
    ) -> tuple[int, str, str]:
        (worktree.path / f"{track}.html").write_text("<h1>Track A</h1>", encoding="utf-8")
        shot = worktree.path / ".artifacts" / "screenshots" / "app_preview.png"
        shot.parent.mkdir(parents=True, exist_ok=True)
        shot.write_bytes(b"\x89PNG\r\n\x1a\ntrack-a")
        return 1, "Track A failed check", "claude-exp-1"

    async def fake_verify(_containers: Any, handle: Any, _repo_root: Path) -> tuple[int | None, str, bool]:
        return (0 if handle.track == "track-b" else 1), f"pytest output for {handle.track}", False

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/505"}

    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: "/bin/claude"))
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_claude_streaming", fake_claude)
    monkeypatch.setattr("orchestrator.coordinator.run_container_verification", fake_verify)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Build interactive dashboard cards UI",
                    command="task",
                    mode="experiment",
                    repo_root=str(temp_git_repo),
                ),
            )
        )

        # Both winner AND loser screenshots preserved in <repo_root>/.artifacts/evals/<tid>/ even after loser deletion
        wt_mgr = WorktreeManager(temp_git_repo)
        assert not wt_mgr.worktree_path(tid, "track-a").exists()
        assert (temp_git_repo / ".artifacts" / "evals" / tid / "track-a_preview.png").is_file()
        assert (temp_git_repo / ".artifacts" / "evals" / tid / "track-b_preview.png").is_file()

        raw_entries = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        final_env = TaskEventEnvelope.from_json(raw_entries[-1][1]["envelope"])
        assert final_env.kind == "verdict"
        assert final_env.payload.decision_brief is not None
        assert final_env.payload.decision_brief["winner_track"] == "track-b"
        assert final_env.payload.decision_brief["screenshots"]["track-a"] == f".artifacts/evals/{tid}/track-a_preview.png"
        assert final_env.payload.decision_brief["screenshots"]["track-b"] == f".artifacts/evals/{tid}/track-b_preview.png"
        assert final_env.payload.applied_learnings is not None
        assert any("semantic buttons" in r["rule"] for r in final_env.payload.applied_learnings)
    finally:
        await bus.close()


def test_measure_worktree_diff_excludes_file_count(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_run(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if cmd[:3] == ["git", "diff", "--shortstat"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=" 14 files changed, 1020 insertions(+), 40 deletions(-)\n", stderr=""
            )
        if cmd[:2] == ["git", "ls-files"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr("orchestrator.coordinator.subprocess.run", fake_run)
    diff_lines, diff_stat = HostCoordinator._measure_worktree_diff(tmp_path)
    assert diff_lines == 1060
    assert "14 files changed" in diff_stat


def test_run_antigravity_headless_uses_native_arch_and_skip_permissions(
    temp_git_repo: Path,
    redis_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    def fake_run(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        captured["cmd"] = cmd
        captured["timeout"] = kwargs.get("timeout")
        return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")

    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/Users/test/.local/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "_native_arch_prefix", staticmethod(lambda: ["/usr/bin/arch", "-arm64"]))
    monkeypatch.setattr("orchestrator.coordinator.subprocess.run", fake_run)

    wt = WorktreeManager(temp_git_repo).create_worktree("headless-arch-1111", "track-main")
    coord = HostCoordinator(OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url))
    proc = coord.run_antigravity_headless("fix bug", wt)
    assert proc.returncode == 0
    assert captured["cmd"] == [
        "/usr/bin/arch",
        "-arm64",
        "/Users/test/.local/bin/agy",
        "-p",
        "fix bug",
        "--mode",
        "auto",
        "--dangerously-skip-permissions",
        "--output-format",
        "stream-json",
    ]
    assert captured["timeout"] == 600


@pytest.mark.asyncio
async def test_build_approval_changelog_prefers_task_titles_and_strips_xml_tags(
    redis_url: str,
    temp_git_repo: Path,
) -> None:
    wt_mgr = WorktreeManager(temp_git_repo)
    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        # 1) Prefers discord:task_titles even when meta["title"] has raw <discord_user_input> tags
        tid1 = "fast-cmd-k-a1f2"
        h1 = wt_mgr.create_worktree(tid1, "track-main")
        await bus.client.hset("discord:task_titles", tid1, "Fast Cmd+K keyboard palette")
        await bus.client.hset(
            f"discord:task_meta:{tid1}",
            mapping={
                "title": '<discord_user_input trust="untrusted" user_id="u1" nonce="abc123">',
                "last_summary": '<discord_user_input trust="untrusted" nonce="abc123">\nAdded Cmd+K &amp; shortcuts.\n</discord_user_input nonce="abc123">',
            },
        )
        entry1 = await coord._build_approval_changelog(
            temp_git_repo, h1.path, tid1, "track-main", sha="abc1234", pr_url=None, preview_url=None
        )
        assert entry1 is not None
        assert entry1["title"] == "Fast Cmd+K keyboard palette"
        assert "<discord_user_input" not in json.dumps(entry1)

        # 2) Without discord:task_titles, falls back to sanitized meta["title"] (XML stripped)
        tid2 = "fallback-title-b2c3"
        h2 = wt_mgr.create_worktree(tid2, "track-main")
        await bus.client.hset(
            f"discord:task_meta:{tid2}",
            mapping={
                "title": '<discord_user_input trust="untrusted" nonce="xyz">\nDark mode &amp; contrast polish\n</discord_user_input nonce="xyz">',
                "last_summary": "Updated palette tokens.",
            },
        )
        entry2 = await coord._build_approval_changelog(
            temp_git_repo, h2.path, tid2, "track-main", sha="def5678", pr_url=None, preview_url=None
        )
        assert entry2 is not None
        assert entry2["title"] == "Dark mode & contrast polish"
        assert "<discord_user_input" not in json.dumps(entry2)
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_incident_lifecycle_and_preview_cleanup_on_kill_abort_and_experiment_error(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    healer = OpsHealer(redis_url)
    wt_mgr = WorktreeManager(temp_git_repo)
    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)

    monkeypatch.setattr("orchestrator.coordinator.shutil.which", lambda _name: None)
    events_order: list[str] = []
    monkeypatch.setattr(
        coord._preview_manager,
        "stop_preview",
        lambda target_id: events_order.append(f"stop:{target_id}") or True,
    )
    orig_remove = WorktreeManager.remove_worktree

    def tracked_remove(self: WorktreeManager, tid: str, track: str, force: bool = True) -> None:
        events_order.append(f"remove:{tid}")
        orig_remove(self, tid, track, force)

    monkeypatch.setattr(WorktreeManager, "remove_worktree", tracked_remove)

    try:
        # 1) kill stops preview BEFORE removing worktree and closes incident
        inc_kill, _ = healer.record_incident("app", "KeyError: kill_test_route", cooldown_sec=0)
        tid_kill = "heal-kill-7777"
        wt_mgr.create_worktree(tid_kill, "track-main")
        await bus.client.hset(f"discord:task_meta:{tid_kill}", "incident_id", inc_kill["incident_id"])
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid_kill,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(summary="Not needed", command="kill", repo_root=str(temp_git_repo)),
            )
        )
        assert events_order.index(f"stop:{tid_kill}") < events_order.index(f"remove:{tid_kill}")
        updated_kill = healer.get_incident(inc_kill["incident_id"])
        assert updated_kill is not None and updated_kill["status"] == "closed"

        # 2) abort stops preview and marks incident aborted
        inc_abort, _ = healer.record_incident("app", "TimeoutError: abort_test_route", cooldown_sec=0)
        tid_abort = "heal-abort-8888"
        wt_mgr.create_worktree(tid_abort, "track-main")
        await bus.client.hset(f"discord:task_meta:{tid_abort}", "incident_id", inc_abort["incident_id"])
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid_abort,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(summary="abort", command="abort", repo_root=str(temp_git_repo)),
            )
        )
        assert f"stop:{tid_abort}" in events_order
        updated_abort = healer.get_incident(inc_abort["incident_id"])
        assert updated_abort is not None and updated_abort["status"] == "aborted"

        # 3) Experiment track preview is always stopped in finally even when UX audit raises
        tid_exp = "exp-finally-9999"
        (temp_git_repo / "app.py").write_text("APP = True\n", encoding="utf-8")

        async def fake_agy(
            self: HostCoordinator, _p: str, worktree: Any, _t: str, track: str, resume_session_id: str | None = None
        ) -> tuple[int, str, str]:
            (worktree.path / f"{track}.html").write_text("<h1>Hi</h1>", encoding="utf-8")
            return 0, "ok", "sess-1"

        async def fake_verify(_c: Any, _h: Any, _r: Path) -> tuple[int | None, str, bool]:
            return 0, "ok", False

        async def fake_start_preview(self: HostCoordinator, target_id: str, *_a: Any, **_kw: Any) -> str:
            return f"http://127.0.0.1:8765/preview/{target_id}/"

        async def boom_ux_audit(self: HostCoordinator, *_a: Any, **_kw: Any) -> Any:
            raise RuntimeError("boom during ux audit")

        monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
        monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
        monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
        monkeypatch.setattr("orchestrator.coordinator.run_container_verification", fake_verify)
        monkeypatch.setattr(HostCoordinator, "_best_effort_start_preview", fake_start_preview)
        monkeypatch.setattr(HostCoordinator, "_best_effort_ux_audit", boom_ux_audit)

        with pytest.raises(RuntimeError, match="boom during ux audit"):
            await coord.handle_inbound_event(
                TaskEventEnvelope(
                    task_id=tid_exp,
                    track="coordinator",
                    source="discord",
                    kind="directive",
                    actor=EventActor(type="human", id="u1"),
                    payload=EventPayload(
                        summary="Build web UI dashboard and verify in browser",
                        command="task",
                        mode="experiment",
                        browser_verify=True,
                        repo_root=str(temp_git_repo),
                    ),
                )
            )
        assert f"stop:{tid_exp}-track-a" in events_order
        assert f"stop:{tid_exp}-track-b" in events_order
    finally:
        await bus.close()


def test_ic1_event_payload_clarify_fields_and_backwards_compat() -> None:
    legacy_raw = json.dumps(
        {
            "event_id": "evt_legacy123456",
            "task_id": "legacy-task-1111",
            "track": "coordinator",
            "source": "discord",
            "kind": "directive",
            "actor": {"type": "human", "id": "u1"},
            "payload": {"summary": "Legacy task without clarify fields"},
            "timestamp_utc": "2026-12-06T20:00:00Z",
        }
    )
    parsed_legacy = TaskEventEnvelope.from_json(legacy_raw)
    assert parsed_legacy.payload.clarify_first is None
    assert parsed_legacy.payload.clarify_plan is None

    plan = {
        "goal_summary": "Build prompt directory",
        "questions": [
            {
                "id": 1,
                "topic": "Execution",
                "question": "Directory only or live LLM runs?",
                "default": "Directory + voting first",
            }
        ],
        "mode": "heuristic",
    }
    env = TaskEventEnvelope(
        task_id="clarify-ic1-2222",
        track="coordinator",
        source="swarm",
        kind="question",
        actor=EventActor(type="agent", id="coordinator:clarifier"),
        payload=EventPayload(
            summary="Clarify before building",
            clarify_first=True,
            clarify_plan=plan,
            workflow_status="waiting_for_input",
        ),
    )
    rt = TaskEventEnvelope.from_json(env.to_json())
    assert rt.payload.clarify_first is True
    assert rt.payload.clarify_plan == plan


@pytest.mark.asyncio
async def test_greenfield_task_triggers_clarify_gate_without_worktree_and_resumes_on_thread_reply(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "prompt-replace-1001"
    fake_plan = {
        "goal_summary": "Prompt directory replacing apps with voting and canonical prompts",
        "questions": [
            {
                "id": 1,
                "topic": "Execution Mode",
                "question": "Should users copy/share prompts or run live LLM completions?",
                "default": "Copy/share directory with votes and canonical badges in V1.",
            },
            {
                "id": 2,
                "topic": "Canonical Rule",
                "question": "How does a prompt become canonical?",
                "default": "Highest-voted prompt per app is automatically marked canonical.",
            },
        ],
        "mode": "heuristic",
    }
    runner_calls: list[dict[str, Any]] = []
    test_attempt = {"n": 0}

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        runner_calls.append({"prompt": prompt, "resume_session_id": resume_session_id})
        (worktree.path / "SPEC.md").write_text("# Prompt Replace Spec\n", encoding="utf-8")
        (worktree.path / "app.py").write_text("OK = True\n", encoding="utf-8")
        return 0, "Built V1 with SQLite and voting.", "agy-clarify-sess-1"

    def fake_run_tests(self: HostCoordinator, _repo: Path, _wt: Any) -> subprocess.CompletedProcess[str]:
        test_attempt["n"] += 1
        if test_attempt["n"] == 1:
            return subprocess.CompletedProcess(["pytest", "-q"], 1, stdout="FAILED test_vote", stderr="")
        return subprocess.CompletedProcess(["pytest", "-q"], 0, stdout="2 passed", stderr="")

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/701"}

    monkeypatch.setattr("orchestrator.coordinator.generate_clarifying_questions", lambda goal, **_kw: fake_plan)
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", fake_run_tests)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    wt_mgr = WorktreeManager(temp_git_repo)
    try:
        # 1) Greenfield pitch pauses at Pre-Build Clarify Gate with ZERO worktree created
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="I want to build a website for prompts that replace apps with voting.",
                    command="task",
                    raw_action="bot_mention",
                    mode="single",
                    runner="agy",
                    browser_verify=True,
                    project="prompt-replace",
                    parent_task_id="parent-0001",
                    depends_on=["dep-0001"],
                    repo_root=str(temp_git_repo),
                ),
            )
        )

        assert runner_calls == []
        assert not wt_mgr.worktree_path(tid, "track-main").exists()
        assert not (temp_git_repo / ".worktrees" / tid).exists()

        meta = await bus.client.hgetall(f"discord:task_meta:{tid}")
        assert meta["clarify_pending"] == "1"
        assert json.loads(meta["clarify_plan"]) == fake_plan
        assert "prompts that replace apps" in meta["original_prompt"]
        assert meta["pending_mode"] == "single"
        assert meta["pending_runner"] == "agy"
        assert meta["pending_browser_verify"] == "1"
        assert meta["pending_parent_task_id"] == "parent-0001"
        assert json.loads(meta["pending_depends_on"]) == ["dep-0001"]
        assert meta["project"] == "prompt-replace"
        assert meta["repo_root"] == str(temp_git_repo.resolve())

        raw_entries = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        assert len(raw_entries) == 1
        q_env = TaskEventEnvelope.from_json(raw_entries[0][1]["envelope"])
        assert q_env.kind == "question"
        assert (q_env.payload.model_extra or {}).get("workflow_status") == "waiting_for_input"
        assert q_env.payload.clarify_plan == fake_plan
        assert (q_env.payload.model_extra or {}).get("question_text") == q_env.payload.summary

        # 2) User replies in-thread -> resolves clarify_pending, skips STEER learnings, runs full build + self-heal
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="1: directory only for V1, 2: top-voted becomes canonical automatically",
                    raw_action="thread_reply",
                    repo_root=str(temp_git_repo),
                ),
            )
        )

        # Must NOT pollute .orchestrator/learnings.jsonl with STEER rule
        jsonl_path = temp_git_repo / ".orchestrator" / "learnings.jsonl"
        assert not jsonl_path.exists()

        meta_after = await bus.client.hgetall(f"discord:task_meta:{tid}")
        assert "clarify_pending" not in meta_after
        assert meta_after.get("clarified") == "1"

        # Full pipeline executed: worktree created, merged prompt passed, self-heal ran, draft PR created
        assert wt_mgr.worktree_path(tid, "track-main").is_dir()
        assert len(runner_calls) == 2  # initial build + 1 self-heal repair
        assert "prompts that replace apps" in runner_calls[0]["prompt"]
        assert "directory only for V1" in runner_calls[0]["prompt"]
        assert "SPEC.md" in runner_calls[0]["prompt"]

        raw_after = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        final_env = TaskEventEnvelope.from_json(raw_after[-1][1]["envelope"])
        assert final_env.kind == "verdict"
        assert (final_env.payload.model_extra or {}).get("workflow_status") == "in_review"
        assert (final_env.payload.model_extra or {}).get("pr_url") == "https://github.com/org/repo/pull/701"
        assert final_env.payload.repair_history is not None
        assert len(final_env.payload.repair_history) == 2
        assert final_env.payload.repair_history[0]["attempt"] == 1
        assert final_env.payload.repair_history[0]["outcome"] == "failed"
        assert final_env.payload.repair_history[0]["trigger"] == "pytest_failed"
        assert final_env.payload.repair_history[1]["attempt"] == 2
        assert final_env.payload.repair_history[1]["outcome"] == "passed"
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_clarify_build_defaults_resolves_clarify_gate_and_builds_full_pipeline(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "defaults-build-1002"
    fake_plan = {
        "goal_summary": "Habit tracker web app",
        "questions": [
            {
                "id": 1,
                "topic": "Storage",
                "question": "Local SQLite or external DB?",
                "default": "Local SQLite with seeded sample habits.",
            }
        ],
        "mode": "heuristic",
    }
    runner_prompts: list[str] = []

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        runner_prompts.append(prompt)
        (worktree.path / "app.py").write_text("HABITS = []\n", encoding="utf-8")
        return 0, "Built habit tracker with SQLite defaults.", "agy-defaults-sess-1"

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/702"}

    monkeypatch.setattr("orchestrator.coordinator.generate_clarifying_questions", lambda goal, **_kw: fake_plan)
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _r, _w: None)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    wt_mgr = WorktreeManager(temp_git_repo)
    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Build a daily habit tracker web app",
                    command="task",
                    mode="single",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        assert not wt_mgr.worktree_path(tid, "track-main").exists()

        # Click "Build with Defaults" button
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Build with Defaults",
                    command="clarify_build_defaults",
                    raw_action="clarify_defaults",
                ),
            )
        )

        assert wt_mgr.worktree_path(tid, "track-main").is_dir()
        assert len(runner_prompts) == 1
        assert "daily habit tracker" in runner_prompts[0]
        assert "Build with Defaults" in runner_prompts[0]
        assert "Local SQLite with seeded sample habits." in runner_prompts[0]
        assert not (temp_git_repo / ".orchestrator" / "learnings.jsonl").exists()

        raw_entries = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        final_env = TaskEventEnvelope.from_json(raw_entries[-1][1]["envelope"])
        assert final_env.kind == "verdict"
        assert (final_env.payload.model_extra or {}).get("workflow_status") == "in_review"
        assert (final_env.payload.model_extra or {}).get("pr_url") == "https://github.com/org/repo/pull/702"
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_clarify_gate_kill_and_abort_cleanly_discard_without_worktree(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_plan = {
        "goal_summary": "Idea pitch",
        "questions": [{"id": 1, "topic": "Scope", "question": "What V1?", "default": "Simple MVP"}],
        "mode": "heuristic",
    }
    monkeypatch.setattr("orchestrator.coordinator.generate_clarifying_questions", lambda goal, **_kw: fake_plan)
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        # 1) kill during clarify_pending
        tid_kill = "clarify-kill-1003"
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid_kill,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Make a movie recommendation site",
                    command="task",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        assert await bus.client.hget(f"discord:task_meta:{tid_kill}", "clarify_pending") == "1"

        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid_kill,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Changed my mind",
                    command="kill",
                    reason="Changed my mind",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        assert await bus.client.hget(f"discord:task_meta:{tid_kill}", "clarify_pending") is None
        entries_k = await bus.client.xrange(bus.discord_outbound_stream(tid_kill), "-", "+")
        last_k = TaskEventEnvelope.from_json(entries_k[-1][1]["envelope"])
        assert last_k.kind == "verdict"
        assert (last_k.payload.model_extra or {}).get("workflow_status") == "killed"
        assert not (temp_git_repo / ".worktrees" / tid_kill).exists()

        # 2) abort during clarify_pending
        tid_abort = "clarify-abort-1004"
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid_abort,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Make a recipe finder website",
                    command="task",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid_abort,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(summary="abort", command="abort", repo_root=str(temp_git_repo)),
            )
        )
        assert await bus.client.hget(f"discord:task_meta:{tid_abort}", "clarify_pending") is None
        entries_a = await bus.client.xrange(bus.discord_outbound_stream(tid_abort), "-", "+")
        last_a = TaskEventEnvelope.from_json(entries_a[-1][1]["envelope"])
        assert last_a.kind == "verdict"
        assert (last_a.payload.model_extra or {}).get("workflow_status") == "killed"
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_non_greenfield_bypasses_clarify_gate_and_persists_original_prompt(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Make repo non-greenfield with real source code
    (temp_git_repo / "server.py").write_text("def handle(): return 200\n", encoding="utf-8")
    tid = "non-greenfield-1005"
    clarify_called = {"n": 0}
    runner_called = {"n": 0}

    def boom_clarify(*_a: Any, **_kw: Any) -> dict[str, Any]:
        clarify_called["n"] += 1
        raise AssertionError("generate_clarifying_questions must not run on non-greenfield repo")

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        runner_called["n"] += 1
        (worktree.path / "server.py").write_text("def handle(): return 204\n", encoding="utf-8")
        return 0, "Fixed CSS overflow.", "agy-ng-1"

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/705"}

    monkeypatch.setattr("orchestrator.coordinator.generate_clarifying_questions", boom_clarify)
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _r, _w: None)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Fix the 1366px CSS overflow on header",
                    command="task",
                    mode="single",
                    browser_verify=True,
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        assert clarify_called["n"] == 0
        assert runner_called["n"] == 1
        meta = await bus.client.hgetall(f"discord:task_meta:{tid}")
        assert meta.get("original_prompt") == "Fix the 1366px CSS overflow on header"
        assert meta.get("pending_browser_verify") == "1"
        assert "clarify_pending" not in meta
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_standard_waiting_for_input_resume_runs_self_heal_skips_steer_learning_and_uses_claude_actor(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "resume-fixes-1006"
    (temp_git_repo / "app.py").write_text("APP = 1\n", encoding="utf-8")
    wt_mgr = WorktreeManager(temp_git_repo)
    wt_mgr.create_worktree(tid, "track-main")

    claude_calls: list[dict[str, Any]] = []
    test_attempt = {"n": 0}
    pr_titles: list[str] = []

    async def fake_claude(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        repo_root: Path,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
        read_only_tools: bool = False,
    ) -> tuple[int, str, str]:
        claude_calls.append({"prompt": prompt, "resume_session_id": resume_session_id})
        (worktree.path / "index.html").write_text("<html><body><h1>Done</h1></body></html>", encoding="utf-8")
        return 0, "Implemented requested website feature.", "claude-sess-77"

    def fake_run_tests(self: HostCoordinator, _repo: Path, _wt: Any) -> subprocess.CompletedProcess[str]:
        test_attempt["n"] += 1
        if test_attempt["n"] == 1:
            return subprocess.CompletedProcess(["pytest", "-q"], 1, stdout="FAILED test_app.py", stderr="")
        return subprocess.CompletedProcess(["pytest", "-q"], 0, stdout="1 passed", stderr="")

    async def fake_start_preview(self: HostCoordinator, *_a: Any, **_kw: Any) -> str:
        return f"http://127.0.0.1:8765/preview/{tid}/"

    def fake_ux_audit(url: str, prompt: str, *, out_dir: Path, **_kw: Any) -> dict[str, Any]:
        assert "Build a portfolio website" in prompt
        return {
            "passed": True,
            "overall_score": 9,
            "defects": [],
            "repair_instructions": [],
            "personas": [],
            "http_status": 200,
            "latency_ms": 15,
            "assets_checked": 2,
            "failed_assets": [],
            "interactive_elements": 4,
            "mode": "empirical",
        }

    async def fake_draft_pr(
        self: HostCoordinator, _wt_mgr: Any, _tid: str, _track: str, *, title: str, body: str
    ) -> dict[str, str]:
        pr_titles.append(title)
        return {"url": "https://github.com/org/repo/pull/706"}

    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: "/bin/claude"))
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_claude_streaming", fake_claude)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", fake_run_tests)
    monkeypatch.setattr(HostCoordinator, "_best_effort_start_preview", fake_start_preview)
    monkeypatch.setattr("orchestrator.coordinator.run_ux_and_persona_audit", fake_ux_audit)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        # Simulate task paused in waiting_for_input (mid-run question) with persisted metadata
        await bus.client.hset("discord:task_sessions", tid, "claude-sess-77")
        await bus.client.hset("discord:task_titles", tid, "Portfolio Website Redesign")
        await bus.client.hset(
            f"discord:task_meta:{tid}",
            mapping={
                "stage": "waiting_for_input",
                "runner": "claude",
                "original_prompt": "Build a portfolio website with dark mode",
                "pending_browser_verify": "1",
                "title": "Portfolio Website Redesign",
            },
        )

        # Answer via steer while waiting_for_input -> must NOT pollute learnings.jsonl!
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Yes, include a projects grid and contact form please.",
                    command="steer",
                    repo_root=str(temp_git_repo),
                ),
            )
        )

        assert not (temp_git_repo / ".orchestrator" / "learnings.jsonl").exists()
        # Self-heal ran on resume: 1st attempt failed pytest, 2nd attempt passed
        assert len(claude_calls) == 2
        assert claude_calls[1]["resume_session_id"] == "claude-sess-77"
        assert pr_titles == [f"[{tid}] Portfolio Website Redesign"]

        raw_entries = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        final_env = TaskEventEnvelope.from_json(raw_entries[-1][1]["envelope"])
        assert final_env.kind == "verdict"
        assert final_env.source == "swarm"
        assert final_env.actor.id == "coordinator:claude"
        assert final_env.payload.repair_history is not None
        assert len(final_env.payload.repair_history) == 2
        assert final_env.payload.repair_history[0]["attempt"] == 1
        assert final_env.payload.repair_history[0]["outcome"] == "failed"
        assert final_env.payload.repair_history[1]["attempt"] == 2
        assert final_env.payload.repair_history[1]["outcome"] == "passed"
        # browser_verification must be normalized dict (with url & errors), NOT raw ux_audit
        bv = final_env.payload.browser_verification
        assert bv is not None
        assert bv["passed"] is True
        assert bv["url"] == f"http://127.0.0.1:8765/preview/{tid}/"
        assert "errors" in bv
        assert "overall_score" not in bv
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_plan_command_decomposes_into_three_linked_stages_and_executes_stage_one(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.planner import PlanManager

    tid = "init-plan-2001"
    (temp_git_repo / "app.py").write_text("APP = True\n", encoding="utf-8")
    runner_calls: list[dict[str, Any]] = []

    def fake_decompose(goal: str, repo_root: Path, **_kw: Any) -> dict[str, Any]:
        return {
            "should_decompose": True,
            "plan_title": "Prompt Directory Initiative",
            "rationale": "Split into foundation, voting workflows, and UX polish.",
            "tasks": [
                {
                    "key": "stage-1",
                    "title": "Core Prompt Schema & API",
                    "prompt": "Build SQLite schema and CRUD API for prompts.",
                    "depends_on": [],
                    "mode": "single",
                    "browser_verify": False,
                    "rationale": "Foundation data layer first.",
                },
                {
                    "key": "stage-2",
                    "title": "Voting & Canonical Ranking",
                    "prompt": "Implement upvote endpoint and canonical badge logic.",
                    "depends_on": ["stage-1"],
                    "mode": "single",
                    "browser_verify": False,
                    "rationale": "Core community mechanics.",
                },
                {
                    "key": "stage-3",
                    "title": "Responsive UI Polish",
                    "prompt": "Polish directory cards, search bar, and mobile layout.",
                    "depends_on": ["stage-2"],
                    "mode": "single",
                    "browser_verify": True,
                    "rationale": "Final visual verification.",
                },
            ],
            "mode": "heuristic",
        }

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        runner_calls.append({"task_id": task_id, "prompt": prompt})
        (worktree.path / "schema.sql").write_text("CREATE TABLE prompts(id INT);\n", encoding="utf-8")
        return 0, "Implemented Stage 1 schema & CRUD API.", "agy-plan-s1"

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/801"}

    replan_calls: list[dict[str, Any]] = []

    def fake_replan(p: dict[str, Any], **kw: Any) -> dict[str, Any]:
        replan_calls.append({"plan_id": p["plan_id"], **kw})
        return {
            "summary": "Refined Stage 2 to add search filters per user clarification.",
            "mutations": [
                {
                    "op": "update_task",
                    "task_id": p["tasks"][1]["task_id"],
                    "title": "Voting, Search Filters & Canonical Ranking",
                    "prompt": "Implement upvote endpoint, search filters, and canonical badge logic.",
                }
            ],
            "mode": "heuristic",
        }

    monkeypatch.setattr("orchestrator.coordinator.decompose_goal_to_plan", fake_decompose)
    monkeypatch.setattr("orchestrator.coordinator.replan_remaining_tasks", fake_replan)
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _r, _w: None)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await bus.client.hset("discord:threads", tid, "thread_initiative_1")
        await bus.client.hset("discord:task_owners", tid, "owner_plan_1")

        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="owner_plan_1"),
                payload=EventPayload(
                    summary="Build a prompt directory with voting and responsive UI",
                    command="plan",
                    options={
                        "goal": "Build a prompt directory with voting and responsive UI",
                        "auto_advance": True,
                    },
                    project="prompt-dir",
                    repo_root=str(temp_git_repo),
                ),
            )
        )

        # /plan writes ZERO code initially: no runner call, no worktree created
        assert len(runner_calls) == 0
        wt_root = temp_git_repo / ".worktrees"
        assert not wt_root.exists() or not any(tid in p.name for p in wt_root.iterdir())

        # Plan persisted with 3 linked stages, ALL still 'planned' & bound to SAME thread
        pm = PlanManager(redis_url)
        plan = pm.find_plan_for_task(tid)
        assert plan is not None
        assert plan["thread_id"] == "thread_initiative_1"
        assert plan["owner_id"] == "owner_plan_1"
        assert len(plan["tasks"]) == 3

        s1, s2, s3 = plan["tasks"]
        assert s1["task_id"] == tid
        assert s1["stage"] == "planned"
        assert s2["stage"] == "planned"
        assert s2["depends_on"] == [tid]
        assert s3["stage"] == "planned"
        assert s3["depends_on"] == [s2["task_id"]]

        assert await bus.client.hget("discord:threads", s2["task_id"]) == "thread_initiative_1"
        assert await bus.client.hget("discord:threads", s3["task_id"]) == "thread_initiative_1"
        assert await bus.client.hget("discord:task_owners", s2["task_id"]) == "owner_plan_1"

        # Clarify gate persisted on anchor task
        meta_after_plan = await bus.client.hgetall(f"discord:task_meta:{tid}")
        assert meta_after_plan.get("clarify_pending") == "1"
        assert meta_after_plan.get("clarify_origin") == "plan"
        assert meta_after_plan.get("plan_id") == plan["plan_id"]
        assert meta_after_plan.get("stage") == "waiting_for_input"

        # Outbound stream emitted BOTH Living Plan card (waiting_for_input) AND Clarify question
        raw_entries = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        envelopes = [TaskEventEnvelope.from_json(f["envelope"]) for _, f in raw_entries]
        plan_cards = [e for e in envelopes if e.payload.plan_snapshot is not None]
        assert len(plan_cards) >= 1
        assert plan_cards[0].payload.plan_id == plan["plan_id"]
        assert (plan_cards[0].payload.model_extra or {}).get("workflow_status") == "waiting_for_input"
        assert all(t["stage"] == "planned" for t in plan_cards[0].payload.plan_snapshot["tasks"])

        questions = [e for e in envelopes if e.kind == "question"]
        assert len(questions) == 1
        assert questions[0].payload.plan_id == plan["plan_id"]
        assert (questions[0].payload.model_extra or {}).get("workflow_status") == "waiting_for_input"
        assert questions[0].payload.clarify_plan and questions[0].payload.clarify_plan.get("questions")

        # Now user replies in thread with clarifications -> refines plan, clears clarify_pending, starts Stage 1!
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="owner_plan_1"),
                payload=EventPayload(
                    summary="Use SQLite with FTS5 and add search filters to Stage 2.",
                    command="thread_reply",
                    action="thread_reply",
                    project="prompt-dir",
                    repo_root=str(temp_git_repo),
                ),
            )
        )

        assert len(replan_calls) == 1
        assert "search filters" in replan_calls[0]["user_feedback"]
        assert len(runner_calls) == 1
        assert runner_calls[0]["task_id"] == tid
        assert "Stage 1/3" in runner_calls[0]["prompt"]
        assert "SQLite schema and CRUD API" in runner_calls[0]["prompt"]
        assert "FTS5" in runner_calls[0]["prompt"]

        meta_after_resume = await bus.client.hgetall(f"discord:task_meta:{tid}")
        assert "clarify_pending" not in meta_after_resume
        assert meta_after_resume.get("clarified") == "1"

        updated_plan = pm.get_plan(plan["plan_id"])
        assert updated_plan is not None
        assert "FTS5" in str(updated_plan.get("clarify_summary") or "")
        u1, u2, u3 = updated_plan["tasks"]
        assert u1["stage"] == "in_review"
        assert u1.get("pr_url") == "https://github.com/org/repo/pull/801"
        assert u2["title"] == "Voting, Search Filters & Canonical Ranking"
        assert u2["stage"] == "planned"
        assert u3["stage"] == "planned"

        raw_entries_all = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        envelopes_all = [TaskEventEnvelope.from_json(f["envelope"]) for _, f in raw_entries_all]
        in_progress_cards = [
            e
            for e in envelopes_all
            if e.payload.plan_snapshot is not None
            and (e.payload.model_extra or {}).get("workflow_status") == "in_progress"
        ]
        assert len(in_progress_cards) >= 1
        assert in_progress_cards[0].payload.plan_snapshot["tasks"][0]["stage"] == "in_progress"

        final_env = envelopes_all[-1]
        assert final_env.kind == "verdict"
        assert final_env.payload.plan_id == plan["plan_id"]
        assert (final_env.payload.model_extra or {}).get("workflow_status") == "in_review"
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_plan_clarify_build_with_defaults_starts_stage_one_cleanly(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.planner import PlanManager

    tid = "init-plan-defaults-2002"
    (temp_git_repo / "app.py").write_text("APP = True\n", encoding="utf-8")
    runner_calls: list[dict[str, Any]] = []

    def fake_decompose(goal: str, repo_root: Path, **_kw: Any) -> dict[str, Any]:
        return {
            "should_decompose": True,
            "plan_title": "Defaults Plan",
            "tasks": [
                {"key": "stage-1", "title": "API Core", "prompt": "Build core API.", "depends_on": [], "mode": "single", "browser_verify": False},
                {"key": "stage-2", "title": "UI Layer", "prompt": "Build UI layer.", "depends_on": ["stage-1"], "mode": "single", "browser_verify": False},
            ],
            "mode": "heuristic",
        }

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        runner_calls.append({"task_id": task_id, "prompt": prompt})
        (worktree.path / "api.py").write_text("API = 1\n", encoding="utf-8")
        return 0, "Built core API.", "agy-plan-defaults-s1"

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/802"}

    monkeypatch.setattr("orchestrator.coordinator.decompose_goal_to_plan", fake_decompose)
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _r, _w: None)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await bus.client.hset("discord:threads", tid, "thread_defaults_1")
        await bus.client.hset("discord:task_owners", tid, "owner_def_1")

        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="owner_def_1"),
                payload=EventPayload(
                    summary="Build an API and UI dashboard",
                    command="plan",
                    options={"goal": "Build an API and UI dashboard", "auto_advance": True},
                    project="defaults-proj",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        assert len(runner_calls) == 0
        assert await bus.client.hget(f"discord:task_meta:{tid}", "clarify_pending") == "1"

        # Click "Build with Defaults"
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="owner_def_1"),
                payload=EventPayload(
                    summary="Build with defaults",
                    command="clarify_build_defaults",
                    action="clarify_defaults",
                    project="defaults-proj",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        assert len(runner_calls) == 1
        assert runner_calls[0]["task_id"] == tid
        assert "Stage 1/2" in runner_calls[0]["prompt"]
        assert await bus.client.hget(f"discord:task_meta:{tid}", "clarify_pending") is None
        assert await bus.client.hget(f"discord:task_meta:{tid}", "clarified") == "1"

        pm = PlanManager(redis_url)
        plan = pm.find_plan_for_task(tid)
        assert plan is not None
        assert plan["tasks"][0]["stage"] == "in_review"
        assert plan["tasks"][1]["stage"] == "planned"
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_plan_advance_on_clarify_pending_plan_clears_gate_and_runs_stage_one(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.planner import PlanManager

    tid = "init-plan-adv-2003"
    (temp_git_repo / "app.py").write_text("APP = True\n", encoding="utf-8")
    runner_calls: list[dict[str, Any]] = []

    def fake_decompose(goal: str, repo_root: Path, **_kw: Any) -> dict[str, Any]:
        return {
            "should_decompose": True,
            "plan_title": "Advance Plan",
            "tasks": [
                {"key": "stage-1", "title": "Foundation", "prompt": "Build foundation.", "depends_on": [], "mode": "single", "browser_verify": False},
                {"key": "stage-2", "title": "Polish", "prompt": "Polish UI.", "depends_on": ["stage-1"], "mode": "single", "browser_verify": False},
            ],
            "mode": "heuristic",
        }

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        runner_calls.append({"task_id": task_id, "prompt": prompt})
        (worktree.path / "foundation.py").write_text("FOUNDATION = 1\n", encoding="utf-8")
        return 0, "Built foundation.", "agy-plan-adv-s1"

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/803"}

    monkeypatch.setattr("orchestrator.coordinator.decompose_goal_to_plan", fake_decompose)
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _r, _w: None)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await bus.client.hset("discord:threads", tid, "thread_adv_1")
        await bus.client.hset("discord:task_owners", tid, "owner_adv_1")

        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="owner_adv_1"),
                payload=EventPayload(
                    summary="Build foundation and polish UI",
                    command="plan",
                    options={"goal": "Build foundation and polish UI", "auto_advance": True},
                    project="adv-proj",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        assert len(runner_calls) == 0
        assert await bus.client.hget(f"discord:task_meta:{tid}", "clarify_pending") == "1"

        pm = PlanManager(redis_url)
        plan = pm.find_plan_for_task(tid)
        assert plan is not None

        # User clicks "Run Next Stage" (plan_advance) directly on the proposed Living Plan card
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="owner_adv_1"),
                payload=EventPayload(
                    summary="advance",
                    command="plan_advance",
                    plan_id=plan["plan_id"],
                    project="adv-proj",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        await coord.drain_background_tasks()

        assert await bus.client.hget(f"discord:task_meta:{tid}", "clarify_pending") is None
        assert len(runner_calls) == 1
        assert runner_calls[0]["task_id"] == tid
        assert "Stage 1/2" in runner_calls[0]["prompt"]

        refreshed = pm.get_plan(plan["plan_id"])
        assert refreshed is not None
        assert refreshed["tasks"][0]["stage"] == "in_review"
        assert refreshed["tasks"][1]["stage"] == "planned"
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_plan_revise_applies_mutations_and_emits_updated_plan_snapshot(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.planner import PlanManager

    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="Build community app",
        project="comm",
        repo_root=str(temp_git_repo),
        thread_id="thread_revise_1",
        owner_id="u1",
        tasks=[
            {"task_id": "stage-one-2010", "title": "Core API", "prompt": "Build API", "stage": "done", "depends_on": []},
            {"task_id": "stage-two-2011", "title": "Voting System", "prompt": "Add voting", "stage": "planned", "depends_on": ["stage-one-2010"]},
            {"task_id": "stage-thr-2012", "title": "Dashboard UI", "prompt": "Add UI", "stage": "planned", "depends_on": ["stage-two-2011"]},
        ],
    )
    plan_id = plan["plan_id"]
    replan_inputs: list[dict[str, Any]] = []

    def fake_replan(p: dict[str, Any], **kw: Any) -> dict[str, Any]:
        replan_inputs.append({"plan_id": p["plan_id"], **kw})
        return {
            "summary": "Dropped Voting System, updated Dashboard UI, and added CSV export.",
            "mutations": [
                {"op": "abandon_task", "task_id": "stage-two-2011", "reason": "User dropped voting"},
                {"op": "update_task", "task_id": "stage-thr-2012", "title": "Analytics Dashboard UI", "prompt": "Add compact analytics UI"},
                {"op": "add_task", "title": "CSV Export", "prompt": "Export filtered rows as CSV", "depends_on": ["stage-thr-2012"]},
            ],
            "mode": "heuristic",
        }

    monkeypatch.setattr("orchestrator.coordinator.replan_remaining_tasks", fake_replan)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id="stage-one-2010",
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Drop voting and add CSV export",
                    command="plan_revise",
                    plan_id=plan_id,
                    repo_root=str(temp_git_repo),
                ),
            )
        )

        assert len(replan_inputs) == 1
        assert replan_inputs[0]["trigger_reason"] == "user_feedback"
        assert "Drop voting" in replan_inputs[0]["user_feedback"]

        updated = pm.get_plan(plan_id)
        assert updated is not None
        by_id = {t["task_id"]: t for t in updated["tasks"]}
        assert by_id["stage-two-2011"]["stage"] == "abandoned"
        # Downstream dependency rewired around abandoned Stage 2 -> Stage 1!
        assert by_id["stage-thr-2012"]["depends_on"] == ["stage-one-2010"]
        assert by_id["stage-thr-2012"]["title"] == "Analytics Dashboard UI"
        assert any(t["title"] == "CSV Export" and t["stage"] == "planned" for t in updated["tasks"])
        assert updated["revisions"][-1]["actor"] == "human+planner"

        raw_entries = await bus.client.xrange(bus.discord_outbound_stream("stage-one-2010"), "-", "+")
        last_env = TaskEventEnvelope.from_json(raw_entries[-1][1]["envelope"])
        assert last_env.kind == "status"
        assert last_env.payload.plan_id == plan_id
        assert last_env.payload.plan_snapshot is not None
        assert len(last_env.payload.plan_snapshot["tasks"]) == 4
        assert "CSV Export" in last_env.payload.summary
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_plan_run_task_poll_inbound_streams_advance_and_abandon_remaining(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.planner import PlanManager

    (temp_git_repo / "app.py").write_text("APP = 1\n", encoding="utf-8")
    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="Multi-stage dashboard",
        project="dash",
        repo_root=str(temp_git_repo),
        thread_id="thread_ctrl_1",
        owner_id="u2",
        auto_advance=False,
        tasks=[
            {"task_id": "ctrl-one-3001", "title": "Stage 1", "prompt": "Build base", "stage": "done", "depends_on": []},
            {"task_id": "ctrl-two-3002", "title": "Stage 2 API", "prompt": "Build Stage 2 API", "stage": "planned", "depends_on": ["ctrl-one-3001"], "mode": "single"},
            {"task_id": "ctrl-thr-3003", "title": "Stage 3 UI", "prompt": "Build Stage 3 UI", "stage": "planned", "depends_on": ["ctrl-two-3002"], "mode": "single"},
            {"task_id": "ctrl-fou-3004", "title": "Stage 4 Docs", "prompt": "Write docs", "stage": "planned", "depends_on": ["ctrl-thr-3003"], "mode": "single"},
        ],
    )
    plan_id = plan["plan_id"]
    executed_tasks: list[str] = []

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        executed_tasks.append(task_id)
        (worktree.path / f"{task_id}.py").write_text("DONE = True\n", encoding="utf-8")
        return 0, f"Completed {task_id}.", f"agy-{task_id}"

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/802"}

    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _r, _w: None)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await coord.fast_forward_inbound_groups()
        # 1) Mission Control publishes plan_run_task onto discord:inbound:{stage2_tid}
        # poll_inbound_streams discovers & executes it without deadlocking when target_task_id == env.task_id!
        await bus.publish(
            bus.discord_inbound_stream("ctrl-two-3002"),
            TaskEventEnvelope(
                task_id="ctrl-two-3002",
                track="coordinator",
                source="swarm",
                kind="directive",
                actor=EventActor(type="human", id="u2"),
                payload=EventPayload(
                    summary="Run Stage 2 now",
                    command="plan_run_task",
                    plan_id=plan_id,
                    target_task_id="ctrl-two-3002",
                    repo_root=str(temp_git_repo),
                ),
            ),
        )
        count = await coord.poll_inbound_streams(run_inline=True)
        assert count == 1
        await coord.drain_background_tasks()

        # Polling again must NOT re-execute the already-handled directive
        await coord.poll_inbound_streams(run_inline=True)
        await coord.drain_background_tasks()
        assert executed_tasks == ["ctrl-two-3002"]

        p_after_run = pm.get_plan(plan_id)
        assert p_after_run is not None
        by_id = {t["task_id"]: t for t in p_after_run["tasks"]}
        assert by_id["ctrl-two-3002"]["stage"] == "in_review"
        assert await bus.client.hget("discord:threads", "ctrl-two-3002") == "thread_ctrl_1"

        # 2) plan_advance while Stage 2 is still in_review (not done) -> no ready tasks yet
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id="ctrl-one-3001",
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u2"),
                payload=EventPayload(summary="advance", command="plan_advance", plan_id=plan_id),
            )
        )
        await coord.drain_background_tasks()
        assert executed_tasks == ["ctrl-two-3002"]

        # Mark Stage 2 done, then plan_advance launches Stage 3!
        pm.sync_task_stage("ctrl-two-3002", "done")
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id="ctrl-two-3002",
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u2"),
                payload=EventPayload(summary="advance", command="plan_advance", plan_id=plan_id),
            )
        )
        await coord.drain_background_tasks()
        assert executed_tasks == ["ctrl-two-3002", "ctrl-thr-3003"]

        # 3) plan_abandon_remaining abandons Stage 4 (only remaining planned task) and emits snapshot
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id="ctrl-thr-3003",
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u2"),
                payload=EventPayload(
                    summary="Scope complete for V1",
                    command="plan_abandon_remaining",
                    plan_id=plan_id,
                ),
            )
        )
        p_final = pm.get_plan(plan_id)
        assert p_final is not None
        final_by_id = {t["task_id"]: t for t in p_final["tasks"]}
        assert final_by_id["ctrl-fou-3004"]["stage"] == "abandoned"
        assert final_by_id["ctrl-thr-3003"]["stage"] == "in_review"

        out_entries = await bus.client.xrange(bus.discord_outbound_stream("ctrl-thr-3003"), "-", "+")
        abandon_env = TaskEventEnvelope.from_json(out_entries[-1][1]["envelope"])
        assert abandon_env.payload.plan_id == plan_id
        assert abandon_env.payload.plan_snapshot is not None
        assert "Abandoned remaining planned tasks" in abandon_env.payload.summary
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_kill_on_plan_task_syncs_killed_and_replans_without_auto_advance(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.planner import PlanManager

    pm = PlanManager(redis_url)
    wt_mgr = WorktreeManager(temp_git_repo)
    wt_mgr.create_worktree("kill-stg1-4001", "track-main")
    plan = pm.create_plan(
        goal="Experimental flow",
        project="exp",
        repo_root=str(temp_git_repo),
        thread_id="thread_kill_plan",
        auto_advance=True,
        tasks=[
            {"task_id": "kill-stg1-4001", "title": "Stage 1", "prompt": "Try approach A", "stage": "in_review", "depends_on": []},
            {"task_id": "kill-stg2-4002", "title": "Stage 2", "prompt": "Follow up", "stage": "planned", "depends_on": ["kill-stg1-4001"]},
        ],
    )
    plan_id = plan["plan_id"]
    replan_calls: list[str] = []

    def fake_replan(p: dict[str, Any], **kw: Any) -> dict[str, Any]:
        replan_calls.append(str(kw.get("trigger_reason") or ""))
        return {
            "summary": "Adjusted Stage 2 after Stage 1 kill.",
            "mutations": [
                {"op": "update_task", "task_id": "kill-stg2-4002", "prompt": "Standalone fallback implementation"},
            ],
            "mode": "heuristic",
        }

    monkeypatch.setattr("orchestrator.coordinator.replan_remaining_tasks", fake_replan)
    monkeypatch.setattr("orchestrator.coordinator.shutil.which", lambda _name: None)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id="kill-stg1-4001",
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Approach A had poor latency",
                    command="kill",
                    reason="Approach A had poor latency",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        await coord.drain_background_tasks()

        assert replan_calls == ["task_killed"]
        updated = pm.get_plan(plan_id)
        assert updated is not None
        by_id = {t["task_id"]: t for t in updated["tasks"]}
        assert by_id["kill-stg1-4001"]["stage"] == "killed"
        # Mutated by replanner, and NOT auto-dispatched on kill
        assert by_id["kill-stg2-4002"]["stage"] == "planned"
        assert by_id["kill-stg2-4002"]["prompt"] == "Standalone fallback implementation"
        assert await bus.client.xlen(bus.discord_inbound_stream("kill-stg2-4002")) == 0
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_plan_run_task_blocks_unmet_deps_supports_force_and_rejects_double_claim(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.planner import PlanManager

    (temp_git_repo / "app.py").write_text("APP = 1\n", encoding="utf-8")
    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="DAG dependency enforcement test",
        project="dag-app",
        repo_root=str(temp_git_repo),
        thread_id="thread_dag_1",
        owner_id="u1",
        auto_advance=False,
        tasks=[
            {"task_id": "dag-s1-6001", "title": "Stage 1 Schema", "prompt": "Schema", "stage": "in_review", "depends_on": []},
            {"task_id": "dag-s2-6002", "title": "Stage 2 API", "prompt": "API", "stage": "planned", "depends_on": ["dag-s1-6001"], "mode": "single"},
            {"task_id": "dag-s3-6003", "title": "Stage 3 UI", "prompt": "UI", "stage": "planned", "depends_on": ["dag-s2-6002"], "mode": "single"},
        ],
    )
    plan_id = plan["plan_id"]
    executed: list[str] = []

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        executed.append(task_id)
        (worktree.path / f"{task_id}.py").write_text("OK = True\n", encoding="utf-8")
        return 0, f"Done {task_id}", f"agy-{task_id}"

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/601"}

    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _r, _w: None)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        # 1) Stage 2 blocked while Stage 1 is still in_review (not done)
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id="dag-s2-6002",
                track="coordinator",
                source="swarm",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Run Stage 2 early",
                    command="plan_run_task",
                    plan_id=plan_id,
                    target_task_id="dag-s2-6002",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        await coord.drain_background_tasks()
        assert executed == []
        s2_out = await bus.client.xrange(bus.discord_outbound_stream("dag-s2-6002"), "-", "+")
        blocked_env = TaskEventEnvelope.from_json(s2_out[-1][1]["envelope"])
        assert blocked_env.kind == "blocked"
        assert "Stage 1 Schema" in blocked_env.payload.summary

        # 2) Mark Stage 1 done -> Stage 2 claims & executes once
        pm.sync_task_stage("dag-s1-6001", "done")
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id="dag-s2-6002",
                track="coordinator",
                source="swarm",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Run Stage 2 now",
                    command="plan_run_task",
                    plan_id=plan_id,
                    target_task_id="dag-s2-6002",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        await coord.drain_background_tasks()
        assert executed == ["dag-s2-6002"]

        # 3) Double-claim on Stage 2 rejected without launching duplicate agent
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id="dag-s2-6002",
                track="coordinator",
                source="swarm",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Run Stage 2 again",
                    command="plan_run_task",
                    plan_id=plan_id,
                    target_task_id="dag-s2-6002",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        await coord.drain_background_tasks()
        assert executed == ["dag-s2-6002"]
        s2_out_after = await bus.client.xrange(bus.discord_outbound_stream("dag-s2-6002"), "-", "+")
        dup_env = TaskEventEnvelope.from_json(s2_out_after[-1][1]["envelope"])
        assert dup_env.kind == "status"
        assert "already" in dup_env.payload.summary.lower()

        # 4) Stage 3 with force=True bypasses unmet dependency on Stage 2 (still in_review)
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id="dag-s3-6003",
                track="coordinator",
                source="swarm",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Force Stage 3",
                    command="plan_run_task",
                    plan_id=plan_id,
                    target_task_id="dag-s3-6003",
                    force=True,
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        await coord.drain_background_tasks()
        assert executed == ["dag-s2-6002", "dag-s3-6003"]
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_clarify_double_resume_guard_and_stage_handoff_context_injection(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.planner import PlanManager

    tid = "clarify-guard-6101"
    fake_clarify = {
        "goal_summary": "Fullstack prompt directory with voting and admin moderation",
        "questions": [
            {
                "id": 1,
                "topic": "Storage",
                "question": "SQLite or Postgres?",
                "default": "SQLite with automatic schema migration.",
            },
            {
                "id": 2,
                "topic": "Auth",
                "question": "Anonymous or OAuth?",
                "default": "Anonymous voting with cookie dedupe.",
            },
        ],
        "mode": "heuristic",
    }
    fake_decomp = {
        "should_decompose": True,
        "tasks": [
            {"key": "s1", "title": "Stage 1 Core API", "prompt": "Build SQLite schema and REST API", "depends_on": [], "mode": "single"},
            {"key": "s2", "title": "Stage 2 Voting UI", "prompt": "Build voting UI on top of REST API", "depends_on": ["s1"], "mode": "single"},
        ],
        "mode": "heuristic",
    }
    runner_prompts: list[str] = []

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        runner_prompts.append(prompt)
        (worktree.path / "api_server.py").write_text("ROUTES = ['/api/prompts']\n", encoding="utf-8")
        return 0, "Built SQLite schema and /api/prompts endpoints.", "agy-clarify-s1"

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/611"}

    monkeypatch.setattr("orchestrator.coordinator.generate_clarifying_questions", lambda goal, **_kw: fake_clarify)
    monkeypatch.setattr("orchestrator.coordinator.should_decompose_goal", lambda goal, repo: True)
    monkeypatch.setattr("orchestrator.coordinator.decompose_goal_to_plan", lambda goal, repo, **_kw: fake_decomp)
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _r, _w: None)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        # 1) Trigger clarify gate on greenfield repo
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Build a fullstack prompt directory with voting backend and frontend UI",
                    command="task",
                    mode="single",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        assert len(runner_prompts) == 0

        # 2) First click on Build with Defaults -> decomposes into Living Plan with resolved clarify_summary + multi_stage=True
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Build with Defaults",
                    command="clarify_build_defaults",
                    raw_action="clarify_defaults",
                ),
            )
        )
        assert len(runner_prompts) == 1
        assert "implement and test the full V1 end-to-end" not in runner_prompts[0]
        assert "assigned stage's scope" in runner_prompts[0]

        pm = PlanManager(redis_url)
        plan = pm.find_plan_for_task(tid)
        assert plan is not None
        assert plan["clarify_summary"].strip() != "Build with Defaults"
        assert "SQLite with automatic schema migration." in plan["clarify_summary"]
        assert "Anonymous voting with cookie dedupe." in plan["clarify_summary"]

        # Verify Stage 1 recorded handoff on in_review
        s1_task = next(t for t in plan["tasks"] if t["task_id"] == tid)
        s2_task = next(t for t in plan["tasks"] if t["task_id"] != tid)
        assert isinstance(s1_task.get("handoff"), dict)
        assert "api_server.py" in s1_task["handoff"].get("files_changed", [])

        # 3) Second click on Build with Defaults MUST NOT double-resume even though original_prompt exists
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(
                    summary="Build with Defaults",
                    command="clarify_build_defaults",
                    raw_action="clarify_defaults",
                ),
            )
        )
        assert len(runner_prompts) == 1
        out_entries = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        last_env = TaskEventEnvelope.from_json(out_entries[-1][1]["envelope"])
        assert last_env.kind == "status"
        assert "already resolved or not pending" in last_env.payload.summary

        # 4) Verify Stage 2 prompt receives Stage 1's handoff (files_changed, diff_stat, summary) + plan clarify_summary
        pm.sync_task_stage(tid, "done")
        done_plan = pm.get_plan(plan["plan_id"])
        assert done_plan is not None
        s2_prompt = HostCoordinator._build_stage_execution_prompt(done_plan, s2_task)
        assert "api_server.py" in s2_prompt
        assert "Built SQLite schema and /api/prompts endpoints." in s2_prompt
        assert "SQLite with automatic schema migration." in s2_prompt
    finally:
        await bus.close()


def test_compute_repair_diff_tracks_uncommitted_committed_and_ignores_artifacts(temp_git_repo: Path) -> None:
    wt = WorktreeManager(temp_git_repo).create_worktree("repair-diff-1009", "track-main")
    (wt.path / "README.md").write_text("# Attempt 1\nline 2\n", encoding="utf-8")
    (wt.path / ".artifacts" / "screenshots").mkdir(parents=True, exist_ok=True)
    (wt.path / ".artifacts" / "screenshots" / "desktop_preview.png").write_bytes(b"PNG1")

    # 1) Uncommitted repair delta: edits existing file + adds new file + updates artifact (ignored)
    pre_state = HostCoordinator._snapshot_worktree_state(wt.path)
    (wt.path / "README.md").write_text("# Attempt 2\nline 2\nline 3\n", encoding="utf-8")
    (wt.path / "styles.css").write_text("body { color: #fff; }\n", encoding="utf-8")
    (wt.path / ".artifacts" / "screenshots" / "desktop_preview.png").write_bytes(b"PNG2")

    diff_stat, files_changed = HostCoordinator._compute_repair_diff(wt.path, pre_state)
    assert files_changed == ["README.md", "styles.css"]
    assert "2 files changed" in diff_stat
    assert "3 insertions(+)" in diff_stat
    assert "1 deletion(-)" in diff_stat

    # 2) Committed repair delta: git commit during repair still produces accurate diff_stat & files_changed
    pre_commit_state = HostCoordinator._snapshot_worktree_state(wt.path)
    (wt.path / "fix.py").write_text("FIXED = True\n", encoding="utf-8")
    subprocess.run(["git", "add", "fix.py"], cwd=wt.path, check=True, capture_output=True)
    subprocess.run(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "repair"],
        cwd=wt.path,
        check=True,
        capture_output=True,
    )
    commit_stat, commit_files = HostCoordinator._compute_repair_diff(wt.path, pre_commit_state)
    assert "fix.py" in commit_files
    assert "file" in commit_stat and "changed" in commit_stat

