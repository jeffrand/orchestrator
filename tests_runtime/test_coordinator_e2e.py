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
        assert len(final_env.payload.repair_history) == 1
        assert final_env.payload.repair_history[0]["attempt"] == 2
        assert final_env.payload.repair_history[0]["trigger"] == "pytest_failed"
        assert final_env.payload.repair_history[0]["outcome"] == "passed"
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
        (worktree.path / "index.html").write_text("<html><body><h1>Fixed</h1></body></html>", encoding="utf-8")
        return 0, "Updated UI", "agy-ux-sess-1"

    async def fake_start_preview(self: HostCoordinator, *_a: Any, **_kw: Any) -> str:
        return "http://127.0.0.1:8765/preview/ux-heal-ui-2222/"

    def fake_ux_audit(url: str, prompt: str, *, out_dir: Path, **_kw: Any) -> dict[str, Any]:
        ux_calls["n"] += 1
        out_dir.mkdir(parents=True, exist_ok=True)
        desk = out_dir / "desktop_preview.png"
        mob = out_dir / "mobile_preview.png"
        desk.write_bytes(b"\x89PNG\r\n\x1a\ndesk")
        mob.write_bytes(b"\x89PNG\r\n\x1a\nmob")
        if ux_calls["n"] == 1:
            return {
                "passed": False,
                "overall_score": 4,
                "defects": ["Missing viewport meta tag"],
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
        return {
            "passed": True,
            "overall_score": 9,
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
        assert final_env.payload.repair_history[0]["trigger"] == "ux_audit_failed"
        assert final_env.payload.repair_history[0]["outcome"] == "passed"
        assert any(a.endswith("desktop_preview.png") for a in final_env.payload.artifacts)
        assert any(a.endswith("mobile_preview.png") for a in final_env.payload.artifacts)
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
