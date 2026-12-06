"""Tests for Path 2: Dynamic Planner, Competing Tracks, Container Verification & Blind Verifier."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from orchestrator.agent_mcp import read_repo_learnings
from orchestrator.config import OrchestratorConfig
from orchestrator.coordinator import HostCoordinator
from orchestrator.experiment import TrackOutcome, judge_competing_tracks, plan_task_tracks
from orchestrator.ic1 import EventActor, EventPayload, RedisEventBus, TaskEventEnvelope
from orchestrator.worktree import WorktreeManager


def test_plan_task_tracks_single_vs_experiment() -> None:
    single = plan_task_tracks("Add a /healthz endpoint", explicit_mode="auto", agy_bin="/bin/agy")
    assert len(single) == 1
    assert single[0].track == "track-main"

    exp = plan_task_tracks(
        "Build rate limiter",
        explicit_mode="experiment",
        claude_bin="/bin/claude",
        agy_bin="/bin/agy",
    )
    assert len(exp) == 2
    assert [t.track for t in exp] == ["track-a", "track-b"]
    assert exp[0].runner == "claude"
    assert exp[1].runner == "agy"
    assert exp[0].app_port != exp[1].app_port

    exp_agy = plan_task_tracks(
        "Build UI",
        explicit_mode="experiment",
        claude_bin="/bin/claude",
        agy_bin="/bin/agy",
        explicit_runner="agy",
    )
    assert [t.runner for t in exp_agy] == ["agy", "agy"]


def test_judge_competing_tracks_kills_zero_diff_tracks() -> None:
    empty = TrackOutcome(
        track="track-b",
        runner="agy",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=2.0,
        diff_lines=0,
        diff_stat="",
        output_text="no changes",
    )
    verdict = judge_competing_tracks("exp-empty-1234", [empty], claude_bin=None)
    assert verdict["decision"] == "KILL ALL"
    assert verdict["winner_track"] is None


def test_measure_worktree_diff_and_tool_target_helpers(temp_git_repo: Path) -> None:
    wt_mgr = WorktreeManager(temp_git_repo)
    handle = wt_mgr.create_worktree("helper-diff-1234", "track-main")
    (handle.path / ".artifacts" / "screenshots" / "ignored.png").write_bytes(b"png")
    (handle.path / "new_module.py").write_text("line1\nline2\nline3\n", encoding="utf-8")

    diff_lines, diff_stat = HostCoordinator._measure_worktree_diff(handle.path)
    assert diff_lines == 3
    assert "untracked" in diff_stat

    cleaned = HostCoordinator._extract_tool_target(
        {"TargetFile": f"{handle.path}/tests/test_db.py"}
    )
    assert cleaned == "tests/test_db.py"

    # Without an origin remote, base_ref cleanly resolves to HEAD
    cfg = OrchestratorConfig(repo_root=temp_git_repo)
    coord = HostCoordinator(cfg)
    assert coord._sync_and_resolve_base_ref(temp_git_repo) == "HEAD"


def test_judge_competing_tracks_picks_passing_winner() -> None:
    o1 = TrackOutcome(
        track="track-a",
        runner="claude",
        exit_code=0,
        tests_passed=False,
        test_returncode=1,
        duration_sec=2.0,
        diff_lines=20,
        diff_stat="1 file changed",
        output_text="Failed assertion",
    )
    o2 = TrackOutcome(
        track="track-b",
        runner="agy",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=3.0,
        diff_lines=15,
        diff_stat="1 file changed, 15 insertions(+)",
        output_text="All tests pass",
    )
    verdict = judge_competing_tracks("exp-demo-1234", [o1, o2], claude_bin=None)
    assert verdict["decision"] == "SHIP track-b"
    assert verdict["winner_track"] == "track-b"
    assert verdict["loser_tracks"] == ["track-a"]


@pytest.mark.asyncio
async def test_coordinator_runs_competing_tracks_and_banks_lesson(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "exp-rate-limiter-5555"
    pr_tracks: list[str] = []

    async def fake_agy(
        self: HostCoordinator,
        _prompt: str,
        worktree: Any,
        _tid: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        (worktree.path / f"{track}.txt").write_text("agy impl\n", encoding="utf-8")
        return 0, f"Done in {track}", "agy-sess-1"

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
        # Make track-a exit non-zero so track-b wins deterministically
        return 1, "Claude spike failed edge check", "claude-sess-1"

    async def fake_verify(_containers: Any, handle: Any, _repo_root: Path) -> tuple[int | None, str, bool]:
        return (0 if handle.track == "track-b" else 1), "ok", False

    async def fake_draft_pr(self: HostCoordinator, _wt_mgr: Any, _tid: str, track: str, **_kw: Any) -> dict[str, str]:
        pr_tracks.append(track)
        return {"url": f"https://github.com/org/repo/pull/77"}

    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: "/bin/claude"))
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_claude_streaming", fake_claude)
    monkeypatch.setattr("orchestrator.coordinator.run_container_verification", fake_verify)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", fake_draft_pr)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)

    await coord.handle_inbound_event(
        TaskEventEnvelope(
            task_id=tid,
            track="coordinator",
            source="discord",
            kind="directive",
            actor=EventActor(type="human", id="u1"),
            payload=EventPayload(
                summary="Build token bucket limiter",
                command="task",
                mode="experiment",
                repo_root=str(temp_git_repo),
            ),
        )
    )

    wt_mgr = WorktreeManager(temp_git_repo)
    assert pr_tracks == ["track-b"]
    assert wt_mgr.worktree_path(tid, "track-b").is_dir()
    assert not wt_mgr.worktree_path(tid, "track-a").exists()
    assert await bus.client.hget("discord:task_winning_track", tid) == "track-b"
    eval_raw = await bus.client.hget("discord:task_evals", tid)
    assert eval_raw is not None and json.loads(str(eval_raw))["decision"] == "SHIP track-b"
    assert "SHIP TRACK-B" in read_repo_learnings(temp_git_repo)
    await bus.close()
