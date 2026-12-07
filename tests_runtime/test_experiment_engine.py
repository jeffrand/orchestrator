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
                clarify_first=False,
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


def test_plan_task_tracks_repo_aware_hypotheses(tmp_path: Path) -> None:
    # 1. Legacy behavior preserved when repo_root is None
    legacy = plan_task_tracks(
        "Build rate limiter",
        explicit_mode="experiment",
        claude_bin="/bin/claude",
        agy_bin="/bin/agy",
    )
    assert legacy[0].hypothesis == (
        "Track A: Minimal, modular change set prioritizing simplicity and fast test greenness."
    )
    assert legacy[1].hypothesis == (
        "Track B: Defensive, extensible design prioritizing edge-case coverage and UX polish."
    )

    # 2. Python/FastAPI repo + learnings
    fastapi_repo = tmp_path / "fastapi-app"
    fastapi_repo.mkdir()
    (fastapi_repo / "pyproject.toml").write_text(
        '[project]\nname = "api"\ndependencies = ["fastapi", "pytest"]\n',
        encoding="utf-8",
    )
    py_tracks = plan_task_tracks(
        "Add token-bucket rate limiter endpoint",
        explicit_mode="experiment",
        claude_bin="/bin/claude",
        agy_bin="/bin/agy",
        repo_root=fastapi_repo,
        learnings=["Always return Retry-After header on HTTP 429 responses."],
    )
    assert len(py_tracks) == 2
    assert "Python/FastAPI" in py_tracks[0].hypothesis
    assert "Python/FastAPI" in py_tracks[1].hypothesis
    assert "Retry-After" in py_tracks[0].hypothesis
    assert "pytest" in py_tracks[0].hypothesis
    assert py_tracks[0].hypothesis != py_tracks[1].hypothesis

    # 3. Python/Django repo
    django_repo = tmp_path / "django-app"
    django_repo.mkdir()
    (django_repo / "manage.py").write_text("#!/usr/bin/env python\n", encoding="utf-8")
    dj_tracks = plan_task_tracks(
        "Add billing webhook route",
        explicit_mode="experiment",
        agy_bin="/bin/agy",
        repo_root=django_repo,
    )
    assert "Python/Django" in dj_tracks[0].hypothesis

    # 4. Python stdlib repo
    stdlib_repo = tmp_path / "stdlib-cli"
    stdlib_repo.mkdir()
    (stdlib_repo / "cli.py").write_text("print('hi')\n", encoding="utf-8")
    std_tracks = plan_task_tracks(
        "Fix parser crash on empty input",
        explicit_mode="experiment",
        agy_bin="/bin/agy",
        repo_root=stdlib_repo,
    )
    assert "Python stdlib" in std_tracks[0].hypothesis
    assert "Python stdlib" in std_tracks[1].hypothesis

    # 5. Node/Nuxt repo
    nuxt_repo = tmp_path / "nuxt-web"
    nuxt_repo.mkdir()
    (nuxt_repo / "package.json").write_text(
        json.dumps({"dependencies": {"nuxt": "^3.12.0"}, "devDependencies": {"vitest": "^2.0.0"}}),
        encoding="utf-8",
    )
    nuxt_tracks = plan_task_tracks(
        "Redesign pricing cards dashboard layout",
        explicit_mode="experiment",
        claude_bin="/bin/claude",
        agy_bin="/bin/agy",
        repo_root=nuxt_repo,
        learnings=["Keep mobile cards single-column below 640px."],
    )
    assert "Node/Nuxt" in nuxt_tracks[0].hypothesis
    assert "Node/Nuxt" in nuxt_tracks[1].hypothesis
    assert "mobile" in nuxt_tracks[1].hypothesis.lower()
    assert "640px" in nuxt_tracks[1].hypothesis

    # 6. Static HTML UI repo
    static_repo = tmp_path / "static-site"
    static_repo.mkdir()
    (static_repo / "index.html").write_text("<html><body><h1>Hi</h1></body></html>", encoding="utf-8")
    static_tracks = plan_task_tracks(
        "Improve hero section",
        explicit_mode="experiment",
        agy_bin="/bin/agy",
        repo_root=static_repo,
    )
    assert "Static HTML/CSS/JS UI" in static_tracks[0].hypothesis


def test_judge_competing_tracks_decision_brief_and_ux_audit_weighting() -> None:
    # Track A has smaller diff (18L vs 70L), but Track B passes UX audit with high score
    # while Track A fails UX audit with concrete defects -> Track B must win.
    track_a = TrackOutcome(
        track="track-a",
        runner="claude",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=4.0,
        diff_lines=18,
        diff_stat="1 file changed, 18 insertions(+)",
        output_text="Implemented minimal layout",
        preview_screenshot="/tmp/a_desktop.png",
        ux_audit={
            "passed": False,
            "overall_score": 4.2,
            "visual_polish": 4,
            "layout_contrast": 4,
            "spec_match": 5,
            "defects": ["Missing mobile viewport meta tag", "Low contrast primary CTA"],
        },
    )
    track_b = TrackOutcome(
        track="track-b",
        runner="agy",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=6.5,
        diff_lines=70,
        diff_stat="2 files changed, 70 insertions(+)",
        output_text="Implemented responsive layout with accessible contrast",
        preview_screenshot="/tmp/b_desktop.png",
        ux_audit={
            "passed": True,
            "overall_score": 9.1,
            "visual_polish": 9,
            "layout_contrast": 9,
            "spec_match": 9.5,
            "defects": [],
        },
    )

    verdict = judge_competing_tracks(
        "exp-ux-weight-101",
        [track_a, track_b],
        claude_bin=None,
        prompt="Build responsive settings modal",
    )

    assert verdict["decision"] == "SHIP track-b"
    assert verdict["winner_track"] == "track-b"
    assert verdict["loser_tracks"] == ["track-a"]
    assert set(verdict["presentation_order"]) == {"track-a", "track-b"}
    assert verdict["screenshots"] == {
        "track-a": "/tmp/a_desktop.png",
        "track-b": "/tmp/b_desktop.png",
    }
    assert isinstance(verdict["verdict_rationale"], str) and "track-b" in verdict["verdict_rationale"]
    assert verdict["evidence"] == verdict["verdict_rationale"]
    assert isinstance(verdict["risks_for_human"], list) and 1 <= len(verdict["risks_for_human"]) <= 2

    rubric = {row["track"]: row for row in verdict["rubric"]}
    expected_keys = {
        "track",
        "runner",
        "correctness",
        "ux_polish",
        "simplicity",
        "total",
        "tests_passed",
        "diff_lines",
        "duration_sec",
        "selected",
        "screenshot",
    }
    assert expected_keys.issubset(rubric["track-a"].keys())
    assert expected_keys.issubset(rubric["track-b"].keys())
    assert rubric["track-b"]["ux_polish"] > rubric["track-a"]["ux_polish"]
    assert rubric["track-b"]["total"] > rubric["track-a"]["total"]
    assert rubric["track-b"]["selected"] is True
    assert rubric["track-a"]["selected"] is False
    assert rubric["track-b"]["screenshot"] == "/tmp/b_desktop.png"


def test_judge_competing_tracks_presentation_order_randomizes_across_tasks() -> None:
    o1 = TrackOutcome(
        track="track-a",
        runner="claude",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=2.0,
        diff_lines=10,
        diff_stat="1 file changed",
        output_text="ok",
    )
    o2 = TrackOutcome(
        track="track-b",
        runner="agy",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=2.0,
        diff_lines=12,
        diff_stat="1 file changed",
        output_text="ok",
    )
    seen_orders: set[tuple[str, ...]] = set()
    for idx in range(25):
        v = judge_competing_tracks(f"exp-order-bias-{idx}", [o1, o2])
        seen_orders.add(tuple(v["presentation_order"]))
    assert ("track-a", "track-b") in seen_orders
    assert ("track-b", "track-a") in seen_orders


def test_judge_competing_tracks_llm_judge_preserves_rule_and_maps_presentation_order(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_agy = tmp_path / "agy"
    fake_agy.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")

    o1 = TrackOutcome(
        track="track-a",
        runner="claude",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=3.0,
        diff_lines=25,
        diff_stat="src/app.py | 25 +++",
        output_text="Track A summary",
        unified_diff="diff --git a/src/app.py b/src/app.py\n+def track_a_impl():\n+    return 1\n" + ("+x\n" * 1500),
        test_output="2 passed in 0.10s (track A unit tests)",
        preview_screenshot="/tmp/shot_a.png",
        ux_audit={"passed": True, "overall_score": 7.5, "defects": ["Minor spacing quirk"]},
    )
    o2 = TrackOutcome(
        track="track-b",
        runner="agy",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=3.5,
        diff_lines=30,
        diff_stat="src/app.py | 30 +++",
        output_text="Track B summary",
        unified_diff="diff --git a/src/app.py b/src/app.py\n+def track_b_impl():\n+    return 2\n",
        test_output="4 passed in 0.12s (track B edge cases)",
        preview_screenshot="/tmp/shot_b.png",
        ux_audit={"passed": True, "overall_score": 9.3, "defects": []},
    )

    # Pick a tid where presentation_order is reversed (["track-b", "track-a"]) to verify de-biased mapping.
    reversed_tid = next(
        f"exp-llm-judge-{i}"
        for i in range(40)
        if judge_competing_tracks(f"exp-llm-judge-{i}", [o1, o2])["presentation_order"] == ["track-b", "track-a"]
    )

    captured_cmd: list[str] = []
    captured_kwargs: dict[str, Any] = {}

    class FakeProc:
        returncode = 0
        stderr = ""
        stdout = json.dumps(
            {
                "result": json.dumps(
                    {
                        "winner": 1,
                        "rationale": (
                            "Candidate 1 achieved higher visual polish with zero UX defects and broader edge-case tests. "
                            "Candidate 2 left a minor spacing defect despite a slightly shorter diff."
                        ),
                        "rubric": [
                            {"candidate": 1, "correctness": 9.5, "ux_polish": 9.3, "simplicity": 8.2},
                            {"candidate": 2, "correctness": 8.0, "ux_polish": 7.5, "simplicity": 8.8},
                        ],
                        "risks_for_human": [
                            "Candidate 1 touches 5 extra lines in shared state helper.",
                            "Confirm keyboard focus order in Safari before shipping.",
                        ],
                        "rule_learned": "Prefer tracks that cover boundary edge cases with zero UX audit defects.",
                    }
                )
            }
        )

    def fake_run(cmd: list[str], **kwargs: Any) -> FakeProc:
        captured_cmd.extend(cmd)
        captured_kwargs.update(kwargs)
        return FakeProc()

    monkeypatch.setattr("orchestrator.experiment.subprocess.run", fake_run)

    verdict = judge_competing_tracks(
        reversed_tid,
        [o1, o2],
        claude_bin=None,
        agy_bin=str(fake_agy),
        prompt="Build accessible keyboard-navigable filter bar",
    )

    # Candidate 1 in reversed_tid is track-b!
    assert verdict["presentation_order"] == ["track-b", "track-a"]
    assert verdict["decision"] == "SHIP track-b"
    assert verdict["winner_track"] == "track-b"
    assert verdict["loser_tracks"] == ["track-a"]
    assert verdict["judge_mode"] == "llm"
    assert verdict["judge_fallback_reason"] == ""

    # LLM's exact rule_learned, rationale, risks, and mapped rubric must be preserved (NOT overwritten!)
    assert verdict["rule_learned"] == "Prefer tracks that cover boundary edge cases with zero UX audit defects."
    assert "zero UX defects" in verdict["verdict_rationale"]
    assert verdict["risks_for_human"] == [
        "Candidate 1 touches 5 extra lines in shared state helper.",
        "Confirm keyboard focus order in Safari before shipping.",
    ]

    rubric = {r["track"]: r for r in verdict["rubric"]}
    assert rubric["track-b"]["correctness"] == 9.5
    assert rubric["track-b"]["ux_polish"] == 9.3
    assert rubric["track-b"]["simplicity"] == 8.2
    assert rubric["track-b"]["total"] == 27.0
    assert rubric["track-a"]["correctness"] == 8.0
    assert rubric["track-a"]["ux_polish"] == 7.5
    assert rubric["track-a"]["simplicity"] == 8.8

    # Verify prompt sent to judge included actual prompt, diff (truncated), test output, ux_audit, and screenshot
    agy_idx = 2 if captured_cmd[:2] == ["/usr/bin/arch", "-arm64"] else 0
    assert captured_cmd[agy_idx] == str(fake_agy)
    assert "--mode" in captured_cmd and "auto" in captured_cmd
    assert "--dangerously-skip-permissions" in captured_cmd
    assert "--effort" in captured_cmd and "low" in captured_cmd
    assert captured_kwargs["timeout"] == 90
    judge_prompt = captured_cmd[captured_cmd.index("-p") + 1]
    assert "Build accessible keyboard-navigable filter bar" in judge_prompt
    assert "def track_b_impl" in judge_prompt
    assert "4 passed in 0.12s" in judge_prompt
    assert "/tmp/shot_b.png" in judge_prompt
    assert "Minor spacing quirk" in judge_prompt
    assert "track-a" not in judge_prompt
    assert "track-b" not in judge_prompt
    # Ensure unified_diff truncation (o1's diff was >4500 chars)
    assert len(judge_prompt) < 10000


def test_judge_competing_tracks_claude_fallback_and_empty_outcomes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    empty_verdict = judge_competing_tracks("exp-none-1", [])
    assert empty_verdict["decision"] == "KILL ALL"
    assert empty_verdict["winner_track"] is None
    assert empty_verdict["rubric"] == []
    assert empty_verdict["presentation_order"] == []
    assert empty_verdict["screenshots"] == {}
    assert len(empty_verdict["risks_for_human"]) >= 1

    fake_agy = tmp_path / "agy"
    fake_claude = tmp_path / "claude"
    fake_agy.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
    fake_claude.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")

    o1 = TrackOutcome(
        track="track-a",
        runner="claude",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=2.0,
        diff_lines=15,
        diff_stat="1 file changed",
        output_text="ok a",
        unified_diff="+a = 1\n",
        test_output="1 passed",
    )
    o2 = TrackOutcome(
        track="track-b",
        runner="agy",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=2.0,
        diff_lines=16,
        diff_stat="1 file changed",
        output_text="ok b",
        unified_diff="+b = 2\n",
        test_output="1 passed",
    )

    calls: list[list[str]] = []

    class FakeProc:
        def __init__(self, rc: int, out: str) -> None:
            self.returncode = rc
            self.stdout = out
            self.stderr = ""

    def fake_run(cmd: list[str], **_kwargs: Any) -> FakeProc:
        calls.append(cmd)
        if str(fake_agy) in cmd:
            return FakeProc(1, "")
        return FakeProc(
            0,
            json.dumps(
                {
                    "result": json.dumps(
                        {
                            "winner": 2,
                            "rationale": "Candidate 2 is cleaner and avoids redundant state.",
                            "rubric": [
                                {"candidate": 1, "correctness": 8, "ux_polish": 7, "simplicity": 7},
                                {"candidate": 2, "correctness": 9, "ux_polish": 8, "simplicity": 9},
                            ],
                            "risks_for_human": ["Verify error path under concurrent load."],
                            "rule_learned": "Avoid redundant module-level state in request handlers.",
                        }
                    )
                }
            ),
        )

    monkeypatch.setattr("orchestrator.experiment.subprocess.run", fake_run)

    verdict = judge_competing_tracks(
        "exp-fallback-claude-7",
        [o1, o2],
        claude_bin=str(fake_claude),
        agy_bin=str(fake_agy),
        prompt="Simplify request handler",
    )
    assert len(calls) == 2
    assert str(fake_agy) in calls[0]
    assert calls[1][0] == str(fake_claude)
    assert "--tools" in calls[1]
    assert verdict["judge_mode"] == "llm"
    assert verdict["judge_fallback_reason"] == ""
    assert verdict["winner_track"] == verdict["presentation_order"][1]
    assert verdict["rule_learned"] == "Avoid redundant module-level state in request handlers."


def test_judge_repo_root_add_dir_relative_screenshots_and_empirical_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = tmp_path / "sample_repo"
    shots_dir = repo / ".artifacts" / "reports"
    shots_dir.mkdir(parents=True)
    (shots_dir / "track_a.png").write_bytes(b"pngA")
    (shots_dir / "track_b.png").write_bytes(b"pngB")

    fake_agy = tmp_path / "agy"
    fake_agy.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")

    o1 = TrackOutcome(
        track="track-a",
        runner="claude",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=120.0,
        diff_lines=500,
        diff_stat="5 files changed, 400 insertions(+), 100 deletions(-)",
        output_text="Track A feature",
        preview_screenshot=".artifacts/reports/track_a.png",
    )
    o2 = TrackOutcome(
        track="track-b",
        runner="agy",
        exit_code=0,
        tests_passed=True,
        test_returncode=0,
        duration_sec=140.0,
        diff_lines=1200,
        diff_stat="8 files changed, 1000 insertions(+), 200 deletions(-)",
        output_text="Track B feature",
        preview_screenshot=".artifacts/reports/track_b.png",
    )

    seen_cmd: list[str] = []
    seen_kwargs: dict[str, Any] = {}

    class FailedProc:
        returncode = 1
        stdout = ""
        stderr = "model quota exceeded"

    def fake_fail(cmd: list[str], **kwargs: Any) -> FailedProc:
        seen_cmd[:] = cmd
        seen_kwargs.update(kwargs)
        return FailedProc()

    monkeypatch.setattr("orchestrator.experiment.subprocess.run", fake_fail)

    verdict = judge_competing_tracks(
        "exp-repo-root-99",
        [o1, o2],
        agy_bin=str(fake_agy),
        prompt="Build analytics dashboard",
        repo_root=repo,
    )
    assert verdict["judge_mode"] == "empirical"
    assert "code 1" in verdict["judge_fallback_reason"]
    assert "model quota exceeded" in verdict["judge_fallback_reason"]

    # Verify --add-dir, cwd, timeout=90, and absolute screenshot paths in prompt
    assert "--add-dir" in seen_cmd
    assert str(repo.resolve()) in seen_cmd
    assert seen_kwargs["cwd"] == str(repo.resolve())
    assert seen_kwargs["timeout"] == 90
    judge_prompt = seen_cmd[seen_cmd.index("-p") + 1]
    assert str((repo / ".artifacts" / "reports" / "track_a.png").resolve()) in judge_prompt
    assert str((repo / ".artifacts" / "reports" / "track_b.png").resolve()) in judge_prompt

    # Verify recalibrated empirical simplicity curve:
    # 500-1200L feature PRs aren't brutally punished down to 2.2/10, and smaller diff still beats larger diff
    rubric = {row["track"]: row for row in verdict["rubric"]}
    assert 8.0 <= rubric["track-a"]["simplicity"] <= 9.0
    assert 6.5 <= rubric["track-b"]["simplicity"] <= 7.5
    assert rubric["track-a"]["simplicity"] > rubric["track-b"]["simplicity"]


def test_empirical_simplicity_curve_invariants() -> None:
    from orchestrator.experiment import _compute_empirical_scores

    def _simplicity(diff_lines: int, duration_sec: float = 60.0) -> float:
        out = TrackOutcome(
            track="t",
            runner="agy",
            exit_code=0,
            tests_passed=True,
            test_returncode=0,
            duration_sec=duration_sec,
            diff_lines=diff_lines,
            diff_stat="",
            output_text="",
        )
        return _compute_empirical_scores(out)[2]

    assert _simplicity(0) == 0.0
    s_small = _simplicity(50)
    s_med = _simplicity(600)
    s_large = _simplicity(1500)
    s_huge = _simplicity(5000)
    assert s_small > s_med > s_large >= 6.0
    assert s_huge == 4.0
    # Duration <= 900s does not penalize; > 900s applies gentle -0.3 penalty
    assert _simplicity(450, duration_sec=300.0) == _simplicity(450, duration_sec=60.0)
    assert _simplicity(450, duration_sec=1000.0) == round(_simplicity(450, duration_sec=60.0) - 0.3, 1)


