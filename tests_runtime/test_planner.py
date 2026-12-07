"""Tests for Living Plan / Initiative Task Graph Engine (`orchestrator.planner`)."""

from __future__ import annotations

import json
import subprocess
import threading
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import redis as sync_redis

from orchestrator.planner import (
    MAX_DEPENDS_ON,
    MAX_PLAN_TASKS,
    MAX_PROMPT_LEN,
    MAX_TEXT_LEN,
    MAX_TITLE_LEN,
    PLAN_ID_RE,
    PLAN_REVISIONS_PREFIX,
    PLANS_REDIS_KEY,
    TASK_PLANS_REDIS_KEY,
    THREAD_PLANS_REDIS_KEY,
    PlanManager,
    decompose_goal_to_plan,
    format_plan_card_markdown,
    generate_plan_id,
    replan_remaining_tasks,
    should_decompose_goal,
)


def _make_existing_repo(tmp_path: Path, name: str = "existing_repo") -> Path:
    repo = tmp_path / name
    repo.mkdir(parents=True, exist_ok=True)
    (repo / "src").mkdir()
    (repo / "src" / "app.py").write_text("print('hello')\n", encoding="utf-8")
    (repo / "pyproject.toml").write_text("[project]\nname='demo'\n", encoding="utf-8")
    return repo


def _make_greenfield_repo(tmp_path: Path, name: str = "greenfield_repo") -> Path:
    repo = tmp_path / name
    repo.mkdir(parents=True, exist_ok=True)
    (repo / ".git").mkdir()
    (repo / "README.md").write_text("# New Repo\n", encoding="utf-8")
    return repo


def test_generate_plan_id_matches_regex() -> None:
    for goal in [
        "Build a neighborhood cafe finder with voting and map view",
        "A very long product goal description with lots of extra words that should be safely truncated to fit limits",
        "",
        "--- !!! ---",
        "x",
    ]:
        pid = generate_plan_id(goal)
        assert PLAN_ID_RE.match(pid), f"Generated plan_id {pid!r} did not match PLAN_ID_RE"


def test_create_plan_persists_redis_metadata_and_resolves_symbolic_deps(
    redis_url: str,
    tmp_path: Path,
) -> None:
    mgr = PlanManager(redis_url)
    client = sync_redis.Redis.from_url(redis_url, decode_responses=True)
    pubsub = client.pubsub()
    pubsub.subscribe("orchestrator:events")
    # Drain subscribe ack
    pubsub.get_message(timeout=0.5)

    repo = _make_greenfield_repo(tmp_path)
    plan = mgr.create_plan(
        goal="Build a cafe directory with voting and UI polish",
        project="cafe-finder",
        repo_root=str(repo),
        thread_id="99887766",
        owner_id="user-42",
        auto_advance=True,
        clarify_summary="Use SQLite + FastAPI, no login wall.",
        tasks=[
            {
                "key": "stage-1",
                "title": "Core Schema & API",
                "prompt": "Create SQLite schema and REST API for cafes",
                "depends_on": [],
                "mode": "single",
                "browser_verify": False,
                "rationale": "Backend foundation",
            },
            {
                "key": "stage-2",
                "title": "Voting & Search Workflows",
                "prompt": "Add voting and search filtering",
                "depends_on": ["stage-1"],
                "mode": "single",
                "browser_verify": True,
                "rationale": "Core interactive flows",
            },
            {
                "key": "stage-3",
                "title": "UI Polish Experiment",
                "prompt": "Polish UI layout and verify in browser",
                "depends_on": [2],  # 1-based integer index ref
                "mode": "experiment",
                "browser_verify": True,
                "rationale": "Competing UX polish",
            },
        ],
    )

    pid = plan["plan_id"]
    assert PLAN_ID_RE.match(pid)
    assert plan["status"] == "active"
    assert plan["version"] == 1
    assert len(plan["tasks"]) == 3
    assert len(plan["revisions"]) == 1
    assert plan["revisions"][0]["version"] == 1
    assert plan["revisions"][0]["actor"] == "planner"

    t1, t2, t3 = plan["tasks"]
    assert t1["order"] == 1
    assert t2["order"] == 2
    assert t3["order"] == 3
    assert t1["depends_on"] == []
    assert t2["depends_on"] == [t1["task_id"]]
    assert t3["depends_on"] == [t2["task_id"]]
    assert t1["stage"] == "planned"
    assert t3["mode"] == "experiment"

    # Verify Redis hashes and revisions list
    assert client.hget(PLANS_REDIS_KEY, pid) is not None
    assert client.hget(THREAD_PLANS_REDIS_KEY, "99887766") == pid
    assert client.llen(f"{PLAN_REVISIONS_PREFIX}{pid}") == 1

    for t in (t1, t2, t3):
        tid = t["task_id"]
        assert client.hget(TASK_PLANS_REDIS_KEY, tid) == pid
        assert client.hget("discord:task_titles", tid) == t["title"]
        assert client.hget("discord:task_projects", tid) == "cafe-finder"
        assert client.hget("discord:threads", tid) == "99887766"
        meta = client.hgetall(f"discord:task_meta:{tid}")
        assert meta["plan_id"] == pid
        assert meta["stage"] == "planned"
        assert meta["project"] == "cafe-finder"
        assert meta["repo_root"] == str(repo)
        assert meta["original_prompt"] == t["prompt"]
        assert json.loads(meta["depends_on"]) == t["depends_on"]
        assert meta["mode"] == t["mode"]

    assert client.hget(f"discord:task_meta:{t1['task_id']}", "pending_browser_verify") == "0"
    assert client.hget(f"discord:task_meta:{t2['task_id']}", "pending_browser_verify") == "1"

    # Verify lookups
    assert mgr.get_plan(pid)["plan_id"] == pid
    assert mgr.find_plan_for_task(t2["task_id"])["plan_id"] == pid
    assert mgr.find_plan_for_thread("99887766")["plan_id"] == pid
    assert mgr.find_plan_for_task("nonexistent-1234") is None

    # Verify SSE event published
    msg = pubsub.get_message(timeout=1.0)
    assert msg is not None and msg["type"] == "message"
    evt = json.loads(msg["data"])
    assert evt["type"] == "plan_created"
    assert evt["plan_id"] == pid
    pubsub.close()


def test_list_plans_filtering_and_bind_thread(redis_url: str, tmp_path: Path) -> None:
    mgr = PlanManager(redis_url)
    client = sync_redis.Redis.from_url(redis_url, decode_responses=True)

    p1 = mgr.create_plan(
        goal="First alpha initiative",
        project="proj-alpha",
        repo_root=str(tmp_path),
        tasks=[{"title": "Stage 1", "prompt": "Build alpha"}],
    )
    p2 = mgr.create_plan(
        goal="Second beta initiative",
        project="proj-beta",
        repo_root=str(tmp_path),
        tasks=[{"title": "Stage 1", "prompt": "Build beta"}],
    )

    all_plans = mgr.list_plans()
    ids = [p["plan_id"] for p in all_plans]
    assert ids.index(p2["plan_id"]) < ids.index(p1["plan_id"])
    assert all("revisions" in p for p in all_plans)

    alpha_only = mgr.list_plans(project="proj-alpha")
    assert [p["plan_id"] for p in alpha_only] == [p1["plan_id"]]

    bound = mgr.bind_thread(p1["plan_id"], "thread-777")
    assert bound is not None
    assert bound["thread_id"] == "thread-777"
    assert mgr.find_plan_for_thread("thread-777")["plan_id"] == p1["plan_id"]
    assert client.hget("discord:threads", p1["tasks"][0]["task_id"]) == "thread-777"


def test_sync_task_stage_next_ready_and_auto_advance(redis_url: str, tmp_path: Path) -> None:
    mgr = PlanManager(redis_url)
    client = sync_redis.Redis.from_url(redis_url, decode_responses=True)

    plan = mgr.create_plan(
        goal="Two stage build",
        project="two-stage",
        repo_root=str(tmp_path),
        tasks=[
            {"key": "stage-1", "title": "Foundation", "prompt": "Core API"},
            {"key": "stage-2", "title": "Frontend", "prompt": "Web UI", "depends_on": ["stage-1"]},
        ],
    )
    pid = plan["plan_id"]
    t1, t2 = plan["tasks"]

    # Initially only t1 is ready
    assert [t["task_id"] for t in mgr.next_ready_tasks(pid)] == [t1["task_id"]]

    # While t1 is in_progress, nothing is ready
    mgr.sync_task_stage(t1["task_id"], "in_progress")
    assert mgr.next_ready_tasks(pid) == []

    # Pause / resume auto_advance
    paused = mgr.set_auto_advance(pid, False)
    assert paused["status"] == "paused"
    assert paused["auto_advance"] is False
    resumed = mgr.set_auto_advance(pid, True)
    assert resumed["status"] == "active"

    # Mark t1 done with PR URL -> t2 becomes ready
    updated = mgr.sync_task_stage(
        t1["task_id"],
        "done",
        pr_url="https://github.com/org/repo/pull/101",
    )
    assert updated["status"] == "active"
    assert updated["tasks"][0]["pr_url"] == "https://github.com/org/repo/pull/101"
    assert client.hget(f"discord:task_meta:{t1['task_id']}", "pr_url") == "https://github.com/org/repo/pull/101"
    assert [t["task_id"] for t in mgr.next_ready_tasks(pid)] == [t2["task_id"]]

    # Mark t2 done -> plan becomes completed
    completed = mgr.sync_task_stage(t2["task_id"], "done")
    assert completed["status"] == "completed"
    assert mgr.next_ready_tasks(pid) == []


def test_apply_mutations_add_update_abandon_and_dependency_rewiring(
    redis_url: str,
    tmp_path: Path,
) -> None:
    mgr = PlanManager(redis_url)
    client = sync_redis.Redis.from_url(redis_url, decode_responses=True)

    plan = mgr.create_plan(
        goal="Cafe app with voting and polish",
        project="cafe-app",
        repo_root=str(tmp_path),
        thread_id="thread-555",
        tasks=[
            {"key": "stage-1", "title": "Core API", "prompt": "Build API"},
            {"key": "stage-2", "title": "Voting System", "prompt": "Add voting", "depends_on": ["stage-1"]},
            {"key": "stage-3", "title": "UI Polish", "prompt": "Polish UI", "depends_on": ["stage-2"]},
        ],
    )
    pid = plan["plan_id"]
    t1, t2, t3 = plan["tasks"]

    # Mark stage-1 done so we can verify both guardrails and rewiring
    mgr.sync_task_stage(t1["task_id"], "done")

    # 1. Try updating done task (should be refused cleanly) + update planned task + abandon middle stage + add task
    updated_plan, applied = mgr.apply_mutations(
        pid,
        [
            {
                "op": "update_task",
                "task_id": t1["task_id"],
                "title": "Should Not Change",
            },
            {
                "op": "abandon_task",
                "task_id": t2["task_id"],
                "reason": "User dropped voting from V1",
            },
            {
                "op": "update_task",
                "task_id": t3["task_id"],
                "title": "Responsive UI Polish",
                "mode": "experiment",
                "browser_verify": True,
            },
            {
                "op": "add_task",
                "title": "CSV Export",
                "prompt": "Add CSV export endpoint and button",
                "depends_on": [t3["task_id"]],
                "mode": "single",
                "browser_verify": False,
                "rationale": "Requested by user",
                "after_task_id": t3["task_id"],
            },
        ],
        actor="user-42",
        reason="Drop voting and add CSV export",
    )

    assert updated_plan["version"] == 2
    assert len(updated_plan["revisions"]) == 2
    assert updated_plan["revisions"][-1]["actor"] == "user-42"
    assert updated_plan["revisions"][-1]["reason"] == "Drop voting and add CSV export"

    # Done task mutation was refused cleanly
    assert applied[0]["op"] == "update_task"
    assert applied[0]["skipped"] is True
    assert updated_plan["tasks"][0]["title"] == "Core API"

    # Middle task (t2) was abandoned and downstream t3 was rewired from [t2] -> [t1]!
    tasks_by_id = {t["task_id"]: t for t in updated_plan["tasks"]}
    assert tasks_by_id[t2["task_id"]]["stage"] == "abandoned"
    assert tasks_by_id[t2["task_id"]]["abandoned_reason"] == "User dropped voting from V1"
    assert client.hget(f"discord:task_meta:{t2['task_id']}", "stage") == "abandoned"
    assert client.hget(f"discord:task_meta:{t2['task_id']}", "abandoned_reason") == "User dropped voting from V1"

    assert tasks_by_id[t3["task_id"]]["depends_on"] == [t1["task_id"]]
    assert json.loads(client.hget(f"discord:task_meta:{t3['task_id']}", "depends_on")) == [t1["task_id"]]
    assert tasks_by_id[t3["task_id"]]["title"] == "Responsive UI Polish"
    assert tasks_by_id[t3["task_id"]]["mode"] == "experiment"
    assert client.hget("discord:task_titles", t3["task_id"]) == "Responsive UI Polish"

    # Because t1 is done and t3 was rewired to depend on t1, t3 is IMMEDIATELY ready (no deadlock!)
    ready_ids = [t["task_id"] for t in mgr.next_ready_tasks(pid)]
    assert ready_ids == [t3["task_id"]]

    # New task was added with Redis metadata and thread binding
    added_tid = applied[3]["task_id"]
    assert tasks_by_id[added_tid]["title"] == "CSV Export"
    assert tasks_by_id[added_tid]["depends_on"] == [t3["task_id"]]
    assert tasks_by_id[added_tid]["order"] == 4
    assert client.hget(TASK_PLANS_REDIS_KEY, added_tid) == pid
    assert client.hget("discord:task_titles", added_tid) == "CSV Export"
    assert client.hget("discord:threads", added_tid) == "thread-555"

    # 2. Abandon remaining planned tasks -> plan becomes completed (since t1 is done and all others abandoned)
    final_plan, rem_applied = mgr.apply_mutations(
        pid,
        [{"op": "abandon_remaining", "reason": "Ship V1 now"}],
        actor="user-42",
        reason="Ship early",
    )
    assert set(rem_applied[0]["abandoned_task_ids"]) == {t3["task_id"], added_tid}
    assert final_plan["status"] == "completed"
    assert mgr.next_ready_tasks(pid) == []


def test_abandon_root_task_unblocks_child_and_all_abandoned_marks_plan_abandoned(
    redis_url: str,
    tmp_path: Path,
) -> None:
    mgr = PlanManager(redis_url)
    plan = mgr.create_plan(
        goal="Root abandon test",
        project="demo",
        repo_root=str(tmp_path),
        tasks=[
            {"key": "stage-1", "title": "Root Stage", "prompt": "Root"},
            {"key": "stage-2", "title": "Child Stage", "prompt": "Child", "depends_on": ["stage-1"]},
        ],
    )
    pid = plan["plan_id"]
    t1, t2 = plan["tasks"]

    p_after, _ = mgr.apply_mutations(
        pid,
        [{"op": "abandon_task", "task_id": t1["task_id"], "reason": "Not needed"}],
    )
    assert p_after["tasks"][1]["depends_on"] == []
    assert [t["task_id"] for t in mgr.next_ready_tasks(pid)] == [t2["task_id"]]

    p_all_abandoned, _ = mgr.apply_mutations(
        pid,
        [{"op": "abandon_remaining", "reason": "Cancelled"}],
    )
    assert p_all_abandoned["status"] == "abandoned"


def test_diamond_dependency_rewiring_cycle_breaking_and_in_progress_guard(
    redis_url: str,
    tmp_path: Path,
) -> None:
    mgr = PlanManager(redis_url)

    # Cycle in create_plan should be broken cleanly without deadlock
    cyclic = mgr.create_plan(
        goal="Cycle resilience",
        project="demo",
        repo_root=str(tmp_path),
        tasks=[
            {"key": "stage-1", "title": "First", "prompt": "One", "depends_on": ["stage-2"]},
            {"key": "stage-2", "title": "Second", "prompt": "Two", "depends_on": ["stage-1"]},
        ],
    )
    assert len(mgr.next_ready_tasks(cyclic["plan_id"])) >= 1

    # Diamond graph: A -> B, A -> C, B -> C; abandoning B leaves C depending on [A] (deduped)
    diamond = mgr.create_plan(
        goal="Diamond dependency graph",
        project="demo",
        repo_root=str(tmp_path),
        tasks=[
            {"key": "stage-1", "title": "Stage A", "prompt": "A"},
            {"key": "stage-2", "title": "Stage B", "prompt": "B", "depends_on": ["stage-1"]},
            {"key": "stage-3", "title": "Stage C", "prompt": "C", "depends_on": ["stage-1", "stage-2"]},
        ],
    )
    pid = diamond["plan_id"]
    ta, tb, tc = diamond["tasks"]

    # Put A in_progress and verify update_task refuses mutating in_progress task
    mgr.sync_task_stage(ta["task_id"], "in_progress")
    updated, applied = mgr.apply_mutations(
        pid,
        [
            {"op": "update_task", "task_id": ta["task_id"], "title": "Mutated A"},
            {"op": "abandon_task", "task_id": tb["task_id"], "reason": "Skip B"},
        ],
    )
    assert applied[0]["skipped"] is True
    assert updated["tasks"][0]["title"] == "Stage A"
    assert updated["tasks"][2]["depends_on"] == [ta["task_id"]]

    # Heuristic replan handles update and abandon_remaining clauses
    upd = replan_remaining_tasks(
        updated,
        user_feedback="update stage 3 to include keyboard shortcuts",
        use_llm=False,
    )
    assert len(upd["mutations"]) == 1
    assert upd["mutations"][0]["op"] == "update_task"
    assert upd["mutations"][0]["task_id"] == tc["task_id"]

    drop_all = replan_remaining_tasks(
        updated,
        user_feedback="abandon remaining stages",
        use_llm=False,
    )
    assert drop_all["mutations"] == [{"op": "abandon_remaining", "reason": "abandon remaining stages"}]


def test_should_decompose_goal_heuristics(tmp_path: Path) -> None:
    existing = _make_existing_repo(tmp_path)
    greenfield = _make_greenfield_repo(tmp_path)

    # Explicit always decomposes
    assert should_decompose_goal("fix typo", existing, explicit_plan=True) is True

    # Narrow single-step edits stay single-task
    assert should_decompose_goal("fix login redirect bug", existing) is False
    assert should_decompose_goal("rename user_id to account_id", existing) is False
    assert should_decompose_goal("bump pytest version", existing) is False
    assert should_decompose_goal("update color of submit button", existing) is False
    assert should_decompose_goal("add health endpoint", existing) is False

    # Greenfield repos decompose
    assert should_decompose_goal("Build a cafe finder web app", greenfield) is True

    # Existing repo with multi-part feature decomposes
    assert (
        should_decompose_goal(
            "Build a backend voting API with SQLite persistence and an interactive frontend leaderboard UI with search",
            existing,
        )
        is True
    )


def test_decompose_goal_to_plan_heuristic_and_llm(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    greenfield = _make_greenfield_repo(tmp_path)
    existing = _make_existing_repo(tmp_path)

    # Heuristic on greenfield -> 3 dependency-linked stages
    heur = decompose_goal_to_plan(
        "Build a neighborhood cafe finder with voting and map view",
        greenfield,
        clarify_answers="Use SQLite and FastAPI.",
        project="cafe-finder",
        use_llm=False,
    )
    assert heur["mode"] == "heuristic"
    assert heur["should_decompose"] is True
    assert len(heur["tasks"]) == 3
    assert heur["tasks"][0]["depends_on"] == []
    assert heur["tasks"][1]["depends_on"] == ["stage-1"]
    assert heur["tasks"][2]["depends_on"] == ["stage-2"]
    assert "Use SQLite and FastAPI." in heur["tasks"][0]["prompt"]

    # Heuristic on narrow fix -> 1 stage, should_decompose=False
    narrow = decompose_goal_to_plan(
        "fix typo in header title",
        existing,
        use_llm=False,
    )
    assert narrow["mode"] == "heuristic"
    assert narrow["should_decompose"] is False
    assert len(narrow["tasks"]) == 1

    # LLM path with mocked agy subprocess
    captured_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **kwargs: Any) -> MagicMock:
        captured_cmds.append(list(cmd))
        payload = {
            "should_decompose": True,
            "plan_title": "Cafe Finder Initiative",
            "rationale": "Clean backend -> workflows -> UX split",
            "tasks": [
                {
                    "key": "stage-1",
                    "title": "Database & API",
                    "prompt": "Implement SQLite models and REST endpoints",
                    "depends_on": [],
                    "mode": "single",
                    "browser_verify": False,
                    "rationale": "Foundation",
                },
                {
                    "key": "stage-2",
                    "title": "Interactive Map & Voting",
                    "prompt": "Build voting and map search flows",
                    "depends_on": ["stage-1"],
                    "mode": "single",
                    "browser_verify": True,
                    "rationale": "Core UX",
                },
                {
                    "key": "stage-3",
                    "title": "Competing UX Polish",
                    "prompt": "Polish visual design",
                    "depends_on": ["stage-2"],
                    "mode": "experiment",
                    "browser_verify": True,
                    "rationale": "UX refinement",
                },
                {
                    "key": "stage-4",
                    "title": "Extra Stage",
                    "prompt": "Should be capped by max_tasks=3",
                    "depends_on": ["stage-3"],
                    "mode": "single",
                    "browser_verify": False,
                    "rationale": "Extra",
                },
            ],
        }
        proc = MagicMock()
        proc.returncode = 0
        proc.stdout = json.dumps({"result": json.dumps(payload)})
        return proc

    monkeypatch.setattr("orchestrator.planner.resolve_agy_bin", lambda: "/usr/local/bin/agy")
    monkeypatch.setattr("orchestrator.planner.subprocess.run", _fake_run)

    llm_res = decompose_goal_to_plan(
        "Build a cafe finder with voting and map view",
        greenfield,
        max_tasks=3,
        use_llm=True,
    )
    assert llm_res["mode"] == "llm"
    assert llm_res["should_decompose"] is True
    assert len(llm_res["tasks"]) == 3
    assert llm_res["tasks"][2]["mode"] == "experiment"
    assert captured_cmds
    assert "--dangerously-skip-permissions" not in captured_cmds[0]
    assert "--effort" in captured_cmds[0]
    assert "low" in captured_cmds[0]

    # Timeout falls back cleanly to heuristic
    def _timeout_run(cmd: list[str], **kwargs: Any) -> MagicMock:
        raise subprocess.TimeoutExpired(cmd=cmd, timeout=1.0)

    monkeypatch.setattr("orchestrator.planner.subprocess.run", _timeout_run)
    fb = decompose_goal_to_plan(
        "Build a cafe finder with voting",
        greenfield,
        use_llm=True,
    )
    assert fb["mode"] == "heuristic"
    assert len(fb["tasks"]) == 3


def test_replan_remaining_tasks_heuristic_and_llm(
    redis_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mgr = PlanManager(redis_url)
    plan = mgr.create_plan(
        goal="Build cafe directory with voting and UI polish",
        project="cafe-dir",
        repo_root=str(tmp_path),
        tasks=[
            {"key": "stage-1", "title": "Core API", "prompt": "Build API"},
            {"key": "stage-2", "title": "Voting System", "prompt": "Implement voting and ranking", "depends_on": ["stage-1"]},
            {"key": "stage-3", "title": "UI Polish", "prompt": "Polish responsive UI", "depends_on": ["stage-2"]},
        ],
    )
    pid = plan["plan_id"]
    t1, t2, t3 = plan["tasks"]
    plan = mgr.sync_task_stage(t1["task_id"], "done")

    # 1. Completed summary with no feedback -> clean no-op
    noop = replan_remaining_tasks(
        plan,
        trigger_reason="stage_completed",
        completed_task_summary="Core API merged cleanly.",
        use_llm=False,
    )
    assert noop["mode"] == "heuristic"
    assert noop["mutations"] == []

    # 2. User feedback: "drop voting and add CSV export"
    heur = replan_remaining_tasks(
        plan,
        user_feedback="drop voting and add CSV export",
        use_llm=False,
    )
    assert heur["mode"] == "heuristic"
    ops = [m["op"] for m in heur["mutations"]]
    assert ops == ["abandon_task", "add_task"]
    assert heur["mutations"][0]["task_id"] == t2["task_id"]
    assert "CSV export" in heur["mutations"][1]["title"]

    # Apply the heuristic mutations directly to PlanManager and verify rewiring!
    mutated_plan, _ = mgr.apply_mutations(pid, heur["mutations"], actor="user", reason=heur["summary"])
    ready_ids = [t["task_id"] for t in mgr.next_ready_tasks(pid)]
    assert ready_ids == [t3["task_id"]]

    # 3. LLM path with mocked agy subprocess
    def _fake_replan_run(cmd: list[str], **kwargs: Any) -> MagicMock:
        proc = MagicMock()
        proc.returncode = 0
        proc.stdout = json.dumps(
            {
                "summary": "Split UI polish to focus on accessibility.",
                "mutations": [
                    {
                        "op": "update_task",
                        "task_id": t3["task_id"],
                        "prompt": "Polish UI with WCAG AA contrast and keyboard nav.",
                        "rationale": "Accessibility priority",
                    }
                ],
            }
        )
        return proc

    monkeypatch.setattr("orchestrator.planner.resolve_agy_bin", lambda: "/usr/local/bin/agy")
    monkeypatch.setattr("orchestrator.planner.subprocess.run", _fake_replan_run)
    llm_replan = replan_remaining_tasks(
        mutated_plan,
        user_feedback="prioritize accessibility in UI polish",
        repo_files=["src/app.py", "src/ui.html"],
        use_llm=True,
    )
    assert llm_replan["mode"] == "llm"
    assert len(llm_replan["mutations"]) == 1
    assert llm_replan["mutations"][0]["op"] == "update_task"
    assert llm_replan["mutations"][0]["task_id"] == t3["task_id"]


def test_format_plan_card_markdown(redis_url: str, tmp_path: Path) -> None:
    mgr = PlanManager(redis_url)
    plan = mgr.create_plan(
        goal="Build cafe finder",
        project="cafe-finder",
        repo_root=str(tmp_path),
        tasks=[
            {"key": "stage-1", "title": "Core API", "prompt": "API"},
            {"key": "stage-2", "title": "Voting", "prompt": "Voting", "depends_on": ["stage-1"]},
            {"key": "stage-3", "title": "UI Polish", "prompt": "UI", "depends_on": ["stage-2"], "mode": "experiment"},
            {"key": "stage-4", "title": "Deploy Check", "prompt": "Deploy", "depends_on": ["stage-3"]},
        ],
    )
    pid = plan["plan_id"]
    t1, t2, t3, t4 = plan["tasks"]
    mgr.sync_task_stage(t1["task_id"], "done", pr_url="https://github.com/org/repo/pull/7")
    updated, _ = mgr.apply_mutations(
        pid,
        [{"op": "abandon_task", "task_id": t2["task_id"], "reason": "Skipped voting"}],
        actor="user-1",
        reason="Drop voting stage",
    )
    updated = mgr.sync_task_stage(t3["task_id"], "in_review")
    updated = mgr.sync_task_stage(t4["task_id"], "waiting_for_input")

    card = format_plan_card_markdown(updated)
    # plan_id is shown in the embed footer, not duplicated in card body
    assert pid not in card
    assert "1/3 done" in card
    assert "1 abandoned" in card
    assert "✅" in card
    assert "🚫" in card
    assert "👀" in card
    assert "Done" in card
    assert "Abandoned" in card
    assert "In Review" in card
    assert "Waiting for Input" in card
    assert "in_review" not in card
    assert "waiting_for_input" not in card
    assert "Skipped voting" in card
    assert "https://github.com/org/repo/pull/7" in card
    assert "Drop voting stage" in card

    # Also verify pending -> Starting, in_progress -> In Progress, killed -> Killed
    plan2 = mgr.create_plan(
        goal="Status labels",
        project="demo",
        repo_root=str(tmp_path),
        tasks=[
            {"title": "T1", "prompt": "p1", "stage": "pending"},
            {"title": "T2", "prompt": "p2", "stage": "in_progress"},
            {"title": "T3", "prompt": "p3", "stage": "killed"},
            {"title": "T4", "prompt": "p4", "stage": "planned"},
        ],
    )
    card2 = format_plan_card_markdown(plan2)
    assert "Starting" in card2
    assert "In Progress" in card2
    assert "Killed" in card2
    assert "Planned" in card2


def test_unmet_dependencies_killed_upstream_and_atomic_claim_for_dispatch(
    redis_url: str,
    tmp_path: Path,
) -> None:
    mgr = PlanManager(redis_url)
    client = sync_redis.Redis.from_url(redis_url, decode_responses=True)

    plan = mgr.create_plan(
        goal="Guarded multi-stage build",
        project="guarded",
        repo_root=str(tmp_path),
        tasks=[
            {"key": "stage-1", "title": "Core API", "prompt": "Build API"},
            {"key": "stage-2", "title": "Frontend UI", "prompt": "Build UI", "depends_on": ["stage-1"]},
            {"key": "stage-3", "title": "E2E Tests", "prompt": "Run E2E", "depends_on": ["stage-2"]},
        ],
    )
    pid = plan["plan_id"]
    t1, t2, t3 = plan["tasks"]

    # 1. Stage 2 has unmet dep Stage 1 (planned)
    unmet2 = mgr.unmet_dependencies(pid, t2["task_id"])
    assert unmet2 == [
        {"task_id": t1["task_id"], "title": "Core API", "order": 1, "stage": "planned"}
    ]

    # Claiming Stage 2 without force is blocked
    p_res, task_res, err = mgr.claim_task_for_dispatch(pid, t2["task_id"])
    assert p_res is not None
    assert task_res is not None and task_res["stage"] == "planned"
    assert err is not None and "Blocked by unmet dependencies" in err
    assert "Core API" in err

    # Missing task returns clear error
    p_missing, t_missing, err_missing = mgr.claim_task_for_dispatch(pid, "no-such-task-9999")
    assert p_missing is not None
    assert t_missing is None
    assert err_missing == "Task not found in plan"

    # 2. Atomic claim of Stage 1 succeeds once and rejects concurrent/subsequent double-claim!
    barrier = threading.Barrier(4)
    results: list[tuple[dict[str, Any] | None, dict[str, Any] | None, str | None]] = []
    lock = threading.Lock()

    def _worker_claim() -> None:
        barrier.wait()
        res = mgr.claim_task_for_dispatch(pid, t1["task_id"])
        with lock:
            results.append(res)

    threads = [threading.Thread(target=_worker_claim) for _ in range(4)]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=10)

    winners = [r for r in results if r[2] is None]
    losers = [r for r in results if r[2] is not None]
    assert len(winners) == 1
    assert len(losers) == 3
    assert winners[0][1] is not None and winners[0][1]["stage"] == "pending"
    assert client.hget(f"discord:task_meta:{t1['task_id']}", "stage") == "pending"
    for loser in losers:
        assert "not 'planned'" in str(loser[2])

    # 3. Killed upstream dep stays distinct from done/abandoned and still blocks Stage 2
    killed_plan = mgr.sync_task_stage(t1["task_id"], "killed")
    assert killed_plan is not None
    assert killed_plan["tasks"][0]["stage"] == "killed"
    assert killed_plan["status"] == "active"
    assert mgr.next_ready_tasks(pid) == []
    unmet_killed = mgr.unmet_dependencies(pid, t2["task_id"])
    assert unmet_killed == [
        {"task_id": t1["task_id"], "title": "Core API", "order": 1, "stage": "killed"}
    ]
    _, _, err_killed = mgr.claim_task_for_dispatch(pid, t2["task_id"])
    assert err_killed is not None and "killed" in err_killed

    # 4. force=True bypasses unmet dependency block and flips Stage 2 to pending
    forced_plan, forced_task, err_force = mgr.claim_task_for_dispatch(pid, t2["task_id"], force=True)
    assert err_force is None
    assert forced_plan is not None
    assert forced_task is not None and forced_task["stage"] == "pending"
    assert client.hget(f"discord:task_meta:{t2['task_id']}", "stage") == "pending"

    # Second claim on Stage 2 (even with force=True) is rejected because stage is now pending
    _, _, err_double = mgr.claim_task_for_dispatch(pid, t2["task_id"], force=True)
    assert err_double is not None and "already 'pending'" in err_double


def test_reorder_tasks_bounds_and_all_skipped_no_version_bump(
    redis_url: str,
    tmp_path: Path,
) -> None:
    mgr = PlanManager(redis_url)
    client = sync_redis.Redis.from_url(redis_url, decode_responses=True)

    plan = mgr.create_plan(
        goal="Reorder and bounds test",
        project="bounds-demo",
        repo_root=str(tmp_path),
        tasks=[
            {"key": "stage-1", "title": "Stage One", "prompt": "One"},
            {"key": "stage-2", "title": "Stage Two", "prompt": "Two"},
            {"key": "stage-3", "title": "Stage Three", "prompt": "Three"},
        ],
    )
    pid = plan["plan_id"]
    t1, t2, t3 = plan["tasks"]
    mgr.sync_task_stage(t1["task_id"], "done")

    # 1. All-skipped mutations do NOT bump version and do NOT append a bogus revision
    same_plan, applied_empty = mgr.apply_mutations(
        pid,
        [
            {"op": "update_task", "task_id": t1["task_id"], "title": "Cannot edit done"},
            {"op": "abandon_task", "task_id": t1["task_id"], "reason": "Cannot abandon done"},
            {"op": "unknown_op"},
        ],
        actor="user-1",
        reason="Should be ignored",
    )
    assert applied_empty == []
    assert same_plan["version"] == 1
    assert len(same_plan["revisions"]) == 1
    assert client.llen(f"{PLAN_REVISIONS_PREFIX}{pid}") == 1

    # Empty mutations list also does not bump version
    same_plan2, applied_none = mgr.apply_mutations(pid, [], actor="user-1", reason="Empty")
    assert applied_none == []
    assert same_plan2["version"] == 1
    assert client.llen(f"{PLAN_REVISIONS_PREFIX}{pid}") == 1

    # 2. reorder_tasks reorders tasks cleanly, preserves unlisted tasks, updates order 1..N, and stores mode/fallback_reason
    reordered_plan, reorder_applied = mgr.apply_mutations(
        pid,
        [{"op": "reorder_tasks", "order": [t3["task_id"], t1["task_id"]]}],
        actor="planner",
        reason="Prioritize Stage Three",
        mode="heuristic",
        fallback_reason="LLM timed out after 25.0s",
    )
    assert reordered_plan["version"] == 2
    assert len(reordered_plan["revisions"]) == 2
    assert reordered_plan["revisions"][-1]["mode"] == "heuristic"
    assert reordered_plan["revisions"][-1]["fallback_reason"] == "LLM timed out after 25.0s"
    assert [t["task_id"] for t in reordered_plan["tasks"]] == [t3["task_id"], t1["task_id"], t2["task_id"]]
    assert [t["order"] for t in reordered_plan["tasks"]] == [1, 2, 3]
    assert reorder_applied[0]["op"] == "reorder_tasks"
    assert reorder_applied[0]["skipped"] is False

    # Reordering to the exact same order is a no-op (no version bump)
    noop_reorder, noop_applied = mgr.apply_mutations(
        pid,
        [{"op": "reorder_tasks", "order": [t3["task_id"], t1["task_id"], t2["task_id"]]}],
        actor="planner",
        reason="Same order",
    )
    assert noop_applied == []
    assert noop_reorder["version"] == 2

    # 3. Bounds enforcement & unknown depends_on filtering
    long_title = "T" * (MAX_TITLE_LEN + 50)
    long_prompt = "P" * (MAX_PROMPT_LEN + 500)
    long_rationale = "R" * (MAX_TEXT_LEN + 300)
    bounded_plan, bounded_applied = mgr.apply_mutations(
        pid,
        [
            {
                "op": "add_task",
                "title": long_title,
                "prompt": long_prompt,
                "rationale": long_rationale,
                "depends_on": [t1["task_id"], "ghost-task-9999", "not-real"],
            }
        ],
        actor="user-1",
        reason="Check bounds",
    )
    added_tid = bounded_applied[0]["task_id"]
    added_task = next(t for t in bounded_plan["tasks"] if t["task_id"] == added_tid)
    assert len(added_task["title"]) == MAX_TITLE_LEN
    assert len(added_task["prompt"]) == MAX_PROMPT_LEN
    assert len(added_task["rationale"]) == MAX_TEXT_LEN
    # Unknown task IDs matching TASK_ID_RE are ignored cleanly
    assert added_task["depends_on"] == [t1["task_id"]]

    # Max 30 tasks cap
    bulk_adds = [{"op": "add_task", "title": f"Extra {i}", "prompt": f"Do {i}"} for i in range(MAX_PLAN_TASKS + 5)]
    capped_plan, capped_applied = mgr.apply_mutations(pid, bulk_adds, actor="user-1", reason="Bulk add")
    assert len(capped_plan["tasks"]) == MAX_PLAN_TASKS
    assert any(m.get("skipped") is True and "maximum task limit" in str(m.get("reason")) for m in capped_applied)

    # Max 20 depends_on cap
    all_tids = [t["task_id"] for t in capped_plan["tasks"]]
    target_tid = all_tids[-1]
    dep_plan, _ = mgr.apply_mutations(
        pid,
        [{"op": "update_task", "task_id": target_tid, "depends_on": all_tids[:-1]}],
        actor="user-1",
        reason="Many deps",
    )
    updated_target = next(t for t in dep_plan["tasks"] if t["task_id"] == target_tid)
    assert len(updated_target["depends_on"]) == MAX_DEPENDS_ON


def test_record_stage_handoff_and_replan_telemetry(
    redis_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mgr = PlanManager(redis_url)
    plan = mgr.create_plan(
        goal="Build cafe finder with voting and UI",
        project="cafe",
        repo_root=str(tmp_path),
        tasks=[
            {"key": "stage-1", "title": "Core API", "prompt": "Build API"},
            {"key": "stage-2", "title": "Voting", "prompt": "Build voting", "depends_on": ["stage-1"]},
            {"key": "stage-3", "title": "Polish", "prompt": "Polish UI", "depends_on": ["stage-2"]},
        ],
    )
    pid = plan["plan_id"]
    t1, t2, t3 = plan["tasks"]
    mgr.sync_task_stage(t1["task_id"], "done")

    # 1. Record structured handoff on Stage 1
    with_handoff = mgr.record_stage_handoff(
        pid,
        t1["task_id"],
        {
            "diff_stat": "src/api.py | 120 ++++\n3 files changed, 180 insertions(+)",
            "files_changed": ["src/api.py", "src/db.py", "tests/test_api.py"],
            "summary": "Implemented SQLite schema and /api/cafes CRUD endpoints.",
            "preview_url": "http://127.0.0.1:4123",
            "test_summary": "12 passed in 0.4s",
        },
    )
    assert with_handoff is not None
    stored_ho = with_handoff["tasks"][0]["handoff"]
    assert stored_ho["files_changed"] == ["src/api.py", "src/db.py", "tests/test_api.py"]
    assert "SQLite schema" in stored_ho["summary"]
    assert stored_ho["preview_url"] == "http://127.0.0.1:4123"
    assert stored_ho["test_summary"] == "12 passed in 0.4s"

    # Re-fetch from Redis to verify persistence
    reloaded = mgr.get_plan(pid)
    assert reloaded is not None
    assert reloaded["tasks"][0]["handoff"]["files_changed"] == ["src/api.py", "src/db.py", "tests/test_api.py"]

    # 2. Verify replan_remaining_tasks passes handoff into LLM prompt and accepts reorder_tasks
    captured_prompts: list[str] = []

    def _fake_replan_with_reorder(cmd: list[str], **kwargs: Any) -> MagicMock:
        captured_prompts.append(" ".join(cmd))
        proc = MagicMock()
        proc.returncode = 0
        proc.stdout = json.dumps(
            {
                "summary": "Reorder remaining stages based on API handoff.",
                "mutations": [
                    {"op": "reorder_tasks", "order": [t1["task_id"], t3["task_id"], t2["task_id"]]}
                ],
            }
        )
        return proc

    monkeypatch.setattr("orchestrator.planner.resolve_agy_bin", lambda: "/usr/local/bin/agy")
    monkeypatch.setattr("orchestrator.planner.subprocess.run", _fake_replan_with_reorder)

    replan_res = replan_remaining_tasks(
        reloaded,
        trigger_reason="stage_completed",
        completed_task_summary="Stage 1 done",
        use_llm=True,
    )
    assert replan_res["mode"] == "llm"
    assert replan_res["fallback_reason"] == ""
    assert replan_res["mutations"] == [
        {"op": "reorder_tasks", "order": [t1["task_id"], t3["task_id"], t2["task_id"]]}
    ]
    assert captured_prompts
    assert "src/api.py" in captured_prompts[0]
    assert "180 insertions" in captured_prompts[0]
    assert "SQLite schema" in captured_prompts[0]

    # 3. Verify fallback_reason is populated on timeout in both decompose and replan
    def _timeout_run(cmd: list[str], **kwargs: Any) -> MagicMock:
        raise subprocess.TimeoutExpired(cmd=cmd, timeout=1.0)

    monkeypatch.setattr("orchestrator.planner.subprocess.run", _timeout_run)
    fb_replan = replan_remaining_tasks(reloaded, user_feedback="add dark mode", use_llm=True, timeout_sec=3.0)
    assert fb_replan["mode"] == "heuristic"
    assert "timed out" in fb_replan["fallback_reason"].lower()

    fb_decomp = decompose_goal_to_plan("Build a cafe finder with voting", tmp_path, use_llm=True, timeout_sec=4.0)
    assert fb_decomp["mode"] == "heuristic"
    assert "timed out" in fb_decomp["fallback_reason"].lower()
