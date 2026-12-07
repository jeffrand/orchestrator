"""Regression tests for /approve outbound messaging, PR state handling, and verdict non-regressions."""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from typing import Any

import httpx
import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.coordinator import HostCoordinator
from orchestrator.discord_bridge import DiscordGatewayClient, DiscordRestClient
from orchestrator.ic1 import EventActor, EventPayload, RedisEventBus, TaskEventEnvelope
from orchestrator.projects import ProjectConfig, ProjectRegistry
from orchestrator.worktree import WorktreeManager


def _make_mock_transport(posted_bodies: list[dict[str, Any]]) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/messages"):
            try:
                posted_bodies.append(json.loads(request.content.decode("utf-8")))
            except json.JSONDecodeError:
                posted_bodies.append({"raw": request.content.decode("utf-8", errors="ignore")})
        return httpx.Response(
            200,
            json={"id": f"msg_{len(posted_bodies) + 1}"},
            headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"},
        )

    return httpx.MockTransport(handler)


@pytest.mark.asyncio
async def test_approve_pushed_and_merged_posts_approval_summary_not_review_prompt(
    redis_url: str,
    temp_git_repo: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "run-demo-server-161d"
    wt_mgr = WorktreeManager(temp_git_repo)
    handle = wt_mgr.create_worktree(tid, "track-main")
    (handle.path / "demo.txt").write_text("ok\n", encoding="utf-8")

    gh_calls: list[list[str]] = []

    def fake_commit_and_push(self: WorktreeManager, _tid: str, _track: str, _msg: str) -> tuple[str, bool]:
        return ("abc1234", True)

    def fake_subprocess_run(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        gh_calls.append(cmd)
        if cmd[1:3] == ["pr", "view"]:
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps({"url": "https://github.com/org/repo/pull/42", "isDraft": True, "state": "OPEN"}),
                stderr="",
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(WorktreeManager, "commit_and_push", fake_commit_and_push)
    monkeypatch.setattr("orchestrator.coordinator.shutil.which", lambda name: "/usr/bin/gh" if name == "gh" else None)
    monkeypatch.setattr("orchestrator.coordinator.subprocess.run", fake_subprocess_run)

    posted_bodies: list[dict[str, Any]] = []
    reg = ProjectRegistry(tmp_path / "projects.json")
    reg.register(ProjectConfig(name="demo", channel_id="chan_demo", repo_root=str(temp_git_repo), channel_type="text"))
    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url, discord_bot_token="fake", discord_application_id="app_1")
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    rest = DiscordRestClient("fake", "app_1", temp_git_repo, transport=_make_mock_transport(posted_bodies))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=reg, on_inbound=coord.handle_inbound_event)
    gw.tracked_threads["thread_demo"] = tid
    gw.task_threads[tid] = "thread_demo"
    gw.task_owners[tid] = "632029623408001025"
    gw.task_projects[tid] = "demo"

    try:
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_approve_1",
                "token": "tok_approve_1",
                "channel_id": "thread_demo",
                "member": {"user": {"id": "632029623408001025"}},
                "data": {"name": "approve", "options": []},
            },
        )
        assert env is not None
        await asyncio.sleep(0.25)

        posted = await gw.pump_outbound_once(tid)
        assert posted == 1
        assert any(c[1:3] == ["pr", "ready"] for c in gh_calls)
        assert any(c[1:3] == ["pr", "merge"] for c in gh_calls)

        pings = [b for b in posted_bodies if "<@632029623408001025>" in str(b.get("content", ""))]
        assert len(pings) == 1
        ping_text = str(pings[0]["content"])
        assert "Approved `run-demo-server-161d`" in ping_text
        assert "abc1234" in ping_text
        assert "PR merged: https://github.com/org/repo/pull/42" in ping_text
        assert "ready for review" not in ping_text.lower()
        assert "(/approve)" not in ping_text
        assert (pings[0].get("allowed_mentions") or {}).get("users") == ["632029623408001025"]

        embeds_json = json.dumps([b.get("embeds") for b in posted_bodies if b.get("embeds")])
        assert "Done" in embeds_json
        assert "https://github.com/org/repo/pull/42" in embeds_json
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_approve_unpushed_posts_reintegrating_summary_not_review_prompt(
    redis_url: str,
    temp_git_repo: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "approve-local-9999"
    wt_mgr = WorktreeManager(temp_git_repo)
    wt_mgr.create_worktree(tid, "track-main")

    monkeypatch.setattr(WorktreeManager, "commit_and_push", lambda self, _t, _tr, _m: ("def5678", False))

    posted_bodies: list[dict[str, Any]] = []
    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url, discord_bot_token="fake", discord_application_id="app_1")
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    rest = DiscordRestClient("fake", "app_1", temp_git_repo, transport=_make_mock_transport(posted_bodies))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=ProjectRegistry(tmp_path / "projects.json"))
    gw.tracked_threads["thread_local"] = tid
    gw.task_threads[tid] = "thread_local"
    gw.task_owners[tid] = "owner_2"

    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="owner_2"),
                payload=EventPayload(summary="approve", command="approve", repo_root=str(temp_git_repo)),
            )
        )
        posted = await gw.pump_outbound_once(tid)
        assert posted == 1

        pings = [b for b in posted_bodies if "<@owner_2>" in str(b.get("content", ""))]
        assert len(pings) == 1
        ping_text = str(pings[0]["content"])
        assert "Approved `approve-local-9999`" in ping_text
        assert "def5678" in ping_text
        assert "pushed=`False`" in ping_text
        assert "ready for review" not in ping_text.lower()
        assert "(/approve)" not in ping_text
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_approve_when_pr_already_merged_skips_duplicate_merge(
    redis_url: str,
    temp_git_repo: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "already-merged-1234"
    wt_mgr = WorktreeManager(temp_git_repo)
    wt_mgr.create_worktree(tid, "track-main")

    gh_calls: list[list[str]] = []

    def fake_subprocess_run(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        gh_calls.append(cmd)
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout=json.dumps({"url": "https://github.com/org/repo/pull/77", "isDraft": False, "state": "MERGED"}),
            stderr="",
        )

    monkeypatch.setattr(WorktreeManager, "commit_and_push", lambda self, _t, _tr, _m: ("999aaaa", True))
    monkeypatch.setattr("orchestrator.coordinator.shutil.which", lambda name: "/usr/bin/gh" if name == "gh" else None)
    monkeypatch.setattr("orchestrator.coordinator.subprocess.run", fake_subprocess_run)

    posted_bodies: list[dict[str, Any]] = []
    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url, discord_bot_token="fake", discord_application_id="app_1")
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    rest = DiscordRestClient("fake", "app_1", temp_git_repo, transport=_make_mock_transport(posted_bodies))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=ProjectRegistry(tmp_path / "projects.json"))
    gw.task_threads[tid] = "thread_merged"
    gw.task_owners[tid] = "owner_3"

    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="owner_3"),
                payload=EventPayload(summary="approve", command="approve", repo_root=str(temp_git_repo)),
            )
        )
        await gw.pump_outbound_once(tid)

        assert len(gh_calls) == 1
        assert gh_calls[0][1:3] == ["pr", "view"]
        pings = [b for b in posted_bodies if "<@owner_3>" in str(b.get("content", ""))]
        assert len(pings) == 1
        assert "PR already merged: https://github.com/org/repo/pull/77" in str(pings[0]["content"])
        assert "(/approve)" not in str(pings[0]["content"])
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_approve_missing_worktree_posts_blocked_attention(
    redis_url: str,
    temp_git_repo: Path,
    tmp_path: Path,
) -> None:
    tid = "missing-wt-1234"
    posted_bodies: list[dict[str, Any]] = []
    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url, discord_bot_token="fake", discord_application_id="app_1")
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    rest = DiscordRestClient("fake", "app_1", temp_git_repo, transport=_make_mock_transport(posted_bodies))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=ProjectRegistry(tmp_path / "projects.json"))
    gw.task_threads[tid] = "thread_missing"
    gw.task_owners[tid] = "owner_4"

    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="owner_4"),
                payload=EventPayload(summary="approve", command="approve", repo_root=str(temp_git_repo)),
            )
        )
        await gw.pump_outbound_once(tid)

        pings = [b for b in posted_bodies if "<@owner_4>" in str(b.get("content", ""))]
        assert len(pings) == 1
        assert "needs attention" in str(pings[0]["content"])
        assert "Approved" not in str(pings[0]["content"])
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_in_review_verdict_still_prompts_approve_while_done_verdict_with_artifacts_does_not(
    redis_url: str,
    tmp_path: Path,
) -> None:
    posted_bodies: list[dict[str, Any]] = []
    artifact = tmp_path / ".artifacts" / "reports" / "done.diff"
    artifact.parent.mkdir(parents=True)
    artifact.write_text("diff --git a/a b/a\n", encoding="utf-8")

    cfg = OrchestratorConfig(repo_root=tmp_path, redis_url=redis_url, discord_bot_token="fake", discord_application_id="app_1")
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=_make_mock_transport(posted_bodies))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=ProjectRegistry(tmp_path / "projects.json"))
    gw.task_threads["review-task-1111"] = "thread_rev"
    gw.task_owners["review-task-1111"] = "owner_5"
    gw.task_threads["done-art-2222"] = "thread_done_art"
    gw.task_owners["done-art-2222"] = "owner_5"

    try:
        # 1) Normal in_review verdict (no artifacts) must still prompt for /approve
        await bus.publish(
            bus.discord_outbound_stream("review-task-1111"),
            TaskEventEnvelope(
                task_id="review-task-1111",
                track="track-main",
                source="antigravity",
                kind="verdict",
                actor=EventActor(type="agent", id="coordinator:agy"),
                payload=EventPayload(summary="Implemented feature.", workflow_status="in_review"),
            ),
        )
        await gw.pump_outbound_once("review-task-1111")
        rev_pings = [b for b in posted_bodies if "<@owner_5>" in str(b.get("content", ""))]
        assert any("completed — ready for review (`/approve`)" in str(b.get("content", "")) for b in rev_pings)

        # 2) Done verdict with artifacts must not tell the user to run /approve again
        posted_bodies.clear()
        await bus.publish(
            bus.discord_outbound_stream("done-art-2222"),
            TaskEventEnvelope(
                task_id="done-art-2222",
                track="track-main",
                source="swarm",
                kind="verdict",
                actor=EventActor(type="agent", id="coordinator"),
                payload=EventPayload(
                    summary="Approved `done-art-2222` (commit `1112223`, pushed=`True`).",
                    workflow_status="done",
                    artifacts=[".artifacts/reports/done.diff"],
                ),
            ),
        )
        await gw.pump_outbound_once("done-art-2222")
        raw_blob = json.dumps(posted_bodies)
        assert "Approved `done-art-2222`" in raw_blob
        assert "Run `/approve`" not in raw_blob
    finally:
        await rest.close()
        await bus.close()


def test_commit_and_push_skips_empty_commit_when_only_artifacts_modified(temp_git_repo: Path) -> None:
    wt_mgr = WorktreeManager(temp_git_repo)
    handle = wt_mgr.create_worktree("art-only-1234", "track-main")
    brief = handle.path / ".artifacts" / "reports" / "brief.md"
    brief.write_text("initial\n", encoding="utf-8")
    # Force-track .artifacts/reports/brief.md then modify it (reproducing the blocked-approve bug)
    subprocess.run(["git", "add", "-f", ".artifacts/reports/brief.md"], cwd=str(handle.path), check=True)
    subprocess.run(["git", "commit", "-m", "track artifact"], cwd=str(handle.path), check=True)
    brief.write_text("modified\n", encoding="utf-8")

    # Should NOT raise `git commit failed (1)` when only excluded .artifacts/ files are dirty
    sha, _pushed = wt_mgr.commit_and_push("art-only-1234", "track-main", "feat: approve")
    assert sha is not None and len(sha) >= 7


@pytest.mark.asyncio
async def test_approve_resolves_ops_incident_and_stops_task_preview(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.ops_healer import OpsHealer

    tid = "heal-approve-6666"
    healer = OpsHealer(redis_url)
    inc, _ = healer.record_incident("demo", "ValueError: invalid payload at /api/items", cooldown_sec=0)
    incident_id = inc["incident_id"]

    wt_mgr = WorktreeManager(temp_git_repo)
    handle = wt_mgr.create_worktree(tid, "track-main")
    (handle.path / "fix.py").write_text("FIXED = True\n", encoding="utf-8")

    def fake_subprocess_run(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        assert kwargs.get("timeout") in {15, 60, 90}
        if cmd[1:3] == ["pr", "view"]:
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps({"url": "https://github.com/org/repo/pull/88", "isDraft": True, "state": "OPEN"}),
                stderr="",
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(WorktreeManager, "commit_and_push", lambda self, _t, _tr, _m: ("fedcba9", True))
    monkeypatch.setattr("orchestrator.coordinator.shutil.which", lambda name: "/usr/bin/gh" if name == "gh" else None)
    monkeypatch.setattr("orchestrator.coordinator.subprocess.run", fake_subprocess_run)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    stopped_targets: list[str] = []
    monkeypatch.setattr(
        coord._preview_manager,
        "stop_preview",
        lambda target_id: stopped_targets.append(target_id) or True,
    )

    try:
        await bus.client.hset(f"discord:task_meta:{tid}", "incident_id", incident_id)
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(summary="approve", command="approve", repo_root=str(temp_git_repo)),
            )
        )
        assert tid in stopped_targets
        updated = healer.get_incident(incident_id)
        assert updated is not None
        assert updated["status"] == "resolved"
        assert updated["pr_url"] == "https://github.com/org/repo/pull/88"
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_approve_on_plan_stage_one_syncs_done_replans_and_auto_dispatches_stage_two(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.planner import PlanManager

    s1_tid = "plan-s1-5001"
    s2_tid = "plan-s2-5002"
    s3_tid = "plan-s3-5003"
    (temp_git_repo / "app.py").write_text("APP = True\n", encoding="utf-8")

    wt_mgr = WorktreeManager(temp_git_repo)
    h1 = wt_mgr.create_worktree(s1_tid, "track-main")
    (h1.path / "models.py").write_text("MODEL = 1\n", encoding="utf-8")

    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="Build full-stack prompt directory with voting and UI",
        project="prompt-dir",
        repo_root=str(temp_git_repo),
        thread_id="thread_plan_auto_1",
        owner_id="owner_auto_1",
        auto_advance=True,
        tasks=[
            {"task_id": s1_tid, "title": "Stage 1 Models", "prompt": "Create prompt models", "stage": "in_review", "depends_on": [], "mode": "single"},
            {"task_id": s2_tid, "title": "Stage 2 Voting", "prompt": "Add voting endpoints", "stage": "planned", "depends_on": [s1_tid], "mode": "single"},
            {"task_id": s3_tid, "title": "Stage 3 UI", "prompt": "Build responsive UI", "stage": "planned", "depends_on": [s2_tid], "mode": "single"},
        ],
    )
    plan_id = plan["plan_id"]

    replan_calls: list[dict[str, Any]] = []
    stage2_runner_calls: list[dict[str, Any]] = []

    def fake_replan(p: dict[str, Any], **kw: Any) -> dict[str, Any]:
        replan_calls.append({"plan_id": p["plan_id"], **kw})
        return {
            "summary": "Refined Stage 2 prompt to reuse new models.py schema.",
            "mutations": [
                {
                    "op": "update_task",
                    "task_id": s2_tid,
                    "prompt": "Add voting endpoints using models.py from Stage 1.",
                }
            ],
            "mode": "heuristic",
        }

    def fake_subprocess_run(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if cmd[1:3] == ["pr", "view"]:
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps({"url": "https://github.com/org/repo/pull/901", "isDraft": True, "state": "OPEN"}),
                stderr="",
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        stage2_runner_calls.append({"task_id": task_id, "prompt": prompt})
        (worktree.path / "voting.py").write_text("VOTES = {}\n", encoding="utf-8")
        return 0, "Implemented Stage 2 voting endpoints.", "agy-plan-s2"

    async def fake_draft_pr(self: HostCoordinator, *_a: Any, **_kw: Any) -> dict[str, str]:
        return {"url": "https://github.com/org/repo/pull/902"}

    monkeypatch.setattr("orchestrator.coordinator.replan_remaining_tasks", fake_replan)
    monkeypatch.setattr(WorktreeManager, "commit_and_push", lambda self, _t, _tr, _m: ("aaa1111", True))
    monkeypatch.setattr("orchestrator.coordinator.shutil.which", lambda name: "/usr/bin/gh" if name == "gh" else None)
    monkeypatch.setattr("orchestrator.coordinator.subprocess.run", fake_subprocess_run)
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
                task_id=s1_tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="owner_auto_1"),
                payload=EventPayload(
                    summary="approve",
                    command="approve",
                    repo_root=str(temp_git_repo),
                ),
            )
        )
        await coord.drain_background_tasks()

        # 1) Dynamic replan ran after Stage 1 merged
        assert len(replan_calls) == 1
        assert replan_calls[0]["trigger_reason"] == "task_done"

        # 2) Plan synced Stage 1 done (with PR URL), applied mutation, and auto-dispatched Stage 2
        updated = pm.get_plan(plan_id)
        assert updated is not None
        by_id = {t["task_id"]: t for t in updated["tasks"]}
        assert by_id[s1_tid]["stage"] == "done"
        assert by_id[s1_tid].get("pr_url") == "https://github.com/org/repo/pull/901"
        assert "models.py from Stage 1" in by_id[s2_tid]["prompt"]
        assert by_id[s2_tid]["stage"] == "in_review"
        assert by_id[s2_tid].get("pr_url") == "https://github.com/org/repo/pull/902"
        assert by_id[s3_tid]["stage"] == "planned"
        assert len(updated["revisions"]) >= 2

        # 3) Stage 2 directive published to discord:inbound:{s2_tid} & bound to SAME Initiative thread
        s2_in = await bus.client.xrange(bus.discord_inbound_stream(s2_tid), "-", "+")
        assert len(s2_in) == 1
        s2_dir = TaskEventEnvelope.from_json(s2_in[0][1]["envelope"])
        assert (s2_dir.payload.model_extra or {}).get("command") == "task"
        assert (s2_dir.payload.model_extra or {}).get("clarified") is True
        assert s2_dir.payload.plan_id == plan_id
        assert await bus.client.hget("discord:threads", s2_tid) == "thread_plan_auto_1"

        # 4) Stage 2 runner actually executed the replanned prompt
        assert len(stage2_runner_calls) == 1
        assert stage2_runner_calls[0]["task_id"] == s2_tid
        assert "models.py from Stage 1" in stage2_runner_calls[0]["prompt"]

        # 5) Stage 1 outbound stream emitted updated plan_snapshot card after approve verdict
        s1_out = await bus.client.xrange(bus.discord_outbound_stream(s1_tid), "-", "+")
        s1_envs = [TaskEventEnvelope.from_json(f["envelope"]) for _, f in s1_out]
        assert any(e.kind == "verdict" and (e.payload.model_extra or {}).get("workflow_status") == "done" for e in s1_envs)
        assert any(e.kind == "status" and e.payload.plan_snapshot is not None and e.payload.plan_id == plan_id for e in s1_envs)
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_approve_local_only_repo_merges_into_base_marks_done_and_auto_advances_stage_two(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.planner import PlanManager

    s1_tid = "local-s1-7001"
    s2_tid = "local-s2-7002"

    wt_mgr = WorktreeManager(temp_git_repo)
    h1 = wt_mgr.create_worktree(s1_tid, "track-main")
    (h1.path / "models.py").write_text("SCHEMA_VERSION = 1\n", encoding="utf-8")
    (h1.path / "routes.py").write_text("ROUTES = ['/health', '/items']\n", encoding="utf-8")

    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="Build local-only beacon service with API and UI",
        project="beacon",
        repo_root=str(temp_git_repo),
        thread_id="thread_local_plan_1",
        owner_id="owner_local_1",
        auto_advance=True,
        clarify_summary="1. **Storage** (SQLite vs memory)\n   - Decision: Use local SQLite database.",
        tasks=[
            {"task_id": s1_tid, "title": "Stage 1 Models & Routes", "prompt": "Create models and routes", "stage": "in_review", "depends_on": [], "mode": "single"},
            {"task_id": s2_tid, "title": "Stage 2 Dashboard UI", "prompt": "Build dashboard UI on top of Stage 1", "stage": "planned", "depends_on": [s1_tid], "mode": "single"},
        ],
    )
    plan_id = plan["plan_id"]

    stage2_calls: list[dict[str, Any]] = []
    stopped_previews: list[str] = []
    restarted_previews: list[str] = []

    async def fake_agy(
        self: HostCoordinator,
        prompt: str,
        worktree: Any,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        stage2_calls.append(
            {
                "task_id": task_id,
                "prompt": prompt,
                "has_models": (worktree.path / "models.py").is_file(),
                "has_routes": (worktree.path / "routes.py").is_file(),
            }
        )
        (worktree.path / "ui.html").write_text("<h1>Beacon</h1>\n", encoding="utf-8")
        return 0, "Built Stage 2 UI on top of merged Stage 1 models.", "agy-local-s2"

    async def fake_start_preview(
        self: HostCoordinator,
        target_id: str,
        app_dir: Path,
        *,
        project_name: str | None = None,
        task_id: str | None = None,
        restart: bool = False,
    ) -> str | None:
        if restart:
            restarted_previews.append(target_id)
            return f"https://demo.trycloudflare.com/preview/{target_id}/"
        return None

    monkeypatch.setattr("orchestrator.coordinator.replan_remaining_tasks", lambda p, **_kw: {"summary": "No changes.", "mutations": [], "mode": "heuristic"})
    monkeypatch.setattr(HostCoordinator, "antigravity_available", staticmethod(lambda: "/bin/agy"))
    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: None))
    monkeypatch.setattr(HostCoordinator, "run_antigravity_streaming", fake_agy)
    monkeypatch.setattr(HostCoordinator, "run_repo_tests", lambda self, _r, _w: None)
    monkeypatch.setattr(HostCoordinator, "_ensure_draft_pr", lambda self, *_a, **_kw: asyncio.sleep(0, result=None))
    monkeypatch.setattr(HostCoordinator, "_best_effort_start_preview", fake_start_preview)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    monkeypatch.setattr(coord._preview_manager, "stop_preview", lambda target_id: stopped_previews.append(target_id) or True)
    try:
        await bus.client.hset(
            f"discord:task_meta:{s1_tid}",
            mapping={"last_summary": "Created models.py and /items route.", "test_summary": "pytest -q: exit 0 (2 passed)"},
        )
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=s1_tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="owner_local_1"),
                payload=EventPayload(summary="approve", command="approve", repo_root=str(temp_git_repo), project="beacon"),
            )
        )
        await coord.drain_background_tasks()

        # 1) Local-only merge landed Stage 1 files directly onto base branch `main` and cleaned up Stage 1 worktree
        assert (temp_git_repo / "models.py").is_file()
        assert (temp_git_repo / "routes.py").is_file()
        assert not wt_mgr.worktree_path(s1_tid, "track-main").exists()
        assert s1_tid in stopped_previews
        assert "beacon" in restarted_previews

        # 2) Stage 1 verdict was marked `done` with local merge note
        s1_out = await bus.client.xrange(bus.discord_outbound_stream(s1_tid), "-", "+")
        s1_envs = [TaskEventEnvelope.from_json(f["envelope"]) for _, f in s1_out]
        verdict = next(e for e in s1_envs if e.kind == "verdict")
        assert (verdict.payload.model_extra or {}).get("workflow_status") == "done"
        assert "Merged locally into `main`" in verdict.payload.summary

        # 3) Plan synced Stage 1 `done` with handoff AND auto-advanced Stage 2 onto Stage 1's merged code
        updated = pm.get_plan(plan_id)
        assert updated is not None
        by_id = {t["task_id"]: t for t in updated["tasks"]}
        assert by_id[s1_tid]["stage"] == "done"
        handoff = by_id[s1_tid].get("handoff")
        assert isinstance(handoff, dict)
        assert "models.py" in handoff.get("files_changed", [])
        assert "routes.py" in handoff.get("files_changed", [])
        assert handoff.get("diff_stat")

        assert len(stage2_calls) == 1
        assert stage2_calls[0]["task_id"] == s2_tid
        assert stage2_calls[0]["has_models"] is True
        assert stage2_calls[0]["has_routes"] is True
        assert "models.py" in stage2_calls[0]["prompt"]
        assert "routes.py" in stage2_calls[0]["prompt"]
        assert "Use local SQLite database" in stage2_calls[0]["prompt"]
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_approve_local_only_merge_conflict_aborts_cleanly_and_emits_blocked(
    redis_url: str,
    temp_git_repo: Path,
) -> None:
    tid = "conflict-s1-7010"
    wt_mgr = WorktreeManager(temp_git_repo)
    h1 = wt_mgr.create_worktree(tid, "track-main")
    (h1.path / "README.md").write_text("# Worktree Version\n", encoding="utf-8")

    # Conflicting commit on main
    (temp_git_repo / "README.md").write_text("# Main Version\n", encoding="utf-8")
    subprocess.run(["git", "add", "README.md"], cwd=temp_git_repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "main conflict"], cwd=temp_git_repo, check=True, capture_output=True)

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
                payload=EventPayload(summary="approve", command="approve", repo_root=str(temp_git_repo)),
            )
        )
        out = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
        assert len(out) == 1
        env = TaskEventEnvelope.from_json(out[0][1]["envelope"])
        assert env.kind == "blocked"
        assert (env.payload.model_extra or {}).get("workflow_status") == "blocked"
        assert "aborted cleanly" in env.payload.summary.lower()
        # Base repo must NOT be left in a mid-merge conflicted state
        assert not (temp_git_repo / ".git" / "MERGE_HEAD").exists()
        assert (temp_git_repo / "README.md").read_text(encoding="utf-8") == "# Main Version\n"
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_approve_remote_pr_merge_failure_keeps_re_integrating_and_uses_base_branch(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orchestrator.planner import PlanManager

    s1_tid = "rem-s1-7020"
    s2_tid = "rem-s2-7021"
    wt_mgr = WorktreeManager(temp_git_repo)
    wt_mgr.create_worktree(s1_tid, "track-main")

    pm = PlanManager(redis_url)
    plan = pm.create_plan(
        goal="Remote repo multi-stage release",
        project="remote-app",
        repo_root=str(temp_git_repo),
        auto_advance=True,
        tasks=[
            {"task_id": s1_tid, "title": "Stage 1", "prompt": "Build Stage 1", "stage": "in_review", "depends_on": []},
            {"task_id": s2_tid, "title": "Stage 2", "prompt": "Build Stage 2", "stage": "planned", "depends_on": [s1_tid]},
        ],
    )
    plan_id = plan["plan_id"]
    gh_calls: list[list[str]] = []

    def fake_subprocess_run(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        gh_calls.append(cmd)
        if cmd[1:3] == ["pr", "view"]:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="no pull requests found")
        if cmd[1:3] == ["pr", "create"]:
            return subprocess.CompletedProcess(cmd, 0, stdout="https://github.com/org/repo/pull/505\n", stderr="")
        if cmd[1:3] == ["pr", "merge"]:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="merge blocked by required checks")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(WorktreeManager, "commit_and_push", lambda self, _t, _tr, _m: ("bbb2222", True))
    monkeypatch.setattr("orchestrator.coordinator.shutil.which", lambda name: "/usr/bin/gh" if name == "gh" else None)
    monkeypatch.setattr("orchestrator.coordinator.subprocess.run", fake_subprocess_run)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url, github_base_branch="develop")
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    try:
        await coord.handle_inbound_event(
            TaskEventEnvelope(
                task_id=s1_tid,
                track="coordinator",
                source="discord",
                kind="directive",
                actor=EventActor(type="human", id="u1"),
                payload=EventPayload(summary="approve", command="approve", repo_root=str(temp_git_repo)),
            )
        )
        await coord.drain_background_tasks()

        create_cmd = next(c for c in gh_calls if c[1:3] == ["pr", "create"])
        base_idx = create_cmd.index("--base")
        assert create_cmd[base_idx + 1] == "develop"

        out = await bus.client.xrange(bus.discord_outbound_stream(s1_tid), "-", "+")
        verdict = TaskEventEnvelope.from_json(out[-1][1]["envelope"])
        assert (verdict.payload.model_extra or {}).get("workflow_status") == "re_integrating"

        updated = pm.get_plan(plan_id)
        assert updated is not None
        by_id = {t["task_id"]: t for t in updated["tasks"]}
        assert by_id[s1_tid]["stage"] == "re_integrating"
        assert by_id[s2_tid]["stage"] == "planned"
        assert await bus.client.xlen(bus.discord_inbound_stream(s2_tid)) == 0
    finally:
        await bus.close()
