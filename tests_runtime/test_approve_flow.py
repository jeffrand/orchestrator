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
