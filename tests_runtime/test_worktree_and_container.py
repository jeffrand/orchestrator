"""Tests for IC-2: Git Worktrees and Hardened ContainerRunner."""

from __future__ import annotations

from pathlib import Path

import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.container import ContainerRunner
from orchestrator.worktree import WorktreeManager


def test_worktree_create_park_and_remove(temp_git_repo: Path) -> None:
    mgr = WorktreeManager(temp_git_repo)
    tid = "task_20261205_deadbe"
    handle = mgr.create_worktree(tid, "track-api")
    assert handle.path.is_dir()
    assert handle.branch == f"swarm/{tid}/track-api"
    assert (handle.path / ".artifacts" / "screenshots").is_dir()

    parked = mgr.park_task_worktrees(tid)
    assert parked == [handle.path]

    mgr.remove_worktree(tid, "track-api", delete_branch=True)
    assert not handle.path.exists()


def test_container_runner_security_invariants(temp_git_repo: Path) -> None:
    cfg = OrchestratorConfig(repo_root=temp_git_repo, discord_bot_token="secret-token")
    mgr = WorktreeManager(temp_git_repo)
    runner = ContainerRunner(cfg)

    handle = mgr.create_worktree("task_20261205_cafe01", "track-ui")
    args = runner.build_docker_args(handle, ["pytest", "-q"])

    joined = " ".join(args)
    assert "/var/run/docker.sock" not in joined
    assert "DISCORD_BOT_TOKEN" not in joined
    assert "secret-token" not in joined
    assert "--cap-drop=ALL" in args
    assert "--security-opt=no-new-privileges" in args
    assert "--network=none" in args
    assert any(a.endswith(":/workspace/.git:ro") for a in args)

    with pytest.raises(ValueError):
        runner.build_docker_args(handle, ["env"], extra_env={"DISCORD_BOT_TOKEN": "nope"})

    # Screenshot normalization from worktree
    shot = handle.path / ".artifacts" / "screenshots" / "step1.png"
    shot.write_bytes(b"fake-png")
    assert runner.collect_screenshots(handle) == [
        ".worktrees/task_20261205_cafe01/track-ui/.artifacts/screenshots/step1.png"
    ]
