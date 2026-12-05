"""End-to-end runtime test for HostCoordinator executing a track and emitting IC-1 verdict."""

from __future__ import annotations

from pathlib import Path

import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.coordinator import HostCoordinator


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
