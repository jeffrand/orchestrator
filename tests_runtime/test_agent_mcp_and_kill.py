"""Tests for Path 1 Step 2: Agent MCP server, ClaudeCodeRunner, and /kill + learnings loop."""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from typing import Any

import pytest

from orchestrator.agent_mcp import handle_agent_mcp_request, read_repo_learnings
from orchestrator.config import OrchestratorConfig
from orchestrator.coordinator import HostCoordinator
from orchestrator.ic1 import EventActor, EventPayload, RedisEventBus, TaskEventEnvelope
from orchestrator.worktree import WorktreeManager


def test_agent_mcp_tools_and_learnings_resource(redis_url: str, tmp_path: Path) -> None:
    tid = "mcp-demo-1234"
    # declare_hypothesis
    resp1 = handle_agent_mcp_request(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "declare_hypothesis",
                "arguments": {
                    "title": "Add Health Check",
                    "hypothesis": "Adding /healthz improves liveness probes.",
                    "success_criteria": "pytest passes",
                },
            },
        },
        redis_url=redis_url,
        task_id=tid,
        repo_root=tmp_path,
    )
    assert resp1 is not None and "result" in resp1

    # ask_human + propose_verdict with rule_learned
    handle_agent_mcp_request(
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": "ask_human", "arguments": {"question": "Use SQLite?"}},
        },
        redis_url=redis_url,
        task_id=tid,
        repo_root=tmp_path,
    )
    handle_agent_mcp_request(
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "propose_verdict",
                "arguments": {
                    "decision": "ship",
                    "evidence": "10/10 pytest passed",
                    "rule_learned": "Always enable WAL mode on SQLite repos.",
                },
            },
        },
        redis_url=redis_url,
        task_id=tid,
        repo_root=tmp_path,
    )
    res_read = handle_agent_mcp_request(
        {"jsonrpc": "2.0", "id": 4, "method": "resources/read", "params": {"uri": "orchestrator://learnings"}},
        redis_url=redis_url,
        task_id=tid,
        repo_root=tmp_path,
    )
    assert res_read is not None
    txt = res_read["result"]["contents"][0]["text"]
    assert "Always enable WAL mode on SQLite repos." in txt


@pytest.mark.asyncio
async def test_kill_command_removes_worktree_and_banks_learning(redis_url: str, temp_git_repo: Path) -> None:
    tid = "kill-bad-bet-1111"
    wt_mgr = WorktreeManager(temp_git_repo)
    handle = wt_mgr.create_worktree(tid, "track-main")
    (handle.path / "experiment.py").write_text("x = 1\n", encoding="utf-8")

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
                summary="Approach too slow (>4s per query)",
                command="kill",
                reason="Approach too slow (>4s per query)",
                repo_root=str(temp_git_repo),
            ),
        )
    )

    assert not handle.path.exists()
    learnings = read_repo_learnings(temp_git_repo)
    assert "KILL" in learnings
    assert "Approach too slow" in learnings
    entries = await bus.client.xrange(bus.discord_outbound_stream(tid), "-", "+")
    last_env = TaskEventEnvelope.from_json(entries[-1][1]["envelope"])
    assert (last_env.payload.model_extra or {}).get("workflow_status") == "killed"
    await bus.close()


@pytest.mark.asyncio
async def test_run_claude_streaming_parses_ndjson_events(
    redis_url: str,
    temp_git_repo: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid = "claude-stream-2222"
    wt_mgr = WorktreeManager(temp_git_repo)
    handle = wt_mgr.create_worktree(tid, "track-main")

    ndjson_lines = [
        json.dumps({"type": "system", "subtype": "init", "session_id": "claude-sess-99"}) + "\n",
        json.dumps(
            {
                "type": "assistant",
                "message": {
                    "content": [
                        {"type": "tool_use", "name": "Read", "input": {"file_path": "README.md"}},
                        {"type": "text", "text": "Implemented the /healthz check cleanly."},
                    ]
                },
            }
        )
        + "\n",
        json.dumps({"type": "result", "result": "Done cleanly.", "total_cost_usd": 0.02, "duration_ms": 1400}) + "\n",
    ]

    class FakeStdout:
        def __init__(self, lines: list[str]) -> None:
            self._lines = [line.encode("utf-8") for line in lines]

        async def readline(self) -> bytes:
            return self._lines.pop(0) if self._lines else b""

    class FakeStderr:
        async def read(self) -> bytes:
            return b""

    class FakeProc:
        def __init__(self) -> None:
            self.stdout = FakeStdout(ndjson_lines)
            self.stderr = FakeStderr()

        async def wait(self) -> int:
            return 0

    async def fake_exec(*_args: Any, **_kwargs: Any) -> FakeProc:
        return FakeProc()

    monkeypatch.setattr(HostCoordinator, "claude_available", staticmethod(lambda: "/usr/local/bin/claude"))
    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)

    cfg = OrchestratorConfig(repo_root=temp_git_repo, redis_url=redis_url)
    bus = RedisEventBus(redis_url)
    coord = HostCoordinator(cfg, bus=bus)
    rc, output, sid = await coord.run_claude_streaming("Add /healthz", handle, temp_git_repo, tid, "track-main")

    assert rc == 0
    assert sid == "claude-sess-99"
    assert "Done cleanly." in output
    steps = await bus.client.lrange(f"discord:task_steps:{tid}", 0, -1)
    assert len(steps) == 2
    transcript = handle.path / ".artifacts" / "reports" / f"{tid}_transcript.md"
    assert transcript.is_file()
    await bus.close()
