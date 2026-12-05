"""Tests for IC-1: TaskEventEnvelope schema, path normalization, O_NOFOLLOW, and Redis Streams."""

from __future__ import annotations

from pathlib import Path

import pytest

from orchestrator.ic1 import (
    EventActor,
    EventPayload,
    RedisEventBus,
    TaskEventEnvelope,
    generate_task_id,
    normalize_artifact_path,
    open_artifact_nofollow,
)


def test_task_id_and_envelope_validation() -> None:
    tid = generate_task_id()
    env = TaskEventEnvelope(
        task_id=tid,
        track="track-api",
        source="container",
        kind="verdict",
        actor=EventActor(type="agent", id="verifier", model="gemini-4-hydrogen"),
        payload=EventPayload(
            summary="All tests green",
            artifacts=[f".worktrees/{tid}/track-api/.artifacts/screenshots/step1.png"],
        ),
    )
    roundtrip = TaskEventEnvelope.from_json(env.to_json())
    assert roundtrip.task_id == tid
    assert roundtrip.track == "track-api"


def test_normalize_artifact_path_and_traversal_rejection() -> None:
    tid = "task_20261205_a1b2c3"
    norm = normalize_artifact_path("/workspace/.artifacts/screenshots/step1.png", tid, "track-ui")
    assert norm == ".worktrees/task_20261205_a1b2c3/track-ui/.artifacts/screenshots/step1.png"

    with pytest.raises(ValueError):
        normalize_artifact_path("/workspace/../../etc/passwd", tid, "track-ui")

    with pytest.raises(ValueError):
        normalize_artifact_path("/etc/passwd", tid, "track-ui")


def test_open_artifact_nofollow_rejects_symlinks_and_oversize(tmp_path: Path) -> None:
    target = tmp_path / ".worktrees" / "task_20261205_a1b2c3" / "track-ui" / ".artifacts" / "screenshots"
    target.mkdir(parents=True)
    real_file = target / "ok.png"
    real_file.write_bytes(b"png-bytes")

    data = open_artifact_nofollow(tmp_path, ".worktrees/task_20261205_a1b2c3/track-ui/.artifacts/screenshots/ok.png")
    assert data == b"png-bytes"

    link_file = target / "evil.png"
    link_file.symlink_to("/etc/hosts")
    with pytest.raises(OSError):
        open_artifact_nofollow(tmp_path, ".worktrees/task_20261205_a1b2c3/track-ui/.artifacts/screenshots/evil.png")

    big_file = target / "big.png"
    big_file.write_bytes(b"x" * 128)
    with pytest.raises(ValueError):
        open_artifact_nofollow(
            tmp_path,
            ".worktrees/task_20261205_a1b2c3/track-ui/.artifacts/screenshots/big.png",
            max_bytes=64,
        )


@pytest.mark.asyncio
async def test_redis_event_bus_roundtrip_and_ack(redis_url: str) -> None:
    bus = RedisEventBus(redis_url)
    try:
        tid = generate_task_id()
        stream = bus.discord_outbound_stream(tid)
        env = TaskEventEnvelope(
            task_id=tid,
            track="track-api",
            source="swarm",
            kind="status",
            actor=EventActor(type="agent", id="coord"),
            payload=EventPayload(summary="Started track-api"),
        )
        msg_id = await bus.publish(stream, env)
        entries = await bus.read_group(stream, group="discord-bridge", consumer="bot-1", block_ms=200)
        assert len(entries) == 1
        got_id, got_env = entries[0]
        assert got_id == msg_id
        assert got_env.payload.summary == "Started track-api"
        acked = await bus.ack(stream, "discord-bridge", got_id)
        assert acked == 1
    finally:
        await bus.close()
