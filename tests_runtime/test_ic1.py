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


def test_ic1_plan_fields_validation_and_backwards_compat() -> None:
    tid = generate_task_id(prompt="build stage one api")
    # Backwards compatibility: omitting plan_id and plan_snapshot
    legacy = TaskEventEnvelope(
        task_id=tid,
        source="swarm",
        kind="status",
        actor=EventActor(type="agent", id="coord"),
        payload=EventPayload(summary="Legacy payload without plan fields"),
    )
    legacy_rt = TaskEventEnvelope.from_json(legacy.to_json())
    assert legacy_rt.payload.plan_id is None
    assert legacy_rt.payload.plan_snapshot is None

    # With plan_id and plan_snapshot
    snap = {
        "plan_id": "plan-cafe-finder-1a2b",
        "status": "active",
        "version": 2,
        "tasks": [{"task_id": tid, "stage": "in_progress"}],
    }
    planned = TaskEventEnvelope(
        task_id=tid,
        source="swarm",
        kind="status",
        actor=EventActor(type="agent", id="coord"),
        payload=EventPayload(
            summary="Started Stage 1 of Living Plan",
            plan_id="plan-cafe-finder-1a2b",
            plan_snapshot=snap,
        ),
    )
    planned_rt = TaskEventEnvelope.from_json(planned.to_json())
    assert planned_rt.payload.plan_id == "plan-cafe-finder-1a2b"
    assert planned_rt.payload.plan_snapshot == snap


@pytest.mark.asyncio
async def test_redis_event_bus_persists_plan_id_in_task_meta(redis_url: str) -> None:
    bus = RedisEventBus(redis_url)
    try:
        tid = generate_task_id(prompt="stage two workflows")
        stream = bus.discord_outbound_stream(tid)
        env = TaskEventEnvelope(
            task_id=tid,
            source="swarm",
            kind="status",
            actor=EventActor(type="agent", id="coord"),
            payload=EventPayload(
                summary="Stage 2 started",
                plan_id="plan-demo-a1b2",
            ),
        )
        await bus.publish(stream, env)
        meta = await bus.client.hgetall(f"discord:task_meta:{tid}")
        assert meta.get("plan_id") == "plan-demo-a1b2"
    finally:
        await bus.close()
