"""Tests for Phase 5: Structured Compounding Memory, Pooled Redis MCP, and Visual Changelog."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from orchestrator import agent_mcp
from orchestrator.agent_mcp import (
    _get_redis_client,
    append_repo_learning,
    format_learnings_prompt_block,
    handle_agent_mcp_request,
    read_repo_learnings,
    retrieve_relevant_learnings,
)
from orchestrator.changelog import generate_visual_changelog, read_recent_changelogs


def test_append_repo_learning_writes_jsonl_and_deduplicates(tmp_path: Path) -> None:
    md_path = append_repo_learning(
        tmp_path,
        "task-sqlite-1",
        "ship",
        "Always enable WAL mode on SQLite repos.",
        hypothesis="WAL prevents concurrent writer locks.",
        source="eval",
        tags=["SQLite", "Database", "sqlite"],
    )
    assert md_path == tmp_path / ".orchestrator" / "learnings.md"
    assert md_path.is_file()

    # Exact duplicate and normalized duplicate (case, whitespace, punctuation) must be skipped
    append_repo_learning(
        tmp_path,
        "task-sqlite-2",
        "ship",
        "Always enable WAL mode on SQLite repos.",
    )
    append_repo_learning(
        tmp_path,
        "task-sqlite-3",
        "ship",
        "  always   enable WAL mode on sqlite repos!!!  ",
    )

    # Distinct rule should be appended
    append_repo_learning(
        tmp_path,
        "task-css-1",
        "kill",
        "Avoid inline style overrides when Tailwind utility classes exist.",
        source="human_kill",
        tags=["css", "ui"],
    )

    jsonl_path = tmp_path / ".orchestrator" / "learnings.jsonl"
    assert jsonl_path.is_file()
    records = [json.loads(line) for line in jsonl_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(records) == 2

    first = records[0]
    assert set(first.keys()) == {
        "id",
        "task_id",
        "decision",
        "rule",
        "hypothesis",
        "source",
        "tags",
        "created_at",
    }
    assert first["id"].startswith("lrn_")
    assert first["task_id"] == "task-sqlite-1"
    assert first["decision"] == "SHIP"
    assert first["rule"] == "Always enable WAL mode on SQLite repos."
    assert first["hypothesis"] == "WAL prevents concurrent writer locks."
    assert first["source"] == "eval"
    assert first["tags"] == ["sqlite", "database"]
    assert first["created_at"]

    md_text = read_repo_learnings(tmp_path)
    assert md_text.count("Always enable WAL mode on SQLite repos.") == 1
    assert "Avoid inline style overrides" in md_text


def test_retrieve_relevant_learnings_ranks_by_tag_keyword_and_recency(tmp_path: Path) -> None:
    append_repo_learning(
        tmp_path,
        "t-1",
        "ship",
        "Enable WAL mode and busy_timeout on SQLite connections.",
        source="eval",
        tags=["sqlite", "database"],
    )
    append_repo_learning(
        tmp_path,
        "t-2",
        "ship",
        "Include viewport meta tag for responsive mobile layouts.",
        source="ux_audit",
        tags=["mobile", "css", "responsive"],
    )
    append_repo_learning(
        tmp_path,
        "t-3",
        "kill",
        "Do not spawn blocking subprocesses inside async Redis consumers.",
        source="eval",
        tags=["redis", "asyncio"],
    )
    append_repo_learning(
        tmp_path,
        "t-4",
        "ship",
        "Use parameterized queries for SQLite migrations.",
        source="eval",
        tags=["sqlite", "migrations"],
    )

    # Prompt specifically about SQLite database locks -> t-1 (matches sqlite + database) and t-4 (matches sqlite)
    top = retrieve_relevant_learnings(
        tmp_path,
        "Fix SQLite database lock errors during concurrent writes",
        top_k=2,
    )
    assert len(top) == 2
    assert set(top[0].keys()) == {"id", "task_id", "decision", "rule", "source", "tags"}
    assert top[0]["task_id"] == "t-1"
    assert top[1]["task_id"] == "t-4"

    # When prompt has zero overlap, recency orders newest first
    recent = retrieve_relevant_learnings(tmp_path, "unrelated quantum astronomy", top_k=2)
    assert [r["task_id"] for r in recent] == ["t-4", "t-3"]

    # Format prompt block is deterministic and cache-friendly
    block = format_learnings_prompt_block(top)
    assert block.startswith("<orchestrator_learnings>\n")
    assert block.endswith("\n</orchestrator_learnings>")
    assert "[SHIP] Enable WAL mode and busy_timeout on SQLite connections. (tags: sqlite, database)" in block
    assert format_learnings_prompt_block([]) == ""


def test_legacy_learnings_md_fallback_and_migration(tmp_path: Path) -> None:
    orch_dir = tmp_path / ".orchestrator"
    orch_dir.mkdir(parents=True)
    legacy_md = orch_dir / "learnings.md"
    legacy_md.write_text(
        "# Orchestrator Compounding Learnings\n\n"
        "## `legacy-auth-1` — `SHIP`\n"
        "- **Hypothesis:** Short-lived JWT tokens reduce replay risk.\n"
        "- **Outcome / Rule:** Rotate JWT signing keys and verify audience claims.\n\n"
        "## `legacy-ui-2` — `KILL`\n"
        "- **Hypothesis:** N/A\n"
        "- **Outcome / Rule:** Never render unescaped user HTML in dashboard cards.\n",
        encoding="utf-8",
    )

    # Before learnings.jsonl exists, retrieval falls back to parsing legacy learnings.md
    assert not (orch_dir / "learnings.jsonl").exists()
    hits = retrieve_relevant_learnings(tmp_path, "Harden JWT auth audience validation", top_k=2)
    assert len(hits) == 2
    assert hits[0]["task_id"] == "legacy-auth-1"
    assert hits[0]["source"] == "legacy_md"
    assert "Rotate JWT signing keys" in hits[0]["rule"]

    # Appending a duplicate of a legacy rule migrates legacy entries without duplicating
    append_repo_learning(
        tmp_path,
        "new-dup-1",
        "ship",
        "rotate jwt signing keys and verify audience claims",
    )
    jsonl_path = orch_dir / "learnings.jsonl"
    assert jsonl_path.is_file()
    migrated = [json.loads(line) for line in jsonl_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(migrated) == 2

    # Appending a genuinely new rule keeps both legacy entries plus the new one
    append_repo_learning(
        tmp_path,
        "new-cache-3",
        "ship",
        "Keep system prompt prefixes static for prompt cache hits.",
        tags=["caching", "prompts"],
    )
    all_records = [json.loads(line) for line in jsonl_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(all_records) == 3
    assert all_records[-1]["task_id"] == "new-cache-3"


def test_agent_mcp_pools_redis_connections(redis_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Ensure fresh pool cache for this test URL
    agent_mcp._REDIS_CLIENTS.pop(redis_url, None)
    agent_mcp._REDIS_POOLS.pop(redis_url, None)

    pool_creations = 0
    orig_pool_from_url = agent_mcp.sync_redis.ConnectionPool.from_url

    def counting_from_url(*args: object, **kwargs: object) -> object:
        nonlocal pool_creations
        pool_creations += 1
        return orig_pool_from_url(*args, **kwargs)

    monkeypatch.setattr(agent_mcp.sync_redis.ConnectionPool, "from_url", counting_from_url)

    c1 = _get_redis_client(redis_url)
    c2 = _get_redis_client(redis_url)
    assert c1 is c2
    assert c1.connection_pool is c2.connection_pool
    assert pool_creations == 1

    # Multiple MCP tool calls must reuse the same pool without creating new pools
    for idx in range(3):
        resp = handle_agent_mcp_request(
            {
                "jsonrpc": "2.0",
                "id": idx + 1,
                "method": "tools/call",
                "params": {
                    "name": "ask_human",
                    "arguments": {"question": f"Confirm step {idx}?"},
                },
            },
            redis_url=redis_url,
            task_id="pool-test-1234",
            repo_root=tmp_path,
        )
        assert resp is not None and "result" in resp

    verdict_resp = handle_agent_mcp_request(
        {
            "jsonrpc": "2.0",
            "id": 99,
            "method": "tools/call",
            "params": {
                "name": "propose_verdict",
                "arguments": {
                    "decision": "ship",
                    "evidence": "All pooled requests succeeded.",
                    "rule_learned": "Reuse Redis ConnectionPool across MCP tool calls.",
                    "tags": ["redis", "mcp"],
                },
            },
        },
        redis_url=redis_url,
        task_id="pool-test-1234",
        repo_root=tmp_path,
    )
    assert verdict_resp is not None and "result" in verdict_resp
    assert pool_creations == 1

    retrieved = retrieve_relevant_learnings(tmp_path, "redis mcp connection pool", top_k=1)
    assert len(retrieved) == 1
    assert retrieved[0]["source"] == "mcp_verdict"
    assert retrieved[0]["tags"] == ["redis", "mcp"]


def test_visual_changelog_generation_upsert_and_reader(tmp_path: Path) -> None:
    learnings = [
        {"id": "lrn_1", "task_id": "t1", "decision": "SHIP", "rule": "Enable WAL mode.", "source": "eval", "tags": ["sqlite"]},
        {"id": "lrn_2", "task_id": "t2", "decision": "SHIP", "rule": "Pool Redis connections.", "source": "eval", "tags": ["redis"]},
    ]

    entry1 = generate_visual_changelog(
        tmp_path,
        "task-visual-1",
        title="Checkout Flow Redesign",
        summary=(
            "Streamlined the checkout drawer from 4 steps down to 2 in "
            "[checkout.tsx](file:///Users/dev/app/checkout.tsx). "
            "Added instant inline validation for shipping addresses. "
            "Verified mobile and desktop rendering with zero console errors."
        ),
        pr_url="https://github.com/org/repo/pull/101",
        preview_url="https://dash.example.test/preview/task-visual-1/",
        screenshot_rel=".artifacts/reports/task-visual-1_desktop.png",
        diff_stat="4 files changed, 142 insertions(+), 38 deletions(-)",
        applied_learnings=learnings,
    )

    assert set(entry1.keys()) == {
        "task_id",
        "title",
        "headline",
        "bullets",
        "pr_url",
        "preview_url",
        "screenshot_rel",
        "diff_stat",
        "applied_learnings_count",
        "created_at",
    }
    assert entry1["task_id"] == "task-visual-1"
    assert len(entry1["bullets"]) == 3
    assert all("file://" not in b for b in entry1["bullets"])
    assert entry1["applied_learnings_count"] == 2

    # Sparse summary should still synthesize exactly 3 crisp stakeholder bullets
    entry2 = generate_visual_changelog(
        tmp_path,
        "task-visual-2",
        title="Dark Mode Contrast Fix",
        summary="Adjusted button contrast ratios.",
        pr_url="https://github.com/org/repo/pull/102",
        diff_stat="1 file changed, 12 insertions(+), 4 deletions(-)",
        applied_learnings=[],
    )
    assert len(entry2["bullets"]) == 3
    assert any("1 file (+12 / -4 lines)" in b for b in entry2["bullets"])

    # Upserting task-visual-1 replaces it in changelog.jsonl and moves it to newest
    updated1 = generate_visual_changelog(
        tmp_path,
        "task-visual-1",
        title="Checkout Flow Redesign v2",
        summary="Finalized checkout polish after stakeholder feedback.",
        pr_url="https://github.com/org/repo/pull/101",
        preview_url="https://dash.example.test/preview/task-visual-1/",
        screenshot_rel=".artifacts/reports/task-visual-1_desktop.png",
    )
    assert updated1["title"] == "Checkout Flow Redesign v2"

    recent = read_recent_changelogs(tmp_path, limit=10)
    assert len(recent) == 2
    assert recent[0]["task_id"] == "task-visual-1"
    assert recent[0]["title"] == "Checkout Flow Redesign v2"
    assert recent[1]["task_id"] == "task-visual-2"

    assert len(read_recent_changelogs(tmp_path, limit=1)) == 1
    assert read_recent_changelogs(tmp_path, limit=0) == []

    md_path = tmp_path / ".orchestrator" / "CHANGELOG.md"
    assert md_path.is_file()
    md_content = md_path.read_text(encoding="utf-8")
    assert "# Visual Changelog" in md_content
    assert "[Pull Request](https://github.com/org/repo/pull/101)" in md_content
    assert "[Live Preview](https://dash.example.test/preview/task-visual-1/)" in md_content
    assert "![Checkout Flow Redesign preview](.artifacts/reports/task-visual-1_desktop.png)" in md_content


def test_changelog_diff_size_copy_and_bulletproof_tag_stripping(tmp_path: Path) -> None:
    from orchestrator.changelog import _summarize_diff_stat

    # Diff-size copy adapts accurately instead of unconditionally claiming "focused, reviewable changes"
    small = _summarize_diff_stat("2 files changed, 80 insertions(+), 20 deletions(-)")
    assert "focused, tightly-scoped diff" in small

    medium = _summarize_diff_stat("5 files changed, 420 insertions(+), 130 deletions(-)")
    assert "moderate, reviewable feature diff" in medium
    assert "tightly-scoped" not in medium

    large = _summarize_diff_stat("14 files changed, 1020 insertions(+), 80 deletions(-)")
    assert "substantial multi-file change" in large
    assert "focused" not in large

    zero = _summarize_diff_stat("1 file changed, 0 insertions(+), 0 deletions(-)")
    assert "(+0 / -0 lines)." in zero
    assert "focused" not in zero
    assert "reviewable" not in zero

    # Untrusted XML wrappers (complete, multiline, truncated, and HTML-escaped) are stripped everywhere
    entry = generate_visual_changelog(
        tmp_path,
        "task-sanitize-1",
        title='<discord_user_input\n  author="alice">Fast Cmd+K Palette</discord_user_input>',
        summary=(
            '<discord_user_input author="alice">Added Cmd+K command palette with instant search.</discord_user_input>\n'
            '&lt;discord_user_input author="bob"&gt;Verified keyboard navigation.&lt;/discord_user_input&gt;\n'
            'Trailing note <discord_user_input author="clipped"'
        ),
        diff_stat="12 files changed, 950 insertions(+), 120 deletions(-)",
    )
    assert entry["title"] == "Fast Cmd+K Palette"
    assert "discord_user_input" not in entry["title"]
    assert "discord_user_input" not in entry["headline"]
    assert all("discord_user_input" not in b for b in entry["bullets"])
    md_text = (tmp_path / ".orchestrator" / "CHANGELOG.md").read_text(encoding="utf-8")
    assert "discord_user_input" not in md_text
    assert "## Fast Cmd+K Palette (`task-sanitize-1`)" in md_text
