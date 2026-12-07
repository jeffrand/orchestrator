"""Unit tests for the pre-build Clarify Gate engine (`orchestrator.clarify`)."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from orchestrator.clarify import (
    format_clarify_card_text,
    format_resolved_clarification_summary,
    generate_clarifying_questions,
    has_spec_artifact,
    is_greenfield_repo,
    merge_clarification_into_prompt,
    needs_clarification,
)


def _make_scaffold_repo(root: Path) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    (root / ".git").mkdir()
    (root / ".orchestrator").mkdir()
    (root / ".worktrees").mkdir()
    (root / ".artifacts").mkdir()
    (root / ".gitignore").write_text(".venv/\n", encoding="utf-8")
    (root / ".gitattributes").write_text("* text=auto\n", encoding="utf-8")
    (root / "LICENSE").write_text("MIT\n", encoding="utf-8")
    (root / "LICENSE.md").write_text("MIT\n", encoding="utf-8")
    (root / ".DS_Store").write_bytes(b"\x00\x00")
    (root / "README.md").write_text("# New Project\nInitialized via /project-add.\n", encoding="utf-8")
    return root


def test_is_greenfield_repo_empty_and_scaffold(tmp_path: Path) -> None:
    assert is_greenfield_repo(tmp_path / "does-not-exist") is True

    empty = tmp_path / "empty"
    empty.mkdir()
    assert is_greenfield_repo(empty) is True

    scaffold = _make_scaffold_repo(tmp_path / "scaffold")
    assert is_greenfield_repo(scaffold) is True


def test_is_greenfield_repo_detects_non_stub_readme_and_project_files(tmp_path: Path) -> None:
    long_readme_repo = _make_scaffold_repo(tmp_path / "long_readme")
    (long_readme_repo / "README.md").write_text("# Detailed Project\n" + ("x" * 300), encoding="utf-8")
    assert is_greenfield_repo(long_readme_repo) is False

    for marker in (
        "package.json",
        "pyproject.toml",
        "requirements.txt",
        "Cargo.toml",
        "go.mod",
        "index.html",
        "app.py",
        "main.ts",
    ):
        repo = _make_scaffold_repo(tmp_path / f"file_{marker.replace('.', '_')}")
        (repo / marker).write_text("content\n", encoding="utf-8")
        assert is_greenfield_repo(repo) is False, f"expected {marker} to mark repo non-greenfield"

    for subdir in ("src", "app", "public"):
        repo = _make_scaffold_repo(tmp_path / f"dir_{subdir}")
        (repo / subdir).mkdir()
        assert is_greenfield_repo(repo) is False, f"expected {subdir}/ to mark repo non-greenfield"


def test_has_spec_artifact_variants(tmp_path: Path) -> None:
    repo = _make_scaffold_repo(tmp_path / "repo")
    assert has_spec_artifact(repo, prompt="Build a coffee directory") is False
    # Referencing stub README.md must NOT count as a spec artifact
    assert has_spec_artifact(repo, prompt="Update README.md and build app") is False
    # Non-existent referenced spec path must NOT count
    assert has_spec_artifact(repo, prompt="Implement docs/SPEC.md") is False

    # explore_promote raw_action
    assert has_spec_artifact(repo, prompt="Build it", raw_action="explore_promote") is True

    # SPEC.md in root
    spec_repo = _make_scaffold_repo(tmp_path / "spec_repo")
    (spec_repo / "SPEC.md").write_text("# Spec\n", encoding="utf-8")
    assert has_spec_artifact(spec_repo) is True

    # PRD.md in root
    prd_repo = _make_scaffold_repo(tmp_path / "prd_repo")
    (prd_repo / "PRD.md").write_text("# PRD\n", encoding="utf-8")
    assert has_spec_artifact(prd_repo) is True

    # .orchestrator/explores/*/SPEC.md
    explore_repo = _make_scaffold_repo(tmp_path / "explore_repo")
    exp_spec = explore_repo / ".orchestrator" / "explores" / "exp-01" / "SPEC.md"
    exp_spec.parent.mkdir(parents=True)
    exp_spec.write_text("# Promoted Spec\n", encoding="utf-8")
    assert is_greenfield_repo(explore_repo) is True
    assert has_spec_artifact(explore_repo) is True

    # Existing relative spec path referenced in prompt
    rel_repo = _make_scaffold_repo(tmp_path / "rel_repo")
    rel_spec = rel_repo / "docs" / "v1-spec.md"
    rel_spec.parent.mkdir(parents=True)
    rel_spec.write_text("# V1 Spec\n", encoding="utf-8")
    assert has_spec_artifact(rel_repo, prompt="Build according to docs/v1-spec.md") is True

    # Existing absolute spec path referenced in prompt
    abs_spec = tmp_path / "external-prd.md"
    abs_spec.write_text("# External PRD\n", encoding="utf-8")
    assert has_spec_artifact(repo, prompt=f"Follow {abs_spec} exactly") is True


def test_needs_clarification_decision_matrix(tmp_path: Path) -> None:
    green = _make_scaffold_repo(tmp_path / "green")
    existing = _make_scaffold_repo(tmp_path / "existing")
    (existing / "package.json").write_text('{"name": "demo"}\n', encoding="utf-8")

    # Standard greenfield vague prompt -> True
    assert needs_clarification("Build a local coffee shop directory website", green) is True

    # Explicit overrides win first
    assert needs_clarification("Build a website", green, explicit_clarify=False) is False
    assert needs_clarification("Build a website", green, feedback_mode=True, explicit_clarify=False) is False
    assert needs_clarification("Fix button", existing, explicit_clarify=True) is True
    assert needs_clarification("Just build it", existing, cmd="steer", explicit_clarify=True) is True

    # Non-task commands -> False
    assert needs_clarification("Make header sticky", green, cmd="steer") is False
    assert needs_clarification("status", green, cmd="status") is False

    # Feedback mode -> True even on non-greenfield repo
    assert needs_clarification("Add settings page", existing, feedback_mode=True) is True

    # Inline bypass phrases -> False
    for phrase in (
        "Build a voting app, just build it",
        "Just build a habit tracker",
        "Build a directory website and use defaults",
        "Build a dashboard, skip questions",
        "Build an API (no questions)",
        "Build a tracker, don't ask",
        "Build a tracker, do not ask anything",
    ):
        assert needs_clarification(phrase, green) is False, f"expected bypass for: {phrase}"

    # Non-greenfield -> False
    assert needs_clarification("Add dark mode toggle", existing) is False

    # Spec artifact present -> False
    assert needs_clarification("Build V1", green, raw_action="explore_promote") is False
    exp_spec = green / ".orchestrator" / "explores" / "run1" / "SPEC.md"
    exp_spec.parent.mkdir(parents=True)
    exp_spec.write_text("# Spec\n", encoding="utf-8")
    assert needs_clarification("Build V1", green) is False


def test_needs_clarification_detailed_spec_prompt(tmp_path: Path) -> None:
    green = _make_scaffold_repo(tmp_path / "green")

    detailed_prompt = """## Goal
Build a full-stack neighborhood tool-lending directory web application in Python (FastAPI + SQLite) with a responsive vanilla HTML/CSS/JS frontend.

## Core Requirements
- Catalog page with instant keyword search, category filter chips (Garden, Power Tools, Kitchen, Camping), and availability status badges.
- Item detail modal showing owner name, condition notes, deposit amount, and a "Request Borrow" form that creates a reservation record in SQLite.
- "Add Tool" form validating title, category, description, and owner contact before persisting via POST /api/tools.
- Pre-seed 12 realistic neighborhood tools on first boot and include pytest API tests covering CRUD and reservation conflict handling.
"""
    assert len(detailed_prompt) >= 450
    assert needs_clarification(detailed_prompt, green) is False

    # Long prose without structured headings/bullets still needs clarification
    unstructured_long = (
        "I have been thinking about building a really cool web app for my friends and community to discover "
        "interesting places and share recommendations together over time, and I want it to feel super modern, "
        "fast, delightful, and easy to use on both desktop and mobile browsers while keeping everything neat "
        "and tidy without being overly complicated for new people who visit for the first time, maybe something "
        "we can expand later with more ideas once we see how everyone likes using it day to day."
    )
    assert len(unstructured_long) >= 450
    assert needs_clarification(unstructured_long, green) is True

    # Short structured prompt (< 450 chars) still needs clarification
    short_structured = "## Goal\n- Build a voting app\n- Add search\n- Use SQLite"
    assert len(short_structured) < 450
    assert needs_clarification(short_structured, green) is True


@pytest.mark.parametrize(
    "goal",
    [
        "Build a used camera marketplace web app",
        "Build a community feature voting board",
        "Build a curated AI tools directory website",
        "Build a personal habit tracker dashboard",
        "Build a REST API microservice for invoice webhooks",
        "Build a Python CLI tool to convert CSV logs",
        "Build a collaborative recipe website",
    ],
)
def test_generate_clarifying_questions_heuristic_domains(goal: str) -> None:
    plan = generate_clarifying_questions(goal, project="demo", use_llm=False)
    assert plan["mode"] == "heuristic"
    assert isinstance(plan["goal_summary"], str) and plan["goal_summary"]
    questions = plan["questions"]
    assert len(questions) == 3
    for idx, q in enumerate(questions, start=1):
        assert q["id"] == idx
        assert isinstance(q["topic"], str) and q["topic"].strip()
        assert isinstance(q["question"], str) and q["question"].strip()
        assert isinstance(q["default"], str) and q["default"].strip()


def test_generate_clarifying_questions_llm_and_security_invariants(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("orchestrator.clarify.resolve_agy_bin", lambda: "/usr/local/bin/agy")

    inner = (
        "```json\n"
        + json.dumps(
            {
                "goal_summary": "Build a local coffee shop voting directory",
                "questions": [
                    {
                        "id": 99,
                        "topic": "Voting Model",
                        "question": "Should votes be anonymous per session or tied to user accounts?",
                        "default": "One upvote per shop per browser session with no login wall.",
                    },
                    {
                        "id": 100,
                        "topic": "Data & Persistence",
                        "question": "Should shops be seeded locally in SQLite or fetched from an external API?",
                        "default": "Local SQLite pre-seeded with 12 neighborhood coffee shops.",
                    },
                ],
            }
        )
        + "\n```"
    )
    mock_proc = MagicMock(returncode=0, stdout=json.dumps({"result": inner}), stderr="")
    calls: list[tuple[list[str], dict]] = []

    def fake_run(cmd, **kwargs):
        calls.append((cmd, kwargs))
        return mock_proc

    monkeypatch.setattr("orchestrator.clarify.subprocess.run", fake_run)

    plan = generate_clarifying_questions(
        "Build a coffee shop voting directory",
        project="beans",
        timeout_sec=12.5,
        use_llm=True,
    )

    assert len(calls) == 1
    cmd, kwargs = calls[0]
    assert "--dangerously-skip-permissions" not in cmd
    assert "--effort" in cmd and "low" in cmd
    assert "--output-format" in cmd and "json" in cmd
    assert kwargs["stdin"] == subprocess.DEVNULL
    assert kwargs["timeout"] == 12.5

    assert plan["mode"] == "llm"
    assert plan["fallback_reason"] == ""
    assert plan["goal_summary"] == "Build a local coffee shop voting directory"
    assert len(plan["questions"]) == 2
    assert [q["id"] for q in plan["questions"]] == [1, 2]


def test_generate_clarifying_questions_llm_failures_fallback_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("orchestrator.clarify.resolve_agy_bin", lambda: "/usr/local/bin/agy")

    # 1. Timeout -> heuristic fallback
    def raise_timeout(*a, **kw):
        raise subprocess.TimeoutExpired(cmd="agy", timeout=1.0)

    monkeypatch.setattr("orchestrator.clarify.subprocess.run", raise_timeout)
    plan1 = generate_clarifying_questions("Build a marketplace website", use_llm=True)
    assert plan1["mode"] == "heuristic"
    assert "timed out" in plan1["fallback_reason"].lower()
    assert len(plan1["questions"]) == 3

    # 2. Invalid question count (only 1 question) -> heuristic fallback
    bad_count = MagicMock(
        returncode=0,
        stdout=json.dumps(
            {
                "goal_summary": "Bad",
                "questions": [{"id": 1, "topic": "Only one", "question": "Q?", "default": "D"}],
            }
        ),
        stderr="",
    )
    monkeypatch.setattr("orchestrator.clarify.subprocess.run", lambda *a, **kw: bad_count)
    plan2 = generate_clarifying_questions("Build a tracker app", use_llm=True)
    assert plan2["mode"] == "heuristic"
    assert len(plan2["questions"]) == 3

    # 3. Missing default field -> heuristic fallback
    missing_default = MagicMock(
        returncode=0,
        stdout=json.dumps(
            {
                "goal_summary": "Bad",
                "questions": [
                    {"id": 1, "topic": "A", "question": "Q1?", "default": "D1"},
                    {"id": 2, "topic": "B", "question": "Q2?", "default": ""},
                ],
            }
        ),
        stderr="",
    )
    monkeypatch.setattr("orchestrator.clarify.subprocess.run", lambda *a, **kw: missing_default)
    plan3 = generate_clarifying_questions("Build a directory", use_llm=True)
    assert plan3["mode"] == "heuristic"
    assert len(plan3["questions"]) == 3

    # 4. Missing CLI binary -> heuristic fallback
    monkeypatch.setattr("orchestrator.clarify.resolve_agy_bin", lambda: None)
    plan4 = generate_clarifying_questions("Build a REST API", use_llm=True)
    assert plan4["mode"] == "heuristic"
    assert "not found" in plan4["fallback_reason"].lower()
    assert len(plan4["questions"]) == 3


def test_format_clarify_card_text_and_merge_prompt() -> None:
    plan = generate_clarifying_questions("Build a neighborhood voting board", project="votebox", use_llm=False)
    card = format_clarify_card_text(plan)
    assert plan["goal_summary"] in card
    assert f"1. **{plan['questions'][0]['topic']}:** {plan['questions'][0]['question']}" in card
    assert f"   *Default:* {plan['questions'][0]['default']}" in card
    assert "Build with Defaults" in card
    assert "Reply in this thread to answer or override any item" in card

    # Merge with defaults (None, empty, sentinel)
    for sentinel in (None, "", "   ", "__USE_DEFAULTS__"):
        merged_default = merge_clarification_into_prompt("Build a voting board", plan, sentinel)
        assert "Build a voting board" in merged_default
        assert "User chose Build with Defaults" in merged_default
        assert "SPEC.md" in merged_default
        assert plan["questions"][0]["default"] in merged_default

    # Merge with concrete user overrides
    merged_custom = merge_clarification_into_prompt(
        "Build a voting board",
        plan,
        "1. Allow up to 3 votes per user. Use defaults for the rest.",
    )
    assert "Build a voting board" in merged_custom
    assert "Allow up to 3 votes per user" in merged_custom
    assert "User chose Build with Defaults" not in merged_custom
    assert "unanswered items" in merged_custom
    assert "SPEC.md" in merged_custom
    assert "implement and test the full V1 end-to-end" in merged_custom


def test_merge_clarification_multi_stage_and_resolved_summary() -> None:
    plan = generate_clarifying_questions("Build a neighborhood voting board", project="votebox", use_llm=False)

    # 1. multi_stage=True writes SPEC.md and scopes strictly to the assigned stage (no full-V1 conflict!)
    merged_ms = merge_clarification_into_prompt(
        "Stage 1: Core Data Model & API for voting board",
        plan,
        "__USE_DEFAULTS__",
        multi_stage=True,
    )
    assert "SPEC.md" in merged_ms
    assert "Focus ONLY on your assigned stage" in merged_ms
    assert "implement and test the full V1 end-to-end" not in merged_ms

    # 2. format_resolved_clarification_summary expands defaults & never emits bare "Build with Defaults"
    for sentinel in (None, "", "   ", "__USE_DEFAULTS__", "Build with Defaults"):
        resolved_defaults = format_resolved_clarification_summary(plan, sentinel)
        assert "Build with Defaults" not in resolved_defaults
        assert plan["goal_summary"] in resolved_defaults
        for q in plan["questions"]:
            assert q["topic"] in resolved_defaults
            assert q["question"] in resolved_defaults
            assert q["default"] in resolved_defaults

    # 3. format_resolved_clarification_summary preserves both baseline defaults and custom user overrides
    resolved_custom = format_resolved_clarification_summary(
        plan,
        "1. Allow 3 votes per user. 2. Require email login.",
    )
    assert "Build with Defaults" not in resolved_custom
    assert "Allow 3 votes per user." in resolved_custom
    assert "Require email login." in resolved_custom
    for q in plan["questions"]:
        assert q["default"] in resolved_custom
