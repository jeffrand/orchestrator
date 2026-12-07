"""Pre-build Clarify Gate engine for greenfield repos and ambiguous build requests."""

from __future__ import annotations

import json
import logging
import re
import subprocess
from pathlib import Path
from typing import Any

from orchestrator.mention_router import _parse_json_object, build_agy_command, resolve_agy_bin

logger = logging.getLogger(__name__)

_SCAFFOLD_ENTRIES: frozenset[str] = frozenset(
    {
        ".git",
        ".orchestrator",
        ".worktrees",
        ".artifacts",
        ".gitignore",
        ".gitattributes",
        "LICENSE",
        "LICENSE.md",
        ".DS_Store",
    }
)

_STUB_README_MAX_BYTES = 250

_BYPASS_PHRASES_RE = re.compile(
    r"\b(?:"
    r"just\s+build\s+it"
    r"|just\s+build"
    r"|use\s+defaults?"
    r"|skip\s+questions?"
    r"|no\s+questions?"
    r"|don'?t\s+ask"
    r"|do\s+not\s+ask"
    r")\b",
    re.IGNORECASE,
)

_STRUCTURED_LINE_RE = re.compile(r"^\s*(?:[-*•]\s+\S|\d+[.)]\s+\S|#{1,6}\s+\S)")

_SPEC_PATH_TOKEN_RE = re.compile(
    r"(?:^|[\s`'\"(])([A-Za-z0-9_./~-]+\.(?:md|txt|yaml|yml))(?=$|[\s`'\",.):;!?])"
)
_SPEC_NAME_KEYWORD_RE = re.compile(
    r"(?:spec|prd|rfc|design|requirements?|architecture|plan|brief)",
    re.IGNORECASE,
)

_DOMAIN_MARKETPLACE_RE = re.compile(
    r"\b(?:marketplace|e-?commerce|storefront|shop|store|listings?|checkout|cart|booking|rentals?|buy\s+and\s+sell)\b",
    re.IGNORECASE,
)
_DOMAIN_VOTING_RE = re.compile(
    r"\b(?:vot(?:e|ing)|poll|polls|upvote|downvote|leaderboard|ranking|forum|community|social|feed|comments?)\b",
    re.IGNORECASE,
)
_DOMAIN_DIRECTORY_RE = re.compile(
    r"\b(?:directory|catalog(?:ue)?|finder|curated|bookmarks?|listings?\s+site|collection|explorer|guide|index\s+of)\b",
    re.IGNORECASE,
)
_DOMAIN_TRACKER_RE = re.compile(
    r"\b(?:tracker|dashboard|planner|kanban|todo|to-do|habit|budget|expense|crm|analytics|metrics|calendar|schedule)\b",
    re.IGNORECASE,
)
_DOMAIN_CLI_RE = re.compile(
    r"\b(?:cli|command[\s-]+line|terminal\s+(?:app|tool)|script|scraper|crawler|converter|parser)\b",
    re.IGNORECASE,
)
_DOMAIN_API_RE = re.compile(
    r"\b(?:api|rest\s+api|graphql|backend|microservice|webhook|endpoints?|sdk)\b",
    re.IGNORECASE,
)
_DOMAIN_WEB_RE = re.compile(
    r"\b(?:website|web[\s-]+app|webapp|landing\s+page|frontend|front[\s-]+end|web[\s-]+ui|web[\s-]+interface|site|portal)\b",
    re.IGNORECASE,
)


def is_greenfield_repo(repo_root: Path) -> bool:
    """Return True if `repo_root` has no real source files or project manifests.

    Ignores `/project-add` scaffold entries (`.git`, `.orchestrator`, `.worktrees`,
    `.artifacts`, `.gitignore`, `.gitattributes`, `LICENSE`, `LICENSE.md`, `.DS_Store`)
    and a stub `README.md` (`<= 250` bytes).
    """
    root = Path(repo_root)
    if not root.exists() or not root.is_dir():
        return True

    try:
        entries = list(root.iterdir())
    except OSError:
        return False

    for entry in entries:
        name = entry.name
        if name in _SCAFFOLD_ENTRIES:
            continue
        if name.lower() == "readme.md" and entry.is_file():
            try:
                if entry.stat().st_size <= _STUB_README_MAX_BYTES:
                    continue
            except OSError:
                return False
            return False
        # Any other file, manifest, or directory (src/, app/, public/, package.json, *.py, etc.)
        return False

    return True


def has_spec_artifact(repo_root: Path, prompt: str = "", raw_action: str = "") -> bool:
    """Return True if a spec/PRD already exists for this repo or is referenced by the prompt."""
    if (raw_action or "").strip().lower() == "explore_promote":
        return True

    root = Path(repo_root)
    if root.is_dir():
        for name in ("SPEC.md", "PRD.md", "spec.md", "prd.md"):
            if (root / name).is_file():
                return True
        explores_dir = root / ".orchestrator" / "explores"
        if explores_dir.is_dir():
            for spec_file in explores_dir.glob("*/SPEC.md"):
                if spec_file.is_file():
                    return True

    if prompt:
        for match in _SPEC_PATH_TOKEN_RE.finditer(prompt):
            raw_token = match.group(1).strip()
            if not raw_token or not _SPEC_NAME_KEYWORD_RE.search(raw_token):
                continue
            cand = Path(raw_token).expanduser()
            if cand.is_absolute():
                if cand.is_file():
                    return True
            else:
                if (root / cand).is_file():
                    return True

    return False


def _is_detailed_spec_prompt(prompt: str) -> bool:
    """Return True when the prompt is already a structured, detailed specification."""
    cleaned = (prompt or "").strip()
    if len(cleaned) < 450:
        return False
    structured_lines = sum(1 for line in cleaned.splitlines() if _STRUCTURED_LINE_RE.match(line))
    return structured_lines >= 3


def needs_clarification(
    prompt: str,
    repo_root: Path,
    *,
    cmd: str = "task",
    raw_action: str = "",
    explicit_clarify: bool | None = None,
    feedback_mode: bool = False,
) -> bool:
    """Decide whether a task should pause at the pre-build Clarify Gate."""
    if explicit_clarify is False:
        return False
    if explicit_clarify is True:
        return True

    if (cmd or "").strip().lower() != "task":
        return False

    if feedback_mode:
        return True

    if prompt and _BYPASS_PHRASES_RE.search(prompt):
        return False

    if not is_greenfield_repo(repo_root) or has_spec_artifact(repo_root, prompt, raw_action):
        return False

    if _is_detailed_spec_prompt(prompt):
        return False

    return True


def _summarize_goal(goal: str, project: str = "") -> str:
    cleaned = re.sub(r"\s+", " ", (goal or "").strip())
    if not cleaned:
        return f"Build V1 for {project}" if project else "Build V1 application"
    if len(cleaned) > 140:
        return cleaned[:137].rstrip() + "..."
    return cleaned


def _heuristic_clarifying_questions(goal: str, *, project: str = "") -> dict[str, Any]:
    """Generate 3 domain-aware high-leverage clarifying questions with concrete V1 defaults."""
    text = f"{goal or ''} {project or ''}".strip()
    summary = _summarize_goal(goal, project=project)

    if _DOMAIN_MARKETPLACE_RE.search(text):
        questions = [
            {
                "id": 1,
                "topic": "Core Flow & Roles",
                "question": "Which user flows must ship in V1 (browsing/search, submitting listings, saved items, or checkout)?",
                "default": "Public catalog browsing with category/price filters, listing detail pages, and a submit-listing form (no payment gateway in V1).",
            },
            {
                "id": 2,
                "topic": "Accounts & Trust",
                "question": "Do buyers/sellers need full authentication in V1, or is lightweight demo/guest mode fine?",
                "default": "Open guest browsing with a lightweight local profile switcher for posting and bookmarking listings.",
            },
            {
                "id": 3,
                "topic": "Persistence & Starter Data",
                "question": "Should we use local SQLite with realistic seeded listings or integrate an external database/API?",
                "default": "Local SQLite database pre-seeded with 10 realistic listings and full CRUD API + automated tests.",
            },
        ]
    elif _DOMAIN_VOTING_RE.search(text):
        questions = [
            {
                "id": 1,
                "topic": "Voting & Ranking Rules",
                "question": "How should voting work in V1 (one vote per item per user/session, live sorting, or comments)?",
                "default": "One toggleable upvote per item per session, instant tally updates, and sort by Top / Newest.",
            },
            {
                "id": 2,
                "topic": "Submissions & Moderation",
                "question": "Can anyone submit new entries immediately, or do you need user accounts and an approval queue?",
                "default": "Open submission form with input validation and duplicate checks; no login wall or admin moderation queue in V1.",
            },
            {
                "id": 3,
                "topic": "Tech Stack & Persistence",
                "question": "Any stack preference, or should we build a self-contained full-stack web app backed by SQLite?",
                "default": "Self-contained web app with REST API, SQLite persistence, and seeded starter items ready to vote on immediately.",
            },
        ]
    elif _DOMAIN_DIRECTORY_RE.search(text):
        questions = [
            {
                "id": 1,
                "topic": "Discovery & Filters",
                "question": "What search, category, tag, or sorting controls matter most for finding entries quickly?",
                "default": "Instant keyword search, multi-tag category chips, sort options, and an expandable detail view per entry.",
            },
            {
                "id": 2,
                "topic": "Content & Submissions",
                "question": "Should the directory start curated-only or also include a community submit form?",
                "default": "Pre-populated with 12–15 realistic curated entries plus a lightweight 'Submit Entry' form persisted to SQLite.",
            },
            {
                "id": 3,
                "topic": "Architecture & Stack",
                "question": "Do you have a preferred web framework, or should we use a lightweight single-repo stack?",
                "default": "Clean full-stack web app with responsive card grid, local SQLite backend, and zero paid external services.",
            },
        ]
    elif _DOMAIN_TRACKER_RE.search(text):
        questions = [
            {
                "id": 1,
                "topic": "Core Entities & States",
                "question": "What items and workflow fields should V1 track (statuses, priorities, dates, tags, or numeric metrics)?",
                "default": "Create, edit, complete, and archive items with status, category tags, due date, and top-line summary KPIs.",
            },
            {
                "id": 2,
                "topic": "Primary Views",
                "question": "Do you prefer a list/table view, a kanban/status board, or summary charts in V1?",
                "default": "Primary filterable list + status tabs, quick-add bar, and a compact summary chart/progress panel.",
            },
            {
                "id": 3,
                "topic": "Storage & Workspace Scope",
                "question": "Is a single-user local workspace with SQLite enough for V1, or do you need multi-user auth?",
                "default": "Single-user local SQLite workspace preloaded with sample data and JSON/CSV export.",
            },
        ]
    elif _DOMAIN_CLI_RE.search(text) and not _DOMAIN_WEB_RE.search(text):
        questions = [
            {
                "id": 1,
                "topic": "Command Interface & Inputs",
                "question": "What subcommands and input sources (files, stdin, URLs, or flags) should V1 support?",
                "default": "Clean subcommand CLI with `--help`, file path and stdin support, and sensible flag defaults.",
            },
            {
                "id": 2,
                "topic": "Output & Exit Behavior",
                "question": "Do you need machine-readable JSON output in addition to human-readable terminal formatting?",
                "default": "Concise human-readable output by default plus a `--json` flag and clear non-zero exit codes on errors.",
            },
            {
                "id": 3,
                "topic": "Runtime & Packaging",
                "question": "Any language or dependency constraints for the CLI?",
                "default": "Python CLI with minimal dependencies, clean module entrypoint, and automated end-to-end CLI tests.",
            },
        ]
    elif _DOMAIN_API_RE.search(text) and not _DOMAIN_WEB_RE.search(text):
        questions = [
            {
                "id": 1,
                "topic": "Endpoints & Contract",
                "question": "Which core resources and operations should the V1 API expose (REST CRUD, webhooks, or GraphQL)?",
                "default": "RESTful JSON API with CRUD endpoints for the core resource, `/health`, and auto-generated OpenAPI docs.",
            },
            {
                "id": 2,
                "topic": "Storage & Auth",
                "question": "What persistence layer and auth mechanism do you want in V1?",
                "default": "SQLite persistence behind a clean repository layer with optional bearer API-key auth disabled by default for local dev.",
            },
            {
                "id": 3,
                "topic": "Validation & Reliability",
                "question": "Are there specific rate limits, pagination rules, or external integrations required for V1?",
                "default": "Strict schema validation, cursor/limit pagination, consistent JSON error envelopes, and full pytest API coverage.",
            },
        ]
    else:
        questions = [
            {
                "id": 1,
                "topic": "Core V1 Scope",
                "question": "What is the #1 end-to-end user flow that must work in V1, and what can wait for V2?",
                "default": "Focused V1 delivering the complete primary user flow with interactive controls and realistic starter data.",
            },
            {
                "id": 2,
                "topic": "Architecture & Stack",
                "question": "Do you have a preferred frontend/backend stack and storage layer?",
                "default": "Lightweight full-stack web app with clean local API, SQLite persistence, and zero external paid services.",
            },
            {
                "id": 3,
                "topic": "Accounts & Access",
                "question": "Does V1 need user accounts/roles, or should it work immediately without a login wall?",
                "default": "No login wall in V1 — single local workspace ready to use immediately on first load.",
            },
        ]

    return {
        "goal_summary": summary,
        "questions": questions,
        "mode": "heuristic",
        "fallback_reason": "",
    }


def _build_clarify_llm_prompt(goal: str, *, project: str = "") -> str:
    payload = json.dumps(
        {
            "goal": (goal or "").strip(),
            "project": (project or "").strip() or None,
        },
        ensure_ascii=False,
    )
    return (
        "You are a senior product-minded staff engineer preparing a brief pre-build clarification card "
        "for a greenfield coding task.\n"
        "Do NOT run tools, inspect files, or write code. Output ONLY a single strict JSON object.\n\n"
        "Output schema:\n"
        "{\n"
        '  "goal_summary": "<concise 1-line summary of what will be built>",\n'
        '  "questions": [\n'
        '    {"id": 1, "topic": "<2-4 word topic>", "question": "<sharp question>", "default": "<concrete opinionated V1 default>"}\n'
        "  ]\n"
        "}\n\n"
        "Rules:\n"
        "- Generate 2 to 4 high-leverage product or architecture questions (scope, core user flow, data/persistence, auth/roles, stack/integrations).\n"
        "- NEVER ask cosmetic or trivia questions (no font picks, color hexes, button styling, logo design, or naming bikeshedding).\n"
        "- Every question MUST include a concrete, self-contained V1 `default` so clicking 'Build with Defaults' immediately produces a strong V1.\n"
        "- Keep each question and default crisp and concise (1 sentence each).\n\n"
        f"Input:\n{payload}\n"
    )


def _extract_clarify_llm_payload(stdout: str) -> dict[str, Any] | None:
    outer = _parse_json_object(stdout)
    if not outer:
        return None
    if isinstance(outer.get("questions"), list):
        return outer
    for key in ("result", "response", "content", "text", "output", "message"):
        val = outer.get(key)
        if isinstance(val, dict) and isinstance(val.get("questions"), list):
            return val
        if isinstance(val, str):
            inner = _parse_json_object(val)
            if inner and isinstance(inner.get("questions"), list):
                return inner
    return None


def _validate_clarify_plan(data: dict[str, Any], goal: str, *, project: str = "") -> dict[str, Any] | None:
    raw_questions = data.get("questions")
    if not isinstance(raw_questions, list) or not (2 <= len(raw_questions) <= 4):
        return None

    normalized: list[dict[str, Any]] = []
    for idx, item in enumerate(raw_questions, start=1):
        if not isinstance(item, dict):
            return None
        topic = str(item.get("topic") or "").strip()
        question = str(item.get("question") or "").strip()
        default = str(item.get("default") or "").strip()
        if not topic or not question or not default:
            return None
        normalized.append(
            {
                "id": idx,
                "topic": topic,
                "question": question,
                "default": default,
            }
        )

    raw_summary = str(data.get("goal_summary") or "").strip()
    summary = re.sub(r"\s+", " ", raw_summary) if raw_summary else _summarize_goal(goal, project=project)
    return {
        "goal_summary": summary,
        "questions": normalized,
        "mode": "llm",
        "fallback_reason": "",
    }


def generate_clarifying_questions(
    goal: str,
    *,
    project: str = "",
    timeout_sec: float = 20.0,
    use_llm: bool = True,
) -> dict[str, Any]:
    """Generate 2-4 high-leverage clarifying questions with concrete defaults (LLM + heuristic fallback)."""
    fallback_reason = ""
    if use_llm:
        agy_bin = resolve_agy_bin()
        if not agy_bin:
            fallback_reason = "agy binary not found"
            logger.warning("generate_clarifying_questions falling back to heuristic: %s", fallback_reason)
        else:
            prompt = _build_clarify_llm_prompt(goal, project=project)
            cmd = build_agy_command(
                agy_bin,
                prompt,
                output_format="json",
                effort="low",
                skip_permissions=False,
            )
            try:
                proc = subprocess.run(
                    cmd,
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=timeout_sec,
                    check=False,
                )
                if proc.returncode != 0:
                    stderr_snip = (proc.stderr or "").strip()[:200]
                    fallback_reason = f"LLM exited with code {proc.returncode}" + (
                        f": {stderr_snip}" if stderr_snip else ""
                    )
                    logger.warning("generate_clarifying_questions falling back to heuristic: %s", fallback_reason)
                elif not proc.stdout:
                    fallback_reason = "LLM returned empty stdout"
                    logger.warning("generate_clarifying_questions falling back to heuristic: %s", fallback_reason)
                else:
                    parsed = _extract_clarify_llm_payload(proc.stdout)
                    if not parsed:
                        fallback_reason = "LLM output failed JSON extraction"
                        logger.warning("generate_clarifying_questions falling back to heuristic: %s", fallback_reason)
                    else:
                        validated = _validate_clarify_plan(parsed, goal, project=project)
                        if validated is not None:
                            validated["fallback_reason"] = ""
                            return validated
                        fallback_reason = "LLM output failed schema validation"
                        logger.warning("generate_clarifying_questions falling back to heuristic: %s", fallback_reason)
            except subprocess.TimeoutExpired:
                fallback_reason = f"LLM timed out after {timeout_sec}s"
                logger.warning("generate_clarifying_questions falling back to heuristic: %s", fallback_reason)
            except (OSError, ValueError) as exc:
                fallback_reason = f"LLM invocation error: {exc}"
                logger.warning("generate_clarifying_questions falling back to heuristic: %s", fallback_reason)

    res = _heuristic_clarifying_questions(goal, project=project)
    res["fallback_reason"] = fallback_reason
    return res


def format_clarify_card_text(plan: dict[str, Any]) -> str:
    """Format a clarifying plan into a concise Discord-ready markdown body."""
    goal_summary = re.sub(r"\s+", " ", str(plan.get("goal_summary") or "").strip())
    lines: list[str] = []
    if goal_summary:
        lines.append(f"**Goal:** {goal_summary}")
        lines.append("")

    questions = plan.get("questions") or []
    for idx, q in enumerate(questions, start=1):
        if not isinstance(q, dict):
            continue
        qid = q.get("id") or idx
        topic = str(q.get("topic") or f"Decision {idx}").strip()
        question = str(q.get("question") or "").strip()
        default = str(q.get("default") or "").strip()
        lines.append(f"{qid}. **{topic}:** {question}")
        if default:
            lines.append(f"   *Default:* {default}")

    if lines:
        lines.append("")
    lines.append(
        "*Reply in this thread to answer or override any item, or click **Build with Defaults** to start immediately.*"
    )
    return "\n".join(lines)


def _is_defaults_answer(user_answers: str | None) -> bool:
    cleaned = (user_answers or "").strip()
    return not cleaned or cleaned.lower() in {"__use_defaults__", "build with defaults"}


def format_resolved_clarification_summary(
    plan: dict[str, Any],
    user_answers: str | None = None,
) -> str:
    """Format all clarified questions and resolved defaults/overrides for downstream plan stages.

    Never emits a bare "Build with Defaults" placeholder; instead expands every
    question and its agreed default (plus any user overrides) so Stages 2..N
    inherit full architectural context.
    """
    goal_summary = re.sub(r"\s+", " ", str(plan.get("goal_summary") or "").strip())
    questions = plan.get("questions") or []
    cleaned_answers = (user_answers or "").strip()
    use_defaults = _is_defaults_answer(cleaned_answers)

    lines: list[str] = []
    if goal_summary:
        lines.append(f"**Goal:** {goal_summary}")

    q_lines: list[str] = []
    for idx, q in enumerate(questions, start=1):
        if not isinstance(q, dict):
            continue
        qid = q.get("id") or idx
        topic = str(q.get("topic") or f"Decision {idx}").strip()
        question = str(q.get("question") or "").strip()
        default = str(q.get("default") or "").strip()
        if use_defaults:
            q_lines.append(f"{qid}. **{topic}** ({question})\n   - Decision: {default}")
        else:
            q_lines.append(f"{qid}. **{topic}** ({question})\n   - Baseline default: {default}")

    if q_lines:
        if lines:
            lines.append("")
        header = (
            "**Agreed Decisions (stated defaults adopted):**"
            if use_defaults
            else "**Clarifying Questions & Baseline Defaults:**"
        )
        lines.append(header)
        lines.extend(q_lines)

    if not use_defaults:
        if lines:
            lines.append("")
        lines.append("**User Answers & Overrides (apply where specified; baseline defaults apply to unanswered items):**")
        lines.append(cleaned_answers)

    return "\n".join(lines).strip()


def merge_clarification_into_prompt(
    original_prompt: str,
    plan: dict[str, Any],
    user_answers: str | None = None,
    *,
    multi_stage: bool = False,
) -> str:
    """Combine the original prompt, stated defaults, and user answers into a build-ready prompt."""
    base_prompt = (original_prompt or "").strip()
    questions = plan.get("questions") or []

    qa_lines: list[str] = []
    for idx, q in enumerate(questions, start=1):
        if not isinstance(q, dict):
            continue
        qid = q.get("id") or idx
        topic = str(q.get("topic") or f"Decision {idx}").strip()
        question = str(q.get("question") or "").strip()
        default = str(q.get("default") or "").strip()
        qa_lines.append(f"{qid}. {topic}: {question}\n   Default: {default}")

    cleaned_answers = (user_answers or "").strip()
    use_defaults = _is_defaults_answer(cleaned_answers)

    sections: list[str] = [
        "## Original Request",
        base_prompt,
    ]
    if qa_lines:
        sections.extend(
            [
                "",
                "## Pre-Build Clarifying Questions & Stated Defaults",
                "\n".join(qa_lines),
            ]
        )

    if use_defaults:
        sections.extend(
            [
                "",
                "## User Decisions",
                "User chose Build with Defaults. Adopt every stated default above without asking further clarifying questions.",
            ]
        )
    else:
        sections.extend(
            [
                "",
                "## User Answers & Overrides",
                cleaned_answers,
                "",
                "Apply all user overrides/answers above, and use the stated defaults for any unanswered items.",
            ]
        )

    if multi_stage:
        directive = (
            "Before writing application code, create `SPEC.md` at the repository root capturing the agreed V1 "
            "goals, scope, architecture, and decisions above. Focus ONLY on your assigned stage's scope and "
            "verification criteria — leave subsequent stages for follow-up tasks."
        )
    else:
        directive = (
            "Before writing application code, create `SPEC.md` at the repository root capturing the agreed V1 "
            "goals, scope, architecture, and decisions above, then implement and test the full V1 end-to-end."
        )

    sections.extend(
        [
            "",
            "## Implementation Directive",
            directive,
        ]
    )
    return "\n".join(sections).strip()
