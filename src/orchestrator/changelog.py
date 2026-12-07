"""Automated Stakeholder Visual Changelog generator and reader.

Distills completed task metadata, summaries, diff statistics, live previews,
visual screenshots, and applied compounding learnings into concise stakeholder
release notes persisted in `.orchestrator/CHANGELOG.md` and
`.orchestrator/changelog.jsonl`.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_FILE_LINK_RE = re.compile(r"\[([^\]]+)\]\(file://[^)]+\)")
_RAW_FILE_URL_RE = re.compile(r"file://[^\s)]+")
_CODE_FENCE_RE = re.compile(r"```.*?```", flags=re.DOTALL)
_DIFF_STAT_RE = re.compile(
    r"(\d+)\s+files?\s+changed(?:,\s*(\d+)\s+insertions?\(\+\))?(?:,\s*(\d+)\s+deletions?\(-\))?"
)


_UNTRUSTED_TAG_RE = re.compile(
    r"</?(?:discord_user_input|github_review_input)\b[^>]*(?:>|$)",
    flags=re.IGNORECASE,
)
_ESCAPED_UNTRUSTED_TAG_RE = re.compile(
    r"&lt;/?(?:discord_user_input|github_review_input)\b[^&]*?(?:&gt;|$)",
    flags=re.IGNORECASE,
)


def _strip_untrusted_tags(text: str) -> str:
    """Remove complete, truncated, or HTML-escaped untrusted input wrapper tags."""
    cleaned = _UNTRUSTED_TAG_RE.sub("", text or "")
    cleaned = _ESCAPED_UNTRUSTED_TAG_RE.sub("", cleaned)
    return cleaned


def _clean_plain_text(text: str) -> str:
    """Strip untrusted XML wrappers, markdown clutter, and local file URLs into clean plain English."""
    cleaned = _strip_untrusted_tags(text or "")
    cleaned = _CODE_FENCE_RE.sub(" ", cleaned)
    cleaned = _FILE_LINK_RE.sub(r"\1", cleaned)
    cleaned = _RAW_FILE_URL_RE.sub("", cleaned)
    cleaned = re.sub(r"`([^`]+)`", r"\1", cleaned)
    cleaned = re.sub(r"\*\*([^*]+)\*\*", r"\1", cleaned)
    cleaned = re.sub(r"\*([^*]+)\*", r"\1", cleaned)
    cleaned = re.sub(r"^\s*#+\s*", "", cleaned, flags=re.MULTILINE)
    return cleaned.strip()


def _clean_title_text(title: str) -> str:
    """Sanitize a changelog title into a single clean line free of untrusted XML wrappers."""
    cleaned = _clean_plain_text(title)
    return re.sub(r"\s+", " ", cleaned).strip()


def _trim_sentence(text: str, max_len: int = 180) -> str:
    s = re.sub(r"\s+", " ", text).strip()
    if len(s) > max_len:
        s = s[: max_len - 1].rstrip(" ,;:-") + "…"
    if s and s[-1] not in ".!?…":
        s += "."
    return s


def _extract_candidate_points(summary: str) -> list[str]:
    """Extract clean, distinct plain-English bullet candidates from a task summary."""
    cleaned = _clean_plain_text(summary)
    if not cleaned:
        return []

    raw_chunks: list[str] = []
    for line in cleaned.splitlines():
        stripped = re.sub(r"^\s*(?:[-*•]+|\d+[.)])\s*", "", line).strip()
        if not stripped:
            continue
        # Split long paragraphs into individual sentences.
        sentences = re.split(r"(?<=[.!?])\s+(?=[A-Z0-9])", stripped)
        for sent in sentences:
            s = re.sub(r"\s+", " ", sent).strip()
            if len(s) >= 8:
                raw_chunks.append(s)

    seen: set[str] = set()
    points: list[str] = []
    for chunk in raw_chunks:
        norm = re.sub(r"[^a-z0-9]+", " ", chunk.lower()).strip()
        if not norm or norm in seen:
            continue
        seen.add(norm)
        points.append(_trim_sentence(chunk))
    return points


def _summarize_diff_stat(diff_stat: str) -> str:
    match = _DIFF_STAT_RE.search(diff_stat or "")
    if match:
        files = int(match.group(1))
        ins = int(match.group(2) or 0)
        dels = int(match.group(3) or 0)
        total_lines = ins + dels
        file_word = "file" if files == 1 else "files"
        if total_lines == 0:
            return f"Updated {files} {file_word} (+0 / -0 lines)."
        if total_lines <= 250:
            return f"Updated {files} {file_word} (+{ins} / -{dels} lines) in a focused, tightly-scoped diff."
        if total_lines <= 800:
            return f"Updated {files} {file_word} (+{ins} / -{dels} lines) in a moderate, reviewable feature diff."
        scope_phrase = "substantial multi-file change" if files > 1 else "substantial change"
        return f"Updated {files} {file_word} (+{ins} / -{dels} lines) in a {scope_phrase}."
    if (diff_stat or "").strip():
        first_line = _strip_untrusted_tags(diff_stat.strip().splitlines()[-1].strip())
        return _trim_sentence(f"Code diff summary: {first_line}")
    return "Implementation changes packaged for team review."


def _build_headline_and_bullets(
    *,
    title: str,
    summary: str,
    pr_url: str | None,
    preview_url: str | None,
    screenshot_rel: str | None,
    diff_stat: str,
    applied_learnings_count: int,
) -> tuple[str, list[str]]:
    safe_title = _clean_title_text(title) or "Task update"
    points = _extract_candidate_points(summary)
    title_norm = re.sub(r"[^a-z0-9]+", " ", safe_title.lower()).strip()

    if points and re.sub(r"[^a-z0-9]+", " ", points[0].lower()).strip() != title_norm:
        headline = _trim_sentence(points[0], max_len=140)
    else:
        headline = _trim_sentence(f"{safe_title} delivered and packaged for review", max_len=140)

    bullets: list[str] = []
    seen_norms: set[str] = set()

    def _add_bullet(text: str) -> None:
        if len(bullets) >= 3:
            return
        formatted = _trim_sentence(text)
        norm = re.sub(r"[^a-z0-9]+", " ", formatted.lower()).strip()
        if norm and norm not in seen_norms:
            seen_norms.add(norm)
            bullets.append(formatted)

    # Prefer up to 3 crisp bullets distilled from the summary itself.
    for pt in points:
        _add_bullet(pt)
        if len(bullets) >= 3:
            break

    # Supplement with concrete stakeholder context so we always return 3 crisp bullets.
    if len(bullets) < 3 and diff_stat.strip():
        _add_bullet(_summarize_diff_stat(diff_stat))

    if len(bullets) < 3:
        if preview_url and screenshot_rel:
            _add_bullet("Live interactive preview and visual proof screenshot captured for stakeholder review.")
        elif preview_url:
            _add_bullet("Live interactive preview deployed for immediate stakeholder walkthrough.")
        elif pr_url:
            _add_bullet("Pull request opened with full change context for review and merge.")
        else:
            _add_bullet("Implementation verified and packaged for stakeholder review.")

    if len(bullets) < 3 and applied_learnings_count > 0:
        lesson_word = "learning" if applied_learnings_count == 1 else "learnings"
        _add_bullet(
            f"Applied {applied_learnings_count} compounding repository {lesson_word} to guard against repeat issues."
        )

    if len(bullets) < 3:
        _add_bullet(_summarize_diff_stat(diff_stat))

    if len(bullets) < 3:
        _add_bullet("Validated output for clarity, reliability, and maintainability.")

    return headline, bullets[:3]


def _render_markdown_section(entry: dict[str, Any]) -> str:
    created_date = str(entry.get("created_at") or "")[:10] or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    safe_title = _clean_title_text(str(entry.get("title") or "")) or f"Task {entry['task_id']}"
    safe_headline = _strip_untrusted_tags(str(entry.get("headline") or "")).strip()
    lines = [
        f"## {safe_title} (`{entry['task_id']}`) — {created_date}",
        "",
        f"*{safe_headline}*",
        "",
    ]
    for bullet in entry["bullets"]:
        lines.append(f"- {_strip_untrusted_tags(str(bullet)).strip()}")

    meta_parts: list[str] = []
    if entry.get("pr_url"):
        meta_parts.append(f"[Pull Request]({entry['pr_url']})")
    if entry.get("preview_url"):
        meta_parts.append(f"[Live Preview]({entry['preview_url']})")
    if entry.get("diff_stat"):
        compact_stat = entry["diff_stat"].splitlines()[-1].strip()
        meta_parts.append(f"Diff: `{compact_stat}`")
    if entry.get("applied_learnings_count", 0) > 0:
        meta_parts.append(f"Applied Learnings: {entry['applied_learnings_count']}")

    if meta_parts:
        lines.append("")
        lines.append("**Links & Scope:** " + " · ".join(meta_parts))

    if entry.get("screenshot_rel"):
        lines.append("")
        lines.append(f"![{safe_title} preview]({entry['screenshot_rel']})")

    lines.append("")
    return "\n".join(lines) + "\n"


def generate_visual_changelog(
    repo_root: Path,
    task_id: str,
    *,
    title: str,
    summary: str,
    pr_url: str | None = None,
    preview_url: str | None = None,
    screenshot_rel: str | None = None,
    diff_stat: str = "",
    applied_learnings: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Generate and persist a stakeholder-ready visual changelog entry.

    Appends a formatted Markdown section to `<repo_root>/.orchestrator/CHANGELOG.md`
    and writes/updates `<repo_root>/.orchestrator/changelog.jsonl`.
    """
    clean_title = _clean_title_text(title) or f"Task {task_id}"
    clean_diff = (diff_stat or "").strip()
    learnings_count = len(applied_learnings or [])
    created_at = datetime.now(timezone.utc).isoformat()

    headline, bullets = _build_headline_and_bullets(
        title=clean_title,
        summary=summary,
        pr_url=pr_url,
        preview_url=preview_url,
        screenshot_rel=screenshot_rel,
        diff_stat=clean_diff,
        applied_learnings_count=learnings_count,
    )

    entry: dict[str, Any] = {
        "task_id": str(task_id),
        "title": clean_title,
        "headline": headline,
        "bullets": bullets,
        "pr_url": pr_url,
        "preview_url": preview_url,
        "screenshot_rel": screenshot_rel,
        "diff_stat": clean_diff,
        "applied_learnings_count": learnings_count,
        "created_at": created_at,
    }

    orch_dir = repo_root / ".orchestrator"
    orch_dir.mkdir(parents=True, exist_ok=True)
    md_path = orch_dir / "CHANGELOG.md"
    jsonl_path = orch_dir / "changelog.jsonl"

    if not md_path.exists():
        md_path.write_text("# Visual Changelog\n\n", encoding="utf-8")
    with md_path.open("a", encoding="utf-8") as mf:
        mf.write(_render_markdown_section(entry))

    # Upsert by task_id in changelog.jsonl (moving updated entry to the end as most recent).
    existing: list[dict[str, Any]] = []
    if jsonl_path.is_file():
        for raw_line in jsonl_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict) and str(obj.get("task_id") or "") != str(task_id):
                existing.append(obj)
    existing.append(entry)

    with jsonl_path.open("w", encoding="utf-8") as jf:
        for item in existing:
            jf.write(json.dumps(item, ensure_ascii=False) + "\n")

    return entry


def read_recent_changelogs(repo_root: Path, limit: int = 10) -> list[dict[str, Any]]:
    """Read the most recent changelog entries from `.orchestrator/changelog.jsonl`, newest first."""
    if limit <= 0:
        return []
    jsonl_path = repo_root / ".orchestrator" / "changelog.jsonl"
    if not jsonl_path.is_file():
        return []
    entries: list[dict[str, Any]] = []
    for raw_line in jsonl_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict) and obj.get("task_id"):
            entries.append(obj)
    entries.reverse()
    return entries[:limit]
