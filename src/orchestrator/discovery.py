"""Throwaway Prototype Discovery Engine (Phase 3).

Generates product tradeoff questions, builds two genuinely distinct interactive
HTML+CSS+JS throwaway prototypes (Option A: High-Velocity Power Workspace;
Option B: Calm Guided Editorial Experience), serves both live via PreviewManager,
and promotes a winning option into a production-ready SPEC.md + task prompt.
"""

from __future__ import annotations

import concurrent.futures
import html as html_lib
import json
import logging
import os
import re
import shutil
import subprocess
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import redis as sync_redis

from orchestrator.config import OrchestratorConfig
from orchestrator.mention_router import build_agy_command, resolve_agy_bin
from orchestrator.preview import PreviewManager

logger = logging.getLogger(__name__)

EXPLORES_REDIS_KEY = "discord:explores"
DEFAULT_EXPLORE_LLM_TIMEOUT_SEC = 110.0
MIN_LLM_HTML_CHARS = 800

_POOLS: dict[str, sync_redis.ConnectionPool] = {}
_SLUG_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_TITLE_SMALL_WORDS = frozenset(
    {
        "a",
        "an",
        "and",
        "as",
        "at",
        "by",
        "for",
        "from",
        "in",
        "into",
        "of",
        "on",
        "or",
        "per",
        "the",
        "to",
        "via",
        "vs",
        "with",
    }
)
_TITLE_SPECIAL_CASE: dict[str, str] = {
    "ai": "AI",
    "api": "API",
    "apis": "APIs",
    "b2b": "B2B",
    "b2c": "B2C",
    "ci": "CI",
    "cd": "CD",
    "cli": "CLI",
    "crm": "CRM",
    "css": "CSS",
    "csv": "CSV",
    "db": "DB",
    "dns": "DNS",
    "html": "HTML",
    "http": "HTTP",
    "https": "HTTPS",
    "id": "ID",
    "ids": "IDs",
    "ios": "iOS",
    "ip": "IP",
    "js": "JS",
    "json": "JSON",
    "kpi": "KPI",
    "kpis": "KPIs",
    "llm": "LLM",
    "llms": "LLMs",
    "mcp": "MCP",
    "ml": "ML",
    "oauth": "OAuth",
    "okrs": "OKRs",
    "ops": "Ops",
    "pdf": "PDF",
    "pr": "PR",
    "prs": "PRs",
    "qa": "QA",
    "rbac": "RBAC",
    "rest": "REST",
    "saas": "SaaS",
    "sdk": "SDK",
    "sla": "SLA",
    "sql": "SQL",
    "sso": "SSO",
    "ts": "TS",
    "ui": "UI",
    "url": "URL",
    "urls": "URLs",
    "ux": "UX",
    "v1": "V1",
    "v2": "V2",
}
_HTML_FENCE_RE = re.compile(
    r"```(?:html)?\s*(<!doctype\s+html.*?</html>|<html.*?</html>)\s*```",
    flags=re.IGNORECASE | re.DOTALL,
)
_TITLE_TAG_RE = re.compile(r"<title[^>]*>(.*?)</title>", flags=re.IGNORECASE | re.DOTALL)
_ERROR_TITLE_RE = re.compile(
    r"^\s*(?:"
    r"error(?:\s*[:\-–—]\s*.*|\s+\d{3}\b.*)?"
    r"|http\s+[45]\d\d\b.*"
    r"|[45]\d\d\s+(?:bad\s+request|unauthorized|forbidden|not\s+found|method\s+not\s+allowed|"
    r"too\s+many\s+requests|internal\s+server\s+error|bad\s+gateway|service\s+unavailable|"
    r"gateway\s+time-?out|error)\b.*"
    r"|[45]\d\d"
    r"|bad\s+gateway"
    r"|internal\s+server\s+error"
    r"|service\s+unavailable"
    r"|gateway\s+time-?out"
    r"|page\s+not\s+found"
    r"|not\s+found"
    r"|access\s+denied"
    r"|forbidden"
    r"|something\s+went\s+wrong"
    r")\s*$",
    flags=re.IGNORECASE,
)
_ERROR_H1_RE = re.compile(
    r"<h1[^>]*>\s*(?:"
    r"error(?:\s+\d{3})?"
    r"|http\s+[45]\d\d(?:\s+[^<]{0,40})?"
    r"|[45]\d\d(?:\s+(?:error|bad\s+gateway|not\s+found|internal\s+server\s+error|"
    r"service\s+unavailable|forbidden|unauthorized))?"
    r"|bad\s+gateway|internal\s+server\s+error|service\s+unavailable|gateway\s+time-?out|"
    r"page\s+not\s+found|not\s+found|access\s+denied|something\s+went\s+wrong"
    r")\s*</h1>",
    flags=re.IGNORECASE,
)
_STOPWORDS = frozenset(
    {
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "build",
        "by",
        "create",
        "design",
        "experience",
        "feature",
        "flow",
        "for",
        "from",
        "in",
        "into",
        "is",
        "it",
        "make",
        "new",
        "of",
        "on",
        "or",
        "our",
        "page",
        "prototype",
        "that",
        "the",
        "this",
        "to",
        "ui",
        "ux",
        "with",
    }
)


def _redis_client(redis_url: str) -> sync_redis.Redis:
    pool = _POOLS.get(redis_url)
    if pool is None:
        pool = sync_redis.ConnectionPool.from_url(
            redis_url, decode_responses=True, max_connections=16
        )
        _POOLS[redis_url] = pool
    return sync_redis.Redis(connection_pool=pool)


def _slugify(text: str, max_len: int = 24) -> str:
    slug = _SLUG_NON_ALNUM_RE.sub("-", (text or "").lower()).strip("-")
    if not slug:
        return "idea"
    return slug[:max_len].strip("-") or "idea"


def _extract_focus_terms(goal: str) -> list[str]:
    words = [w for w in _SLUG_NON_ALNUM_RE.split((goal or "").lower()) if len(w) >= 3 and w not in _STOPWORDS]
    deduped = list(dict.fromkeys(words))
    return deduped[:6]


def _format_display_title(goal: str) -> str:
    """Format a goal string into crisp Title Case while preserving acronyms and intentional casing."""
    clean = re.sub(r"\s+", " ", (goal or "").strip())
    if not clean:
        return "Product Prototype Exploration"

    tokens = clean.split(" ")
    last_idx = len(tokens) - 1

    def _title_part(part: str, *, is_edge: bool) -> str:
        match = re.match(r"^([^A-Za-z0-9]*)([A-Za-z0-9']+)([^A-Za-z0-9]*)$", part)
        if not match:
            return part
        lead, core, trail = match.groups()
        low = core.lower()
        if low in _TITLE_SPECIAL_CASE:
            return f"{lead}{_TITLE_SPECIAL_CASE[low]}{trail}"
        # Preserve intentional mixed-case brand/tech names (e.g., GitHub, GraphQL, TypeScript)
        if any(ch.isupper() for ch in core[1:]):
            return f"{lead}{core}{trail}"
        if not is_edge and low in _TITLE_SMALL_WORDS:
            return f"{lead}{low}{trail}"
        return f"{lead}{core[0].upper()}{core[1:].lower()}{trail}"

    formatted: list[str] = []
    for idx, token in enumerate(tokens):
        is_edge = idx == 0 or idx == last_idx
        if "-" in token and not token.startswith("-") and not token.endswith("-"):
            subparts = token.split("-")
            formatted.append(
                "-".join(
                    _title_part(sp, is_edge=(is_edge or i == 0 or i == len(subparts) - 1))
                    for i, sp in enumerate(subparts)
                )
            )
        else:
            formatted.append(_title_part(token, is_edge=is_edge))
    return " ".join(formatted)


def _resolve_explore_llm_timeout(timeout_sec: float | None = None) -> float:
    if timeout_sec is not None:
        return max(1.0, float(timeout_sec))
    raw = os.environ.get("ORCHESTRATOR_EXPLORE_LLM_TIMEOUT", "").strip()
    if raw:
        try:
            parsed = float(raw)
            if parsed > 0:
                return parsed
        except ValueError:
            pass
    return DEFAULT_EXPLORE_LLM_TIMEOUT_SEC


def _is_valid_interactive_html(candidate: str) -> bool:
    """Verify extracted HTML is a substantial, styled, interactive document and not an error page."""
    text = (candidate or "").strip()
    if len(text) < MIN_LLM_HTML_CHARS:
        return False
    low = text.lower()
    if "<html" not in low or "</html>" not in low:
        return False
    if "<style" not in low or "</style>" not in low:
        return False
    if "<script" not in low or "</script>" not in low:
        return False
    if "traceback (most recent call last)" in low:
        return False
    title_match = _TITLE_TAG_RE.search(text)
    if title_match and _ERROR_TITLE_RE.match(title_match.group(1)):
        return False
    if _ERROR_H1_RE.search(text):
        return False
    return True


def _extract_html_from_text_blob(blob: str) -> str | None:
    text = (blob or "").strip()
    if not text:
        return None
    fences = [m.group(1).strip() for m in _HTML_FENCE_RE.finditer(text)]
    for fenced in sorted(fences, key=len, reverse=True):
        if _is_valid_interactive_html(fenced):
            return fenced
    low = text.lower()
    if "<html" in low and "</html>" in low:
        start = low.find("<!doctype")
        html_pos = low.find("<html")
        if start == -1 or (html_pos != -1 and html_pos < start):
            start = html_pos
        end = low.rfind("</html>") + len("</html>")
        if start != -1 and end > start:
            sliced = text[start:end].strip()
            if _is_valid_interactive_html(sliced):
                return sliced
    return None


def _collect_json_text_fragments(obj: Any) -> list[str]:
    """Recursively collect likely LLM response strings from JSON envelopes and streaming events."""
    found: list[str] = []
    if isinstance(obj, str):
        if obj:
            found.append(obj)
        return found
    if isinstance(obj, list):
        for item in obj:
            found.extend(_collect_json_text_fragments(item))
        return found
    if isinstance(obj, dict):
        for key in ("html", "result", "response", "content", "text", "output", "message", "delta", "parts", "candidates", "data"):
            if key in obj:
                found.extend(_collect_json_text_fragments(obj[key]))
    return found


def _extract_html_from_llm(stdout: str) -> str | None:
    """Extract and validate interactive HTML from raw, fenced, JSON-envelope, or JSONL LLM stdout."""
    raw = (stdout or "").strip()
    if not raw:
        return None

    # 1. Single JSON object or JSON array envelope
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        parsed = None

    if parsed is not None:
        fragments = _collect_json_text_fragments(parsed)
        for frag in reversed(fragments):
            extracted = _extract_html_from_text_blob(frag)
            if extracted:
                return extracted
        if len(fragments) > 1:
            joined = _extract_html_from_text_blob("".join(fragments))
            if joined:
                return joined

    # 2. Multi-line JSONL / streaming event envelopes (e.g., `agy --output-format json`)
    jsonl_events: list[Any] = []
    delta_chunks: list[str] = []
    all_fragments: list[str] = []
    for line in raw.splitlines():
        stripped = line.strip()
        if not stripped or not stripped.startswith("{"):
            continue
        try:
            evt = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if not isinstance(evt, dict):
            continue
        jsonl_events.append(evt)
        evt_type = str(evt.get("type") or "").strip().lower()
        if "delta" in evt and isinstance(evt["delta"], dict):
            for dk in ("text", "content"):
                dv = evt["delta"].get(dk)
                if isinstance(dv, str) and dv:
                    delta_chunks.append(dv)
        elif evt_type in {"delta", "text_delta", "content_block_delta", "chunk", "text"}:
            for dk in ("text", "content", "delta"):
                dv = evt.get(dk)
                if isinstance(dv, str) and dv:
                    delta_chunks.append(dv)
        all_fragments.extend(_collect_json_text_fragments(evt))

    if jsonl_events:
        # Prefer complete HTML inside later/final events (such as `type == "result"` or final assistant turn)
        for evt in reversed(jsonl_events):
            for frag in reversed(_collect_json_text_fragments(evt)):
                extracted = _extract_html_from_text_blob(frag)
                if extracted:
                    return extracted
        # Next check concatenated streaming delta chunks
        if delta_chunks:
            extracted = _extract_html_from_text_blob("".join(delta_chunks))
            if extracted:
                return extracted
        # Finally check concatenation of all collected event text fragments
        if len(all_fragments) > 1:
            extracted = _extract_html_from_text_blob("".join(all_fragments))
            if extracted:
                return extracted

    # 3. Raw stdout / markdown-fenced HTML
    return _extract_html_from_text_blob(raw)


def _derive_domain_prefix(goal: str, project: str) -> str:
    for candidate in (*_extract_focus_terms(goal), _slugify(project, max_len=12)):
        letters = re.sub(r"[^a-z]", "", candidate.lower())
        if len(letters) >= 3 and letters[:4] != "item":
            return letters[:3].upper()
    return "WRK"


def _build_demo_items(goal: str, project: str) -> list[dict[str, Any]]:
    lowered = (goal or "").lower()
    display_title = _format_display_title(goal)
    clean_project = (project or "workspace").strip() or "workspace"

    if any(k in lowered for k in ("billing", "usage", "invoice", "pricing", "subscription", "payment", "spend", "cost")):
        return [
            {
                "id": "USG-01",
                "title": "Metered API Usage Breakdown",
                "category": "Metering",
                "owner": "Billing Core",
                "priority": "P0",
                "status": "Active",
                "metric": "$1,420 MTD",
                "summary": f"Per-endpoint consumption, daily burn rate, and forecast trends for {display_title}.",
            },
            {
                "id": "USG-02",
                "title": "Plan Tier & Proration Preview",
                "category": "Plans",
                "owner": "Revenue Ops",
                "priority": "P1",
                "status": "Review",
                "metric": "Zero surprises",
                "summary": f"Live seat and quota estimator showing exact prorated charges before upgrading in {clean_project}.",
            },
            {
                "id": "USG-03",
                "title": "Spend Guardrails & Threshold Alerts",
                "category": "Controls",
                "owner": "FinOps",
                "priority": "P1",
                "status": "Active",
                "metric": "80% / 100% alerts",
                "summary": "Configurable soft warnings, Slack/webhook notices, and hard cap policies per workspace.",
            },
            {
                "id": "USG-04",
                "title": "Invoice Ledger & CSV Cost Export",
                "category": "Reporting",
                "owner": "Finance",
                "priority": "P2",
                "status": "Queued",
                "metric": "1-click export",
                "summary": "Downloadable itemized invoices grouped by environment, team, and cost center.",
            },
        ]

    if any(k in lowered for k in ("incident", "analytics", "dashboard", "monitor", "metrics", "ops", "timeline", "alert", "support", "telemetry")):
        return [
            {
                "id": "OPS-01",
                "title": "Live Service Health & Latency Feed",
                "category": "Telemetry",
                "owner": "SRE On-Call",
                "priority": "P0",
                "status": "Active",
                "metric": "38ms p95",
                "summary": f"Streaming status timeline with severity tags and instant impact scope for {display_title}.",
            },
            {
                "id": "OPS-02",
                "title": "Triage Queue & Owner Assignment",
                "category": "Response",
                "owner": "Incident Lead",
                "priority": "P0",
                "status": "Review",
                "metric": "2m MTTA",
                "summary": f"One-click acknowledgement, runbook links, and escalation handoffs inside {clean_project}.",
            },
            {
                "id": "OPS-03",
                "title": "Anomaly Rules & Noise Suppression",
                "category": "Signals",
                "owner": "Observability",
                "priority": "P1",
                "status": "Active",
                "metric": "-64% alert fatigue",
                "summary": "Deduplicated alert grouping with baseline comparisons and maintenance window muting.",
            },
            {
                "id": "OPS-04",
                "title": "Post-Event Digest & Root-Cause Notes",
                "category": "Retrospective",
                "owner": "Engineering",
                "priority": "P2",
                "status": "Queued",
                "metric": "Auto-drafted",
                "summary": "Chronological timeline export capturing mitigation milestones and follow-up actions.",
            },
        ]

    if any(k in lowered for k in ("checkout", "commerce", "cart", "store", "shop", "menu", "cafe", "coffee", "restaurant", "booking", "order", "catalog")):
        return [
            {
                "id": "ORD-01",
                "title": "Curated Catalog & Dietary/Attribute Filters",
                "category": "Discovery",
                "owner": "Merchandising",
                "priority": "P0",
                "status": "Active",
                "metric": "92% browse depth",
                "summary": f"Fast visual browsing with live availability badges tailored to {display_title}.",
            },
            {
                "id": "ORD-02",
                "title": "Inline Customization & Bag Summary",
                "category": "Selection",
                "owner": "Storefront",
                "priority": "P0",
                "status": "Active",
                "metric": "+18% attach rate",
                "summary": f"Option modifiers, quantity controls, and real-time subtotal updates for {clean_project}.",
            },
            {
                "id": "ORD-03",
                "title": "Express Fulfillment & Pickup Window",
                "category": "Checkout",
                "owner": "Fulfillment",
                "priority": "P1",
                "status": "Review",
                "metric": "24s median checkout",
                "summary": "Saved addresses, time-slot picker, and transparent tax/fee breakdown before confirmation.",
            },
            {
                "id": "ORD-04",
                "title": "Live Order Status & One-Tap Reorder",
                "category": "Retention",
                "owner": "Customer Exp",
                "priority": "P2",
                "status": "Queued",
                "metric": "4.9/5 CSAT",
                "summary": "Real-time preparation milestones, receipt access, and quick repeat ordering.",
            },
        ]

    if any(k in lowered for k in ("inbox", "chat", "message", "feed", "social", "collab", "comment", "thread", "notes", "editor", "doc")):
        return [
            {
                "id": "THR-01",
                "title": "Priority Queue & Unread Triage",
                "category": "Triage",
                "owner": "Team Ops",
                "priority": "P0",
                "status": "Active",
                "metric": "14 unread",
                "summary": f"Focused stream separating urgent mentions from background updates in {display_title}.",
            },
            {
                "id": "THR-02",
                "title": "Live Composer with Inline Context",
                "category": "Authoring",
                "owner": "Core UX",
                "priority": "P1",
                "status": "Active",
                "metric": "Instant draft sync",
                "summary": f"Fast reply bar, rich formatting preview, and participant tagging inside {clean_project}.",
            },
            {
                "id": "THR-03",
                "title": "Saved Views & Assignment Filters",
                "category": "Organization",
                "owner": "Workflow",
                "priority": "P1",
                "status": "Review",
                "metric": "3x faster scan",
                "summary": "Custom slices by owner, SLA status, and label with keyboard navigation.",
            },
            {
                "id": "THR-04",
                "title": "Daily Digest & Quiet-Hours Rules",
                "category": "Focus",
                "owner": "Productivity",
                "priority": "P2",
                "status": "Queued",
                "metric": "0 missed SLAs",
                "summary": "Batched catch-up summaries and snooze reminders to keep deep work uninterrupted.",
            },
        ]

    if any(k in lowered for k in ("onboarding", "signup", "settings", "auth", "profile", "account", "wizard", "permission", "workspace")):
        return [
            {
                "id": "FLW-01",
                "title": "Guided Workspace & Environment Setup",
                "category": "Setup",
                "owner": "Activation",
                "priority": "P0",
                "status": "Active",
                "metric": "88% day-1 finish",
                "summary": f"Progressive checklist with sensible defaults and instant validation for {display_title}.",
            },
            {
                "id": "FLW-02",
                "title": "Roles, Permissions & Invite Controls",
                "category": "Access",
                "owner": "Security",
                "priority": "P1",
                "status": "Review",
                "metric": "RBAC ready",
                "summary": f"Clear member roles, pending invite management, and least-privilege presets in {clean_project}.",
            },
            {
                "id": "FLW-03",
                "title": "Connected Integrations & API Credentials",
                "category": "Integrations",
                "owner": "Platform",
                "priority": "P1",
                "status": "Active",
                "metric": "4 active hooks",
                "summary": "Live connection health indicators, scoped token rotation, and test-ping controls.",
            },
            {
                "id": "FLW-04",
                "title": "Audit Trail & Safe Recovery Controls",
                "category": "Governance",
                "owner": "Trust",
                "priority": "P2",
                "status": "Queued",
                "metric": "Full traceability",
                "summary": "Change history log, undo safeguards, and explicit confirmation for destructive updates.",
            },
        ]

    prefix = _derive_domain_prefix(goal, clean_project)
    terms = _extract_focus_terms(goal)
    primary = _format_display_title(terms[0]) if terms else "Core"
    secondary = _format_display_title(terms[1]) if len(terms) > 1 else "Operations"
    tertiary = _format_display_title(terms[2]) if len(terms) > 2 else "Reporting"
    return [
        {
            "id": f"{prefix}-01",
            "title": f"{primary} Primary Workspace View",
            "category": primary,
            "owner": "Product Lead",
            "priority": "P0",
            "status": "Active",
            "metric": "94% task success",
            "summary": f"Core interactive surface for {display_title} inside {clean_project}.",
        },
        {
            "id": f"{prefix}-02",
            "title": f"{secondary} Live Controls & State Preview",
            "category": secondary,
            "owner": "Frontend",
            "priority": "P1",
            "status": "Review",
            "metric": "42ms response",
            "summary": f"Direct manipulation controls with immediate visual feedback for {display_title}.",
        },
        {
            "id": f"{prefix}-03",
            "title": f"{tertiary} Snapshot & Shareable Digest",
            "category": tertiary,
            "owner": "Operations",
            "priority": "P1",
            "status": "Active",
            "metric": "3x faster review",
            "summary": f"Focused rollup highlighting key outcomes and decisions for {display_title}.",
        },
        {
            "id": f"{prefix}-04",
            "title": "Empty-State Guidance & Undo Safeguards",
            "category": "Resilience",
            "owner": "Engineering",
            "priority": "P2",
            "status": "Queued",
            "metric": "Zero dead-ends",
            "summary": "Clear recovery prompts, reversible actions, and responsive mobile ergonomics.",
        },
    ]


def _safe_json_for_script(value: Any) -> str:
    """Serialize JSON safely for inline <script> blocks, preventing </script> breakout and HTML injection."""
    return (
        json.dumps(value, ensure_ascii=False)
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("&", "\\u0026")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def _render_option_a_html(
    *,
    explore_id: str,
    goal: str,
    project: str,
    questions: list[str],
) -> str:
    """Option A: High-Velocity Power Workspace (dark compact 3-pane command-first UI)."""
    display_title = _format_display_title(goal)
    safe_title = html_lib.escape(display_title)
    safe_project = html_lib.escape(project)
    safe_id = html_lib.escape(explore_id)
    demo_items = _build_demo_items(goal, project)
    items_json = _safe_json_for_script(demo_items)
    questions_json = _safe_json_for_script(questions)
    default_selected_json = _safe_json_for_script(demo_items[0]["id"] if demo_items else "")

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Option A · High-Velocity Power Workspace — {safe_title}</title>
  <style>
    :root {{
      --bg: #090d14;
      --panel: #0f1623;
      --panel-2: #141d2e;
      --border: #22304a;
      --text: #e6edf7;
      --muted: #8ea0bc;
      --accent: #38bdf8;
      --accent-2: #22c55e;
      --warn: #f59e0b;
      --danger: #f43f5e;
      --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Inter, Roboto, sans-serif;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: var(--sans);
      background: var(--bg);
      color: var(--text);
      min-height: 100vh;
      display: flex;
      flex-direction: column;
    }}
    header {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      padding: 10px 16px;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
      flex-wrap: wrap;
    }}
    .brand {{
      display: flex;
      align-items: center;
      gap: 10px;
      font-size: 13px;
      font-weight: 600;
    }}
    .badge {{
      font-family: var(--mono);
      font-size: 11px;
      padding: 2px 8px;
      border-radius: 4px;
      background: rgba(56, 189, 248, 0.14);
      color: var(--accent);
      border: 1px solid rgba(56, 189, 248, 0.35);
    }}
    .cmd-bar {{
      display: flex;
      align-items: center;
      gap: 8px;
      flex: 1;
      max-width: 480px;
    }}
    .cmd-bar input {{
      width: 100%;
      background: var(--bg);
      border: 1px solid var(--border);
      color: var(--text);
      padding: 6px 10px;
      border-radius: 6px;
      font-size: 13px;
      font-family: var(--mono);
    }}
    .cmd-bar input:focus {{
      outline: 2px solid var(--accent);
      border-color: var(--accent);
    }}
    button {{
      cursor: pointer;
      background: var(--panel-2);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 6px 10px;
      font-size: 12px;
      font-weight: 600;
    }}
    button:hover {{ border-color: var(--accent); }}
    button.primary {{
      background: var(--accent);
      color: #04121f;
      border-color: var(--accent);
    }}
    .workspace {{
      display: grid;
      grid-template-columns: 230px minmax(0, 1fr) 310px;
      flex: 1;
      min-height: 0;
    }}
    @media (max-width: 960px) {{
      .workspace {{ grid-template-columns: 1fr; }}
    }}
    aside, main, .inspector {{
      padding: 14px;
      border-right: 1px solid var(--border);
      overflow-y: auto;
    }}
    .inspector {{ border-right: none; background: #0c121e; }}
    h2 {{
      margin: 0 0 10px;
      font-size: 11px;
      text-transform: uppercase;
      letter-spacing: 0.08em;
      color: var(--muted);
    }}
    .nav-btn {{
      width: 100%;
      text-align: left;
      display: flex;
      justify-content: space-between;
      margin-bottom: 6px;
      padding: 7px 10px;
      background: transparent;
    }}
    .nav-btn.active {{
      background: rgba(56, 189, 248, 0.14);
      border-color: rgba(56, 189, 248, 0.45);
      color: var(--accent);
    }}
    .kpis {{
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 8px;
      margin-bottom: 12px;
    }}
    .kpi {{
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 8px 10px;
    }}
    .kpi .label {{ font-size: 11px; color: var(--muted); }}
    .kpi .val {{ font-family: var(--mono); font-size: 18px; font-weight: 700; margin-top: 2px; }}
    .composer {{
      display: flex;
      gap: 8px;
      margin-bottom: 12px;
    }}
    .composer input {{
      flex: 1;
      background: var(--panel);
      border: 1px solid var(--border);
      color: var(--text);
      padding: 7px 10px;
      border-radius: 6px;
      font-size: 13px;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 13px;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 6px;
      overflow: hidden;
    }}
    th, td {{
      text-align: left;
      padding: 8px 10px;
      border-bottom: 1px solid var(--border);
    }}
    th {{ font-size: 11px; color: var(--muted); text-transform: uppercase; }}
    tr.item-row {{ cursor: pointer; }}
    tr.item-row:hover {{ background: rgba(56, 189, 248, 0.06); }}
    tr.item-row.selected {{ background: rgba(56, 189, 248, 0.14); }}
    .pill {{
      font-family: var(--mono);
      font-size: 11px;
      padding: 2px 6px;
      border-radius: 999px;
      border: 1px solid var(--border);
    }}
    .pill.Active {{ color: var(--accent-2); border-color: rgba(34, 197, 94, 0.4); }}
    .pill.Review {{ color: var(--warn); border-color: rgba(245, 158, 11, 0.4); }}
    .pill.Done {{ color: var(--accent); border-color: rgba(56, 189, 248, 0.4); }}
    .pill.Queued {{ color: var(--muted); }}
    .card {{
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 10px;
      margin-bottom: 10px;
    }}
    .log {{
      font-family: var(--mono);
      font-size: 11px;
      color: var(--muted);
      list-style: none;
      padding: 0;
      margin: 0;
      display: flex;
      flex-direction: column;
      gap: 6px;
    }}
    .goal-banner {{
      display: flex;
      justify-content: space-between;
      align-items: baseline;
      gap: 12px;
      flex-wrap: wrap;
      margin-bottom: 12px;
      padding: 10px 12px;
      border-left: 3px solid var(--accent);
      background: var(--panel);
      border-radius: 0 6px 6px 0;
    }}
    .goal-banner h1 {{
      margin: 0;
      font-size: 18px;
      font-weight: 700;
      color: var(--text);
      line-height: 1.25;
    }}
    .goal-banner .meta {{
      font-size: 12px;
      color: var(--muted);
    }}
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <span class="badge">OPTION A · POWER WORKSPACE</span>
      <span>{safe_project}</span>
      <span style="color:var(--muted);font-family:var(--mono);font-size:11px;">{safe_id}</span>
    </div>
    <div class="cmd-bar">
      <input id="searchInput" type="search" aria-label="Filter items or run command" placeholder="Filter items or press / to search...">
      <button id="cycleFilterBtn" type="button">Filter: All</button>
      <button id="toggleDensityBtn" type="button">Compact</button>
    </div>
  </header>

  <div class="workspace">
    <aside aria-label="Workspace Views">
      <h2>Status Views</h2>
      <div id="statusFilters"></div>
      <h2 style="margin-top:16px;">Tradeoff Prompts</h2>
      <div id="tradeoffList"></div>
    </aside>

    <main>
      <div class="goal-banner">
        <h1>{safe_title}</h1>
        <span class="meta">Command-first workspace · Press / to filter</span>
      </div>
      <div class="kpis">
        <div class="kpi"><div class="label">Visible Tracks</div><div class="val" id="kpiTotal">0</div></div>
        <div class="kpi"><div class="label">Active / In-Flight</div><div class="val" id="kpiActive">0</div></div>
        <div class="kpi"><div class="label">Completed</div><div class="val" id="kpiDone">0</div></div>
      </div>
      <form class="composer" id="quickAddForm">
        <input id="quickAddInput" type="text" aria-label="Add workspace record" placeholder="Add a new capability, rule, or action to this workspace...">
        <button class="primary" type="submit">+ Add</button>
      </form>
      <table aria-label="Power workspace records">
        <thead>
          <tr><th>Code</th><th>Capability</th><th>Priority</th><th>Status</th></tr>
        </thead>
        <tbody id="itemsBody"></tbody>
      </table>
    </main>

    <section class="inspector" aria-label="Live Inspector">
      <h2>Inspector</h2>
      <div class="card" id="inspectorDetail"></div>
      <div class="card">
        <h2>Command Log</h2>
        <ul class="log" id="activityLog"></ul>
      </div>
    </section>
  </div>

  <script>
    (function() {{
      const state = {{
        items: {items_json},
        questions: {questions_json},
        statusFilter: "All",
        query: "",
        selectedId: {default_selected_json},
        compact: true,
        log: ["Loaded Option A (High-Velocity Power Workspace)"]
      }};

      const statuses = ["All", "Active", "Review", "Queued", "Done"];
      const cycleOrder = ["Active", "Review", "Done", "Queued"];

      function record(msg) {{
        const ts = new Date().toTimeString().slice(0, 8);
        state.log.unshift("[" + ts + "] " + msg);
        state.log = state.log.slice(0, 8);
      }}

      function visibleItems() {{
        return state.items.filter(item => {{
          const matchesStatus = state.statusFilter === "All" || item.status === state.statusFilter;
          const q = state.query.trim().toLowerCase();
          const matchesQuery = !q || (item.title + " " + item.id + " " + item.category + " " + item.summary).toLowerCase().includes(q);
          return matchesStatus && matchesQuery;
        }});
      }}

      function render() {{
        const filtersEl = document.getElementById("statusFilters");
        filtersEl.replaceChildren();
        statuses.forEach(st => {{
          const count = st === "All" ? state.items.length : state.items.filter(i => i.status === st).length;
          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = "nav-btn" + (state.statusFilter === st ? " active" : "");
          const labelSpan = document.createElement("span");
          labelSpan.textContent = st;
          const countSpan = document.createElement("span");
          countSpan.textContent = String(count);
          btn.appendChild(labelSpan);
          btn.appendChild(countSpan);
          btn.onclick = () => {{ state.statusFilter = st; record("Filtered view -> " + st); render(); }};
          filtersEl.appendChild(btn);
        }});

        const tradeoffEl = document.getElementById("tradeoffList");
        tradeoffEl.replaceChildren();
        state.questions.forEach((q, idx) => {{
          const div = document.createElement("div");
          div.className = "card";
          div.style.fontSize = "12px";
          div.style.color = "#cbd5e1";
          div.textContent = (idx + 1) + ". " + q;
          tradeoffEl.appendChild(div);
        }});

        const list = visibleItems();
        document.getElementById("kpiTotal").textContent = String(list.length);
        document.getElementById("kpiActive").textContent = String(state.items.filter(i => i.status === "Active").length);
        document.getElementById("kpiDone").textContent = String(state.items.filter(i => i.status === "Done").length);
        document.getElementById("cycleFilterBtn").textContent = "Filter: " + state.statusFilter;
        document.getElementById("toggleDensityBtn").textContent = state.compact ? "Compact" : "Spacious";

        const tbody = document.getElementById("itemsBody");
        tbody.replaceChildren();
        list.forEach(item => {{
          const tr = document.createElement("tr");
          tr.className = "item-row" + (item.id === state.selectedId ? " selected" : "");
          tr.style.lineHeight = state.compact ? "1.2" : "1.8";

          const idTd = document.createElement("td");
          idTd.style.fontFamily = "var(--mono)";
          idTd.style.color = "var(--muted)";
          idTd.textContent = item.id;

          const titleTd = document.createElement("td");
          const titleStrong = document.createElement("strong");
          titleStrong.textContent = item.title;
          titleTd.appendChild(titleStrong);

          const prioTd = document.createElement("td");
          prioTd.style.fontFamily = "var(--mono)";
          prioTd.textContent = item.priority;

          const statusTd = document.createElement("td");
          const statusPill = document.createElement("span");
          statusPill.className = "pill " + item.status;
          statusPill.textContent = item.status;
          statusTd.appendChild(statusPill);

          tr.appendChild(idTd);
          tr.appendChild(titleTd);
          tr.appendChild(prioTd);
          tr.appendChild(statusTd);
          tr.onclick = () => {{ state.selectedId = item.id; record("Inspected " + item.id); render(); }};
          tbody.appendChild(tr);
        }});

        const selected = state.items.find(i => i.id === state.selectedId) || list[0] || state.items[0];
        const insp = document.getElementById("inspectorDetail");
        insp.replaceChildren();
        if (selected) {{
          const metaDiv = document.createElement("div");
          metaDiv.style.fontFamily = "var(--mono)";
          metaDiv.style.fontSize = "11px";
          metaDiv.style.color = "var(--accent)";
          metaDiv.textContent = selected.id + " · " + selected.category;

          const heading = document.createElement("h3");
          heading.style.margin = "6px 0 8px";
          heading.style.fontSize = "15px";
          heading.textContent = selected.title;

          const summaryP = document.createElement("p");
          summaryP.style.fontSize = "12px";
          summaryP.style.color = "var(--muted)";
          summaryP.style.margin = "0 0 10px";
          summaryP.textContent = selected.summary;

          const metricDiv = document.createElement("div");
          metricDiv.style.fontSize = "12px";
          metricDiv.style.marginBottom = "10px";
          metricDiv.appendChild(document.createTextNode("Metric: "));
          const metricStrong = document.createElement("strong");
          metricStrong.textContent = selected.metric;
          metricDiv.appendChild(metricStrong);
          metricDiv.appendChild(document.createTextNode(" · Owner: " + selected.owner));

          const actionsDiv = document.createElement("div");
          actionsDiv.style.display = "flex";
          actionsDiv.style.gap = "8px";
          actionsDiv.style.flexWrap = "wrap";

          const advanceBtn = document.createElement("button");
          advanceBtn.type = "button";
          advanceBtn.className = "primary";
          advanceBtn.id = "advanceStatusBtn";
          advanceBtn.textContent = "Advance Status";
          advanceBtn.onclick = () => {{
            const next = cycleOrder[(cycleOrder.indexOf(selected.status) + 1) % cycleOrder.length];
            selected.status = next;
            record(selected.id + " status -> " + next);
            render();
          }};

          const bumpBtn = document.createElement("button");
          bumpBtn.type = "button";
          bumpBtn.id = "bumpPriorityBtn";
          bumpBtn.textContent = "Toggle Priority";
          bumpBtn.onclick = () => {{
            selected.priority = selected.priority === "P0" ? "P1" : (selected.priority === "P1" ? "P2" : "P0");
            record(selected.id + " priority -> " + selected.priority);
            render();
          }};

          actionsDiv.appendChild(advanceBtn);
          actionsDiv.appendChild(bumpBtn);

          insp.appendChild(metaDiv);
          insp.appendChild(heading);
          insp.appendChild(summaryP);
          insp.appendChild(metricDiv);
          insp.appendChild(actionsDiv);
        }}

        const logEl = document.getElementById("activityLog");
        logEl.replaceChildren();
        state.log.forEach(entry => {{
          const li = document.createElement("li");
          li.textContent = entry;
          logEl.appendChild(li);
        }});
      }}

      document.getElementById("searchInput").addEventListener("input", e => {{
        state.query = e.target.value;
        render();
      }});
      document.getElementById("cycleFilterBtn").addEventListener("click", () => {{
        const idx = (statuses.indexOf(state.statusFilter) + 1) % statuses.length;
        state.statusFilter = statuses[idx];
        record("Cycled filter -> " + state.statusFilter);
        render();
      }});
      document.getElementById("toggleDensityBtn").addEventListener("click", () => {{
        state.compact = !state.compact;
        record("Density -> " + (state.compact ? "compact" : "spacious"));
        render();
      }});
      document.getElementById("quickAddForm").addEventListener("submit", e => {{
        e.preventDefault();
        const input = document.getElementById("quickAddInput");
        const title = input.value.trim();
        if (!title) return;
        const idPrefix = (state.items[0] && state.items[0].id ? state.items[0].id.split("-")[0] : "WRK");
        const newId = idPrefix + "-" + String(state.items.length + 1).padStart(2, "0");
        state.items.unshift({{
          id: newId,
          title,
          category: "Custom",
          owner: "You",
          priority: "P1",
          status: "Active",
          metric: "Live draft",
          summary: "Added interactively inside the Option A workspace."
        }});
        state.selectedId = newId;
        input.value = "";
        record("Created " + newId + ": " + title);
        render();
      }});
      window.addEventListener("keydown", e => {{
        if (e.key === "/" && document.activeElement.tagName !== "INPUT") {{
          e.preventDefault();
          document.getElementById("searchInput").focus();
        }}
      }});

      render();
    }})();
  </script>
</body>
</html>
"""


def _render_option_b_html(
    *,
    explore_id: str,
    goal: str,
    project: str,
    questions: list[str],
) -> str:
    """Option B: Calm Guided Editorial Experience (airy card-first split layout)."""
    display_title = _format_display_title(goal)
    safe_title = html_lib.escape(display_title)
    safe_project = html_lib.escape(project)
    safe_id = html_lib.escape(explore_id)
    items_json = _safe_json_for_script(_build_demo_items(goal, project))
    questions_json = _safe_json_for_script(questions)

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Option B · Calm Guided Editorial Experience — {safe_title}</title>
  <style>
    :root {{
      --bg: #faf8f4;
      --paper: #ffffff;
      --soft: #f2ede4;
      --ink: #1f2421;
      --muted: #5f6660;
      --line: #e4ddd0;
      --accent: #2c6e49;
      --accent-soft: #e7f3ec;
      --serif: Georgia, "Iowan Old Style", "Times New Roman", serif;
      --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Inter, Roboto, sans-serif;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: var(--sans);
      background: var(--bg);
      color: var(--ink);
      line-height: 1.55;
    }}
    .shell {{
      max-width: 1120px;
      margin: 0 auto;
      padding: 28px 20px 48px;
    }}
    header {{
      display: flex;
      justify-content: space-between;
      align-items: flex-end;
      gap: 16px;
      flex-wrap: wrap;
      padding-bottom: 20px;
      border-bottom: 1px solid var(--line);
      margin-bottom: 24px;
    }}
    .eyebrow {{
      font-size: 12px;
      font-weight: 700;
      letter-spacing: 0.08em;
      text-transform: uppercase;
      color: var(--accent);
    }}
    h1 {{
      font-family: var(--serif);
      font-size: 30px;
      font-weight: 600;
      margin: 6px 0 4px;
      line-height: 1.2;
    }}
    .subtitle {{ color: var(--muted); font-size: 14px; margin: 0; }}
    .stepper {{
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
      margin-bottom: 24px;
    }}
    .step-btn {{
      cursor: pointer;
      background: var(--paper);
      border: 1px solid var(--line);
      color: var(--muted);
      padding: 10px 16px;
      border-radius: 999px;
      font-size: 13px;
      font-weight: 600;
    }}
    .step-btn.active {{
      background: var(--accent);
      border-color: var(--accent);
      color: #ffffff;
    }}
    .split {{
      display: grid;
      grid-template-columns: minmax(0, 1.35fr) minmax(280px, 0.9fr);
      gap: 24px;
      align-items: start;
    }}
    @media (max-width: 860px) {{
      .split {{ grid-template-columns: 1fr; }}
    }}
    .card {{
      background: var(--paper);
      border: 1px solid var(--line);
      border-radius: 16px;
      padding: 20px;
      margin-bottom: 16px;
      box-shadow: 0 2px 10px rgba(31, 36, 33, 0.03);
    }}
    .card h2 {{
      font-family: var(--serif);
      font-size: 20px;
      margin: 0 0 8px;
    }}
    .story-card {{
      border: 1px solid var(--line);
      border-radius: 12px;
      padding: 16px;
      margin-bottom: 12px;
      background: var(--bg);
      transition: border-color 0.15s ease;
    }}
    .story-card.selected {{
      border-color: var(--accent);
      background: var(--accent-soft);
    }}
    .story-head {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
      margin-bottom: 6px;
    }}
    .tag {{
      font-size: 11px;
      font-weight: 600;
      padding: 2px 8px;
      border-radius: 999px;
      background: var(--soft);
      color: var(--muted);
    }}
    button.action {{
      cursor: pointer;
      border: 1px solid var(--accent);
      background: var(--accent);
      color: #fff;
      border-radius: 999px;
      padding: 8px 16px;
      font-size: 13px;
      font-weight: 600;
    }}
    button.ghost {{
      cursor: pointer;
      border: 1px solid var(--line);
      background: var(--paper);
      color: var(--ink);
      border-radius: 999px;
      padding: 8px 14px;
      font-size: 13px;
      font-weight: 600;
    }}
    textarea, input[type="text"] {{
      width: 100%;
      font-family: var(--sans);
      font-size: 14px;
      padding: 10px 12px;
      border-radius: 10px;
      border: 1px solid var(--line);
      background: var(--bg);
      color: var(--ink);
    }}
    .progress-track {{
      height: 8px;
      background: var(--soft);
      border-radius: 999px;
      overflow: hidden;
      margin: 10px 0 14px;
    }}
    .progress-fill {{
      height: 100%;
      background: var(--accent);
      transition: width 0.2s ease;
    }}
    .question-box {{
      padding: 12px 14px;
      border-radius: 12px;
      background: var(--soft);
      margin-bottom: 10px;
      font-size: 13px;
    }}
  </style>
</head>
<body>
  <div class="shell">
    <header>
      <div>
        <div class="eyebrow">Option B · Calm Guided Editorial · {safe_project} ({safe_id})</div>
        <h1>{safe_title}</h1>
        <p class="subtitle">Progressive, card-first experience tailored for clarity, calm pacing, and confident product decisions.</p>
      </div>
      <div>
        <button type="button" class="ghost" id="focusToggleBtn">Calm Focus Mode: Off</button>
      </div>
    </header>

    <nav class="stepper" aria-label="Guided steps">
      <button type="button" class="step-btn active" data-step="0">1. Choose Priority Cards</button>
      <button type="button" class="step-btn" data-step="1">2. Answer Tradeoffs</button>
      <button type="button" class="step-btn" data-step="2">3. Review Brief</button>
    </nav>

    <div class="split">
      <main>
        <section class="card" id="stepPanel"></section>
      </main>

      <aside class="card" aria-label="Live Editorial Brief">
        <h2>Live Decision Brief</h2>
        <div class="progress-track"><div class="progress-fill" id="progressFill" style="width:33%"></div></div>
        <p class="subtitle" id="progressLabel">Step 1 of 3 · Select the pillars that matter most.</p>
        <div id="briefSummary" style="margin-top:14px;font-size:14px;"></div>
      </aside>
    </div>
  </div>

  <script>
    (function() {{
      const state = {{
        step: 0,
        focusMode: false,
        items: {items_json}.map((item, i) => Object.assign({{}}, item, {{ chosen: i < 2 }})),
        questions: {questions_json},
        answers: ["", "", ""],
        customNote: ""
      }};

      function renderStep() {{
        document.querySelectorAll(".step-btn").forEach(btn => {{
          btn.classList.toggle("active", Number(btn.dataset.step) === state.step);
        }});
        const panel = document.getElementById("stepPanel");
        panel.replaceChildren();

        if (state.step === 0) {{
          const h = document.createElement("h2");
          h.textContent = "Select the core capabilities to emphasize";
          panel.appendChild(h);
          state.items.forEach(item => {{
            const card = document.createElement("div");
            card.className = "story-card" + (item.chosen ? " selected" : "");

            const head = document.createElement("div");
            head.className = "story-head";
            const titleEl = document.createElement("strong");
            titleEl.textContent = item.title;
            const tagEl = document.createElement("span");
            tagEl.className = "tag";
            tagEl.textContent = item.category + " · " + item.metric;
            head.appendChild(titleEl);
            head.appendChild(tagEl);

            const summaryEl = document.createElement("p");
            summaryEl.style.margin = "0 0 10px";
            summaryEl.style.fontSize = "13px";
            summaryEl.style.color = "var(--muted)";
            summaryEl.textContent = item.summary;

            const toggleBtn = document.createElement("button");
            toggleBtn.type = "button";
            toggleBtn.className = item.chosen ? "action" : "ghost";
            toggleBtn.textContent = item.chosen ? "Included in V1" : "Include in V1";
            toggleBtn.onclick = () => {{
              item.chosen = !item.chosen;
              renderAll();
            }};

            card.appendChild(head);
            card.appendChild(summaryEl);
            card.appendChild(toggleBtn);
            panel.appendChild(card);
          }});
          const nextBtn = document.createElement("button");
          nextBtn.type = "button";
          nextBtn.className = "action";
          nextBtn.textContent = "Continue to Tradeoffs →";
          nextBtn.onclick = () => {{ state.step = 1; renderAll(); }};
          panel.appendChild(nextBtn);
        }} else if (state.step === 1) {{
          const h = document.createElement("h2");
          h.textContent = "Product Tradeoff Check";
          panel.appendChild(h);
          state.questions.forEach((q, idx) => {{
            const wrap = document.createElement("div");
            wrap.className = "question-box";
            const label = document.createElement("label");
            label.style.display = "block";
            label.style.fontWeight = "600";
            label.style.marginBottom = "6px";
            label.textContent = (idx + 1) + ". " + q;
            const input = document.createElement("input");
            input.type = "text";
            input.value = state.answers[idx] || "";
            input.placeholder = "Jot your directional preference...";
            input.oninput = e => {{ state.answers[idx] = e.target.value; renderSummary(); }};
            wrap.appendChild(label);
            wrap.appendChild(input);
            panel.appendChild(wrap);
          }});
          const row = document.createElement("div");
          row.style.display = "flex";
          row.style.gap = "10px";
          const back = document.createElement("button");
          back.type = "button";
          back.className = "ghost";
          back.textContent = "← Back";
          back.onclick = () => {{ state.step = 0; renderAll(); }};
          const next = document.createElement("button");
          next.type = "button";
          next.className = "action";
          next.textContent = "Review Final Brief →";
          next.onclick = () => {{ state.step = 2; renderAll(); }};
          row.appendChild(back);
          row.appendChild(next);
          panel.appendChild(row);
        }} else {{
          const h = document.createElement("h2");
          h.textContent = "Editorial Launch Notes";
          panel.appendChild(h);
          const ta = document.createElement("textarea");
          ta.rows = 4;
          ta.value = state.customNote;
          ta.placeholder = "Add any final stakeholder note before promoting Option B...";
          ta.oninput = e => {{ state.customNote = e.target.value; renderSummary(); }};
          panel.appendChild(ta);
          const back = document.createElement("button");
          back.type = "button";
          back.className = "ghost";
          back.style.marginTop = "12px";
          back.textContent = "← Adjust Tradeoffs";
          back.onclick = () => {{ state.step = 1; renderAll(); }};
          panel.appendChild(back);
        }}
      }}

      function renderSummary() {{
        const pct = Math.round(((state.step + 1) / 3) * 100);
        document.getElementById("progressFill").style.width = pct + "%";
        document.getElementById("progressLabel").textContent = "Step " + (state.step + 1) + " of 3 · " + state.items.filter(i => i.chosen).length + " capabilities selected";
        const chosen = state.items.filter(i => i.chosen);
        const answered = state.answers.filter(a => a && a.trim()).length;
        const brief = document.getElementById("briefSummary");
        brief.replaceChildren();

        const scopeP = document.createElement("p");
        const scopeStrong = document.createElement("strong");
        scopeStrong.textContent = "Selected scope (" + chosen.length + "):";
        scopeP.appendChild(scopeStrong);
        brief.appendChild(scopeP);

        const scopeList = document.createElement("ul");
        scopeList.style.paddingLeft = "18px";
        scopeList.style.margin = "6px 0 12px";
        if (chosen.length) {{
          chosen.forEach(item => {{
            const li = document.createElement("li");
            li.textContent = item.title;
            scopeList.appendChild(li);
          }});
        }} else {{
          const li = document.createElement("li");
          li.textContent = "No capabilities selected yet.";
          scopeList.appendChild(li);
        }}
        brief.appendChild(scopeList);

        const tradeoffsP = document.createElement("p");
        tradeoffsP.style.color = "var(--muted)";
        tradeoffsP.style.fontSize = "13px";
        tradeoffsP.appendChild(document.createTextNode("Tradeoffs answered: "));
        const tradeoffsStrong = document.createElement("strong");
        tradeoffsStrong.textContent = answered + " / " + state.questions.length;
        tradeoffsP.appendChild(tradeoffsStrong);
        brief.appendChild(tradeoffsP);

        if (state.customNote.trim()) {{
          const noteP = document.createElement("p");
          noteP.style.background = "var(--soft)";
          noteP.style.padding = "10px";
          noteP.style.borderRadius = "10px";
          noteP.style.fontSize = "13px";
          noteP.textContent = state.customNote;
          brief.appendChild(noteP);
        }}
      }}

      function renderAll() {{
        renderStep();
        renderSummary();
      }}

      document.querySelectorAll(".step-btn").forEach(btn => {{
        btn.onclick = () => {{ state.step = Number(btn.dataset.step); renderAll(); }};
      }});
      document.getElementById("focusToggleBtn").onclick = () => {{
        state.focusMode = !state.focusMode;
        document.body.style.background = state.focusMode ? "#f3efe6" : "var(--bg)";
        document.getElementById("focusToggleBtn").textContent = "Calm Focus Mode: " + (state.focusMode ? "On" : "Off");
      }};

      renderAll();
    }})();
  </script>
</body>
</html>
"""


def _build_explore_llm_prompt(
    *,
    option_label: str,
    archetype: str,
    goal: str,
    project: str,
    questions: list[str] | None = None,
) -> str:
    display_title = _format_display_title(goal)
    is_option_a = "option a" in option_label.lower()
    visual_spec = (
        "Visual & Layout Direction (Option A — High-Velocity Power Workspace):\n"
        "- High-contrast dark modern workspace palette (deep slate/charcoal surfaces, crisp subtle borders, vivid semantic accents, AA+ contrast).\n"
        "- Dense, scannable multi-pane layout (navigation/filter rail, primary interactive canvas, live inspector or slide-over drawer) that collapses cleanly on mobile.\n"
        "- Keyboard-first ergonomics (e.g., `/` to focus search, quick-add composer, instant filter pills, live KPI counters, inline actions, activity log)."
        if is_option_a
        else "Visual & Layout Direction (Option B — Calm Guided Editorial Experience):\n"
        "- High-contrast warm light editorial palette (warm paper surfaces, deep ink typography, refined accent palette, generous spacing, AA+ contrast).\n"
        "- Guided progressive-disclosure experience (crisp Title Case hero, interactive step/mode switcher or curated cards, live preview/summary rail, modal or inline drawer for deeper adjustments).\n"
        "- Low cognitive load, clear visual hierarchy, effortless mobile responsiveness."
    )
    questions_block = ""
    if questions:
        q_lines = "\n".join(f"  - {q}" for q in questions[:3])
        questions_block = f"\nKey product tradeoffs to reflect in the interactive UX:\n{q_lines}\n"

    return (
        f"Build a complete, genuinely domain-specific, single-file interactive HTML+CSS+JS prototype for {option_label} ({archetype}).\n"
        f"Project: {project}\n"
        f"Product Goal: {goal}\n"
        f"Display Title (use clean Title Case): {display_title}\n"
        f"{questions_block}\n"
        f"{visual_spec}\n\n"
        "Strict Quality & Technical Requirements:\n"
        "- Do NOT run tools, read files, or write files on disk. Output ONLY the raw HTML document.\n"
        "- Populate with realistic, domain-authentic sample data, metrics, categories, copy, and actions tailored specifically to this goal "
        "(NEVER use generic placeholders like ITEM-101, ITEM-102, Lorem ipsum, or 'quick-start flow').\n"
        "- Include rich, working client-side JavaScript interactivity tailored to the domain: live search/filters, stateful add/edit/toggle actions, "
        "a detail inspector or modal/preview drawer, live-updating metrics/totals, and clean empty states.\n"
        "- Use proper Title Case for headings and section titles (never render raw lowercase goal text as <h1>).\n"
        "- Zero external CDN links, zero external scripts, zero external stylesheets or web fonts (100% self-contained inline <style> and <script>).\n"
        "- Include <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"> and clean responsive CSS.\n"
        "- Render user-entered text safely with textContent/DOM APIs (no unsafe innerHTML injection).\n"
        "- Keep the full single-file document concise and well-structured (~140–220 lines) so it renders immediately without bloat.\n"
        "- Output ONLY valid HTML starting with <!DOCTYPE html> and ending with </html> (no surrounding commentary)."
    )


def _maybe_customize_html_with_llm(
    *,
    option_label: str,
    archetype: str,
    goal: str,
    project: str,
    fallback_html: str,
    questions: list[str] | None = None,
    timeout_sec: float | None = None,
) -> str:
    agy_bin = resolve_agy_bin()
    if not agy_bin:
        return fallback_html
    effective_timeout = _resolve_explore_llm_timeout(timeout_sec)
    raw_effort = os.environ.get("ORCHESTRATOR_EXPLORE_LLM_EFFORT", "low").strip().lower()
    effort = raw_effort if raw_effort in {"low", "medium", "high"} else "low"
    prompt = _build_explore_llm_prompt(
        option_label=option_label,
        archetype=archetype,
        goal=goal,
        project=project,
        questions=questions,
    )
    cmd = build_agy_command(
        agy_bin,
        prompt,
        output_format="json",
        effort=effort,
        skip_permissions=True,
    )
    model = os.environ.get("ORCHESTRATOR_EXPLORE_LLM_MODEL", "gemini-4-neon-low").strip()
    if model and "--model" not in cmd:
        cmd = [*cmd, "--model", model]
    if "--disable-slash-commands" not in cmd:
        cmd = [*cmd, "--disable-slash-commands"]
    try:
        with tempfile.TemporaryDirectory(prefix="orch-explore-llm-") as tmp_dir:
            proc = subprocess.run(
                cmd,
                cwd=tmp_dir,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=effective_timeout,
                check=False,
            )
    except subprocess.TimeoutExpired:
        logger.warning(
            "Explore LLM generation timed out for %s after %.1fs; using fallback template.",
            option_label,
            effective_timeout,
        )
        return fallback_html
    except OSError as exc:
        logger.warning("Explore LLM invocation failed for %s: %s; using fallback template.", option_label, exc)
        return fallback_html
    if proc.returncode != 0 or not proc.stdout:
        logger.warning(
            "Explore LLM returned exit=%s (stdout_len=%d) for %s; using fallback template.",
            proc.returncode,
            len(proc.stdout or ""),
            option_label,
        )
        return fallback_html
    extracted = _extract_html_from_llm(proc.stdout)
    if not extracted:
        logger.warning("Explore LLM output failed interactive HTML validation for %s; using fallback template.", option_label)
        return fallback_html
    return extracted


class DiscoveryManager:
    """Manages throwaway A/B prototype discovery sessions and promotion to production SPEC.md."""

    def __init__(self, redis_url: str, config: OrchestratorConfig | None = None) -> None:
        self.redis_url = redis_url
        self.config = config
        self._client = _redis_client(redis_url)
        self.preview_manager = PreviewManager(redis_url, config=config)

    @staticmethod
    def generate_tradeoff_questions(goal: str) -> list[str]:
        """Return 3 concise product tradeoff questions tailored to `goal`."""
        clean_goal = re.sub(r"\s+", " ", (goal or "").strip()) or "this workflow"
        lowered = clean_goal.lower()

        # Question 1: Information density & interaction model
        if any(k in lowered for k in ("dashboard", "analytics", "metrics", "monitor", "table", "admin", "ops")):
            q1 = f"For {clean_goal}, should we optimize for dense scanability (tables & filters upfront) or progressive drill-down cards?"
        elif any(k in lowered for k in ("onboarding", "signup", "checkout", "wizard", "form", "booking")):
            q1 = f"For {clean_goal}, do users convert better with a single high-speed form or a calm multi-step guided flow?"
        elif any(k in lowered for k in ("chat", "feed", "social", "inbox", "message", "collab", "comment")):
            q1 = f"For {clean_goal}, should real-time activity stay pinned in a split workspace or tucked into a focused reading stream?"
        else:
            q1 = f"For {clean_goal}, should the default screen prioritize power-user speed (3-pane + shortcuts) or guided clarity (step-by-step cards)?"

        # Question 2: Primary audience & device posture
        if any(k in lowered for k in ("mobile", "ios", "android", "phone", "responsive")):
            q2 = f"In {clean_goal}, what single primary action must stay thumb-reachable on mobile without opening a secondary menu?"
        elif any(k in lowered for k in ("ai", "agent", "llm", "copilot", "search", "recommend")):
            q2 = f"In {clean_goal}, how much automation should happen automatically versus requiring explicit human review before applying?"
        else:
            q2 = f"Who is the primary day-one persona for {clean_goal}—repeat power users expecting keyboard velocity or first-time users needing guardrails?"

        # Question 3: Scope & V1 boundary
        if any(k in lowered for k in ("billing", "payment", "pricing", "plan", "subscription")):
            q3 = f"Which edge case is non-negotiable for V1 of {clean_goal} (plan upgrades, proration clarity, or self-serve cancellation)?"
        elif any(k in lowered for k in ("editor", "markdown", "notes", "doc", "canvas", "builder")):
            q3 = f"For V1 of {clean_goal}, should we invest first in instant live preview/autosave or richer sharing and export formats?"
        else:
            q3 = f"What is the one V1 success signal for {clean_goal} we should verify live before adding secondary settings or customization?"

        return [q1, q2, q3]

    def create_and_build_prototypes(
        self,
        goal: str,
        *,
        project: str,
        repo_root: Path,
        channel_id: str,
        user_id: str,
        use_llm: bool = False,
    ) -> dict[str, Any]:
        """Build 2 distinct interactive HTML+CSS+JS prototypes, start both live previews, and persist metadata."""
        clean_goal = re.sub(r"\s+", " ", (goal or "").strip()) or "Product prototype exploration"
        resolved_root = Path(repo_root).expanduser().resolve()
        explore_id = f"exp-{_slugify(clean_goal)}-{uuid.uuid4().hex[:4]}"
        explore_dir = resolved_root / ".orchestrator" / "explores" / explore_id
        opt_a_dir = explore_dir / "option-a"
        opt_b_dir = explore_dir / "option-b"
        opt_a_dir.mkdir(parents=True, exist_ok=True)
        opt_b_dir.mkdir(parents=True, exist_ok=True)

        questions = self.generate_tradeoff_questions(clean_goal)

        fallback_a = _render_option_a_html(
            explore_id=explore_id,
            goal=clean_goal,
            project=project,
            questions=questions,
        )
        fallback_b = _render_option_b_html(
            explore_id=explore_id,
            goal=clean_goal,
            project=project,
            questions=questions,
        )
        html_a = fallback_a
        html_b = fallback_b
        mode_a = "fallback"
        mode_b = "fallback"

        if use_llm:
            specs = {
                "a": {
                    "option_label": "Option A",
                    "archetype": "High-Velocity Power Workspace (dark compact 3-pane command-first layout)",
                    "fallback_html": fallback_a,
                },
                "b": {
                    "option_label": "Option B",
                    "archetype": "Calm Guided Editorial Experience (airy card-first split layout)",
                    "fallback_html": fallback_b,
                },
            }
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                futures = {
                    key: pool.submit(
                        _maybe_customize_html_with_llm,
                        option_label=spec["option_label"],
                        archetype=spec["archetype"],
                        goal=clean_goal,
                        project=project,
                        fallback_html=spec["fallback_html"],
                        questions=questions,
                    )
                    for key, spec in specs.items()
                }
                generated: dict[str, tuple[str, str]] = {}
                for key, fut in futures.items():
                    fb = specs[key]["fallback_html"]
                    try:
                        result_html = fut.result()
                    except Exception as exc:
                        logger.warning("Explore LLM worker failed for option %s: %s", key, exc)
                        generated[key] = (fb, "fallback")
                    else:
                        if isinstance(result_html, str) and result_html and result_html != fb:
                            generated[key] = (result_html, "llm")
                        else:
                            generated[key] = (fb, "fallback")
                html_a, mode_a = generated["a"]
                html_b, mode_b = generated["b"]

        index_a = opt_a_dir / "index.html"
        index_b = opt_b_dir / "index.html"
        index_a.write_text(html_a, encoding="utf-8")
        index_b.write_text(html_b, encoding="utf-8")

        target_a = f"{explore_id}-a"
        target_b = f"{explore_id}-b"
        preview_a = self.preview_manager.start_preview(
            target_a,
            opt_a_dir,
            project=project,
            task_id=explore_id,
            allow_placeholder=False,
        )
        try:
            preview_b = self.preview_manager.start_preview(
                target_b,
                opt_b_dir,
                project=project,
                task_id=explore_id,
                allow_placeholder=False,
            )
        except Exception:
            self.preview_manager.stop_preview(target_a)
            raise

        now = datetime.now(timezone.utc).isoformat()
        session: dict[str, Any] = {
            "explore_id": explore_id,
            "goal": clean_goal,
            "project": project,
            "repo_root": str(resolved_root),
            "channel_id": str(channel_id),
            "user_id": str(user_id),
            "status": "active",
            "promoted_option": None,
            "spec_path": None,
            "tradeoff_questions": questions,
            "options": {
                "a": {
                    "id": "a",
                    "name": "High-Velocity Power Workspace",
                    "summary": "Dark compact 3-pane, command-first layout with live search, status views, and inline inspector.",
                    "generation_mode": mode_a,
                    "dir": str(opt_a_dir),
                    "index_path": str(index_a),
                    "preview_target_id": target_a,
                    "local_url": preview_a["local_url"],
                    "public_url": preview_a["public_url"],
                    "preview_path": preview_a["preview_path"],
                    "port": preview_a["port"],
                },
                "b": {
                    "id": "b",
                    "name": "Calm Guided Editorial Experience",
                    "summary": "Airy card-first split layout with guided stepper, tradeoff notes, and live editorial brief.",
                    "generation_mode": mode_b,
                    "dir": str(opt_b_dir),
                    "index_path": str(index_b),
                    "preview_target_id": target_b,
                    "local_url": preview_b["local_url"],
                    "public_url": preview_b["public_url"],
                    "preview_path": preview_b["preview_path"],
                    "port": preview_b["port"],
                },
            },
            "created_at": now,
            "updated_at": now,
        }
        self._client.hset(EXPLORES_REDIS_KEY, explore_id, json.dumps(session))
        return session

    def get_explore(self, explore_id: str) -> dict[str, Any] | None:
        raw = self._client.hget(EXPLORES_REDIS_KEY, explore_id)
        if not raw:
            return None
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return None
        return data if isinstance(data, dict) else None

    def list_explores(self) -> list[dict[str, Any]]:
        raw_all = self._client.hgetall(EXPLORES_REDIS_KEY)
        items: list[dict[str, Any]] = []
        for raw in raw_all.values():
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if isinstance(data, dict):
                items.append(data)
        items.sort(key=lambda item: str(item.get("created_at", "")), reverse=True)
        return items

    def promote_option(self, explore_id: str, choice: str) -> dict[str, Any]:
        """Promote Option 'a' or 'b' into SPEC.md, stop both throwaway previews, and return a /task dispatch payload."""
        norm = (choice or "").strip().lower()
        if norm in {"option-a", "option_a", "option a"}:
            norm = "a"
        elif norm in {"option-b", "option_b", "option b"}:
            norm = "b"
        if norm not in {"a", "b"}:
            raise ValueError(f"Invalid choice {choice!r}; expected 'a' or 'b'.")

        session = self.get_explore(explore_id)
        if session is None:
            raise KeyError(f"Unknown explore_id: {explore_id}")

        status = str(session.get("status") or "").strip().lower()
        if status not in {"active", "open"}:
            raise ValueError(
                f"Cannot promote explore {explore_id!r}: session status is {status or 'unknown'!r} "
                f"(expected 'active' or 'open')."
            )

        loser = "b" if norm == "a" else "a"
        winner_meta = session["options"][norm]
        loser_meta = session["options"][loser]

        for opt_key in ("a", "b"):
            opt_meta = (session.get("options") or {}).get(opt_key) or {}
            target_id = str(opt_meta.get("preview_target_id") or f"{explore_id}-{opt_key}")
            self.preview_manager.stop_preview(target_id)

        repo_root = Path(session["repo_root"]).expanduser().resolve()
        spec_dir = repo_root / ".orchestrator" / "explores" / explore_id
        spec_dir.mkdir(parents=True, exist_ok=True)
        spec_path = spec_dir / "SPEC.md"

        questions = session.get("tradeoff_questions") or []
        questions_md = "\n".join(f"{idx + 1}. {q}" for idx, q in enumerate(questions)) or "- None recorded"

        spec_content = (
            f"# Discovery Specification — {session['goal']}\n\n"
            f"- **Explore ID:** `{explore_id}`\n"
            f"- **Project:** `{session['project']}`\n"
            f"- **Selected Direction:** Option {norm.upper()} — *{winner_meta['name']}* (throwaway preview stopped)\n"
            f"- **Reference Prototype:** `{winner_meta['index_path']}`\n"
            f"- **Throwaway Prototype URL (stopped):** {winner_meta['public_url']}\n"
            f"- **Discarded Direction:** Option {loser.upper()} — *{loser_meta['name']}* (throwaway preview stopped)\n\n"
            f"## Product Goal\n\n{session['goal']}\n\n"
            f"## Chosen UX Direction (Option {norm.upper()})\n\n"
            f"{winner_meta['summary']}\n\n"
            f"## Product Tradeoff Questions\n\n{questions_md}\n\n"
            "## Production Implementation Requirements\n\n"
            "1. Implement the chosen Option "
            f"{norm.upper()} interaction model inside the `{session['project']}` codebase using real application state and persistence.\n"
            "2. Preserve responsive desktop + mobile ergonomics and accessible controls demonstrated in the winning prototype.\n"
            "3. Add automated unit/integration tests covering the core user journey and edge states.\n"
            "4. Verify the running app in a live browser before marking ready for human review.\n"
        )
        spec_path.write_text(spec_content, encoding="utf-8")

        now = datetime.now(timezone.utc).isoformat()
        session["promoted_option"] = norm
        session["status"] = "promoted"
        session["spec_path"] = str(spec_path)
        session["updated_at"] = now
        self._client.hset(EXPLORES_REDIS_KEY, explore_id, json.dumps(session))

        prompt = (
            f"Implement production feature for '{session['goal']}' following promoted Discovery Option "
            f"{norm.upper()} ({winner_meta['name']}). Read the full specification at {spec_path} and "
            f"reference the throwaway prototype at {winner_meta['index_path']}. Build with real app state, "
            "automated tests, and live browser verification."
        )
        return {
            "explore_id": explore_id,
            "choice": norm,
            "spec_path": str(spec_path),
            "prompt": prompt,
            "project": session["project"],
            "repo_root": session["repo_root"],
        }

    def kill_explore(self, explore_id: str) -> bool:
        """Stop both Option A and Option B previews and mark the discovery session as killed."""
        session = self.get_explore(explore_id)
        self.preview_manager.stop_preview(f"{explore_id}-a")
        self.preview_manager.stop_preview(f"{explore_id}-b")
        if session is None:
            return False
        session["status"] = "killed"
        session["updated_at"] = datetime.now(timezone.utc).isoformat()
        self._client.hset(EXPLORES_REDIS_KEY, explore_id, json.dumps(session))
        return True
