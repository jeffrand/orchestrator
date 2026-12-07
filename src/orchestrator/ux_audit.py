"""Phase 1: Multimodal Vision UX Critique & Synthetic User Persona Audit Engine."""

from __future__ import annotations

import json
import logging
import re
import shutil
import subprocess
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from orchestrator.mention_router import build_agy_command, resolve_agy_bin
from orchestrator.preview import (
    _chrome_launch_prefix,
    _find_chrome_binary,
    verify_preview_in_browser,
)

logger = logging.getLogger(__name__)

EMPIRICAL_AUDIT_NOTE = "Empirical DOM-only audit (visual layout not VLM-inspected)"
EMPIRICAL_SCORE_CAP = 7

CRITICAL_PERSONAS: tuple[str, str, str] = (
    "First-Time Mobile User",
    "Power User",
    "Accessibility & Design Critic",
)


@dataclass
class UXAuditResult:
    """Structured result of a multi-viewport + 3-persona UX audit."""

    passed: bool
    overall_score: float
    visual_polish: int
    layout_contrast: int
    spec_match: int
    personas: list[dict[str, str]] = field(default_factory=list)
    defects: list[str] = field(default_factory=list)
    repair_instructions: str = ""
    desktop_screenshot: str | None = None
    mobile_screenshot: str | None = None
    http_status: int = 0
    latency_ms: int = 0
    assets_checked: int = 0
    failed_assets: list[str] = field(default_factory=list)
    interactive_elements: int = 0
    mode: str = "empirical"
    vlm_fallback_reason: str = ""
    checked_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": bool(self.passed),
            "overall_score": float(self.overall_score),
            "visual_polish": int(self.visual_polish),
            "layout_contrast": int(self.layout_contrast),
            "spec_match": int(self.spec_match),
            "personas": list(self.personas),
            "defects": list(self.defects),
            "repair_instructions": str(self.repair_instructions),
            "desktop_screenshot": self.desktop_screenshot,
            "mobile_screenshot": self.mobile_screenshot,
            "http_status": int(self.http_status),
            "latency_ms": int(self.latency_ms),
            "assets_checked": int(self.assets_checked),
            "failed_assets": list(self.failed_assets),
            "interactive_elements": int(self.interactive_elements),
            "mode": str(self.mode),
            "vlm_fallback_reason": str(self.vlm_fallback_reason),
            "checked_at": str(self.checked_at),
        }

_VIEWPORT_META_RE = re.compile(
    r"""<meta\b[^>]*\bname\s*=\s*["']?viewport["']?[^>]*>""",
    re.IGNORECASE,
)
_TITLE_RE = re.compile(r"<title\b[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)
_LANG_RE = re.compile(r"""<html\b[^>]*\blang\s*=\s*["']?[A-Za-z-]+["']?""", re.IGNORECASE)
_HEADING_RE = re.compile(r"<h([1-6])\b", re.IGNORECASE)
_LANDMARK_RE = re.compile(r"<(?:main|nav|header|footer|section|article|aside)\b", re.IGNORECASE)
_INTERACTIVE_RE = re.compile(r"<(?:button|a|input|textarea|select|form)\b", re.IGNORECASE)
_BUTTON_RE = re.compile(r"<button\b", re.IGNORECASE)
_LINK_RE = re.compile(r"<a\b[^>]*\bhref\s*=", re.IGNORECASE)
_INPUT_TAG_RE = re.compile(r"<input\b[^>]*>", re.IGNORECASE)
_FORM_RE = re.compile(r"<form\b", re.IGNORECASE)
_LABEL_FOR_RE = re.compile(r"""<label\b[^>]*\bfor\s*=\s*["']([^"']+)["']""", re.IGNORECASE)
_LABEL_TAG_RE = re.compile(r"<label\b", re.IGNORECASE)
_IMG_TAG_RE = re.compile(r"<img\b[^>]*>", re.IGNORECASE)
_STYLE_BLOCK_RE = re.compile(r"<style\b[^>]*>(.*?)</style>", re.IGNORECASE | re.DOTALL)
_INLINE_STYLE_RE = re.compile(r"""\bstyle\s*=\s*(["'])(.*?)\1""", re.IGNORECASE | re.DOTALL)
_TABLE_WIDTH_RE = re.compile(r"""<table\b[^>]*\bwidth\s*=\s*["']?(\d+)(?:px)?["']?""", re.IGNORECASE)
_MEDIA_BLOCK_RE = re.compile(r"@media[^{]*\{(?:[^{}]|\{[^{}]*\})*\}", re.IGNORECASE | re.DOTALL)
_FIXED_WIDTH_PROP_RE = re.compile(r"(?:^|[;\s{])(min-width|width)\s*:\s*(\d+)px", re.IGNORECASE)
_OVERFLOW_SCROLL_RE = re.compile(r"overflow-x\s*:\s*scroll", re.IGNORECASE)
_VIEWPORT_FIXED_WIDTH_RE = re.compile(r"\bwidth\s*=\s*(\d+)\b", re.IGNORECASE)
_ASIDE_OR_NAV_STYLE_RE = re.compile(
    r"""<(aside|nav)\b[^>]*\bstyle\s*=\s*(["'])(.*?)\2""",
    re.IGNORECASE | re.DOTALL,
)
_SIDEBAR_ATTR_STYLE_RE = re.compile(
    r"""<[a-z0-9-]+\b[^>]*\b(?:class|id)\s*=\s*["'][^"']*sidebar[^"']*["'][^>]*\bstyle\s*=\s*(["'])(.*?)\1""",
    re.IGNORECASE | re.DOTALL,
)
_SIDEBAR_CSS_RULE_RE = re.compile(
    r"""(?:^|[},])\s*([^{}]*(?:\baside\b|[.#]sidebar\b|\bnav\b)[^{}]*)\{([^}]*)\}""",
    re.IGNORECASE | re.DOTALL,
)
_GRID_COLS_RE = re.compile(r"grid-template-columns\s*:\s*([^;}{]+)", re.IGNORECASE)
_EXTERNAL_CSS_RE = re.compile(
    r"""<link\b[^>]*\brel\s*=\s*["']?stylesheet["']?[^>]*>""",
    re.IGNORECASE,
)
_TAG_STRIP_RE = re.compile(r"<(?:script|style)\b[^>]*>.*?</(?:script|style)>|<[^>]+>", re.IGNORECASE | re.DOTALL)

_ERROR_SIGNATURES: tuple[tuple[str, str], ...] = (
    ("Traceback (most recent call last)", "Python traceback rendered in page"),
    ("502 Bad Gateway", "502 Bad Gateway error page"),
    ("500 Internal Server Error", "500 Internal Server Error page"),
    ("503 Service Unavailable", "503 Service Unavailable error page"),
    ("504 Gateway Timeout", "504 Gateway Timeout error page"),
    ("Unhandled Runtime Error", "Unhandled runtime error overlay"),
    ("Application error: a client-side exception", "Client-side application crash"),
    ("Uncaught TypeError", "Uncaught TypeError in rendered page"),
    ("Uncaught ReferenceError", "Uncaught ReferenceError in rendered page"),
    ("Uncaught SyntaxError", "Uncaught SyntaxError in rendered page"),
    ("Hydration failed", "Framework hydration error"),
    ("Cannot GET /", "Unmatched root route (Cannot GET /)"),
    ("ModuleNotFoundError:", "Python ModuleNotFoundError in page"),
)

_PROMPT_STOP_WORDS = {
    "a", "an", "the", "to", "for", "of", "in", "on", "with", "and", "or",
    "build", "create", "make", "implement", "write", "add", "update", "fix",
    "app", "page", "web", "site", "ui", "ux", "that", "this", "from", "into",
    "user", "users", "should", "must", "have", "using", "clean", "modern",
}


def _detect_error_strings(html_text: str, visible_text: str) -> list[str]:
    found: list[str] = []
    combined = f"{html_text}\n{visible_text}"
    for token, label in _ERROR_SIGNATURES:
        if token in combined and label not in found:
            found.append(label)
    return found


def _detect_mobile_overflow(html_text: str) -> list[str]:
    """Heuristically detect fixed-width CSS/HTML declarations that overflow a 390px mobile viewport."""
    issues: list[str] = []

    def _add(msg: str) -> None:
        if msg not in issues:
            issues.append(msg)

    # 1. Fixed wide pixel viewport meta (e.g. width=1024)
    for meta_tag in _VIEWPORT_META_RE.findall(html_text):
        for raw_px in _VIEWPORT_FIXED_WIDTH_RE.findall(meta_tag):
            px = int(raw_px)
            if px > 420:
                _add(f"Viewport meta pins fixed width={px}px (> 390px mobile viewport)")

    # 2. Inline fixed widths / overflow-x: scroll
    for _quote, style_val in _INLINE_STYLE_RE.findall(html_text):
        lowered = style_val.lower()
        if "max-width" in lowered:
            continue
        for prop, raw_px in _FIXED_WIDTH_PROP_RE.findall(style_val):
            px = int(raw_px)
            if px > 420:
                _add(f"Inline {prop}: {px}px exceeds 390px mobile viewport without max-width")
        if _OVERFLOW_SCROLL_RE.search(style_val):
            _add("Inline overflow-x: scroll forces horizontal scrollbar on mobile")

    # 3. Inline fixed-width sidebars / <aside> / <nav> crowding 390px mobile screens
    for tag_name, _quote, style_val in _ASIDE_OR_NAV_STYLE_RE.findall(html_text):
        if "max-width" in style_val.lower():
            continue
        for prop, raw_px in _FIXED_WIDTH_PROP_RE.findall(style_val):
            px = int(raw_px)
            if px >= 260:
                _add(f"Fixed <{tag_name.lower()}> {prop}: {px}px crowds 390px mobile viewport without responsive collapse")
    for _quote, style_val in _SIDEBAR_ATTR_STYLE_RE.findall(html_text):
        if "max-width" in style_val.lower():
            continue
        for prop, raw_px in _FIXED_WIDTH_PROP_RE.findall(style_val):
            px = int(raw_px)
            if px >= 260:
                _add(f"Fixed sidebar {prop}: {px}px crowds 390px mobile viewport without responsive collapse")

    # 4. Unconditional <style> rules outside @media blocks
    for style_block in _STYLE_BLOCK_RE.findall(html_text):
        has_media = bool(_MEDIA_BLOCK_RE.search(style_block))
        unconditional = _MEDIA_BLOCK_RE.sub("", style_block)
        for prop, raw_px in _FIXED_WIDTH_PROP_RE.findall(unconditional):
            px = int(raw_px)
            if prop.lower() == "min-width" and px > 420:
                _add(f"Unconditional CSS min-width: {px}px exceeds 390px mobile viewport")
            elif prop.lower() == "width" and px > 600 and "max-width" not in unconditional.lower():
                _add(f"Unconditional CSS width: {px}px exceeds 390px mobile viewport")

        if not has_media:
            for selector, decls in _SIDEBAR_CSS_RULE_RE.findall(unconditional):
                if "max-width" in decls.lower():
                    continue
                for prop, raw_px in _FIXED_WIDTH_PROP_RE.findall(decls):
                    px = int(raw_px)
                    if px >= 260:
                        sel = re.sub(r"\s+", " ", selector.strip())[:40]
                        _add(
                            f"Unconditional sidebar/nav CSS ({sel} {prop}: {px}px) lacks @media responsive collapse for 390px mobile"
                        )
            for grid_val in _GRID_COLS_RE.findall(unconditional):
                px_tracks = [int(v) for v in re.findall(r"(\d+)px", grid_val, flags=re.IGNORECASE)]
                if sum(px_tracks) > 420:
                    _add(
                        f"Unconditional CSS grid-template-columns fixed tracks ({sum(px_tracks)}px total) exceed 390px mobile viewport without @media"
                    )

    for raw_px in _TABLE_WIDTH_RE.findall(html_text):
        px = int(raw_px)
        if px > 420:
            _add(f"Fixed table width={px}px exceeds 390px mobile viewport")

    return issues[:5]


def _inspect_dom(html_text: str) -> dict[str, Any]:
    """Extract structured DOM, mobile layout, and accessibility signals from HTML."""
    raw = html_text or ""
    visible = re.sub(r"\s+", " ", _TAG_STRIP_RE.sub(" ", raw)).strip()

    title_match = _TITLE_RE.search(raw)
    title = re.sub(r"\s+", " ", title_match.group(1)).strip()[:120] if title_match else ""

    headings = _HEADING_RE.findall(raw)
    h1_count = sum(1 for lvl in headings if lvl == "1")
    heading_count = len(headings)

    label_fors = {val.strip() for val in _LABEL_FOR_RE.findall(raw) if val.strip()}
    total_labels = len(_LABEL_TAG_RE.findall(raw))

    inputs = _INPUT_TAG_RE.findall(raw)
    text_like_inputs = 0
    unlabeled_inputs = 0
    for tag in inputs:
        type_match = re.search(r"""\btype\s*=\s*["']?([A-Za-z0-9_-]+)["']?""", tag, re.IGNORECASE)
        input_type = type_match.group(1).lower() if type_match else "text"
        if input_type in {"hidden", "submit", "button", "reset", "image"}:
            continue
        text_like_inputs += 1
        has_attr_label = bool(
            re.search(r"""\b(?:aria-label|aria-labelledby|placeholder|title)\s*=""", tag, re.IGNORECASE)
        )
        id_match = re.search(r"""\bid\s*=\s*["']([^"']+)["']""", tag, re.IGNORECASE)
        has_for_label = bool(id_match and id_match.group(1).strip() in label_fors)
        if not (has_attr_label or has_for_label):
            unlabeled_inputs += 1
    # If inputs are wrapped inside <label> tags without `for=`, credit them
    if unlabeled_inputs > 0 and total_labels >= text_like_inputs > 0:
        unlabeled_inputs = 0

    imgs = _IMG_TAG_RE.findall(raw)
    images_missing_alt = sum(
        1 for img in imgs if not re.search(r"""\balt\s*=""", img, re.IGNORECASE)
    )

    return {
        "title": title,
        "has_title": bool(title),
        "has_viewport_meta": bool(_VIEWPORT_META_RE.search(raw)),
        "has_lang_attr": bool(_LANG_RE.search(raw)),
        "h1_count": h1_count,
        "heading_count": heading_count,
        "has_semantic_landmarks": bool(_LANDMARK_RE.search(raw)),
        "interactive_elements": len(_INTERACTIVE_RE.findall(raw)),
        "button_count": len(_BUTTON_RE.findall(raw)),
        "link_count": len(_LINK_RE.findall(raw)),
        "input_count": len(inputs),
        "form_count": len(_FORM_RE.findall(raw)),
        "unlabeled_inputs": unlabeled_inputs,
        "images_total": len(imgs),
        "images_missing_alt": images_missing_alt,
        "dom_text_len": len(visible),
        "visible_text_excerpt": visible[:1200],
        "has_external_stylesheets": bool(_EXTERNAL_CSS_RE.search(raw)),
        "overflow_issues": _detect_mobile_overflow(raw),
        "error_strings": _detect_error_strings(raw, visible),
    }


def capture_multi_viewport(
    url: str,
    out_dir: Path,
    *,
    timeout_sec: float = 20.0,
) -> dict[str, Any]:
    """Capture desktop + mobile (390x844) screenshots and inspect rendered DOM across viewports."""
    target_dir = Path(out_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    desktop_shot_path = target_dir / "desktop_preview.png"
    mobile_shot_path = target_dir / "mobile_preview.png"

    desktop = verify_preview_in_browser(
        url,
        screenshot_path=desktop_shot_path,
        timeout_sec=timeout_sec,
    )
    http_status = int(desktop.get("http_status") or 0)
    mobile_shot: str | None = None
    mobile_chrome_verified = False
    mobile_dom_html = ""
    mobile_errors: list[str] = []

    if http_status == 200:
        chrome_bin = _find_chrome_binary()
        if chrome_bin:
            with tempfile.TemporaryDirectory(prefix="orch-chrome-mobile-") as chrome_profile:
                chrome_mobile_args = [
                    *_chrome_launch_prefix(chrome_bin),
                    "--headless=new",
                    "--disable-gpu",
                    "--no-first-run",
                    "--no-default-browser-check",
                    f"--user-data-dir={chrome_profile}",
                    "--window-size=390,844",
                ]
                dom_file = Path(chrome_profile) / "mobile_dom.html"
                try:
                    with dom_file.open("wb") as dom_fh:
                        dom_proc = subprocess.run(
                            [*chrome_mobile_args, "--dump-dom", url],
                            stdin=subprocess.DEVNULL,
                            stdout=dom_fh,
                            stderr=subprocess.DEVNULL,
                            timeout=min(15.0, timeout_sec),
                            check=False,
                        )
                    dom_text = dom_file.read_text(encoding="utf-8", errors="ignore") if dom_file.is_file() else ""
                    if dom_proc.returncode == 0 and dom_text.strip():
                        mobile_chrome_verified = True
                        mobile_dom_html = dom_text
                except (OSError, subprocess.TimeoutExpired) as exc:
                    mobile_errors.append(f"Headless Chrome mobile DOM check failed: {exc}")

                try:
                    shot_proc = subprocess.run(
                        [*chrome_mobile_args, f"--screenshot={mobile_shot_path}", url],
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=min(15.0, timeout_sec),
                        check=False,
                    )
                    if shot_proc.returncode == 0 and mobile_shot_path.is_file() and mobile_shot_path.stat().st_size > 0:
                        mobile_shot = str(mobile_shot_path)
                except (OSError, subprocess.TimeoutExpired):
                    pass

        if not mobile_dom_html.strip():
            try:
                with httpx.Client(follow_redirects=True, timeout=min(8.0, timeout_sec)) as client:
                    resp = client.get(url)
                    if resp.status_code == 200:
                        mobile_dom_html = resp.text or ""
            except httpx.HTTPError:
                pass

    dom_info = _inspect_dom(mobile_dom_html)
    mobile_empty_body = http_status != 200 or dom_info["dom_text_len"] == 0
    if http_status == 200:
        if mobile_empty_body:
            mobile_errors.append("Mobile viewport (390x844) rendered an empty body")
        if not dom_info["has_viewport_meta"]:
            mobile_errors.append('Missing <meta name="viewport"> tag for mobile responsiveness')
        for issue in dom_info["overflow_issues"]:
            mobile_errors.append(f"Mobile horizontal overflow risk: {issue}")
        for err in dom_info["error_strings"]:
            mobile_errors.append(f"Rendered error detected: {err}")

    interactive_elements = max(
        int(desktop.get("interactive_elements") or 0),
        int(dom_info.get("interactive_elements") or 0),
    )
    dom_text_len = max(
        int(desktop.get("dom_text_len") or 0),
        int(dom_info.get("dom_text_len") or 0),
    )
    title = str(desktop.get("title") or dom_info.get("title") or "")
    combined_errors = list(dict.fromkeys([*(desktop.get("errors") or []), *mobile_errors]))
    failed_assets = list(desktop.get("failed_assets") or [])
    passed = (
        bool(desktop.get("passed"))
        and http_status == 200
        and not failed_assets
        and not mobile_empty_body
        and not dom_info["error_strings"]
    )

    dom_summary = {
        **dom_info,
        "title": title,
        "has_title": bool(title),
        "interactive_elements": interactive_elements,
        "dom_text_len": dom_text_len,
    }

    return {
        "url": url,
        "passed": passed,
        "http_status": http_status,
        "latency_ms": int(desktop.get("latency_ms") or 0),
        "title": title,
        "assets_checked": int(desktop.get("assets_checked") or 0),
        "failed_assets": failed_assets,
        "dom_text_len": dom_text_len,
        "interactive_elements": interactive_elements,
        "chrome_verified": bool(desktop.get("chrome_verified")) or mobile_chrome_verified,
        "desktop_screenshot": desktop.get("screenshot_path"),
        "mobile_screenshot": mobile_shot,
        "desktop": desktop,
        "mobile": {
            "viewport": "390x844",
            "screenshot_path": mobile_shot,
            "chrome_verified": mobile_chrome_verified,
            "has_viewport_meta": dom_info["has_viewport_meta"],
            "empty_body": mobile_empty_body,
            "dom_text_len": dom_info["dom_text_len"],
            "overflow_issues": dom_info["overflow_issues"],
            "error_strings": dom_info["error_strings"],
            "errors": mobile_errors,
        },
        "dom_summary": dom_summary,
        "errors": combined_errors,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }


def _clamp_score(value: Any, default: int = 5) -> int:
    try:
        return max(1, min(10, int(round(float(value)))))
    except (TypeError, ValueError):
        return default


def _parse_json_object(raw: str) -> dict[str, Any] | None:
    """Extract a JSON object from raw text, tolerating markdown fences or surrounding prose."""
    s = (raw or "").strip()
    if not s:
        return None
    fence_match = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", s, flags=re.DOTALL)
    if fence_match:
        s = fence_match.group(1).strip()
    try:
        parsed = json.loads(s)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass
    start = s.find("{")
    end = s.rfind("}")
    if start != -1 and end > start:
        try:
            parsed = json.loads(s[start : end + 1])
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            return None
    return None


def _is_audit_payload(data: dict[str, Any]) -> bool:
    return any(
        k in data for k in ("visual_polish", "layout_contrast", "spec_match", "personas")
    )


def _extract_vlm_payload(stdout: str) -> dict[str, Any] | None:
    """Parse `agy -p ... --output-format json` stdout, unwrapping common CLI envelopes."""
    outer = _parse_json_object(stdout)
    if not outer:
        return None
    if _is_audit_payload(outer):
        return outer
    for key in ("result", "response", "content", "text", "output", "message"):
        val = outer.get(key)
        if isinstance(val, dict):
            if _is_audit_payload(val):
                return val
            for nested_key in ("response", "content", "text", "output", "message"):
                nested = val.get(nested_key)
                if isinstance(nested, dict) and _is_audit_payload(nested):
                    return nested
                if isinstance(nested, str):
                    inner = _parse_json_object(nested)
                    if inner and _is_audit_payload(inner):
                        return inner
        elif isinstance(val, str):
            inner = _parse_json_object(val)
            if inner and _is_audit_payload(inner):
                return inner
    return None


def _synthesize_repair_instructions(defects: list[str], personas: list[dict[str, str]]) -> str:
    """Build actionable, concrete repair instructions from defects and failing personas."""
    items: list[str] = []
    for defect in defects:
        d = defect.strip()
        if not d:
            continue
        low = d.lower()
        if "viewport" in low:
            items.append('Add `<meta name="viewport" content="width=device-width, initial-scale=1">` inside `<head>`.')
        elif "failed asset" in low or "broken asset" in low:
            items.append(f"Fix broken static assets so every `<script>` and `<link>` returns HTTP 200 ({d}).")
        elif "interactive" in low:
            items.append("Add clear interactive controls (`<button>`, `<form>`, `<input>`, or navigation `<a>` elements) so users can act on the app.")
        elif "empty" in low:
            items.append("Ensure the application renders non-empty visible DOM content on both desktop (1280x800) and mobile (390x844) viewports.")
        elif "overflow" in low:
            items.append(f"Eliminate horizontal overflow on 390px mobile screens by replacing fixed pixel widths with fluid/responsive `max-width: 100%` rules ({d}).")
        elif "http " in low or "error" in low or "traceback" in low:
            items.append(f"Resolve the server/runtime error so the preview responds with HTTP 200 and clean HTML ({d}).")
        elif "title" in low or "heading" in low:
            items.append("Add a descriptive `<title>` and semantic heading hierarchy (`<h1>`) for accessibility and clarity.")
        else:
            items.append(f"Fix UX defect: {d}.")

    if not items:
        for p in personas:
            if p.get("status") == "FAIL" and p.get("finding"):
                items.append(f"[{p['persona']}] Address finding: {p['finding']}")

    deduped = list(dict.fromkeys(items))
    return "\n".join(f"{idx}. {line}" for idx, line in enumerate(deduped, start=1))


def _evaluate_empirical(capture: dict[str, Any], prompt: str) -> dict[str, Any]:
    """Deterministic empirical UX + 3-persona evaluation grounded in capture signals."""
    http_status = int(capture.get("http_status") or 0)
    latency_ms = int(capture.get("latency_ms") or 0)
    failed_assets = list(capture.get("failed_assets") or [])
    interactive_elements = int(capture.get("interactive_elements") or 0)
    dom_text_len = int(capture.get("dom_text_len") or 0)
    dom_summary = capture.get("dom_summary") or {}
    mobile = capture.get("mobile") or {}
    capture_errors = list(capture.get("errors") or [])

    has_viewport_meta = bool(mobile.get("has_viewport_meta", dom_summary.get("has_viewport_meta", False)))
    mobile_empty_body = bool(mobile.get("empty_body", dom_text_len == 0))
    overflow_issues = list(mobile.get("overflow_issues") or dom_summary.get("overflow_issues") or [])
    error_strings = list(mobile.get("error_strings") or dom_summary.get("error_strings") or [])
    has_title = bool(dom_summary.get("has_title", bool(capture.get("title"))))
    heading_count = int(dom_summary.get("heading_count") or 0)
    has_landmarks = bool(dom_summary.get("has_semantic_landmarks", False))
    unlabeled_inputs = int(dom_summary.get("unlabeled_inputs") or 0)
    images_missing_alt = int(dom_summary.get("images_missing_alt") or 0)
    visible_excerpt = str(dom_summary.get("visible_text_excerpt") or "")
    title = str(capture.get("title") or "")

    defects: list[str] = []
    if http_status != 200:
        defects.append(f"Preview returned HTTP {http_status} instead of HTTP 200")
    if failed_assets:
        defects.append(f"Broken assets detected: {', '.join(failed_assets[:5])}")
    for err in error_strings:
        defects.append(f"Runtime/server error in DOM: {err}")
    for cerr in capture_errors:
        if "Server error page" in cerr or "HTTP request failed" in cerr:
            if cerr not in defects:
                defects.append(cerr)
    if http_status == 200 and (dom_text_len == 0 or mobile_empty_body):
        defects.append("Empty DOM body rendered on preview")
    if http_status == 200 and not has_viewport_meta:
        defects.append('Missing <meta name="viewport"> tag for mobile layout')
    for ov in overflow_issues:
        defects.append(f"Mobile horizontal overflow: {ov}")
    if http_status == 200 and dom_text_len > 0 and interactive_elements == 0:
        defects.append("Zero interactive controls (buttons, links, inputs, or forms) detected")
    if http_status == 200 and dom_text_len > 0 and not has_title and heading_count == 0:
        defects.append("Missing both <title> and semantic heading tags (<h1>-<h6>)")

    # Persona 1: First-Time Mobile User
    if http_status != 200:
        p1 = {
            "persona": CRITICAL_PERSONAS[0],
            "status": "FAIL",
            "finding": f"Page failed to load on mobile (HTTP {http_status}).",
        }
    elif error_strings:
        p1 = {
            "persona": CRITICAL_PERSONAS[0],
            "status": "FAIL",
            "finding": f"Error state visible on mobile: {error_strings[0]}.",
        }
    elif mobile_empty_body:
        p1 = {
            "persona": CRITICAL_PERSONAS[0],
            "status": "FAIL",
            "finding": "Blank screen rendered at 390x844 mobile viewport.",
        }
    elif not has_viewport_meta:
        p1 = {
            "persona": CRITICAL_PERSONAS[0],
            "status": "FAIL",
            "finding": 'Missing <meta name="viewport"> tag; page will scale poorly on 390x844 phones.',
        }
    elif overflow_issues:
        p1 = {
            "persona": CRITICAL_PERSONAS[0],
            "status": "FAIL",
            "finding": f"Horizontal layout overflow detected on mobile: {overflow_issues[0]}.",
        }
    elif dom_text_len < 20:
        p1 = {
            "persona": CRITICAL_PERSONAS[0],
            "status": "WARN",
            "finding": f"Viewport meta present, but visible copy is very sparse ({dom_text_len} chars).",
        }
    else:
        p1 = {
            "persona": CRITICAL_PERSONAS[0],
            "status": "PASS",
            "finding": f"Responsive viewport meta present with clear 390x844 layout ({dom_text_len} visible chars, zero overflow).",
        }

    # Persona 2: Power User
    if http_status != 200:
        p2 = {
            "persona": CRITICAL_PERSONAS[1],
            "status": "FAIL",
            "finding": f"App unreachable (HTTP {http_status}); workflows cannot execute.",
        }
    elif error_strings or dom_text_len == 0:
        p2 = {
            "persona": CRITICAL_PERSONAS[1],
            "status": "FAIL",
            "finding": "App rendered an error or empty body, blocking interactive workflows.",
        }
    elif interactive_elements == 0:
        p2 = {
            "persona": CRITICAL_PERSONAS[1],
            "status": "FAIL",
            "finding": "No interactive controls (<button>, <input>, <a>, <form>) found for user actions.",
        }
    elif latency_ms > 2000:
        p2 = {
            "persona": CRITICAL_PERSONAS[1],
            "status": "WARN",
            "finding": f"Found {interactive_elements} interactive control(s), but initial load was slow ({latency_ms}ms).",
        }
    else:
        p2 = {
            "persona": CRITICAL_PERSONAS[1],
            "status": "PASS",
            "finding": f"Responsive load ({latency_ms}ms) with {interactive_elements} interactive control(s) available.",
        }

    # Persona 3: Accessibility & Design Critic
    if http_status != 200:
        p3 = {
            "persona": CRITICAL_PERSONAS[2],
            "status": "FAIL",
            "finding": f"Page returned HTTP {http_status}; accessibility audit blocked.",
        }
    elif failed_assets:
        p3 = {
            "persona": CRITICAL_PERSONAS[2],
            "status": "FAIL",
            "finding": f"Broken static asset(s) impair styling/functionality: {', '.join(failed_assets[:3])}.",
        }
    elif error_strings or dom_text_len == 0:
        p3 = {
            "persona": CRITICAL_PERSONAS[2],
            "status": "FAIL",
            "finding": "Error text or empty DOM violates basic design and error hygiene.",
        }
    elif not has_title and heading_count == 0:
        p3 = {
            "persona": CRITICAL_PERSONAS[2],
            "status": "FAIL",
            "finding": "Missing both document <title> and semantic headings (<h1>-<h6>).",
        }
    else:
        a11y_warns: list[str] = []
        if not has_title:
            a11y_warns.append("missing <title>")
        if heading_count == 0:
            a11y_warns.append("no heading tags")
        if unlabeled_inputs > 0:
            a11y_warns.append(f"{unlabeled_inputs} unlabeled input(s)")
        if images_missing_alt > 0:
            a11y_warns.append(f"{images_missing_alt} image(s) missing alt")
        if not has_landmarks:
            a11y_warns.append("no semantic landmarks (<main>/<nav>/<header>)")

        if a11y_warns:
            p3 = {
                "persona": CRITICAL_PERSONAS[2],
                "status": "WARN",
                "finding": f"Zero broken assets, but minor a11y gaps: {', '.join(a11y_warns)}.",
            }
        else:
            p3 = {
                "persona": CRITICAL_PERSONAS[2],
                "status": "PASS",
                "finding": f"Clean document title ({title!r}), {heading_count} heading(s), semantic landmarks, and zero broken assets.",
            }

    personas = [p1, p2, p3]
    for persona_entry in personas:
        finding = str(persona_entry.get("finding") or "").strip()
        if EMPIRICAL_AUDIT_NOTE not in finding:
            persona_entry["finding"] = f"{finding} [{EMPIRICAL_AUDIT_NOTE}]" if finding else EMPIRICAL_AUDIT_NOTE

    # Deterministic 1-7 capped rubric scores (visual layout is not VLM-inspected in empirical mode)
    if http_status != 200 or dom_text_len == 0:
        visual_polish = 1
        layout_contrast = 1
        spec_match = 1
    else:
        visual_polish = EMPIRICAL_SCORE_CAP
        if failed_assets:
            visual_polish -= 3
        if error_strings:
            visual_polish -= 4
        if overflow_issues:
            visual_polish -= 2
        if not has_landmarks:
            visual_polish -= 1
        if heading_count == 0:
            visual_polish -= 1
        if dom_text_len < 25:
            visual_polish -= 1

        layout_contrast = EMPIRICAL_SCORE_CAP
        if not has_viewport_meta:
            layout_contrast -= 3
        if overflow_issues:
            layout_contrast -= 2
        if error_strings:
            layout_contrast -= 3
        if not has_title:
            layout_contrast -= 1
        if heading_count == 0:
            layout_contrast -= 1
        if unlabeled_inputs > 0 or images_missing_alt > 0:
            layout_contrast -= 1

        spec_match = EMPIRICAL_SCORE_CAP
        if interactive_elements == 0:
            spec_match -= 4
        if failed_assets:
            spec_match -= 3
        if error_strings:
            spec_match -= 4
        if latency_ms > 2000:
            spec_match -= 1

        # Gentle domain-term overlap check against the requested prompt
        prompt_terms = [
            w.lower()
            for w in re.findall(r"[A-Za-z0-9]{3,}", prompt or "")
            if w.lower() not in _PROMPT_STOP_WORDS
        ]
        if prompt_terms:
            haystack = f"{title} {visible_excerpt}".lower()
            if not any(term in haystack for term in prompt_terms[:10]):
                spec_match -= 1

        visual_polish = min(EMPIRICAL_SCORE_CAP, _clamp_score(visual_polish))
        layout_contrast = min(EMPIRICAL_SCORE_CAP, _clamp_score(layout_contrast))
        spec_match = min(EMPIRICAL_SCORE_CAP, _clamp_score(spec_match))

    overall_score = round((visual_polish + layout_contrast + spec_match) / 3.0, 1)
    defects = list(dict.fromkeys(defects))
    has_fail_persona = any(p["status"] == "FAIL" for p in personas)
    passed = (
        http_status == 200
        and not failed_assets
        and not defects
        and not has_fail_persona
        and overall_score >= 6.0
    )
    repair_instructions = "" if passed else _synthesize_repair_instructions(defects, personas)

    return {
        "passed": passed,
        "overall_score": overall_score,
        "visual_polish": visual_polish,
        "layout_contrast": layout_contrast,
        "spec_match": spec_match,
        "personas": personas,
        "defects": defects,
        "repair_instructions": repair_instructions,
        "mode": "empirical",
    }


def _resolve_abs_path(raw: Any) -> str | None:
    if not raw or not isinstance(raw, str):
        return None
    s = raw.strip()
    if not s:
        return None
    try:
        return str(Path(s).expanduser().resolve())
    except OSError:
        return s


def _build_vlm_audit_prompt(url: str, prompt: str, capture: dict[str, Any]) -> str:
    dom_summary = capture.get("dom_summary") or {}
    mobile = capture.get("mobile") or {}
    desktop_abs = _resolve_abs_path(capture.get("desktop_screenshot"))
    mobile_abs = _resolve_abs_path(capture.get("mobile_screenshot"))
    context = {
        "url": url,
        "user_prompt": (prompt or "")[:1500],
        "desktop_screenshot": desktop_abs,
        "mobile_screenshot": mobile_abs,
        "http_status": capture.get("http_status"),
        "latency_ms": capture.get("latency_ms"),
        "assets_checked": capture.get("assets_checked"),
        "failed_assets": capture.get("failed_assets"),
        "interactive_elements": capture.get("interactive_elements"),
        "mobile_viewport": mobile.get("viewport", "390x844"),
        "has_viewport_meta": mobile.get("has_viewport_meta"),
        "mobile_empty_body": mobile.get("empty_body"),
        "mobile_overflow_issues": mobile.get("overflow_issues"),
        "dom_summary": {
            "title": dom_summary.get("title"),
            "heading_count": dom_summary.get("heading_count"),
            "has_semantic_landmarks": dom_summary.get("has_semantic_landmarks"),
            "button_count": dom_summary.get("button_count"),
            "input_count": dom_summary.get("input_count"),
            "form_count": dom_summary.get("form_count"),
            "unlabeled_inputs": dom_summary.get("unlabeled_inputs"),
            "images_missing_alt": dom_summary.get("images_missing_alt"),
            "dom_text_len": dom_summary.get("dom_text_len"),
            "error_strings": dom_summary.get("error_strings"),
            "visible_text_excerpt": str(dom_summary.get("visible_text_excerpt") or "")[:800],
        },
    }
    return (
        "You are a Multimodal Vision UX Critic and Synthetic User Persona Auditor.\n"
        "Inspect the desktop (1280x800) and mobile (390x844) absolute screenshot paths using read_file (if present) "
        "and the rendered DOM summary against the user's requested prompt.\n"
        "Evaluate the live preview across these 3 Critical User Personas:\n"
        "1. First-Time Mobile User (mobile viewport meta, clarity, layout sanity)\n"
        "2. Power User (interactive controls, responsiveness/latency, functional depth)\n"
        "3. Accessibility & Design Critic (semantic headings/buttons/labels, title, contrast/error hygiene, zero broken assets)\n\n"
        "Return ONLY a single strict JSON object matching this exact schema (no markdown prose):\n"
        "{\n"
        '  "visual_polish": <integer 1-10>,\n'
        '  "layout_contrast": <integer 1-10>,\n'
        '  "spec_match": <integer 1-10>,\n'
        '  "personas": [\n'
        '    {"persona": "First-Time Mobile User", "status": "PASS"|"WARN"|"FAIL", "finding": "<1 sentence>"},\n'
        '    {"persona": "Power User", "status": "PASS"|"WARN"|"FAIL", "finding": "<1 sentence>"},\n'
        '    {"persona": "Accessibility & Design Critic", "status": "PASS"|"WARN"|"FAIL", "finding": "<1 sentence>"}\n'
        "  ],\n"
        '  "defects": ["<concrete defect>"],\n'
        '  "repair_instructions": "<actionable fixes or empty string if passing>"\n'
        "}\n\n"
        f"Audit Context:\n{json.dumps(context, ensure_ascii=False)}\n"
    )


def _normalize_vlm_personas(
    raw_personas: Any,
    fallback_personas: list[dict[str, str]],
) -> list[dict[str, str]]:
    by_lower: dict[str, dict[str, str]] = {}
    if isinstance(raw_personas, list):
        for entry in raw_personas:
            if not isinstance(entry, dict):
                continue
            name = str(entry.get("persona") or "").strip()
            if not name:
                continue
            raw_status = str(entry.get("status") or "WARN").strip().upper()
            status = raw_status if raw_status in {"PASS", "WARN", "FAIL"} else "WARN"
            finding = str(entry.get("finding") or "").strip() or "No finding provided."
            by_lower[name.lower()] = {
                "persona": name,
                "status": status,
                "finding": finding,
            }

    fallback_map = {p["persona"].lower(): p for p in fallback_personas}
    normalized: list[dict[str, str]] = []
    for canonical in CRITICAL_PERSONAS:
        key = canonical.lower()
        if key in by_lower:
            item = dict(by_lower[key])
            item["persona"] = canonical
            normalized.append(item)
        else:
            # Partial match if VLM slightly abbreviated persona title
            matched = next(
                (v for k, v in by_lower.items() if canonical.split()[0].lower() in k),
                None,
            )
            if matched is not None:
                item = dict(matched)
                item["persona"] = canonical
                normalized.append(item)
            else:
                normalized.append(fallback_map[key])
    return normalized


def _run_vlm_critique(
    url: str,
    prompt: str,
    capture: dict[str, Any],
    empirical: dict[str, Any],
    *,
    timeout_sec: float,
    out_dir: Path | None = None,
) -> tuple[dict[str, Any] | None, str]:
    agy_bin = resolve_agy_bin()
    if not agy_bin:
        reason = "VLM unavailable: agy CLI not found"
        logger.warning("UX audit VLM fallback: %s", reason)
        return None, reason
    http_status = int(capture.get("http_status") or 0)
    if http_status != 200:
        reason = f"VLM skipped: preview returned HTTP {http_status}"
        logger.warning("UX audit VLM fallback: %s", reason)
        return None, reason

    add_dirs: list[Path] = []
    if out_dir is not None:
        add_dirs.append(Path(out_dir).expanduser().resolve())
    for shot_key in ("desktop_screenshot", "mobile_screenshot"):
        raw_shot = capture.get(shot_key)
        if isinstance(raw_shot, str) and raw_shot.strip():
            add_dirs.append(Path(raw_shot).expanduser().resolve().parent)

    audit_prompt = _build_vlm_audit_prompt(url, prompt, capture)
    cmd = build_agy_command(
        agy_bin,
        audit_prompt,
        output_format="json",
        add_dirs=add_dirs,
        effort="low",
        skip_permissions=True,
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
    except subprocess.TimeoutExpired:
        reason = f"VLM timed out after {timeout_sec:.1f}s"
        logger.warning("UX audit VLM fallback: %s", reason)
        return None, reason
    except OSError as exc:
        reason = f"VLM launch failed: {exc}"
        logger.warning("UX audit VLM fallback: %s", reason)
        return None, reason

    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip()[:200]
        reason = f"VLM exited with code {proc.returncode}" + (f": {detail}" if detail else "")
        logger.warning("UX audit VLM fallback: %s", reason)
        return None, reason
    if not proc.stdout:
        reason = "VLM returned empty output"
        logger.warning("UX audit VLM fallback: %s", reason)
        return None, reason

    parsed = _extract_vlm_payload(proc.stdout)
    if not parsed:
        reason = "VLM returned unparseable or unrecognized JSON payload"
        logger.warning("UX audit VLM fallback: %s", reason)
        return None, reason

    visual_polish = _clamp_score(parsed.get("visual_polish"), default=empirical["visual_polish"])
    layout_contrast = _clamp_score(parsed.get("layout_contrast"), default=empirical["layout_contrast"])
    spec_match = _clamp_score(parsed.get("spec_match"), default=empirical["spec_match"])
    overall_score = round((visual_polish + layout_contrast + spec_match) / 3.0, 1)

    personas = _normalize_vlm_personas(parsed.get("personas"), empirical["personas"])

    vlm_defects: list[str] = []
    raw_defects = parsed.get("defects")
    if isinstance(raw_defects, list):
        vlm_defects = [str(d).strip() for d in raw_defects if str(d).strip()]

    # Preserve hard capture blockers (broken assets, server errors, empty DOM) even if VLM omits them
    hard_blockers: list[str] = []
    failed_assets = list(capture.get("failed_assets") or [])
    mobile = capture.get("mobile") or {}
    error_strings = list(mobile.get("error_strings") or [])
    mobile_empty = bool(mobile.get("empty_body"))
    dom_text_len = int(capture.get("dom_text_len") or 0)
    if failed_assets:
        hard_blockers.append(f"Broken assets detected: {', '.join(failed_assets[:5])}")
    for err in error_strings:
        hard_blockers.append(f"Runtime/server error in DOM: {err}")
    if mobile_empty or dom_text_len == 0:
        hard_blockers.append("Empty DOM body rendered on preview")

    defects = list(dict.fromkeys([*vlm_defects, *hard_blockers]))
    has_fail_persona = any(p["status"] == "FAIL" for p in personas)

    passed = (
        not hard_blockers
        and not has_fail_persona
        and overall_score >= 6.0
        and visual_polish >= 5
        and layout_contrast >= 5
        and spec_match >= 5
    )

    repair_instructions = str(parsed.get("repair_instructions") or "").strip()
    if not passed and not repair_instructions:
        repair_instructions = _synthesize_repair_instructions(defects, personas)
    elif passed and not defects:
        repair_instructions = ""

    return (
        {
            "passed": passed,
            "overall_score": overall_score,
            "visual_polish": visual_polish,
            "layout_contrast": layout_contrast,
            "spec_match": spec_match,
            "personas": personas,
            "defects": defects,
            "repair_instructions": repair_instructions,
            "mode": "vlm",
        },
        "",
    )


def run_ux_and_persona_audit(
    url: str,
    prompt: str,
    *,
    out_dir: Path,
    use_llm: bool = True,
    timeout_sec: float = 65.0,
) -> dict[str, Any]:
    """Run multi-viewport capture + 3-persona UX critique (VLM with deterministic empirical fallback)."""
    resolved_out_dir = Path(out_dir)
    capture = capture_multi_viewport(
        url,
        resolved_out_dir,
        timeout_sec=min(20.0, timeout_sec),
    )
    empirical = _evaluate_empirical(capture, prompt)

    evaluation = empirical
    vlm_fallback_reason = ""
    if use_llm:
        http_status = int(capture.get("http_status") or 0)
        if http_status == 200:
            vlm_result, fallback_reason = _run_vlm_critique(
                url,
                prompt,
                capture,
                empirical,
                timeout_sec=timeout_sec,
                out_dir=resolved_out_dir,
            )
            if vlm_result is not None:
                evaluation = vlm_result
            else:
                vlm_fallback_reason = fallback_reason
        else:
            vlm_fallback_reason = f"VLM skipped: preview returned HTTP {http_status}"
            logger.warning("UX audit VLM fallback: %s", vlm_fallback_reason)

    return UXAuditResult(
        passed=bool(evaluation["passed"]),
        overall_score=float(evaluation["overall_score"]),
        visual_polish=int(evaluation["visual_polish"]),
        layout_contrast=int(evaluation["layout_contrast"]),
        spec_match=int(evaluation["spec_match"]),
        personas=evaluation["personas"],
        defects=evaluation["defects"],
        repair_instructions=evaluation["repair_instructions"],
        desktop_screenshot=capture.get("desktop_screenshot"),
        mobile_screenshot=capture.get("mobile_screenshot"),
        http_status=int(capture.get("http_status") or 0),
        latency_ms=int(capture.get("latency_ms") or 0),
        assets_checked=int(capture.get("assets_checked") or 0),
        failed_assets=list(capture.get("failed_assets") or []),
        interactive_elements=int(capture.get("interactive_elements") or 0),
        mode=evaluation["mode"],
        vlm_fallback_reason=vlm_fallback_reason,
    ).to_dict()
