#!/usr/bin/env python3
"""
Tier 1-4 Completeness, Boundary, Contract (IC-1..IC-5), Citation & Rubric Validator.
Python 3.13+ stdlib only — zero external dependencies.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

EXPECTED_FILES: dict[str, int] = {
    "README.md": 500,
    "TECHNICAL_PLAN.md": 2000,
    "docs/01-workflows-and-swarm.md": 2000,
    "docs/02-containers-and-tdd.md": 2000,
    "docs/03-antigravity-multimodel.md": 2000,
    "docs/04-discord-control-plane.md": 2000,
    "docs/05-research-bibliography.md": 1500,
    "docs/rubric-self-check.md": 1000,
}

MIN_H2_COUNTS: dict[str, int] = {
    "README.md": 2,
    "TECHNICAL_PLAN.md": 4,
    "docs/01-workflows-and-swarm.md": 4,
    "docs/02-containers-and-tdd.md": 4,
    "docs/03-antigravity-multimodel.md": 4,
    "docs/04-discord-control-plane.md": 4,
    "docs/05-research-bibliography.md": 2,
    "docs/rubric-self-check.md": 2,
}

ALL_FEATURE_IDS: list[str] = (
    [f"R1-F{i}" for i in range(1, 13)]
    + [f"R2-F{i}" for i in range(1, 15)]
    + [f"R3-F{i}" for i in range(1, 15)]
    + [f"R4-F{i}" for i in range(15, 22)]
)

ALL_IC_IDS: list[str] = [f"IC-{i}" for i in range(1, 6)]

ALLOWED_MERMAID_TYPES = {
    "flowchart",
    "sequenceDiagram",
    "stateDiagram-v2",
    "gitGraph",
    "architecture-beta",
    "C4Context",
}

FORBIDDEN_URL_DOMAINS = (
    "example.com",
    "example.org",
    "example.net",
    "your-domain",
    "yourdomain",
    "placeholder",
    "foo.bar",
    "localhost",
)


@dataclass
class CheckResult:
    tier: int
    rule_id: str
    status: str  # "PASS" | "FAIL" | "SKIP"
    file: str | None
    line: int | None
    message: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "tier": self.tier,
            "rule_id": self.rule_id,
            "status": self.status,
            "file": self.file,
            "line": self.line,
            "message": self.message,
        }


@dataclass
class FenceBlock:
    start_line: int
    end_line: int
    lang: str
    body: str
    unclosed: bool = False


@dataclass
class Section:
    heading: str
    level: int
    slug: str
    start_line: int
    end_line: int
    raw_lines: list[str]
    direct_lines: list[str]
    prose_without_fences: str
    word_count: int
    has_code_or_table: bool
    direct_prose_without_fences: str = ""
    direct_word_count: int = 0


@dataclass
class LinkRef:
    label: str
    target: str
    line: int
    is_image: bool


@dataclass
class ParsedDocument:
    rel_path: str
    abs_path: Path
    raw_text: str
    lines: list[str]
    non_ws_chars: int
    fenced_line_mask: list[bool] = field(default_factory=list)
    fences: list[FenceBlock] = field(default_factory=list)
    mermaid_blocks: list[dict[str, Any]] = field(default_factory=list)
    sections: list[Section] = field(default_factory=list)
    slugs: set[str] = field(default_factory=set)
    html_anchors: set[str] = field(default_factory=set)
    links: list[LinkRef] = field(default_factory=list)
    ref_defs: dict[str, str] = field(default_factory=dict)
    ref_def_items: list[tuple[str, str, int]] = field(default_factory=list)


def gfm_slug(heading_text: str) -> str:
    txt = re.sub(r"!\[([^\]]*)\]\([^)]*\)", r"\1", heading_text)
    txt = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", txt)
    txt = re.sub(r"\[([^\]]+)\]\[[^\]]*\]", r"\1", txt)
    txt = re.sub(r"[`*_~]", "", txt)
    txt = unicodedata.normalize("NFKC", txt).strip().lower()
    cleaned_chars: list[str] = []
    for ch in txt:
        if ch == " " or ch == "-" or ch == "_" or ch.isalnum():
            cleaned_chars.append(ch)
    cleaned = "".join(cleaned_chars)
    return cleaned.replace(" ", "-")


def inline_code_spans(line: str) -> list[tuple[int, int]]:
    """Return CommonMark inline backtick span intervals [start, end)."""
    spans: list[tuple[int, int]] = []
    n = len(line)
    i = 0
    while i < n:
        if line[i] == "`":
            j = i
            while j < n and line[j] == "`":
                j += 1
            tick_len = j - i
            k = j
            matched_end = -1
            while k < n:
                if line[k] == "`":
                    m = k
                    while m < n and line[m] == "`":
                        m += 1
                    if m - k == tick_len:
                        matched_end = m
                        break
                    k = m
                else:
                    k += 1
            if matched_end != -1:
                spans.append((i, matched_end))
                i = matched_end
                continue
            i = j
        else:
            i += 1
    return spans


def inline_code_and_quote_spans(line: str) -> tuple[list[tuple[int, int]], list[tuple[int, int]]]:
    """Return (backtick_spans, all_code_or_quote_spans)."""
    bt_spans = inline_code_spans(line)
    all_spans = list(bt_spans)

    def overlaps_bt(s: int, e: int) -> bool:
        return any(not (e <= bs or s >= be) for bs, be in bt_spans)

    for m in re.finditer(r'"[^"\n]*"', line):
        if not overlaps_bt(m.start(), m.end()):
            all_spans.append((m.start(), m.end()))
    for m in re.finditer(r"(?<!\w)'[^'\n]*'(?!\w)", line):
        if not overlaps_bt(m.start(), m.end()):
            all_spans.append((m.start(), m.end()))

    all_spans.sort()
    return bt_spans, all_spans


def mask_spans(line: str, spans: list[tuple[int, int]]) -> str:
    if not spans:
        return line
    chars = list(line)
    for s, e in spans:
        for idx in range(s, min(e, len(chars))):
            chars[idx] = " "
    return "".join(chars)


def strip_inline_code(line: str) -> str:
    spans = inline_code_spans(line)
    if not spans:
        return line
    out: list[str] = []
    last = 0
    for s, e in spans:
        out.append(line[last:s])
        last = e
    out.append(line[last:])
    return "".join(out)


def detect_mermaid_header(code: str) -> str:
    s = re.sub(r"^\s*---\n[\s\S]*?\n---(?:\n|$)", "", code)
    s = re.sub(r"%%\{[\s\S]*?\}%%", "", s)
    for raw in s.splitlines():
        no_comment = re.sub(r"%%.*$", "", raw).strip()
        if not no_comment:
            continue
        return re.split(r"[\s({]", no_comment, maxsplit=1)[0]
    return ""


def parse_markdown_file(rel_path: str, abs_path: Path) -> ParsedDocument:
    raw = abs_path.read_text(encoding="utf-8").replace("\r\n", "\n").replace("\r", "\n")
    lines = raw.split("\n")
    non_ws = len(re.sub(r"\s+", "", raw))
    doc = ParsedDocument(
        rel_path=rel_path,
        abs_path=abs_path,
        raw_text=raw,
        lines=lines,
        non_ws_chars=non_ws,
    )

    in_fence = False
    fence_char = ""
    fence_len = 0
    fence_lang = ""
    fence_start = 0
    fence_lines: list[str] = []

    fenced_line_mask = [False] * len(lines)
    raw_headings: list[tuple[int, int, str]] = []  # (line_idx_0, level, title)

    for idx, line in enumerate(lines):
        line_num = idx + 1
        if in_fence:
            fenced_line_mask[idx] = True
            if re.match(rf"^ {{0,3}}{re.escape(fence_char)}{{{fence_len},}}[ \t]*$", line):
                body = "\n".join(fence_lines)
                fb = FenceBlock(
                    start_line=fence_start,
                    end_line=line_num,
                    lang=fence_lang,
                    body=body,
                    unclosed=False,
                )
                doc.fences.append(fb)
                if fence_lang.lower() == "mermaid":
                    doc.mermaid_blocks.append(
                        {
                            "file": rel_path,
                            "start_line": fence_start,
                            "end_line": line_num,
                            "diagram_type": detect_mermaid_header(body),
                            "body": body,
                        }
                    )
                in_fence = False
                fence_lines = []
            else:
                fence_lines.append(line)
            continue

        open_m = re.match(r"^ {0,3}(`{3,}|~{3,})(.*)$", line)
        if open_m:
            fence = open_m.group(1)
            raw_info = open_m.group(2)
            # CommonMark §4.5: backtick code fence info strings cannot contain backticks.
            if not (fence[0] == "`" and "`" in raw_info):
                fenced_line_mask[idx] = True
                info = raw_info.strip()
                fence_char = fence[0]
                fence_len = len(fence)
                fence_lang = info.split()[0] if info else ""
                fence_start = line_num
                fence_lines = []
                in_fence = True
                continue

        h_m = re.match(r"^(#{1,6})\s+(.+?)\s*#*\s*$", line)
        if h_m:
            raw_headings.append((idx, len(h_m.group(1)), h_m.group(2).strip()))

        for a_m in re.finditer(r"""<a\s+[^>]*?(?:id|name)=["']([^"']+)["']""", line, re.IGNORECASE):
            doc.html_anchors.add(a_m.group(1))

        ref_m = re.match(r"^\s*\[([^\]]+)\]:\s*(\S+)", line)
        if ref_m:
            r_key = ref_m.group(1).strip().lower()
            r_tgt = ref_m.group(2).strip().strip("<>")
            doc.ref_defs[r_key] = r_tgt
            doc.ref_def_items.append((r_key, r_tgt, line_num))

        no_code = strip_inline_code(line)
        for l_m in re.finditer(r'(!?)\[([^\]]+)\]\(([^)\s]+)(?:\s+["\'][^"\']*["\'])?\)', no_code):
            doc.links.append(
                LinkRef(
                    label=l_m.group(2),
                    target=l_m.group(3),
                    line=line_num,
                    is_image=(l_m.group(1) == "!"),
                )
            )

    if in_fence:
        body = "\n".join(fence_lines)
        doc.fences.append(
            FenceBlock(
                start_line=fence_start,
                end_line=len(lines),
                lang=fence_lang,
                body=body,
                unclosed=True,
            )
        )
        if fence_lang.lower() == "mermaid":
            doc.mermaid_blocks.append(
                {
                    "file": rel_path,
                    "start_line": fence_start,
                    "end_line": len(lines),
                    "diagram_type": detect_mermaid_header(body),
                    "body": body,
                }
            )

    # Deduplicate slugs per document matching GitHub behavior
    slug_counts: dict[str, int] = {}
    heading_records: list[tuple[int, int, str, str]] = []
    for idx, level, title in raw_headings:
        base = gfm_slug(title)
        if base in slug_counts:
            slug_counts[base] += 1
            slug = f"{base}-{slug_counts[base]}"
        else:
            slug_counts[base] = 0
            slug = base
        doc.slugs.add(slug)
        heading_records.append((idx, level, title, slug))

    doc.fenced_line_mask = fenced_line_mask

    # Build sections with both direct lines (up to next heading) and subtree lines (up to sibling/parent)
    table_sep_rx = re.compile(r"^\s*\|(?:\s*:?-{2,}:?\s*\|)+\s*$")
    for pos, (start_idx, level, title, slug) in enumerate(heading_records):
        direct_end_idx = heading_records[pos + 1][0] if pos + 1 < len(heading_records) else len(lines)
        subtree_end_idx = len(lines)
        for nxt in range(pos + 1, len(heading_records)):
            if heading_records[nxt][1] <= level:
                subtree_end_idx = heading_records[nxt][0]
                break

        direct_lines = lines[start_idx + 1 : direct_end_idx]
        raw_section_lines = lines[start_idx + 1 : subtree_end_idx]
        prose_parts = [
            lines[i] for i in range(start_idx + 1, subtree_end_idx) if not fenced_line_mask[i]
        ]
        prose_text = "\n".join(prose_parts)
        words = re.findall(r"\b\w+\b", prose_text)

        direct_prose_parts = [
            lines[i] for i in range(start_idx + 1, direct_end_idx) if not fenced_line_mask[i]
        ]
        direct_prose_text = "\n".join(direct_prose_parts)
        direct_words = re.findall(r"\b\w+\b", direct_prose_text)

        direct_has_code = any(fenced_line_mask[i] for i in range(start_idx + 1, direct_end_idx))
        pipe_rows = [
            i for i in range(start_idx + 1, direct_end_idx)
            if not fenced_line_mask[i] and lines[i].lstrip().startswith("|") and "|" in lines[i].lstrip()[1:]
        ]
        has_table_sep = any(
            not fenced_line_mask[i] and table_sep_rx.match(lines[i])
            for i in range(start_idx + 1, direct_end_idx)
        )
        direct_has_table = has_table_sep and len(pipe_rows) >= 2
        doc.sections.append(
            Section(
                heading=title,
                level=level,
                slug=slug,
                start_line=start_idx + 1,
                end_line=subtree_end_idx,
                raw_lines=raw_section_lines,
                direct_lines=direct_lines,
                prose_without_fences=prose_text,
                word_count=len(words),
                has_code_or_table=(direct_has_code or direct_has_table),
                direct_prose_without_fences=direct_prose_text,
                direct_word_count=len(direct_words),
            )
        )

    return doc


# ---------------------------------------------------------------------------
# Tier 1: Files, Structure, Placeholders, Links, 60 Feature Assertions
# ---------------------------------------------------------------------------


def find_matching_sections(doc: ParsedDocument, pattern: str) -> list[Section]:
    rx = re.compile(pattern, re.IGNORECASE)
    return [s for s in doc.sections if rx.search(s.heading)]


def section_text(sec: Section) -> str:
    return f"{sec.heading}\n" + "\n".join(sec.raw_lines)


def check_tier1(root: Path, docs: dict[str, ParsedDocument]) -> list[CheckResult]:
    results: list[CheckResult] = []

    # 1. File existence & minimum char floors
    for idx, (rel_path, min_chars) in enumerate(EXPECTED_FILES.items(), start=1):
        rule_id = f"T1-FILE-{idx:02d}"
        doc = docs.get(rel_path)
        if doc is None:
            results.append(
                CheckResult(1, rule_id, "FAIL", rel_path, None, f"Missing required deliverable file: {rel_path}")
            )
        elif doc.non_ws_chars < min_chars:
            results.append(
                CheckResult(
                    1,
                    rule_id,
                    "FAIL",
                    rel_path,
                    1,
                    f"File '{rel_path}' is too shallow ({doc.non_ws_chars} non-ws chars < minimum {min_chars}).",
                )
            )
        else:
            results.append(
                CheckResult(
                    1,
                    rule_id,
                    "PASS",
                    rel_path,
                    1,
                    f"File present and meets floor ({doc.non_ws_chars} >= {min_chars} non-ws chars).",
                )
            )

    # 2. Structural integrity
    for rel_path, doc in docs.items():
        h1s = [s for s in doc.sections if s.level == 1]
        if not h1s:
            results.append(
                CheckResult(1, "T1-STRUCT-01", "FAIL", rel_path, 1, f"Missing H1 heading ('# ...') in {rel_path}.")
            )
        else:
            results.append(
                CheckResult(1, "T1-STRUCT-01", "PASS", rel_path, h1s[0].start_line, f"H1 present in {rel_path}.")
            )

        min_h2 = MIN_H2_COUNTS.get(rel_path, 2)
        h2s = [s for s in doc.sections if s.level == 2]
        if len(h2s) < min_h2:
            results.append(
                CheckResult(
                    1,
                    "T1-STRUCT-02",
                    "FAIL",
                    rel_path,
                    1,
                    f"Insufficient H2 sections in {rel_path}: {len(h2s)} < {min_h2}.",
                )
            )
        else:
            results.append(
                CheckResult(
                    1,
                    "T1-STRUCT-02",
                    "PASS",
                    rel_path,
                    1,
                    f"H2 section density OK in {rel_path} ({len(h2s)} >= {min_h2}).",
                )
            )

        # T1-STRUCT-03: No empty leaf headings/stub sections
        empty_hits: list[tuple[int, str]] = []
        for i, sec in enumerate(doc.sections):
            next_is_child = i + 1 < len(doc.sections) and doc.sections[i + 1].level > sec.level
            if next_is_child:
                continue
            direct_non_ws = len(re.sub(r"\s+", "", "\n".join(sec.direct_lines)))
            if direct_non_ws < 40 and not sec.has_code_or_table:
                empty_hits.append((sec.start_line, sec.heading))
        if empty_hits:
            first_line, first_heading = empty_hits[0]
            results.append(
                CheckResult(
                    1,
                    "T1-STRUCT-03",
                    "FAIL",
                    rel_path,
                    first_line,
                    f"Empty/stub section '{first_heading}' in {rel_path}:{first_line} (< 40 non-ws chars and no table/code).",
                )
            )
        else:
            results.append(
                CheckResult(1, "T1-STRUCT-03", "PASS", rel_path, None, f"Zero empty/stub sections in {rel_path}.")
            )

        # T1-STRUCT-04: No unclosed code fences
        unclosed_fences = [f for f in doc.fences if f.unclosed]
        if unclosed_fences:
            uf = unclosed_fences[0]
            results.append(
                CheckResult(
                    1,
                    "T1-STRUCT-04",
                    "FAIL",
                    rel_path,
                    uf.start_line,
                    f"Unclosed code fence ('{uf.lang or 'plain'}') starting at {rel_path}:{uf.start_line}.",
                )
            )
        else:
            results.append(
                CheckResult(1, "T1-STRUCT-04", "PASS", rel_path, None, f"All code fences closed cleanly in {rel_path}.")
            )

    # 3. Context-aware Zero-Placeholder check
    placeholder_patterns = [
        ("P1", re.compile(r"\b(?:TODO|TBD|FIXME|XXX|WIP)\b")),
        ("P1b", re.compile(r"(?i)\b(?:todo|tbd|fixme)\s*:")),
        (
            "P2",
            re.compile(
                r"(?i)\b(?:coming soon|to be determined|to be decided|to be implemented|work in progress|under construction|lorem ipsum|fill in later|stubbed out)\b"
            ),
        ),
        ("P3", re.compile(r"(?i)\[(?:insert|add|todo|tbd|fill|specify|your|placeholder)\b[^\]]*\]|<(?:insert|todo|tbd|fill|placeholder)[^>]*>")),
        (
            "P4",
            re.compile(
                r"(?i)(?:is a|as a|left as|currently a|temporary|stub)\s+placeholder\b|^\|\s*(?:placeholder|\.\.\.|N/A\s*\(pending\))\s*\|"
            ),
        ),
    ]
    prohibition_kw = re.compile(
        r"(?i)\b(?:zero|no|none|forbidden|prohibit\w*|reject\w*|absent|without|avoid|never|banned|disallowed|0\s+hits)\b"
    )
    pending_status_kw = re.compile(r"\b(?:FAIL|PENDING|MISSING|INCOMPLETE)\b")
    status_prefix_rx = re.compile(r"(?i)\bstatus\s*:")

    def clause_bounds(line_txt: str, pos: int) -> tuple[int, int]:
        _, all_line_spans = inline_code_and_quote_spans(line_txt)
        def in_span(idx: int) -> bool:
            return any(s <= idx < e for s, e in all_line_spans)
        def is_clause_delim(idx: int) -> bool:
            if in_span(idx):
                return False
            ch = line_txt[idx]
            if ch in (";", "|"):
                return True
            if ch == ",":
                if 0 < idx < len(line_txt) - 1 and line_txt[idx - 1].isdigit() and line_txt[idx + 1].isdigit():
                    return False
                return True
            if ch == "." and (idx + 1 >= len(line_txt) or line_txt[idx + 1].isspace()):
                return True
            return False
        start = 0
        i = pos - 1
        while i >= 0:
            if is_clause_delim(i):
                start = i + 1
                break
            i -= 1
        end = len(line_txt)
        j = pos
        while j < len(line_txt):
            if is_clause_delim(j):
                end = j
                break
            j += 1
        return start, end

    def is_placeholder_exempted(line_txt: str, pat_name: str, start_i: int, end_i: int, in_fence: bool) -> bool:
        if in_fence or pat_name in ("P1b", "P2", "P3"):
            return False
        c_start, c_end = clause_bounds(line_txt, start_i)
        clause = line_txt[c_start:c_end]
        rel_start = start_i - c_start
        rel_end = end_i - c_start
        bt_spans, all_spans = inline_code_and_quote_spans(clause)
        outside_all = mask_spans(clause, all_spans)
        outside_bt = mask_spans(clause, bt_spans)
        if status_prefix_rx.search(outside_bt) or pending_status_kw.search(outside_bt):
            return False
        enclosing_spans = [(s, e) for s, e in all_spans if s <= rel_start and rel_end <= e]
        tok_start = enclosing_spans[0][0] if enclosing_spans else rel_start
        if re.search(r"(?i)(?:\b(?:is|are|was|were|be|will\s+be|to\s+be|remains|stays)|:)\s*$", clause[:tok_start]):
            return False
        if enclosing_spans:
            if pat_name not in ("P1", "P4"):
                return False
            span_s, span_e = enclosing_spans[0]
            direct_before = any(
                m.end() <= span_s and (span_s - m.end()) <= 35
                for m in prohibition_kw.finditer(outside_all)
            )
            direct_after = bool(
                re.match(
                    r"^\s*(?:(?:markers?|placeholders?|stubs?|tokens?)\s+)?(?:is|are|must\s+be|shall\s+be)?\s*(?:forbidden|prohibit\w*|banned|disallowed|rejected|not\s+allowed|not\s+permitted)\b",
                    outside_all[span_e:],
                    re.I,
                )
            )
            return direct_before or direct_after
        if pat_name == "P1":
            if any(m.end() <= rel_start and (rel_start - m.end()) <= 35 for m in prohibition_kw.finditer(outside_all)):
                return True
            if (
                re.match(
                    r"^\s*(?:(?:or|and|/)\s+(?:TODO|TBD|FIXME|XXX|WIP)\s+)*(?:markers?|placeholders?|stubs?|tokens?)\b",
                    outside_all[rel_end:],
                    re.I,
                )
                and prohibition_kw.search(outside_all)
            ):
                return True
            return False
        return False

    placeholder_violations: list[tuple[str, int, str, str]] = []
    for rel_path, doc in docs.items():
        for idx, line in enumerate(doc.lines):
            line_num = idx + 1
            in_fence = doc.fenced_line_mask[idx] if idx < len(doc.fenced_line_mask) else False
            for pat_name, rx in placeholder_patterns:
                for m in rx.finditer(line):
                    start_i, end_i = m.span()
                    if is_placeholder_exempted(line, pat_name, start_i, end_i, in_fence):
                        continue
                    placeholder_violations.append((rel_path, line_num, pat_name, m.group(0)))

    if placeholder_violations:
        for fpath, lnum, pname, token in placeholder_violations[:10]:
            results.append(
                CheckResult(
                    1,
                    "T1-PLACEHOLDER",
                    "FAIL",
                    fpath,
                    lnum,
                    f"Forbidden placeholder token ({pname}: '{token}') found in {fpath}:{lnum}.",
                )
            )
    else:
        results.append(
            CheckResult(1, "T1-PLACEHOLDER", "PASS", None, None, "Zero placeholder/stub markers across all files.")
        )

    # 4. Internal Relative Links & #heading-slug Anchor Resolution
    broken_file_links: list[CheckResult] = []
    broken_anchor_links: list[CheckResult] = []
    root_resolved = root.resolve()

    for rel_path, doc in docs.items():
        link_candidates: list[tuple[str, int]] = [(link.target, link.line) for link in doc.links]
        link_candidates.extend((tgt, lnum) for _, tgt, lnum in doc.ref_def_items)
        for raw_target, link_line in link_candidates:
            target = unquote(raw_target.strip())
            if not target or re.match(r"^(?:https?://|mailto:|tel:|data:)", target, re.IGNORECASE):
                continue

            if target.startswith("#"):
                frag = target[1:]
                if frag not in doc.slugs and frag not in doc.html_anchors:
                    broken_anchor_links.append(
                        CheckResult(
                            1,
                            "T1-LINK-02",
                            "FAIL",
                            rel_path,
                            link_line,
                            f"Broken same-file anchor '#{frag}' in {rel_path}:{link_line}.",
                        )
                    )
                continue

            path_part, _, frag = target.partition("#")
            if path_part.startswith("/"):
                abs_target = Path(path_part).resolve()
                if not abs_target.exists():
                    broken_file_links.append(
                        CheckResult(
                            1,
                            "T1-LINK-01",
                            "FAIL",
                            rel_path,
                            link_line,
                            f"Broken local file citation link '{target}' does not exist at {rel_path}:{link_line}.",
                        )
                    )
                continue

            resolved = (doc.abs_path.parent / path_part).resolve()
            try:
                resolved.relative_to(root_resolved)
            except ValueError:
                broken_file_links.append(
                    CheckResult(
                        1,
                        "T1-LINK-01",
                        "FAIL",
                        rel_path,
                        link_line,
                        f"Relative link '{target}' escapes deliverable root at {rel_path}:{link_line}.",
                    )
                )
                continue

            if not resolved.exists():
                broken_file_links.append(
                    CheckResult(
                        1,
                        "T1-LINK-01",
                        "FAIL",
                        rel_path,
                        link_line,
                        f"Broken relative link missing target '{target}' at {rel_path}:{link_line}.",
                    )
                )
                continue

            if frag and resolved.suffix.lower() == ".md":
                target_rel = resolved.relative_to(root_resolved).as_posix()
                target_doc = docs.get(target_rel)
                if target_doc is None and resolved.is_file():
                    target_doc = parse_markdown_file(target_rel, resolved)
                if target_doc and frag not in target_doc.slugs and frag not in target_doc.html_anchors:
                    broken_anchor_links.append(
                        CheckResult(
                            1,
                            "T1-LINK-02",
                            "FAIL",
                            rel_path,
                            link_line,
                            f"Broken anchor '#{frag}' in link '{target}' at {rel_path}:{link_line}.",
                        )
                    )

    if broken_file_links:
        results.extend(broken_file_links)
    else:
        results.append(CheckResult(1, "T1-LINK-01", "PASS", None, None, "All relative file links resolve cleanly."))

    if broken_anchor_links:
        results.extend(broken_anchor_links)
    else:
        results.append(CheckResult(1, "T1-LINK-02", "PASS", None, None, "All internal #heading-slug anchors resolve cleanly."))

    # 5. 60 Non-Tautological Feature Assertions across 12 Areas (5 per area)
    def add_feat(rule_id: str, fpath: str, ok: bool, msg_pass: str, msg_fail: str) -> None:
        results.append(CheckResult(1, rule_id, "PASS" if ok else "FAIL", fpath, None, msg_pass if ok else msg_fail))

    def doc_text(rel: str) -> str:
        d = docs.get(rel)
        return d.raw_text if d else ""

    def doc_body_no_cited(rel: str) -> str:
        d = docs.get(rel)
        if not d:
            return ""
        excluded = [False] * len(d.lines)
        for sec in d.sections:
            if re.match(r"^(?:Cited Sources|References|Research Bibliography)\b", sec.heading, re.I):
                for li in range(max(0, sec.start_line - 1), min(len(d.lines), sec.end_line)):
                    excluded[li] = True
        return "\n".join(line for idx, line in enumerate(d.lines) if not excluded[idx])

    def max_matching_section_words(rel: str, heading_rx: str) -> int:
        d = docs.get(rel)
        if not d:
            return 0
        secs = find_matching_sections(d, heading_rx)
        if not secs:
            return 0
        # Sum non-overlapping top-level matched sections or return max
        return max(s.word_count for s in secs)

    def has_fence_in_section(rel: str, heading_rx: str, content_rx: str) -> bool:
        d = docs.get(rel)
        if not d:
            return False
        secs = find_matching_sections(d, heading_rx)
        rx = re.compile(content_rx, re.IGNORECASE)
        for sec in secs:
            body = "\n".join(sec.raw_lines)
            for fb in re.finditer(r"```[^\n]*\n(.*?)```", body, re.DOTALL):
                if rx.search(fb.group(1)):
                    return True
        return False

    # Area 1: R1-F1..F2 (docs/01-workflows-and-swarm.md)
    f01 = "docs/01-workflows-and-swarm.md"
    t01 = doc_body_no_cited(f01)
    add_feat("T1-FEAT-01.1", f01, max_matching_section_words(f01, r"R1-F1|R1-F2|rapid|prototyp|hot reload") >= 120,
             "Area 1 dedicated section >= 120 words.", "Area 1 missing dedicated rapid-iteration/prototyping section >= 120 words.")
    add_feat("T1-FEAT-01.2", f01, bool(re.search(r"Vite", t01, re.I) and re.search(r"Tilt|Skaffold|mirrord", t01, re.I)),
             "Area 1 specifies Vite HMR + live-sync tool.", "Area 1 missing Vite HMR or Tilt/Skaffold/mirrord.")
    add_feat("T1-FEAT-01.3", f01, bool(re.search(r"git\s+worktree\s+add", t01) and re.search(r"proto/", t01) and re.search(r"worktree\s+remove|git\s+stash", t01)),
             "Area 1 specifies proto/ git worktree lifecycle.", "Area 1 missing git worktree add + proto/ + cleanup.")
    add_feat("T1-FEAT-01.4", f01, bool(re.search(r"<\s*2\s*s|sub-?2\s*s|2\s*seconds?", t01, re.I)),
             "Area 1 specifies sub-2s inner-loop feedback target.", "Area 1 missing sub-2s inner-loop feedback target.")
    add_feat("T1-FEAT-01.5", f01, has_fence_in_section(f01, r"R1-F1|R1-F2|rapid|prototyp", r"git\s+worktree|vite|tilt|skaffold"),
             "Area 1 includes concrete fenced CLI/config block.", "Area 1 missing fenced CLI/config block.")

    # Area 2: R1-F3..F4 (docs/01-workflows-and-swarm.md)
    add_feat("T1-FEAT-02.1", f01, max_matching_section_words(f01, r"R1-F3|R1-F4|spec-driven|SDD|contract") >= 120,
             "Area 2 dedicated SDD section >= 120 words.", "Area 2 missing dedicated SDD/contracts section >= 120 words.")
    add_feat("T1-FEAT-02.2", f01, bool(re.search(r"Spec\s*Kit|/speckit\.|OpenSpec|openspec/specs/", t01, re.I) and re.search(r"openspec/changes/", t01)),
             "Area 2 specifies Spec Kit / OpenSpec truth + delta directories.", "Area 2 missing Spec Kit or OpenSpec openspec/specs + openspec/changes.")
    add_feat("T1-FEAT-02.3", f01, bool(re.search(r"OpenAPI\s*3\.1", t01, re.I) and re.search(r"AsyncAPI\s*3\.1|JSON\s*Schema", t01, re.I)),
             "Area 2 specifies OpenAPI 3.1 + AsyncAPI 3.1 / JSON Schema.", "Area 2 missing OpenAPI 3.1 or AsyncAPI 3.1 / JSON Schema.")
    add_feat("T1-FEAT-02.4", f01, bool(re.search(r"Gherkin|\.feature", t01, re.I) and re.search(r"\bGiven\b.*\bWhen\b.*\bThen\b", t01, re.S)),
             "Area 2 specifies Gherkin .feature Given/When/Then BDD contracts.", "Area 2 missing Gherkin .feature Given/When/Then.")
    add_feat("T1-FEAT-02.5", f01, bool(re.search(r"pre-?code|before\s+implementation|gate|approval", t01, re.I)),
             "Area 2 enforces pre-code contract gate.", "Area 2 missing pre-code contract gating rule.")

    # Area 3: R1-F5..F6 (docs/01-workflows-and-swarm.md)
    add_feat("T1-FEAT-03.1", f01, max_matching_section_words(f01, r"R1-F5|R1-F6|swarm|redis\s+streams") >= 150,
             "Area 3 dedicated Swarm section >= 150 words.", "Area 3 missing dedicated Swarm section >= 150 words.")
    add_feat("T1-FEAT-03.2", f01, bool(re.search(r"swarm:stream:", t01) and re.search(r"swarm:cursor:|XGROUP|XREADGROUP|XACK", t01)),
             "Area 3 specifies Redis Streams swarm:stream: and cursors.", "Area 3 missing swarm:stream: or cursor/XGROUP semantics.")
    add_feat("T1-FEAT-03.3", f01, bool(re.search(r"2\s*[–-]\s*6|file-?disjoint", t01, re.I) and re.search(r"\.worktrees/", t01)),
             "Area 3 specifies 2-6 file-disjoint tracks and .worktrees/ sharding.", "Area 3 missing 2-6 file-disjoint tracks or .worktrees/.")
    add_feat("T1-FEAT-03.4", f01, bool(re.search(r"verifier", t01, re.I) and re.search(r"1\s*:\s*2\s*[–-]\s*4|1:2-4", t01) and re.search(r"verdict|PASS|CHANGES_NEEDED", t01)),
             "Area 3 specifies 1:2-4 verifier ratio and verdict contract.", "Area 3 missing verifier ratio or PASS/CHANGES_NEEDED verdict.")
    add_feat("T1-FEAT-03.5", f01, bool(re.search(r"--to\b", t01) and re.search(r"--cc\b|fyi", t01) and re.search(r"lock:spawn", t01) and re.search(r"swarm\s+room\s+roll", t01)),
             "Area 3 specifies --to/--cc routing, lock:spawn, and room roll.", "Area 3 missing --to/--cc, lock:spawn, or swarm room roll.")

    # Area 4: R1-F7..F8 (docs/01-workflows-and-swarm.md)
    add_feat("T1-FEAT-04.1", f01, max_matching_section_words(f01, r"R1-F7|R1-F8|stacked|merge\s+queue") >= 120,
             "Area 4 dedicated Stacked PRs section >= 120 words.", "Area 4 missing dedicated Stacked PRs section >= 120 words.")
    add_feat("T1-FEAT-04.2", f01, bool(re.search(r"git\s+rebase", t01) and re.search(r"--update-refs", t01)),
             "Area 4 specifies git rebase --update-refs.", "Area 4 missing git rebase --update-refs.")
    add_feat("T1-FEAT-04.3", f01, bool(re.search(r"git-spice|\bgs\b|\bgt\b|Graphite|gh-stack|ghstack", t01)),
             "Area 4 specifies stacking CLI (git-spice/gt/gh-stack).", "Area 4 missing stacking CLI.")
    add_feat("T1-FEAT-04.4", f01, bool(re.search(r"Merge\s+Queue", t01, re.I) and re.search(r"in-?order|\+50%|eject", t01, re.I)),
             "Area 4 specifies stack-aware Merge Queue mechanics.", "Area 4 missing stack-aware Merge Queue mechanics.")
    add_feat("T1-FEAT-04.5", f01, has_fence_in_section(f01, r"R1-F7|R1-F8|stacked|merge\s+queue", r"rebase|git-spice|gs\s|gh-stack|gt\s|stack"),
             "Area 4 includes fenced stack workflow snippet.", "Area 4 missing fenced stack workflow snippet.")

    # Area 5: R1-F9..F10 (docs/02-containers-and-tdd.md)
    f02 = "docs/02-containers-and-tdd.md"
    t02 = doc_body_no_cited(f02)
    add_feat("T1-FEAT-05.1", f02, max_matching_section_words(f02, r"R1-F9|R1-F10|container|isolation|sandbox|devcontainer") >= 150,
             "Area 5 dedicated Isolation section >= 150 words.", "Area 5 missing dedicated Isolation section >= 150 words.")
    add_feat("T1-FEAT-05.2", f02, bool(re.search(r"devcontainer\.json", t02) and re.search(r"initializeCommand|onCreateCommand|postCreateCommand", t02)),
             "Area 5 specifies devcontainer.json + lifecycle hooks.", "Area 5 missing devcontainer.json or lifecycle hooks.")
    add_feat("T1-FEAT-05.3", f02, bool(re.search(r"--cpus", t02) and re.search(r"--memory", t02) and re.search(r"--pids-limit", t02) and re.search(r"--network(?:=|\s+)none", t02)),
             "Area 5 specifies CPU/memory/pids/network isolation flags.", "Area 5 missing --cpus/--memory/--pids-limit/--network=none.")
    add_feat("T1-FEAT-05.4", f02, bool(re.search(r"Sysbox", t02, re.I) and re.search(r"Firecracker|Kata", t02, re.I) and re.search(r"OrbStack|apple/container|Docker\s+Desktop", t02, re.I)),
             "Area 5 specifies Sysbox + Firecracker/Kata + macOS runtime matrix.", "Area 5 missing Sysbox + Firecracker/Kata + macOS runtime.")
    add_feat("T1-FEAT-05.5", f02, has_fence_in_section(f02, r"R1-F9|R1-F10|container|isolation|devcontainer", r"devcontainer|docker\s+run|FROM\s+|--pids-limit|postCreateCommand"),
             "Area 5 includes fenced devcontainer/docker config block.", "Area 5 missing fenced devcontainer/docker config block.")

    # Area 6: R1-F11..F12 (docs/02-containers-and-tdd.md)
    add_feat("T1-FEAT-06.1", f02, max_matching_section_words(f02, r"R1-F11|R1-F12|TDD|verification|screenshot|visual") >= 150,
             "Area 6 dedicated TDD/Visual section >= 150 words.", "Area 6 missing dedicated TDD/Visual section >= 150 words.")
    add_feat("T1-FEAT-06.2", f02, bool(re.search(r"Red\s*[-–>→]+\s*Green\s*[-–>→]+\s*Refactor|Red-Green-Refactor", t02, re.I) and re.search(r"\bpytest\b|\bvitest\b|\bjest\b", t02, re.I)),
             "Area 6 enforces Red-Green-Refactor with pytest/vitest.", "Area 6 missing Red-Green-Refactor or pytest/vitest.")
    add_feat("T1-FEAT-06.3", f02, bool(re.search(r"\bruff\b|\bmypy\b", t02) and re.search(r"\beslint\b|\btsc\b", t02)),
             "Area 6 specifies Python + JS/TS static checks.", "Area 6 missing ruff/mypy + eslint/tsc static gates.")
    add_feat("T1-FEAT-06.4", f02, bool(re.search(r"\bmutmut\b", t02, re.I) and re.search(r"\bStryker\b", t02, re.I)),
             "Area 6 specifies mutmut and Stryker mutation testing.", "Area 6 missing mutmut or Stryker.")
    add_feat("T1-FEAT-06.5", f02, bool(re.search(r"Playwright", t02, re.I) and re.search(r"screenshot|toHaveScreenshot", t02) and re.search(r"Xvfb|xvfb-run", t02, re.I) and re.search(r"freeze|asciinema|\bagg\b", t02, re.I)),
             "Area 6 specifies Playwright + Xvfb + freeze/asciinema+agg.", "Area 6 missing Playwright/Xvfb/freeze/agg capture stack.")

    # Area 7: R2-F1..F9 (docs/03-antigravity-multimodel.md)
    f03 = "docs/03-antigravity-multimodel.md"
    t03 = doc_body_no_cited(f03)
    add_feat("T1-FEAT-07.1", f03, max_matching_section_words(f03, r"R2-F1|R2-F[2-9]|Antigravity") >= 150,
             "Area 7 dedicated Antigravity section >= 150 words.", "Area 7 missing dedicated Antigravity section >= 150 words.")
    add_feat("T1-FEAT-07.2", f03, bool(re.search(r"neon", t03, re.I) and re.search(r"carbon", t03, re.I) and re.search(r"hydrogen", t03, re.I) and re.search(r"sonnet-5-5|opus-5-5|Claude\s*5\.5", t03, re.I)),
             "Area 7 documents native Gemini 4 + Claude 5.5 catalog.", "Area 7 missing Gemini 4 (neon/carbon/hydrogen) or Claude 5.5.")
    add_feat("T1-FEAT-07.3", f03, bool(re.search(r"Orchestrator", t03) and re.search(r"LiteRTAgentConfig", t03) and re.search(r"LocalOpenAIAgentConfig", t03)),
             "Area 7 documents Orchestrator + LiteRTAgentConfig + LocalOpenAIAgentConfig.", "Area 7 missing Orchestrator or Antigravity Python SDK configs.")
    add_feat("T1-FEAT-07.4", f03, bool(re.search(r"agy\s+-p", t03) and re.search(r"stream-json", t03) and re.search(r"--json-schema", t03) and re.search(r"agy\s+acp", t03)),
             "Area 7 specifies agy -p stream-json, --json-schema, and agy acp.", "Area 7 missing agy -p / stream-json / --json-schema / agy acp.")
    add_feat("T1-FEAT-07.5", f03, bool(re.search(r"invoke_subagent|/swarm|/run-workflow", t03) and re.search(r"mcp_config\.json", t03) and re.search(r"hooks\.json", t03) and re.search(r"AGY_ADC_AUTH|OAuth|Pay-As-You-Go", t03)),
             "Area 7 specifies subagents/workflows, mcp_config.json, hooks.json, and auth tiers.", "Area 7 missing subagents, mcp_config.json, hooks.json, or auth tiers.")

    # Area 8: R2-F10..F14 (docs/03-antigravity-multimodel.md)
    add_feat("T1-FEAT-08.1", f03, max_matching_section_words(f03, r"R2-F1[0-4]|multi-?model|swarm|headroom|gateway") >= 150,
             "Area 8 dedicated Multi-Model/Gateway section >= 150 words.", "Area 8 missing dedicated Multi-Model/Gateway section >= 150 words.")
    seat_hits = sum(1 for s in ("claude", "codex", "omp", "agy", "cmd") if re.search(rf"\b{s}\b", t03))
    add_feat("T1-FEAT-08.2", f03, seat_hits == 5,
             f"Area 8 covers {seat_hits}/5 swarm vendor seats.", f"Area 8 covers only {seat_hits}/5 swarm vendor seats (need all 5).")
    add_feat("T1-FEAT-08.3", f03, bool(re.search(r"pareto_weight", t03) and re.search(r"spread_penalty", t03) and re.search(r"verifier_vendor_penalty", t03) and re.search(r"24\s*-\s*40|41\s*-\s*55|56\s*-\s*62", t03)),
             "Area 8 documents intelligence bands and routing weights.", "Area 8 missing intelligence bands or pareto_weight/spread_penalty/verifier_vendor_penalty.")
    add_feat("T1-FEAT-08.4", f03, bool(re.search(r"swarm-headroom|agy\s+-p\s+/quota", t03) and re.search(r"isolate\.py", t03) and re.search(r"Ollama|vLLM|mlx-serve|LM\s+Studio", t03, re.I) and re.search(r"cold_minutes|compact_tokens", t03)),
             "Area 8 documents swarm-headroom, isolate.py, local GPU, and cold-cache rotation.", "Area 8 missing swarm-headroom, isolate.py, local inference, or cold-cache limits.")
    add_feat("T1-FEAT-08.5", f03, bool(re.search(r"LiteLLM|Bifrost|OpenRouter", t03, re.I) and re.search(r"OpenTelemetry|OTel", t03, re.I) and re.search(r"Langfuse", t03, re.I)),
             "Area 8 documents sidecar LLM gateway + OTel + Langfuse.", "Area 8 missing LiteLLM/Bifrost/OpenRouter or OTel/Langfuse.")

    # Area 9: R3-F1..F5 (docs/04-discord-control-plane.md)
    f04 = "docs/04-discord-control-plane.md"
    t04 = doc_body_no_cited(f04)
    add_feat("T1-FEAT-09.1", f04, max_matching_section_words(f04, r"R3-F[1-5]|Gateway|GUILD_FORUM|Topology") >= 150,
             "Area 9 dedicated Discord Gateway/Forum section >= 150 words.", "Area 9 missing dedicated Discord Gateway/Forum section >= 150 words.")
    add_feat("T1-FEAT-09.2", f04, bool(re.search(r"/gateway/bot", t04) and re.search(r"Opcode\s*10|Hello", t04, re.I) and re.search(r"4004", t04) and re.search(r"4014", t04)),
             "Area 9 specifies Gateway v10 WSS, /gateway/bot, Opcode 10, 4004/4014.", "Area 9 missing /gateway/bot, Opcode 10, or 4004/4014 close codes.")
    add_feat("T1-FEAT-09.3", f04, bool(re.search(r"GUILDS", t04) and re.search(r"GUILD_MESSAGES", t04) and re.search(r"MESSAGE_CONTENT", t04) and re.search(r"1\s*<<\s*15|32768", t04)),
             "Area 9 specifies Gateway intents including MESSAGE_CONTENT (1<<15).", "Area 9 missing GUILDS/GUILD_MESSAGES/MESSAGE_CONTENT (1<<15).")
    add_feat("T1-FEAT-09.4", f04, bool(re.search(r"Opcode\s*6|Resume", t04, re.I) and re.search(r"2,?500", t04) and re.search(r"120", t04) and re.search(r"HTTP\s+Interactions", t04, re.I)),
             "Area 9 specifies Resume, sharding, 120/60s cap, and Gateway vs HTTP rationale.", "Area 9 missing Opcode 6 Resume, 2500 shards, 120 sends/60s, or Gateway vs HTTP rationale.")
    add_feat("T1-FEAT-09.5", f04, bool(re.search(r"GUILD_FORUM", t04) and re.search(r"\bavailable_tags\b", t04) and re.search(r"\bapplied_tags\b", t04) and re.search(r"1,?000", t04) and re.search(r"auto_archive_duration", t04)),
             "Area 9 specifies GUILD_FORUM thread topology and caps.", "Area 9 missing GUILD_FORUM available_tags/applied_tags/limits/auto_archive_duration.")

    # Area 10: R3-F6..F11 (docs/04-discord-control-plane.md)
    add_feat("T1-FEAT-10.1", f04, max_matching_section_words(f04, r"R3-F(?:6|7|8|9|10|11)|Interaction|Slash|Rate.?Limit|Direction") >= 150,
             "Area 10 dedicated Interactions/Rate-Limit section >= 150 words.", "Area 10 missing dedicated Interactions/Rate-Limit section >= 150 words.")
    slash_hits = sum(1 for cmd in ("/task", "/steer", "/approve", "/abort", "/status") if cmd in t04)
    add_feat("T1-FEAT-10.2", f04, slash_hits == 5,
             "Area 10 defines all 5 slash commands (/task,/steer,/approve,/abort,/status).", f"Area 10 only defines {slash_hits}/5 slash commands.")
    add_feat("T1-FEAT-10.3", f04, bool(re.search(r"3\s*(?:s|sec|second)", t04, re.I) and re.search(r"Type\s*5|Type\s*6|DEFERRED_", t04, re.I) and re.search(r"@original", t04) and re.search(r"15\s*(?:m|min)", t04, re.I)),
             "Area 10 specifies 3s Type 5/6 ACK and 15m @original lifecycle.", "Area 10 missing 3s Type 5/6 ACK or 15m @original lifecycle.")
    add_feat("T1-FEAT-10.4", f04, bool(re.search(r"IS_COMPONENTS_V2", t04) and re.search(r"MESSAGE_CREATE", t04) and re.search(r"author\.bot", t04) and re.search(r"MESSAGE_REACTION_ADD", t04)),
             "Area 10 specifies Components V2, !author.bot MESSAGE_CREATE, and reactions.", "Area 10 missing IS_COMPONENTS_V2, MESSAGE_CREATE !author.bot, or MESSAGE_REACTION_ADD.")
    add_feat("T1-FEAT-10.5", f04, bool(re.search(r"50\s*req/s", t04, re.I) and re.search(r"X-RateLimit-Reset-After", t04) and re.search(r"10,?000", t04) and re.search(r"\.diff", t04) and re.search(r"\.log", t04)),
             "Area 10 specifies rate-limit headers, Cloudflare guard, and .diff/.log fallback.", "Area 10 missing 50 req/s, X-RateLimit-Reset-After, 10,000 guard, or .diff/.log fallback.")

    # Area 11: R3-F12..F14 (docs/04-discord-control-plane.md + docs/02)
    add_feat("T1-FEAT-11.1", f04, max_matching_section_words(f04, r"R3-F1[2-4]|Screenshot|Artifact|Security|RBAC") >= 120,
             "Area 11 dedicated Screenshot/Security section >= 120 words.", "Area 11 missing dedicated Screenshot/Security section >= 120 words.")
    add_feat("T1-FEAT-11.2", f04, bool(re.search(r"multipart/form-data", t04) and re.search(r"payload_json", t04) and re.search(r"files\[", t04) and re.search(r"attachment://", t04)),
             "Area 11 specifies multipart/form-data + payload_json + files[] + attachment://.", "Area 11 missing multipart/form-data, payload_json, files[, or attachment://.")
    add_feat("T1-FEAT-11.3", f04, bool(re.search(r"20\s*MiB", t04, re.I) and re.search(r"50\s*MiB|100\s*MiB|compress|resize", t04, re.I)),
             "Area 11 specifies 20 MiB cap + resize/compression strategy.", "Area 11 missing 20 MiB cap or compression/resize strategy.")
    add_feat("T1-FEAT-11.4", f04, bool(re.search(r"Playwright|Xvfb|freeze|agg", t04 + t02, re.I) and re.search(r"\.artifacts/screenshots", t04 + t02)),
             "Area 11 bridges container visual capture to .artifacts/screenshots.", "Area 11 missing container capture bridge to .artifacts/screenshots.")
    add_feat("T1-FEAT-11.5", f04, bool(re.search(r"allowed_mentions", t04) and re.search(r"RBAC|allowlist", t04, re.I) and re.search(r"untrusted|framing|sanitiz|secret", t04, re.I)),
             "Area 11 specifies RBAC, allowed_mentions, prompt hygiene, and secret vaulting.", "Area 11 missing RBAC, allowed_mentions, or prompt/secret hygiene.")

    # Area 12: R4-F15..F21 (TECHNICAL_PLAN.md, docs/05, docs/rubric-self-check.md, README.md)
    f05 = "docs/05-research-bibliography.md"
    f_rubric = "docs/rubric-self-check.md"
    f_tp = "TECHNICAL_PLAN.md"
    f_readme = "README.md"
    bib_words = len(re.findall(r"\b\w+\b", doc_text(f05)))
    tp_words = len(re.findall(r"\b\w+\b", doc_text(f_tp)))
    add_feat("T1-FEAT-12.1", f05, bib_words >= 300 and all(k in doc_text(f05) for k in ("R1", "R2", "R3", "R4")),
             f"Area 12 bibliography covers R1-R4 ({bib_words} >= 300 words).", f"Area 12 bibliography shallow ({bib_words} words) or missing R1-R4 coverage.")
    rubric_text = doc_text(f_rubric)
    feat_hits = sum(1 for fid in ALL_FEATURE_IDS if fid in rubric_text)
    add_feat("T1-FEAT-12.2", f_rubric, feat_hits == len(ALL_FEATURE_IDS),
             f"Area 12 rubric-self-check covers all {len(ALL_FEATURE_IDS)} features.", f"Area 12 rubric-self-check only covers {feat_hits}/{len(ALL_FEATURE_IDS)} features.")
    add_feat("T1-FEAT-12.3", f_tp, tp_words >= 400 and all(k in doc_text(f_tp) for k in ("IC-1", "IC-2", "IC-3", "IC-4", "IC-5")),
             f"Area 12 TECHNICAL_PLAN.md integrates 4 planes and IC-1..5 ({tp_words} >= 400 words).", f"Area 12 TECHNICAL_PLAN.md insufficient ({tp_words} words) or missing IC-1..5.")

    all_mermaid_types = {b["diagram_type"] for d in docs.values() for b in d.mermaid_blocks}
    has_6_types = (
        "flowchart" in all_mermaid_types
        and "sequenceDiagram" in all_mermaid_types
        and "stateDiagram-v2" in all_mermaid_types
        and "gitGraph" in all_mermaid_types
        and "architecture-beta" in all_mermaid_types
        and "C4Context" in all_mermaid_types
    )
    add_feat("T1-FEAT-12.4", f_tp, has_6_types,
             f"Area 12 includes all 6 IC-5 Mermaid diagram types ({sorted(all_mermaid_types)}).",
             f"Area 12 missing one or more required IC-5 Mermaid diagram types (found: {sorted(all_mermaid_types)}).")

    all_cited_docs_ok = all(
        any(re.search(r"^(?:Cited Sources|References|Research Bibliography)\b", s.heading, re.I) for s in docs[p].sections)
        for p in (f_tp, f01, f02, f03, f04)
        if p in docs
    )
    has_validation_doc = bool(
        re.search(r"validate_diagrams\.mjs|mermaid\.parse|mmdc|playwright", doc_text(f_readme) + doc_text(f05) + doc_text(f_tp), re.I)
        and re.search(r"check_completeness_and_citations\.py|run_e2e\.sh", doc_text(f_readme) + doc_text(f_tp), re.I)
    )
    add_feat("T1-FEAT-12.5", f_readme, all_cited_docs_ok and has_validation_doc,
             "Area 12 documents validation workflow and includes Cited Sources in all major docs.",
             "Area 12 missing validation commands in README/TECHNICAL_PLAN or missing Cited Sources sections.")

    return results


# ---------------------------------------------------------------------------
# Tier 2: 17 Concrete Boundary, Error & Edge-Case Rules
# ---------------------------------------------------------------------------


def check_tier2(docs: dict[str, ParsedDocument]) -> list[CheckResult]:
    results: list[CheckResult] = []

    def text_of(rel: str) -> str:
        return docs[rel].raw_text if rel in docs else ""

    def boundary(rule_id: str, rel: str, cond: bool, desc: str) -> None:
        results.append(
            CheckResult(
                2,
                rule_id,
                "PASS" if cond else "FAIL",
                rel,
                None,
                f"Boundary check {rule_id} passed: {desc}"
                if cond
                else f"Tier 2 boundary check failed ({rule_id}) in {rel}: missing {desc}",
            )
        )

    t04 = text_of("docs/04-discord-control-plane.md")
    boundary("T2-DISC-01", "docs/04-discord-control-plane.md",
             bool(re.search(r"3\s*(?:s|sec|second)", t04, re.I) and re.search(r"Type\s*5|Type\s*6|DEFERRED_CHANNEL_MESSAGE_WITH_SOURCE|DEFERRED_MESSAGE_UPDATE", t04, re.I)),
             "3s ACK window + Callback Type 5/6")
    boundary("T2-DISC-02", "docs/04-discord-control-plane.md",
             bool(re.search(r"15\s*(?:m|min|minute)", t04, re.I) and "@original" in t04 and re.search(r"POST\s+/channels/", t04)),
             "15m token expiry + @original + POST /channels/ fallback")
    boundary("T2-DISC-03", "docs/04-discord-control-plane.md",
             bool(re.search(r"20\s*MiB", t04, re.I) and "multipart/form-data" in t04 and "attachment://" in t04),
             "20 MiB upload limit + multipart/form-data + attachment://")
    boundary("T2-DISC-04", "docs/04-discord-control-plane.md",
             bool(re.search(r"2,?000", t04) and re.search(r"4,?096", t04) and re.search(r"6,?000", t04) and re.search(r"4,?000", t04)
                  and "IS_COMPONENTS_V2" in t04 and ".diff" in t04 and ".log" in t04),
             "2000/4096/6000/4000 caps + IS_COMPONENTS_V2 + .diff/.log fallback")
    boundary("T2-DISC-05", "docs/04-discord-control-plane.md",
             bool("X-RateLimit-Reset-After" in t04 and "X-RateLimit-Bucket" in t04 and re.search(r"10,?000", t04) and re.search(r"10\s*min", t04, re.I)),
             "X-RateLimit-Reset-After + X-RateLimit-Bucket + 10,000/10m Cloudflare guard")
    boundary("T2-DISC-06", "docs/04-discord-control-plane.md",
             bool(re.search(r"""["']?allowed_mentions["']?\s*[:=]\s*\{\s*["']?parse["']?\s*[:=]\s*\[\s*\]\s*\}""", t04)),
             '"allowed_mentions": {"parse": []} safety rule')

    t01 = text_of("docs/01-workflows-and-swarm.md")
    boundary("T2-ITER-01", "docs/01-workflows-and-swarm.md",
             bool(re.search(r"<\s*2\s*s|sub-?2\s*s|2\s*seconds?", t01, re.I) and re.search(r"git\s+worktree\s+remove|git\s+stash", t01)),
             "< 2s inner-loop feedback target + proto worktree rollback")
    boundary("T2-SDD-01", "docs/01-workflows-and-swarm.md",
             bool("openspec/specs/" in t01 and "openspec/changes/" in t01 and re.search(r"prior\s+to\s+implementation|before\s+.*code|cannot\s+spawn|pre-?code", t01, re.I)),
             "OpenSpec openspec/specs/ + openspec/changes/ + pre-code contract gate")
    boundary("T2-GIT-01", "docs/01-workflows-and-swarm.md",
             bool("git rebase" in t01 and "--update-refs" in t01 and re.search(r"worktree", t01, re.I) and re.search(r"skip|detach|park", t01, re.I)),
             "git rebase --update-refs linked-worktree skip/detach/park rule")
    boundary("T2-GIT-02", "docs/01-workflows-and-swarm.md",
             bool(re.search(r"Merge\s+Queue", t01, re.I) and re.search(r"\+50%", t01) and re.search(r"eject", t01, re.I)),
             "GitHub Merge Queue +50% buffer + cascading ejection on lower-PR failure")
    boundary("T2-SWARM-01", "docs/01-workflows-and-swarm.md",
             bool("swarm:stream:" in t01 and re.search(r"XAUTOCLAIM|XCLAIM|PEL|cursor", t01) and "PRESENCE_TTL" in t01 and "90" in t01 and "lock:spawn" in t01),
             "swarm:stream: + XAUTOCLAIM/cursor + PRESENCE_TTL=90 + lock:spawn")
    boundary("T2-SWARM-02", "docs/01-workflows-and-swarm.md",
             bool(re.search(r"--to\b", t01) and re.search(r"<=\s*2", t01) and re.search(r"swarm\s+room\s+roll", t01) and re.search(r"1,?500", t01)),
             "--to <= 2 recipient cap + 1,500 posts/24h swarm room roll compaction")

    t03 = text_of("docs/03-antigravity-multimodel.md")
    boundary("T2-AGY-01", "docs/03-antigravity-multimodel.md",
             bool(re.search(r"ToS|Terms\s+of\s+Service", t03, re.I) and re.search(r"OAuth|token\s+extract", t03, re.I) and re.search(r"proxy", t03, re.I)),
             "Antigravity ToS boundary (no OAuth extraction / no proxy wrapping)")
    boundary("T2-AGY-02", "docs/03-antigravity-multimodel.md",
             bool(re.search(r"SNAPSHOT_LIMIT|60_?000|60\s*KB", t03) and re.search(r"read-?only|writes:\s*false|--mode\s+plan", t03, re.I)),
             "agy SNAPSHOT_LIMIT (60,000) and read-only vs writable boundary")
    boundary("T2-AGY-03", "docs/03-antigravity-multimodel.md",
             bool(re.search(r"zero\s+native\s+OpenAI|no\s+native\s+OpenAI", t03, re.I) and "BYOK" in t03 and re.search(r"quota\s+exhaustion|exit\s*`?1`?", t03, re.I)),
             "Antigravity zero native OpenAI/BYOK boundary + CLI exit/quota pause rule")
    boundary("T2-AGY-04", "docs/03-antigravity-multimodel.md",
             bool(re.search(r"Issue\s*#?127", t03, re.I) and re.search(r"180s|300s", t03) and "hooks.json" in t03),
             "Antigravity SDK Issue #127 + MCP 180s/300s timeouts + hooks.json boundary")
    boundary("T2-MOD-01", "docs/03-antigravity-multimodel.md",
             bool("verifier_vendor_penalty" in t03 and "cooldown_time" in t03 and "fallbacks" in t03 and "context_window_fallbacks" in t03),
             "verifier_vendor_penalty + cooldown_time + fallbacks + context_window_fallbacks")
    boundary("T2-MOD-02", "docs/03-antigravity-multimodel.md",
             bool("isolate.py" in t03 and re.search(r"local:\s*true", t03) and "cold_minutes" in t03 and "compact_tokens" in t03),
             "isolate.py scrubbing + local: true spillover + cold_minutes/compact_tokens limits")

    t02 = text_of("docs/02-containers-and-tdd.md")
    boundary("T2-CONT-01", "docs/02-containers-and-tdd.md",
             bool("--cpus" in t02 and "--memory" in t02 and "--pids-limit" in t02),
             "Container quotas (--cpus, --memory, --pids-limit)")
    boundary("T2-CONT-02", "docs/02-containers-and-tdd.md",
             bool(re.search(r"--network(?:=|\s+)none", t02) and re.search(r"egress\s+proxy|internal\s+network", t02, re.I)),
             "Container --network=none + egress proxy isolation")
    boundary("T2-CONT-03", "docs/02-containers-and-tdd.md",
             bool("--mount=type=secret" in t02),
             "BuildKit --mount=type=secret")
    boundary("T2-CONT-04", "docs/02-containers-and-tdd.md",
             bool("/var/run/docker.sock" in t02 and re.search(r"never|prohibit|forbidden|do\s+not\s+mount|zero", t02, re.I)),
             "Explicit prohibition of mounting host /var/run/docker.sock")
    boundary("T2-CONT-05", "docs/02-containers-and-tdd.md",
             bool("sandbox_check" in t02 and re.search(r"exit\s*(?:code\s*)?`?4`?|Seatbelt", t02, re.I)),
             "macOS Seatbelt sandbox_check / exit 4 separation")
    boundary("T2-VIS-01", "docs/02-containers-and-tdd.md",
             bool(re.search(r"--shm-size=1gb|shm_size", t02) and "--disable-dev-shm-usage" in t02 and "--init" in t02),
             "Playwright --shm-size=1gb + --disable-dev-shm-usage + --init")

    return results


# ---------------------------------------------------------------------------
# Tier 3: Cross-Feature Interface Contracts (IC-1..IC-5) & Citation Traceability
# ---------------------------------------------------------------------------


def extract_cited_sources_block(doc: ParsedDocument) -> Section | None:
    for sec in doc.sections:
        if re.match(r"^(?:Cited Sources|References|Research Bibliography)\b", sec.heading, re.I):
            return sec
    return None


def extract_urls(text: str) -> list[str]:
    return [u.rstrip(".,;:)>\"'`]") for u in re.findall(r"https?://[^\s)\]>\"'`]+", text)]


def canonical_url(url: str) -> str:
    base, _, _ = url.partition("#")
    return base.rstrip("/")


def is_valid_url(url: str) -> tuple[bool, str | None]:
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc or any(c.isspace() for c in url):
        return False, f"Malformed URL '{url}'"
    host = (parsed.hostname or "").lower()
    netloc = parsed.netloc.lower()
    if "." not in host and host != "localhost":
        return False, f"Malformed URL '{url}'"
    for bad in FORBIDDEN_URL_DOMAINS:
        if bad == "localhost":
            if host == "localhost" or host.endswith(".localhost"):
                return False, f"Forbidden fabricated/placeholder domain '{bad}' in URL '{url}'"
        elif bad in host or bad in netloc:
            return False, f"Forbidden fabricated/placeholder domain '{bad}' in URL '{url}'"
    return True, None


def check_tier3(root: Path, docs: dict[str, ParsedDocument]) -> list[CheckResult]:
    results: list[CheckResult] = []

    def txt(rel: str) -> str:
        return docs[rel].raw_text if rel in docs else ""

    # IC-1: Task & Event Envelope
    tp = txt("TECHNICAL_PLAN.md")
    d01 = txt("docs/01-workflows-and-swarm.md")
    d02 = txt("docs/02-containers-and-tdd.md")
    d03 = txt("docs/03-antigravity-multimodel.md")
    d04 = txt("docs/04-discord-control-plane.md")
    d05 = txt("docs/05-research-bibliography.md")

    task_id_rx = re.compile(r"task_(?:<YYYYMMDD>|\d{8})_(?:<short_uuid>|[a-zA-Z0-9]{4,})")
    ic1_ok = (
        bool(task_id_rx.search(tp) and task_id_rx.search(d01) and task_id_rx.search(d04))
        and "swarm:stream:" in tp
        and "swarm:stream:" in d01
        and "discord:outbound:" in tp
        and "discord:outbound:" in d04
        and "discord:inbound:" in tp
        and "discord:inbound:" in d04
        and bool(re.search(r'"track"\s*:', tp))
        and bool(re.search(r"\btrack\b", d01, re.I))
        and bool(re.search(r"\btrack\b", d02, re.I))
        and all(k in tp for k in ("event_id", "task_id", "track", "source", "kind", "actor", "payload", "timestamp_utc"))
        and all(bool(re.search(r'"track"\s*:', doc_txt)) for doc_txt in (d01, d02, d03, d04) if '"event_id"' in doc_txt)
    )
    results.append(
        CheckResult(
            3,
            "T3-IC1",
            "PASS" if ic1_ok else "FAIL",
            "TECHNICAL_PLAN.md",
            None,
            "IC-1 Task & Event Envelope aligned across TECHNICAL_PLAN, docs/01, docs/02, and docs/04."
            if ic1_ok
            else "IC-1 mismatch: task_<YYYYMMDD>_<short_uuid>, Redis stream keys, or envelope keys (including 'track') misaligned across docs.",
        )
    )

    # IC-2: Worktree, Container & Artifact Path Contract
    ic2_ok = (
        ".worktrees/" in tp
        and ".worktrees/" in d01
        and ".worktrees/" in d02
        and ".artifacts/screenshots" in tp
        and ".artifacts/screenshots" in d02
        and ".artifacts/screenshots" in d04
        and "--update-refs" in tp
        and "--update-refs" in d01
    )
    results.append(
        CheckResult(
            3,
            "T3-IC2",
            "PASS" if ic2_ok else "FAIL",
            "TECHNICAL_PLAN.md",
            None,
            "IC-2 Worktree, screenshot path, and restack rule aligned across docs/01, docs/02, docs/04, TECHNICAL_PLAN."
            if ic2_ok
            else "IC-2 mismatch: .worktrees/, .artifacts/screenshots, or --update-refs rule missing across docs.",
        )
    )

    # IC-3: Antigravity + Seatbelt + swarm Contract (per-doc checks)
    ic3_ok = (
        bool(re.search(r"Seatbelt|sandbox_check", tp, re.I))
        and bool(re.search(r"Seatbelt|sandbox_check", d02, re.I))
        and bool(re.search(r"Seatbelt|sandbox_check", d03, re.I))
        and "agy" in tp
        and "agy" in d03
        and all(seat in d03 for seat in ("claude", "codex", "omp"))
        and "verifier_vendor_penalty" in d03
    )
    results.append(
        CheckResult(
            3,
            "T3-IC3",
            "PASS" if ic3_ok else "FAIL",
            "docs/03-antigravity-multimodel.md",
            None,
            "IC-3 Antigravity + Seatbelt-free coordinator + multi-vendor swarm seat contract aligned across TECHNICAL_PLAN, docs/02, docs/03."
            if ic3_ok
            else "IC-3 mismatch: per-doc Seatbelt/sandbox_check alignment (TECHNICAL_PLAN/docs/02/docs/03) or agy/claude/codex/omp/verifier_vendor_penalty missing.",
        )
    )

    # IC-4: Discord Thread & Artifact Cap Alignment
    conflicting_cap = False
    exempt_cap_rx = re.compile(
        r"(?:\b(?:legacy|old|previously|former|boost(?:ed)?)\b|\bprior\s+(?:to\s+Sep(?:tember)?\s+3,\s+2026|cap|limit|default)\b|from\s+`?(?:8|10|25)\s*MiB`?\s+to\s+\*{0,2}`?20\s*MiB)",
        re.I,
    )
    for rel_chk, body_chk in (
        ("TECHNICAL_PLAN.md", tp),
        ("docs/02-containers-and-tdd.md", d02),
        ("docs/04-discord-control-plane.md", d04),
    ):
        for m_cap in re.finditer(r"\b(?:8|10|25)\s*MiB\b", body_chk, re.I):
            win_start = max(0, m_cap.start() - 120)
            win_end = min(len(body_chk), m_cap.end() + 120)
            if not exempt_cap_rx.search(body_chk[win_start:win_end]):
                conflicting_cap = True
                break
        if conflicting_cap:
            break
    ic4_ok = (
        "GUILD_FORUM" in tp
        and "GUILD_FORUM" in d04
        and bool(re.search(r"20\s*MiB", d02, re.I) and re.search(r"20\s*MiB", d04, re.I))
        and not conflicting_cap
    )
    results.append(
        CheckResult(
            3,
            "T3-IC4",
            "PASS" if ic4_ok else "FAIL",
            "docs/04-discord-control-plane.md",
            None,
            "IC-4 GUILD_FORUM thread convention and 20 MiB artifact cap aligned across docs/02, docs/04, TECHNICAL_PLAN."
            if ic4_ok
            else "IC-4 mismatch: GUILD_FORUM or 20 MiB cap misaligned (or conflicting unannotated 8/10/25 MiB cap).",
        )
    )

    # IC-5: Mermaid Syntax Hygiene Contract
    def extract_flowchart_node_labels_py(line: str) -> list[tuple[str, str]]:
        found: list[tuple[str, str]] = []
        id_shape_rx = re.compile(
            r"(?:^|[\s&|;]|-->|---|-\.-|-\.->|\.->|==>|~~~)([A-Za-z0-9_][A-Za-z0-9_-]*)\s*(\(\[|\[\[|\[\(|\(\(|\{\{|\[\/|\[\\|\[|\(|\{)"
        )
        close_pairs = {
            "([": ("])", "(", ")"),
            "[[": ("]]", "[", "]"),
            "[(": (")]", "(", ")"),
            "((": ("))", "(", ")"),
            "{{": ("}}", "{", "}"),
            "[/": ("/]", "[", "]"),
            "[\\": ("\\]", "[", "]"),
            "[": ("]", "[", "]"),
            "(": (")", "(", ")"),
            "{": ("}", "{", "}"),
        }
        pos = 0
        while True:
            m = id_shape_rx.search(line, pos)
            if not m:
                break
            nid = m.group(1)
            open_tok = m.group(2)
            if nid == "subgraph":
                pos = m.end()
                continue
            close_tok, open_ch, close_ch = close_pairs[open_tok]
            content_start = m.end()
            close_pos = -1
            if len(open_tok) == 2:
                close_pos = line.find(close_tok, content_start)
            else:
                depth = 1
                for i in range(content_start, len(line)):
                    if line[i] == open_ch:
                        depth += 1
                    elif line[i] == close_ch:
                        depth -= 1
                        if depth == 0:
                            close_pos = i
                            break
            if close_pos == -1:
                pos = m.end()
            else:
                inner = line[content_start:close_pos].strip()
                found.append((nid, inner))
                pos = close_pos + len(close_tok)
        return found

    ic5_errors: list[tuple[str, int, str]] = []
    for rel_path, doc in docs.items():
        for mb in doc.mermaid_blocks:
            hdr = mb["diagram_type"]
            body = mb["body"]
            if hdr not in ALLOWED_MERMAID_TYPES:
                ic5_errors.append((rel_path, mb["start_line"], f"Disallowed/legacy Mermaid diagram header '{hdr}'"))
            no_comments = re.sub(r"^\s*---\n[\s\S]*?\n---(?:\n|$)", "", body)
            no_comments = re.sub(r"%%\{[\s\S]*?\}%%", "", no_comments)
            no_comments = re.sub(r"%%[^\n]*", "", no_comments)
            for raw_line in no_comments.splitlines():
                tline_raw = raw_line.strip()
                if not tline_raw or re.match(r"^(?:style|classDef|linkStyle)\b", tline_raw):
                    continue
                for qm in re.finditer(r'"([^"\n]*)"', tline_raw):
                    stripped_entities = re.sub(r"&#(?:\d+|[xX][0-9A-Fa-f]+);|#[A-Za-z0-9]+;", "", qm.group(1))
                    if "#" in stripped_entities:
                        ic5_errors.append(
                            (rel_path, mb["start_line"], f"Unescaped '#' inside quoted label '\"{qm.group(1)}\"'; use '#35;'")
                        )
            sanitized_body = re.sub(r'"[^"\n]*"', '"Q"', no_comments)
            if re.search(r"(?:[A-Za-z0-9_]+---[ox][A-Za-z0-9_]*|---[ox][A-Za-z0-9_]+)", sanitized_body):
                ic5_errors.append((rel_path, mb["start_line"], "Unspaced ---o/---x operator collision"))
            if hdr == "gitGraph":
                for raw_line in sanitized_body.splitlines():
                    tline = raw_line.strip()
                    if not tline:
                        continue
                    bm = re.match(r"^(?:branch|checkout|switch|merge)\s+([^\s:]+)", tline)
                    if bm and not bm.group(1).startswith('"') and "/" in bm.group(1):
                        ic5_errors.append(
                            (rel_path, mb["start_line"], f"Unquoted gitGraph branch name containing '/': '{bm.group(1)}'")
                        )
            if hdr in ("flowchart", "graph"):
                for raw_line in sanitized_body.splitlines():
                    tline = raw_line.strip()
                    if not tline or tline == "end":
                        continue
                    if re.match(r"^subgraph\s+end(?:\s|$|\[|\(|\{)", tline):
                        ic5_errors.append((rel_path, mb["start_line"], "Lowercase 'end' used as flowchart subgraph identifier"))
                    if re.search(r"(?:-->|---|-\.-|-\.->|\.->|==>|~~~|&|\|)\s*end(?:\s|$|\[|\(|\{|:::|;)", tline) or re.match(
                        r"^end\s*(?:\[|\(|\{|-->|---|-\.-|-\.->|\.->|==>|~~~|&|:::)", tline
                    ):
                        ic5_errors.append((rel_path, mb["start_line"], "Lowercase 'end' used as flowchart node ID"))
                    if re.match(r"^(?:flowchart|graph|direction|style|classDef|class|linkStyle|click|accTitle|accDescr)\b", tline):
                        continue
                    for nid, inner in extract_flowchart_node_labels_py(tline):
                        if inner != '"Q"' and not re.match(r"^[A-Za-z0-9_-]+$", inner):
                            ic5_errors.append(
                                (rel_path, mb["start_line"], f"Unquoted flowchart node label '{inner}' on '{nid}'")
                            )
            if hdr in ("stateDiagram-v2", "stateDiagram"):
                for raw_line in sanitized_body.splitlines():
                    tline = raw_line.strip()
                    if not tline or tline == "end" or re.match(r"^end\s+note\b", tline):
                        continue
                    if (
                        re.search(r"(?:-->)\s*end(?:\s|$|:)", tline)
                        or re.match(r"^end\s*(?:-->|:)", tline)
                        or re.match(r"^state\s+end(?:\s|$|\{)", tline)
                        or re.search(r"\bas\s+end(?:\s|$|\{)", tline)
                    ):
                        ic5_errors.append((rel_path, mb["start_line"], "Lowercase 'end' used as stateDiagram state ID"))
    if ic5_errors:
        for fpath, lnum, msg in ic5_errors:
            results.append(CheckResult(3, "T3-IC5", "FAIL", fpath, lnum, f"IC-5 Mermaid hygiene error: {msg}"))
    else:
        results.append(CheckResult(3, "T3-IC5", "PASS", None, None, "All Mermaid blocks conform to IC-5 header & hygiene rules."))

    # T3-CITE-01: Mandatory ## Cited Sources section
    cited_sections: dict[str, Section | None] = {}
    cite_docs_required = (
        "TECHNICAL_PLAN.md",
        "docs/01-workflows-and-swarm.md",
        "docs/02-containers-and-tdd.md",
        "docs/03-antigravity-multimodel.md",
        "docs/04-discord-control-plane.md",
        "docs/05-research-bibliography.md",
    )
    cite01_fails: list[CheckResult] = []
    for rel_path in cite_docs_required:
        doc = docs.get(rel_path)
        if not doc:
            cite01_fails.append(CheckResult(3, "T3-CITE-01", "FAIL", rel_path, None, f"Missing document {rel_path} for citation check."))
            continue
        sec = extract_cited_sources_block(doc)
        cited_sections[rel_path] = sec
        if sec is None:
            cite01_fails.append(
                CheckResult(3, "T3-CITE-01", "FAIL", rel_path, None, f"Missing '## Cited Sources' section in {rel_path}.")
            )
            continue
        sec_txt = "\n".join(sec.raw_lines)
        src_urls = extract_urls(sec_txt)
        local_paths = re.findall(r"/Users/[^\s`)\]>\"']+", sec_txt)
        total_sources = len(set(src_urls)) + len(set(local_paths))
        min_src = 15 if rel_path == "docs/05-research-bibliography.md" else 3
        if total_sources < min_src:
            cite01_fails.append(
                CheckResult(
                    3,
                    "T3-CITE-01",
                    "FAIL",
                    rel_path,
                    sec.start_line,
                    f"## Cited Sources in {rel_path} has only {total_sources} source(s) (< {min_src}).",
                )
            )
    if cite01_fails:
        results.extend(cite01_fails)
    else:
        results.append(CheckResult(3, "T3-CITE-01", "PASS", None, None, "All required documents have populated ## Cited Sources sections."))

    def cited_nonfence_text(doc: ParsedDocument | None, sec: Section | None) -> str:
        if not doc or not sec:
            return ""
        out_lines: list[str] = []
        for lnum in range(sec.start_line + 1, min(len(doc.lines), sec.end_line) + 1):
            idx = lnum - 1
            in_fence = doc.fenced_line_mask[idx] if idx < len(doc.fenced_line_mask) else False
            if not in_fence:
                out_lines.append(doc.lines[idx])
        return "\n".join(out_lines)

    # Collect canonical cited URLs and cited local paths per doc and globally (docs/05)
    bib_sec = cited_sections.get("docs/05-research-bibliography.md")
    bib_doc = docs.get("docs/05-research-bibliography.md")
    bib_text = cited_nonfence_text(bib_doc, bib_sec) if bib_sec else d05
    bib_urls = {canonical_url(u) for u in extract_urls(bib_text)}

    # T3-CITE-02: URL & Local Path Validity
    cite02_fails: list[CheckResult] = []
    local_fs_prefix_rx = re.compile(r"^/(?:Users|opt|var|etc|home|nonexistent)/")
    local_fs_ext_rx = re.compile(r"\.(?:py|md|mjs|sh|json|ya?ml|ts|js|txt)$", re.I)
    abs_path_rx = re.compile(r"(?<![A-Za-z0-9_./~-])(/[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)*/?)")

    for rel_path, doc in docs.items():
        sec = cited_sections.get(rel_path)
        cited_ranges: list[tuple[int, int]] = []
        if rel_path == "docs/05-research-bibliography.md":
            cited_ranges.append((1, len(doc.lines)))
        elif sec is not None:
            cited_ranges.append((sec.start_line, sec.end_line))

        def in_cited_range(lnum: int) -> bool:
            return any(s <= lnum <= e for s, e in cited_ranges)

        # 1. Check URLs inside ## Cited Sources / bibliography sections (outside fences)
        for idx, line in enumerate(doc.lines):
            lnum = idx + 1
            in_fence = doc.fenced_line_mask[idx] if idx < len(doc.fenced_line_mask) else False
            if in_fence or not in_cited_range(lnum):
                continue
            for u in extract_urls(line):
                ok_u, err_u = is_valid_url(u)
                if not ok_u:
                    cite02_fails.append(CheckResult(3, "T3-CITE-02", "FAIL", rel_path, lnum, f"Citation URL error: {err_u}"))

        # 2. Check inline Markdown links and reference link definitions outside fences
        for link in doc.links:
            if re.match(r"^https?://", link.target, re.I):
                ok_u, err_u = is_valid_url(link.target)
                if not ok_u:
                    cite02_fails.append(CheckResult(3, "T3-CITE-02", "FAIL", rel_path, link.line, f"Citation URL error: {err_u}"))
        for _, tgt, lnum in doc.ref_def_items:
            if re.match(r"^https?://", tgt, re.I):
                ok_u, err_u = is_valid_url(tgt)
                if not ok_u:
                    cite02_fails.append(CheckResult(3, "T3-CITE-02", "FAIL", rel_path, lnum, f"Citation URL error: {err_u}"))

        # 3. Check cited local filesystem paths in ## Cited Sources / bibliography (distinguishing HTTP API routes)
        for idx, line in enumerate(doc.lines):
            lnum = idx + 1
            in_fence = doc.fenced_line_mask[idx] if idx < len(doc.fenced_line_mask) else False
            if in_fence or not in_cited_range(lnum):
                continue
            line_no_urls = re.sub(r"https?://[^\s`)\]>\"']+", " ", line)
            for raw_lp in abs_path_rx.findall(line_no_urls):
                cleaned_lp = raw_lp.rstrip(".,;:")
                if local_fs_prefix_rx.match(cleaned_lp) or local_fs_ext_rx.search(cleaned_lp):
                    if not Path(cleaned_lp).exists():
                        cite02_fails.append(
                            CheckResult(
                                3,
                                "T3-CITE-02",
                                "FAIL",
                                rel_path,
                                lnum,
                                f"Cited local path does not exist on disk: {cleaned_lp}",
                            )
                        )

    if cite02_fails:
        results.extend(cite02_fails)
    else:
        results.append(CheckResult(3, "T3-CITE-02", "PASS", None, None, "All cited URLs and local paths are valid."))

    # T3-CITE-03: Inline Citation -> ## Cited Sources Traceability
    cite03_fails: list[CheckResult] = []
    cite_id_rx = re.compile(r"(?<![A-Za-z0-9_])\[(\d{1,3}|S\d+|R[1-4]-?\d+|\^\d+)\](?!\()")
    ref_link_rx = re.compile(r"(?<!\!)\[([^\]]+)\]\[([^\]]+)\]")

    for rel_path in cite_docs_required:
        doc = docs.get(rel_path)
        if not doc:
            continue
        sec = cited_sections.get(rel_path)
        sec_start = sec.start_line if sec else len(doc.lines) + 1
        sec_end = sec.end_line if sec else len(doc.lines) + 1
        doc_cited_text = cited_nonfence_text(doc, sec) if sec else ""
        doc_cited_urls = {canonical_url(u) for u in extract_urls(doc_cited_text)}
        allowed_urls = doc_cited_urls | bib_urls

        # Enforce subset parity: every external URL in ## Cited Sources of core docs must exist in docs/05
        if rel_path != "docs/05-research-bibliography.md" and sec is not None:
            for missing_u in sorted(doc_cited_urls - bib_urls):
                cite03_fails.append(
                    CheckResult(
                        3,
                        "T3-CITE-03",
                        "FAIL",
                        rel_path,
                        sec.start_line,
                        f"Cited Sources URL '{missing_u}' in {rel_path} is missing from consolidated bibliography docs/05-research-bibliography.md.",
                    )
                )

        # Check inline URL links outside ## Cited Sources
        for link in doc.links:
            if sec and sec_start <= link.line <= sec_end:
                continue
            if re.match(r"^https?://", link.target, re.I):
                cu = canonical_url(link.target)
                # Match exact URL or strict subpath of a cited base URL (never bare root prefix u.startswith(cu))
                if cu not in allowed_urls and not any(cu.startswith(u + "/") for u in allowed_urls if len(u) > 12):
                    cite03_fails.append(
                        CheckResult(
                            3,
                            "T3-CITE-03",
                            "FAIL",
                            rel_path,
                            link.line,
                            f"Unresolved inline citation URL '{link.target}' not listed in ## Cited Sources or bibliography.",
                        )
                    )

        # Check reference-style link definitions outside ## Cited Sources
        for r_key, r_tgt, r_line in doc.ref_def_items:
            if sec and sec_start <= r_line <= sec_end:
                continue
            if re.match(r"^https?://", r_tgt, re.I):
                cu = canonical_url(r_tgt)
                if cu not in allowed_urls and not any(cu.startswith(u + "/") for u in allowed_urls if len(u) > 12):
                    cite03_fails.append(
                        CheckResult(
                            3,
                            "T3-CITE-03",
                            "FAIL",
                            rel_path,
                            r_line,
                            f"Unresolved reference-link URL '{r_tgt}' (ref '[{r_key}]') not listed in ## Cited Sources or bibliography.",
                        )
                    )

        # Check numbered/ID citations and reference-style links outside fences & outside ## Cited Sources
        for idx, line in enumerate(doc.lines):
            lnum = idx + 1
            in_fence = doc.fenced_line_mask[idx] if idx < len(doc.fenced_line_mask) else False
            if in_fence:
                continue
            if sec and sec_start <= lnum <= sec_end:
                continue
            if re.match(r"^\s*\[[^\]]+\]:\s*\S+", line):
                continue

            clean_line = strip_inline_code(line)
            for cm in cite_id_rx.finditer(clean_line):
                cid = cm.group(1)
                # Strictly resolve within owning document's ## Cited Sources or doc.ref_defs
                cid_plain = cid.lstrip("^")
                found = (
                    f"[{cid}]" in doc_cited_text
                    or bool(re.search(rf"(?m)^(?:[-*]|\d+\.)\s*\[?{re.escape(cid_plain)}\]?(?:[:.\s]|$)", doc_cited_text))
                    or (cid_plain.isdigit() and bool(re.search(rf"(?m)^\s*{re.escape(cid_plain)}\.\s+\S+", doc_cited_text)))
                    or cid.lower() in doc.ref_defs
                )
                if not found:
                    cite03_fails.append(
                        CheckResult(
                            3,
                            "T3-CITE-03",
                            "FAIL",
                            rel_path,
                            lnum,
                            f"Dangling/unresolved citation '[{cid}]' at {rel_path}:{lnum} missing from ## Cited Sources.",
                        )
                    )
            for rm in ref_link_rx.finditer(clean_line):
                ref_key = rm.group(2).strip().lower()
                if ref_key not in doc.ref_defs and f"[{ref_key}]" not in doc_cited_text.lower():
                    cite03_fails.append(
                        CheckResult(
                            3,
                            "T3-CITE-03",
                            "FAIL",
                            rel_path,
                            lnum,
                            f"Unresolved reference-style citation '[{rm.group(2)}]' at {rel_path}:{lnum}.",
                        )
                    )

    if cite03_fails:
        results.extend(cite03_fails)
    else:
        results.append(CheckResult(3, "T3-CITE-03", "PASS", None, None, "All inline citations resolve cleanly to ## Cited Sources."))

    # T3-CITE-04: Uncited Technical Assertion Section Detector
    tool_rx = re.compile(
        r"\b(?:Discord|Antigravity|agy|Docker|Firecracker|Kata|Sysbox|Playwright|GitHub|Redis|LiteLLM|Bifrost|OpenSpec|Spec\s*Kit|Stryker|mutmut|Mermaid|Vite|Tilt|Skaffold|mirrord)\b"
    )
    cited_section_headings = re.compile(r"^(?:Cited Sources|References|Research Bibliography)\b", re.I)
    exempt_headings = re.compile(
        r"^(?:Overview|Executive Summary|Table of Contents|Document Map)\b",
        re.I,
    )
    inline_cite_rx = re.compile(
        r"(?:\[[^\]]+\]\(https?://[^)]+\)|(?<![A-Za-z0-9_])\[(?:\d{1,3}|S\d+|R[1-4]-?\d+|\^\d+)\]|\[[^\]]+\]\[[^\]]+\]|/(?:Users|opt|var|etc|home)/[^\s`)\]>\"']+)"
    )
    cite04_fails: list[CheckResult] = []
    for rel_path in ("TECHNICAL_PLAN.md", "docs/01-workflows-and-swarm.md", "docs/02-containers-and-tdd.md", "docs/03-antigravity-multimodel.md", "docs/04-discord-control-plane.md"):
        doc = docs.get(rel_path)
        if not doc:
            continue
        skip_cited_until_level: int | None = None
        for i, s in enumerate(doc.sections):
            if skip_cited_until_level is not None:
                if s.level > skip_cited_until_level:
                    continue
                skip_cited_until_level = None
            if cited_section_headings.search(s.heading):
                skip_cited_until_level = s.level
                continue
            if s.level < 2 or exempt_headings.search(s.heading):
                continue
            next_is_child = i + 1 < len(doc.sections) and doc.sections[i + 1].level > s.level
            if next_is_child:
                prose_chk = s.direct_prose_without_fences
                wc_chk = s.direct_word_count
            else:
                prose_chk = s.prose_without_fences
                wc_chk = s.word_count
            if wc_chk >= 80 and tool_rx.search(prose_chk):
                if not inline_cite_rx.search(prose_chk):
                    cite04_fails.append(
                        CheckResult(
                            3,
                            "T3-CITE-04",
                            "FAIL",
                            rel_path,
                            s.start_line,
                            f"Uncited technical section '{s.heading}' ({wc_chk} words) in {rel_path}:{s.start_line} lacks inline citation.",
                        )
                    )
    if cite04_fails:
        results.extend(cite04_fails)
    else:
        results.append(CheckResult(3, "T3-CITE-04", "PASS", None, None, "All substantial technical sections contain inline citations."))

    # T3-CITE-05: Consolidated Bibliography Coverage
    required_bib_domains = [
        ("antigravity.google", ("antigravity.google",)),
        ("discord.com", ("discord.com",)),
        ("mermaid.js.org", ("mermaid.js.org",)),
        ("git-scm.com/github.com", ("git-scm.com", "github.com")),
        ("docs.docker.com/containers.dev", ("docs.docker.com", "containers.dev")),
        ("redis.io", ("redis.io",)),
        ("playwright.dev", ("playwright.dev",)),
    ]
    missing_domains = [
        label for label, opts in required_bib_domains if not any(dom in d05.lower() for dom in opts)
    ]
    if missing_domains:
        results.append(
            CheckResult(
                3,
                "T3-CITE-05",
                "FAIL",
                "docs/05-research-bibliography.md",
                None,
                f"Consolidated bibliography missing authoritative domain(s): {', '.join(missing_domains)}.",
            )
        )
    else:
        results.append(
            CheckResult(
                3,
                "T3-CITE-05",
                "PASS",
                "docs/05-research-bibliography.md",
                None,
                "Consolidated bibliography covers all major authoritative domains.",
            )
        )

    return results


# ---------------------------------------------------------------------------
# Tier 4: 3-Area Mermaid Coverage, --diagrams-json, Rubric Parity
# ---------------------------------------------------------------------------


def check_tier4(
    root: Path,
    docs: dict[str, ParsedDocument],
    rubric_path: Path | None,
    diagrams_json_path: Path | None,
) -> list[CheckResult]:
    results: list[CheckResult] = []

    all_blocks = [b for d in docs.values() for b in d.mermaid_blocks]
    required_diag_docs = (
        "TECHNICAL_PLAN.md",
        "docs/01-workflows-and-swarm.md",
        "docs/02-containers-and-tdd.md",
        "docs/03-antigravity-multimodel.md",
        "docs/04-discord-control-plane.md",
    )
    missing_diag_docs = [p for p in required_diag_docs if not (docs.get(p) and len(docs[p].mermaid_blocks) >= 1)]
    found_types = {b["diagram_type"] for b in all_blocks}
    has_families = (
        "flowchart" in found_types
        and "sequenceDiagram" in found_types
        and "stateDiagram-v2" in found_types
        and "gitGraph" in found_types
        and "architecture-beta" in found_types
        and "C4Context" in found_types
    )
    if len(all_blocks) < 6 or missing_diag_docs or not has_families:
        results.append(
            CheckResult(
                4,
                "T4-DIAG-01",
                "FAIL",
                None,
                None,
                f"Diagram corpus coverage incomplete: total={len(all_blocks)} (need >=6), docs missing diagrams={missing_diag_docs}, types={sorted(found_types)}.",
            )
        )
    else:
        results.append(
            CheckResult(
                4,
                "T4-DIAG-01",
                "PASS",
                None,
                None,
                f"Diagram corpus meets coverage ({len(all_blocks)} blocks across all core docs and all 6 IC-5 types).",
            )
        )

    # Area 1: Core Development Workflows (checked in workflow/container docs)
    area1_blocks = [
        b
        for p in ("docs/01-workflows-and-swarm.md", "docs/02-containers-and-tdd.md")
        if p in docs
        for b in docs[p].mermaid_blocks
    ]
    area1_ok = any(
        re.search(r"worktree|spec|container|tdd|pytest|mutmut|rebase|merge\s*queue|stack", b["body"], re.I)
        for b in area1_blocks
    )
    results.append(
        CheckResult(
            4,
            "T4-DIAG-02",
            "PASS" if area1_ok else "FAIL",
            "docs/01-workflows-and-swarm.md",
            None,
            "Area 1 (Core Development Workflows) execution diagram present."
            if area1_ok
            else "Missing Mermaid diagram illustrating Area 1 (Core Development Workflows) coverage.",
        )
    )

    # Area 2: Antigravity Multi-Model Orchestration (must illustrate Antigravity/agy + model routing in docs/03)
    area2_blocks = [
        b
        for p in ("docs/03-antigravity-multimodel.md",)
        if p in docs
        for b in docs[p].mermaid_blocks
    ]
    area2_ok = any(
        re.search(r"antigravity|\bagy\b", b["body"], re.I)
        and re.search(r"orchestrator|gemini|claude|litellm|bifrost|openrouter|headroom|sidecar|providers", b["body"], re.I)
        for b in area2_blocks
    )
    results.append(
        CheckResult(
            4,
            "T4-DIAG-03",
            "PASS" if area2_ok else "FAIL",
            "docs/03-antigravity-multimodel.md",
            None,
            "Area 2 (Antigravity Multi-Model Orchestration) diagram present."
            if area2_ok
            else "Missing Mermaid diagram in docs/03 illustrating Area 2 (Antigravity/agy + multi-model routing) coverage.",
        )
    )

    # Area 3: Discord Communication (checked in docs/04)
    area3_blocks = [
        b
        for p in ("docs/04-discord-control-plane.md",)
        if p in docs
        for b in docs[p].mermaid_blocks
    ]
    area3_ok = any(
        re.search(r"discord|gateway|ack|guild_forum|thread|screenshot|attachment|multipart|outbound|inbound", b["body"], re.I)
        for b in area3_blocks
    )
    results.append(
        CheckResult(
            4,
            "T4-DIAG-04",
            "PASS" if area3_ok else "FAIL",
            "docs/04-discord-control-plane.md",
            None,
            "Area 3 (Discord Communication) diagram present."
            if area3_ok
            else "Missing Mermaid diagram in docs/04 illustrating Area 3 (Discord Communication) coverage.",
        )
    )

    # T4-DIAG-05: Real Mermaid v12 integration via --diagrams-json
    if diagrams_json_path is None:
        results.append(
            CheckResult(
                4,
                "T4-DIAG-05",
                "SKIP",
                None,
                None,
                "Skipped --diagrams-json reconciliation (pass --diagrams-json from validate_diagrams.mjs to verify).",
            )
        )
    else:
        try:
            ddata = json.loads(diagrams_json_path.read_text(encoding="utf-8"))
            js_total = int(ddata.get("total_blocks", -1))
            js_failed = int(ddata.get("failed_count", -1))
            js_passed = bool(ddata.get("passed", False))
            js_blocks = ddata.get("blocks")
            root_resolved = root.resolve()

            def norm_js_file(raw_f: str) -> str:
                p = Path(raw_f)
                try:
                    return p.relative_to(root).as_posix()
                except ValueError:
                    try:
                        return p.resolve().relative_to(root_resolved).as_posix()
                    except ValueError:
                        return p.as_posix()

            blocks_valid = isinstance(js_blocks, list) and len(js_blocks) == len(all_blocks)
            all_blocks_ok = blocks_valid and all(isinstance(b, dict) and bool(b.get("ok")) for b in js_blocks)
            py_keys = sorted((b["file"], int(b["start_line"])) for b in all_blocks)
            js_keys = (
                sorted((norm_js_file(str(b.get("file", ""))), int(b.get("startLine", -1))) for b in js_blocks)
                if blocks_valid
                else []
            )
            keys_match = blocks_valid and js_keys == py_keys

            if js_passed and js_failed == 0 and js_total == len(all_blocks) and all_blocks_ok and keys_match:
                results.append(
                    CheckResult(
                        4,
                        "T4-DIAG-05",
                        "PASS",
                        None,
                        None,
                        f"Reconciled real Mermaid v12 validation: {js_total}/{js_total} blocks passed with 0 errors and full (file, startLine) parity.",
                    )
                )
            else:
                results.append(
                    CheckResult(
                        4,
                        "T4-DIAG-05",
                        "FAIL",
                        None,
                        None,
                        f"Mermaid v12 reconciliation mismatch/failure: passed={js_passed}, failed_count={js_failed}, js_total={js_total}, js_blocks_len={len(js_blocks) if isinstance(js_blocks, list) else None}, py_total={len(all_blocks)}, all_blocks_ok={all_blocks_ok}, keys_match={keys_match}.",
                    )
                )
        except Exception as exc:
            results.append(
                CheckResult(4, "T4-DIAG-05", "FAIL", str(diagrams_json_path), None, f"Failed reading --diagrams-json: {exc}")
            )

    # T4-RUBRIC-01: docs/rubric-self-check.md completeness (Score == 2 & PASS on all 52 rows)
    rubric_self_doc = docs.get("docs/rubric-self-check.md")
    all_expected_ids = ALL_FEATURE_IDS + ALL_IC_IDS
    all_expected_set = set(all_expected_ids)

    def extract_table_row_ids(lines: list[str]) -> dict[str, list[tuple[int, list[str], str]]]:
        found: dict[str, list[tuple[int, list[str], str]]] = {}
        in_f = False
        f_ch = ""
        f_ln = 0
        for idx, line in enumerate(lines):
            if in_f:
                if re.match(rf"^ {{0,3}}{re.escape(f_ch)}{{{f_ln},}}[ \t]*$", line):
                    in_f = False
                continue
            om = re.match(r"^ {0,3}(`{3,}|~{3,})(.*)$", line)
            if om and not (om.group(1)[0] == "`" and "`" in om.group(2)):
                in_f = True
                f_ch = om.group(1)[0]
                f_ln = len(om.group(1))
                continue
            if not line.lstrip().startswith("|"):
                continue
            segs = [seg.strip() for seg in line.strip().strip("|").split("|")]
            if not segs:
                continue
            first_id = re.sub(r"[`*_]", "", segs[0]).strip()
            if first_id in all_expected_set:
                found.setdefault(first_id, []).append((idx + 1, segs, line))
        return found

    def extract_score_table_rows(lines: list[str]) -> list[tuple[int, list[str]]]:
        """Extract data rows from all Score + Result/Status tables (including §1 summary gate tables)."""
        rows: list[tuple[int, list[str]]] = []
        in_f = False
        f_ch = ""
        f_ln = 0
        in_score_table = False
        awaiting_sep = False
        table_sep_line_rx = re.compile(r"^\s*\|(?:\s*:?-{2,}:?\s*\|)+\s*$")
        for idx, line in enumerate(lines):
            if in_f:
                if re.match(rf"^ {{0,3}}{re.escape(f_ch)}{{{f_ln},}}[ \t]*$", line):
                    in_f = False
                continue
            om = re.match(r"^ {0,3}(`{3,}|~{3,})(.*)$", line)
            if om and not (om.group(1)[0] == "`" and "`" in om.group(2)):
                in_f = True
                f_ch = om.group(1)[0]
                f_ln = len(om.group(1))
                in_score_table = False
                awaiting_sep = False
                continue
            if not line.lstrip().startswith("|"):
                in_score_table = False
                awaiting_sep = False
                continue
            if table_sep_line_rx.match(line):
                awaiting_sep = False
                continue
            segs = [seg.strip() for seg in line.strip().strip("|").split("|")]
            norm_hdrs = [re.sub(r"[`*_]", "", s).strip().lower() for s in segs]
            if not in_score_table:
                if "score" in norm_hdrs and ("result" in norm_hdrs or "status" in norm_hdrs):
                    in_score_table = True
                    awaiting_sep = True
                continue
            if awaiting_sep:
                # Header without separator line; treat next non-sep lines cautiously or reset
                awaiting_sep = False
            rows.append((idx + 1, segs))
        return rows

    if not rubric_self_doc:
        results.append(
            CheckResult(4, "T4-RUBRIC-01", "FAIL", "docs/rubric-self-check.md", None, "Missing docs/rubric-self-check.md.")
        )
    else:
        rows_by_id = extract_table_row_ids(rubric_self_doc.lines)
        missing_rows = [fid for fid in all_expected_ids if fid not in rows_by_id]
        prohibition_rx = re.compile(
            r"(?i)\b(?:zero|no|none|forbidden|prohibit\w*|reject\w*|absent|without|avoid|never|banned|disallowed|0\s+hits)\b"
        )
        status_fail_rx = re.compile(r"\b(?:FAIL|MISSING|INCOMPLETE|PARTIAL|SKIP)\b")
        tbd_todo_rx = re.compile(r"\b(?:TBD|TODO)\b")
        colon_tbd_rx = re.compile(r"(?i)\b(?:todo|tbd)\s*:")
        bad_rows: list[int] = []

        all_checked_rows: dict[int, list[str]] = {}
        for entries in rows_by_id.values():
            for lnum, segs, _ in entries:
                all_checked_rows[lnum] = segs
        for lnum, segs in extract_score_table_rows(rubric_self_doc.lines):
            all_checked_rows.setdefault(lnum, segs)

        for lnum, segs in sorted(all_checked_rows.items()):
            norm_segs = [re.sub(r"[`*_]", "", s).strip() for s in segs]
            has_score2_pass = any(norm_segs[k] == "2" and norm_segs[k + 1] == "PASS" for k in range(len(norm_segs) - 1))
            has_bad_cell = any(s in {"0", "1", "PARTIAL", "FAIL", "MISSING", "INCOMPLETE", "SKIP"} for s in norm_segs)
            row_bad = (not has_score2_pass) or has_bad_cell
            if not row_bad:
                for seg in segs:
                    bt_spans, all_spans = inline_code_and_quote_spans(seg)
                    outside_bt = mask_spans(seg, bt_spans)
                    outside_all = mask_spans(seg, all_spans)
                    if status_fail_rx.search(outside_bt) or colon_tbd_rx.search(seg):
                        row_bad = True
                        break
                    for tm in tbd_todo_rx.finditer(seg):
                        quoted = any(s <= tm.start() and tm.end() <= e for s, e in all_spans)
                        exempt = (
                            not re.search(r"(?i)\bstatus\s*:", outside_bt)
                            and (
                                (quoted and bool(prohibition_rx.search(outside_all)))
                                or (not quoted and bool(prohibition_rx.search(outside_all)))
                            )
                        )
                        if not exempt:
                            row_bad = True
                            break
                    if row_bad:
                        break
            if row_bad:
                bad_rows.append(lnum)
        bad_rows = sorted(set(bad_rows))
        if missing_rows or bad_rows:
            results.append(
                CheckResult(
                    4,
                    "T4-RUBRIC-01",
                    "FAIL",
                    "docs/rubric-self-check.md",
                    bad_rows[0] if bad_rows else None,
                    f"Rubric self-check incomplete or below Score=2/PASS: missing_rows={missing_rows}, failing_rows={bad_rows}.",
                )
            )
        else:
            results.append(
                CheckResult(
                    4,
                    "T4-RUBRIC-01",
                    "PASS",
                    "docs/rubric-self-check.md",
                    None,
                    "docs/rubric-self-check.md covers all 47 features and IC-1..IC-5 at Score=2 and PASS.",
                )
            )

    # T4-RUBRIC-02: 1:1 ID Parity between tests/rubric.md and docs/rubric-self-check.md
    if rubric_path and rubric_path.is_file() and rubric_self_doc:
        rub_lines = rubric_path.read_text(encoding="utf-8").splitlines()
        rub_rows = extract_table_row_ids(rub_lines)
        self_rows = extract_table_row_ids(rubric_self_doc.lines)
        missing_in_rubric = [fid for fid in all_expected_ids if fid not in rub_rows]
        missing_in_self = [fid for fid in all_expected_ids if fid not in self_rows]
        if missing_in_rubric or missing_in_self or set(rub_rows.keys()) != set(self_rows.keys()):
            results.append(
                CheckResult(
                    4,
                    "T4-RUBRIC-02",
                    "FAIL",
                    str(rubric_path),
                    None,
                    f"Rubric 1:1 parity mismatch: missing_in_rubric={missing_in_rubric}, missing_in_self_check={missing_in_self}.",
                )
            )
        else:
            results.append(
                CheckResult(
                    4,
                    "T4-RUBRIC-02",
                    "PASS",
                    str(rubric_path),
                    None,
                    "100% 1:1 table ID parity between tests/rubric.md and docs/rubric-self-check.md (47 features + 5 ICs).",
                )
            )
    else:
        results.append(
            CheckResult(
                4,
                "T4-RUBRIC-02",
                "SKIP",
                None,
                None,
                "Skipped rubric parity check (rubric file or docs/rubric-self-check.md unavailable).",
            )
        )

    return results


def parse_tiers(tier_arg: str) -> list[int]:
    if tier_arg.strip().lower() == "all":
        return [1, 2, 3, 4]
    tiers: list[int] = []
    for part in tier_arg.split(","):
        p = part.strip()
        if p not in {"1", "2", "3", "4"}:
            raise ValueError(f"Invalid tier '{p}'. Expected 1, 2, 3, 4, or all.")
        val = int(p)
        if val not in tiers:
            tiers.append(val)
    return sorted(tiers)


def main() -> int:
    default_root = Path(__file__).resolve().parent.parent
    default_rubric = Path(__file__).resolve().parent / "rubric.md"

    parser = argparse.ArgumentParser(
        description="Validate Dev AI System Technical Plan completeness, boundaries, IC contracts, citations, and rubric coverage."
    )
    parser.add_argument("--root", type=Path, default=default_root, help="Target deliverable or fixture root directory")
    parser.add_argument("--tier", default="all", help="Tier(s) to run: 1, 2, 3, 4, comma-separated, or 'all'")
    parser.add_argument("--json", action="store_true", help="Emit structured JSON report")
    parser.add_argument(
        "--rubric",
        type=Path,
        default=default_rubric if default_rubric.is_file() else None,
        help="Path to tests/rubric.md for Tier 4 parity verification",
    )
    parser.add_argument(
        "--diagrams-json",
        type=Path,
        default=None,
        help="Optional JSON report produced by validate_diagrams.mjs for Tier 4 reconciliation",
    )

    args = parser.parse_args()

    try:
        tiers_run = parse_tiers(args.tier)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    root: Path = args.root
    if not root.is_dir():
        print(f"ERROR: Root directory does not exist or is not readable: {root}", file=sys.stderr)
        return 2

    docs: dict[str, ParsedDocument] = {}
    for rel in EXPECTED_FILES:
        abs_p = root / rel
        if abs_p.is_file():
            try:
                docs[rel] = parse_markdown_file(rel, abs_p)
            except OSError as exc:
                print(f"ERROR: Failed reading {abs_p}: {exc}", file=sys.stderr)
                return 2

    all_results: list[CheckResult] = []
    if 1 in tiers_run:
        all_results.extend(check_tier1(root, docs))
    if 2 in tiers_run:
        all_results.extend(check_tier2(docs))
    if 3 in tiers_run:
        all_results.extend(check_tier3(root, docs))
    if 4 in tiers_run:
        all_results.extend(check_tier4(root, docs, args.rubric, args.diagrams_json))

    pass_count = sum(1 for r in all_results if r.status == "PASS")
    fail_count = sum(1 for r in all_results if r.status == "FAIL")
    skip_count = sum(1 for r in all_results if r.status == "SKIP")
    passed = fail_count == 0

    payload = {
        "root": str(root.resolve()),
        "tiers_run": tiers_run,
        "passed": passed,
        "summary": {
            "total": len(all_results),
            "passed": pass_count,
            "failed": fail_count,
            "skipped": skip_count,
        },
        "results": [r.to_dict() for r in all_results],
    }

    if args.json:
        print(json.dumps(payload, indent=2))
    else:
        print(
            f"Completeness & Citations Validation ({root}): tiers={tiers_run}, total={len(all_results)}, passed={pass_count}, failed={fail_count}, skipped={skip_count}"
        )
        for t in tiers_run:
            t_res = [r for r in all_results if r.tier == t]
            t_fail = [r for r in t_res if r.status == "FAIL"]
            t_skip = [r for r in t_res if r.status == "SKIP"]
            t_pass = [r for r in t_res if r.status == "PASS"]
            print(f"  Tier {t}: {len(t_pass)} PASS, {len(t_fail)} FAIL, {len(t_skip)} SKIP")
            for r in t_fail:
                loc = f"{r.file}:{r.line}" if r.file and r.line else (r.file or "global")
                print(f"    [FAIL] {r.rule_id} ({loc}): {r.message}", file=sys.stderr)
            for r in t_skip:
                print(f"    [SKIP] {r.rule_id}: {r.message}")

    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
