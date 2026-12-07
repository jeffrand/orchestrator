"""Path 2 Experiment Engine: Dynamic Track Planner, Container Verification & Blind Verifier."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import random
import re
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from orchestrator.container import ContainerRunner
from orchestrator.mention_router import build_agy_command, resolve_agy_bin
from orchestrator.worktree import WorktreeHandle, WorktreeManager

logger = logging.getLogger(__name__)

_IMAGE_SUFFIXES = (".png", ".webp", ".jpg", ".jpeg")


@dataclass(frozen=True)
class TrackSpec:
    track: str
    runner: str
    hypothesis: str
    app_port: int


@dataclass(frozen=True)
class TrackOutcome:
    track: str
    runner: str
    exit_code: int
    tests_passed: bool
    test_returncode: int | None
    duration_sec: float
    diff_lines: int
    diff_stat: str
    output_text: str
    artifacts: list[str] = field(default_factory=list)
    sandboxed: bool = False
    conversation_id: str = ""
    unified_diff: str = ""
    test_output: str = ""
    ux_audit: dict[str, Any] | None = None
    preview_screenshot: str | None = None


def _should_experiment(prompt: str, explicit_mode: str) -> bool:
    mode = (explicit_mode or "auto").strip().lower()
    if mode == "experiment":
        return True
    if mode == "single":
        return False
    lowered = prompt.lower()
    return any(
        kw in lowered
        for kw in ("experiment", "competing", "a/b", "compare approaches", "two options")
    )


def _safe_read_text(path: Path, limit: int = 16384) -> str:
    try:
        if path.is_file():
            return path.read_text(encoding="utf-8", errors="ignore")[:limit]
    except OSError:
        return ""
    return ""


def _detect_repo_profile(repo_root: Path) -> dict[str, Any]:
    """Inspect repo files to determine tech stack, frameworks, and test runner hints."""
    node_ui_frameworks: list[str] = []
    node_api_frameworks: list[str] = []
    py_web_frameworks: list[str] = []
    has_package_json = False
    has_python = False
    has_static_html = False
    test_hint = "automated tests"

    pkg_path = repo_root / "package.json"
    if pkg_path.is_file():
        has_package_json = True
        try:
            pkg = json.loads(_safe_read_text(pkg_path, limit=32768) or "{}")
        except json.JSONDecodeError:
            pkg = {}
        if isinstance(pkg, dict):
            deps: dict[str, Any] = {}
            for key in ("dependencies", "devDependencies"):
                val = pkg.get(key)
                if isinstance(val, dict):
                    deps.update(val)
            dep_names = {str(k).lower() for k in deps}
            if "nuxt" in dep_names or "nuxt3" in dep_names:
                node_ui_frameworks.append("Nuxt")
            if "next" in dep_names:
                node_ui_frameworks.append("Next.js")
            if "react" in dep_names or "react-dom" in dep_names:
                node_ui_frameworks.append("React")
            if "vue" in dep_names and "Nuxt" not in node_ui_frameworks:
                node_ui_frameworks.append("Vue")
            if "svelte" in dep_names:
                node_ui_frameworks.append("Svelte")
            if "vite" in dep_names and not node_ui_frameworks:
                node_ui_frameworks.append("Vite")
            if "express" in dep_names:
                node_api_frameworks.append("Express")
            if "fastify" in dep_names:
                node_api_frameworks.append("Fastify")
            if "hono" in dep_names:
                node_api_frameworks.append("Hono")
            if "vitest" in dep_names:
                test_hint = "vitest"
            elif "jest" in dep_names:
                test_hint = "jest"
            elif "playwright" in dep_names:
                test_hint = "playwright"

    py_text = "\n".join(
        [
            _safe_read_text(repo_root / "pyproject.toml"),
            _safe_read_text(repo_root / "requirements.txt"),
            _safe_read_text(repo_root / "setup.py"),
        ]
    ).lower()
    if (
        (repo_root / "pyproject.toml").is_file()
        or (repo_root / "requirements.txt").is_file()
        or (repo_root / "setup.py").is_file()
        or (repo_root / "manage.py").is_file()
        or any(repo_root.glob("*.py"))
        or ((repo_root / "src").is_dir() and any((repo_root / "src").rglob("*.py")))
    ):
        has_python = True
        if "fastapi" in py_text:
            py_web_frameworks.append("FastAPI")
        if "django" in py_text or (repo_root / "manage.py").is_file():
            py_web_frameworks.append("Django")
        if "flask" in py_text:
            py_web_frameworks.append("Flask")
        if "starlette" in py_text and "FastAPI" not in py_web_frameworks:
            py_web_frameworks.append("Starlette")
        if "aiohttp" in py_text:
            py_web_frameworks.append("aiohttp")
        if "pytest" in py_text or (repo_root / "tests").is_dir() or (repo_root / "tests_runtime").is_dir():
            test_hint = "pytest"
        elif test_hint == "automated tests":
            test_hint = "unittest/pytest"

    for candidate_html in (
        repo_root / "index.html",
        repo_root / "public" / "index.html",
        repo_root / "static" / "index.html",
    ):
        if candidate_html.is_file():
            has_static_html = True
            break
    if not has_static_html and any(repo_root.glob("*.html")):
        has_static_html = True

    if node_ui_frameworks:
        primary_kind = "node_ui"
        stack_label = "Node/" + "/".join(node_ui_frameworks[:2])
        if py_web_frameworks:
            stack_label = f"{stack_label} + Python/{py_web_frameworks[0]}"
        if test_hint == "automated tests":
            test_hint = "UI and component checks"
    elif py_web_frameworks:
        primary_kind = "python_web"
        stack_label = "Python/" + "/".join(py_web_frameworks[:2])
    elif node_api_frameworks:
        primary_kind = "node_api"
        stack_label = "Node/" + "/".join(node_api_frameworks[:2])
    elif has_static_html and not has_python:
        primary_kind = "static_ui"
        stack_label = "Static HTML/CSS/JS UI"
        if test_hint == "automated tests":
            test_hint = "browser and DOM checks"
    elif has_package_json:
        primary_kind = "node_ui" if has_static_html else "node_api"
        stack_label = "Node/JS"
    elif has_python:
        primary_kind = "python_stdlib"
        stack_label = "Python stdlib"
    elif (repo_root / "go.mod").is_file():
        primary_kind = "generic"
        stack_label = "Go"
        test_hint = "go test"
    elif (repo_root / "Cargo.toml").is_file():
        primary_kind = "generic"
        stack_label = "Rust"
        test_hint = "cargo test"
    else:
        primary_kind = "generic"
        stack_label = "repository codebase"

    return {
        "stack_label": stack_label,
        "primary_kind": primary_kind,
        "frameworks": node_ui_frameworks + py_web_frameworks + node_api_frameworks,
        "test_hint": test_hint,
    }


def _detect_task_domain(prompt: str, primary_kind: str) -> str:
    lowered = (prompt or "").lower()
    ui_hits = sum(
        1
        for kw in (
            "ui",
            "frontend",
            "page",
            "layout",
            "css",
            "html",
            "dashboard",
            "button",
            "form",
            "modal",
            "card",
            "responsive",
            "mobile",
            "theme",
            "design",
            "component",
            "sidebar",
            "nav",
            "hero",
            "visual",
            "landing",
        )
        if kw in lowered
    )
    api_hits = sum(
        1
        for kw in (
            "api",
            "endpoint",
            "route",
            "handler",
            "schema",
            "database",
            "db",
            "sql",
            "auth",
            "token",
            "rate limit",
            "webhook",
            "cache",
            "redis",
            "queue",
            "worker",
            "migration",
            "server",
            "middleware",
        )
        if kw in lowered
    )
    rel_hits = sum(
        1
        for kw in ("fix", "bug", "error", "500", "crash", "timeout", "retry", "race", "flaky", "perf", "latency")
        if kw in lowered
    )
    if ui_hits > api_hits and ui_hits >= rel_hits and ui_hits > 0:
        return "ui"
    if api_hits > ui_hits and api_hits >= rel_hits and api_hits > 0:
        return "api"
    if rel_hits > 0 and rel_hits >= max(ui_hits, api_hits):
        return "reliability"
    if primary_kind in ("node_ui", "static_ui"):
        return "ui"
    if primary_kind in ("python_web", "node_api"):
        return "api"
    return "general"


def _summarize_task_focus(prompt: str, max_len: int = 90) -> str:
    cleaned = re.sub(r"\s+", " ", (prompt or "").strip())
    if not cleaned:
        return "the requested change"
    if len(cleaned) <= max_len:
        return cleaned
    return cleaned[: max_len - 1].rstrip() + "…"


def _format_learnings_clause(learnings: list[str] | None) -> str:
    if not learnings:
        return ""
    items: list[str] = []
    for entry in learnings:
        if isinstance(entry, dict):
            text = str(entry.get("rule") or entry.get("rule_learned") or "").strip()
        else:
            text = str(entry or "").strip()
        text = re.sub(r"\s+", " ", text)
        if text:
            items.append(text[:120])
        if len(items) >= 2:
            break
    if not items:
        return ""
    return " Apply repo learnings: " + "; ".join(items) + "."


def plan_task_tracks(
    prompt: str,
    explicit_mode: str = "auto",
    claude_bin: str | None = None,
    agy_bin: str | None = None,
    explicit_runner: str = "auto",
    repo_root: Path | None = None,
    learnings: list[str] | None = None,
) -> list[TrackSpec]:
    """Plan either a single execution track or 2 competing hypothesis tracks."""
    req_runner = (explicit_runner or "auto").strip().lower()
    if req_runner == "agy" and agy_bin:
        default_runner = "agy"
    elif req_runner == "claude" and claude_bin:
        default_runner = "claude"
    else:
        default_runner = "claude" if claude_bin and not agy_bin else ("agy" if agy_bin else "none")

    learnings_clause = _format_learnings_clause(learnings)
    profile = _detect_repo_profile(Path(repo_root)) if repo_root is not None else None

    if not _should_experiment(prompt, explicit_mode):
        if profile is None:
            single_hyp = (
                "Direct single-track implementation matching request specification."
                + learnings_clause
            )
        else:
            focus = _summarize_task_focus(prompt)
            single_hyp = (
                f"Direct single-track {profile['stack_label']} implementation matching request "
                f'specification for "{focus}" verified with {profile["test_hint"]}.{learnings_clause}'
            )
        return [
            TrackSpec(
                track="track-main",
                runner=default_runner,
                hypothesis=single_hyp,
                app_port=WorktreeManager.allocate_free_port(),
            )
        ]

    if req_runner == "agy" and agy_bin:
        runner_a = "agy"
        runner_b = "agy"
    elif req_runner == "claude" and claude_bin:
        runner_a = "claude"
        runner_b = "claude"
    else:
        runner_a = "claude" if claude_bin else default_runner
        runner_b = "agy" if agy_bin else default_runner

    if profile is None:
        hyp_a = (
            "Track A: Minimal, modular change set prioritizing simplicity and fast test greenness."
            + learnings_clause
        )
        hyp_b = (
            "Track B: Defensive, extensible design prioritizing edge-case coverage and UX polish."
            + learnings_clause
        )
    else:
        stack = profile["stack_label"]
        primary_kind = profile["primary_kind"]
        test_hint = profile["test_hint"]
        domain = _detect_task_domain(prompt, primary_kind)
        focus = _summarize_task_focus(prompt)

        if primary_kind in ("node_ui", "static_ui") or domain == "ui":
            hyp_a = (
                f"Track A ({stack} — Lean UI): Keep component and DOM surface minimal with zero extra "
                f'dependencies and fast layout stability for "{focus}", verified via {test_hint}.'
                f"{learnings_clause}"
            )
            hyp_b = (
                f"Track B ({stack} — UX & Polish): Prioritize responsive mobile+desktop ergonomics, "
                f'semantic accessibility, resilient empty/error states, and cohesive visual polish for "{focus}", '
                f"verified via {test_hint}.{learnings_clause}"
            )
        elif primary_kind in ("python_web", "node_api") or domain == "api":
            hyp_a = (
                f"Track A ({stack} — Minimal API Surface): Implement a lean, idiomatic {stack} handler/schema "
                f'change with minimal diff footprint and targeted {test_hint} assertions for "{focus}".'
                f"{learnings_clause}"
            )
            hyp_b = (
                f"Track B ({stack} — Defensive Service Design): Isolate domain logic from transport layer in "
                f'{stack} with explicit error contracts, boundary validation, and edge-case {test_hint} coverage '
                f'for "{focus}".{learnings_clause}'
            )
        elif primary_kind == "python_stdlib" or domain == "reliability":
            hyp_a = (
                f"Track A ({stack} — Focused Patch): Deliver a minimal, stdlib-first patch in {stack} "
                f'minimizing diff complexity with fast {test_hint} regression checks for "{focus}".'
                f"{learnings_clause}"
            )
            hyp_b = (
                f"Track B ({stack} — Hardened Modularity): Extract pure, defensive helpers in {stack} with "
                f'strict input validation and comprehensive edge-case {test_hint} coverage for "{focus}".'
                f"{learnings_clause}"
            )
        else:
            hyp_a = (
                f"Track A ({stack} — Minimal Change): Keep edits tightly scoped in {stack} prioritizing "
                f'simplicity and fast {test_hint} greenness for "{focus}".{learnings_clause}'
            )
            hyp_b = (
                f"Track B ({stack} — Defensive & Extensible): Favor clean abstractions, defensive edge-case "
                f'handling, and UX polish in {stack} with thorough {test_hint} checks for "{focus}".'
                f"{learnings_clause}"
            )

    return [
        TrackSpec(
            track="track-a",
            runner=runner_a,
            hypothesis=hyp_a,
            app_port=WorktreeManager.allocate_free_port(),
        ),
        TrackSpec(
            track="track-b",
            runner=runner_b,
            hypothesis=hyp_b,
            app_port=WorktreeManager.allocate_free_port(),
        ),
    ]


def _docker_daemon_ready() -> bool:
    if not shutil.which("docker"):
        return False
    proc = subprocess.run(["docker", "info"], capture_output=True, text=True, timeout=5, check=False)
    return proc.returncode == 0


async def run_container_verification(
    containers: ContainerRunner,
    handle: WorktreeHandle,
    repo_root: Path,
) -> tuple[int | None, str, bool]:
    """Verify tests inside hardened --network=none Docker container when available, else secret-scrubbed host."""
    import sys

    tests_dir = handle.path / "tests"
    has_py_files = tests_dir.is_dir() and (any(tests_dir.rglob("test_*.py")) or any(tests_dir.rglob("*_test.py")))
    has_python_tests = (handle.path / "pyproject.toml").exists() or has_py_files

    if not has_python_tests:
        pkg_json = handle.path / "package.json"
        if pkg_json.is_file():
            try:
                pkg = json.loads(pkg_json.read_text(encoding="utf-8"))
                test_script = str((pkg.get("scripts") or {}).get("test") or "").strip()
            except (OSError, json.JSONDecodeError):
                test_script = ""
            npm_bin = shutil.which("npm")
            if npm_bin and test_script and "no test specified" not in test_script.lower():
                scrubbed_env = {k: v for k, v in os.environ.items() if k not in containers.config.secret_env_keys}
                scrubbed_env["APP_PORT"] = str(8000 + handle.port_slot)
                prefix = (
                    ["/usr/bin/arch", "-arm64"]
                    if sys.platform == "darwin" and Path("/usr/bin/arch").exists()
                    else []
                )
                proc = await asyncio.to_thread(
                    subprocess.run,
                    [*prefix, npm_bin, "test"],
                    cwd=str(handle.path),
                    env=scrubbed_env,
                    capture_output=True,
                    text=True,
                    timeout=180,
                    check=False,
                )
                return proc.returncode, (proc.stdout + "\n" + proc.stderr).strip(), False
        return None, "", False

    if await asyncio.to_thread(_docker_daemon_ready):
        res = await asyncio.to_thread(
            containers.run,
            handle=handle,
            command=["pytest", "-q"],
            network="none",
            timeout_seconds=180,
        )
        return res.exit_code, (res.stdout + "\n" + res.stderr).strip(), True

    venv_pytest = repo_root / ".venv" / "bin" / "pytest"
    orch_pytest = Path(sys.executable).with_name("pytest")
    pytest_bin = (
        str(venv_pytest)
        if venv_pytest.exists()
        else (str(orch_pytest) if orch_pytest.exists() else shutil.which("pytest"))
    )
    if not pytest_bin:
        return None, "", False

    scrubbed_env = {k: v for k, v in os.environ.items() if k not in containers.config.secret_env_keys}
    scrubbed_env["APP_PORT"] = str(8000 + handle.port_slot)
    proc = await asyncio.to_thread(
        subprocess.run,
        [pytest_bin, "-q"],
        cwd=str(handle.path),
        env=scrubbed_env,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )
    return proc.returncode, (proc.stdout + "\n" + proc.stderr).strip(), False


def _clamp_score(value: float, lo: float = 0.0, hi: float = 10.0) -> float:
    return round(max(lo, min(hi, float(value))), 1)


def _normalize_ten_scale(raw: Any) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    if val > 10.0 and val <= 100.0:
        val = val / 10.0
    return _clamp_score(val)


def _resolve_screenshot(out: TrackOutcome) -> str | None:
    if out.preview_screenshot:
        return str(out.preview_screenshot)
    if isinstance(out.ux_audit, dict):
        for key in ("desktop_screenshot", "mobile_screenshot", "screenshot"):
            val = out.ux_audit.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    for artifact in out.artifacts:
        if isinstance(artifact, str) and artifact.lower().endswith(_IMAGE_SUFFIXES):
            return artifact
    return None


def _resolve_screenshot_for_prompt(
    out: TrackOutcome,
    repo_root: Path | None = None,
) -> str | None:
    shot = _resolve_screenshot(out)
    if not shot:
        return None
    shot_path = Path(shot).expanduser()
    if shot_path.is_absolute():
        return str(shot_path)
    if repo_root is not None:
        return str((Path(repo_root).expanduser().resolve() / shot_path).resolve())
    return str(shot_path.resolve())


def _extract_ux_metrics(out: TrackOutcome) -> tuple[float | None, bool | None, list[str]]:
    """Extract normalized (ux_score_0_to_10, ux_passed, defects) from out.ux_audit."""
    audit = out.ux_audit
    if not isinstance(audit, dict) or not audit:
        return None, None, []

    score = _normalize_ten_scale(audit.get("overall_score"))
    if score is None:
        parts = [
            _normalize_ten_scale(audit.get(k))
            for k in ("visual_polish", "layout_contrast", "spec_match", "ux_polish", "score")
        ]
        valid = [p for p in parts if p is not None]
        if valid:
            score = round(sum(valid) / len(valid), 1)

    passed_raw = audit.get("passed")
    ux_passed: bool | None = passed_raw if isinstance(passed_raw, bool) else (score >= 6.0 if score is not None else None)

    defects = [str(d).strip() for d in (audit.get("defects") or []) if str(d).strip()]
    return score, ux_passed, defects


def _compute_empirical_scores(out: TrackOutcome) -> tuple[float, float, float]:
    """Compute empirical (correctness, ux_polish, simplicity) on 0-10 scales."""
    ux_score, ux_passed, defects = _extract_ux_metrics(out)
    has_shot = _resolve_screenshot(out) is not None

    # Correctness (0-10)
    if out.diff_lines <= 0:
        correctness = 0.0
    elif out.tests_passed and out.exit_code == 0:
        correctness = 9.0 if out.test_returncode == 0 else 8.2
        if isinstance(out.ux_audit, dict):
            spec_match = _normalize_ten_scale(out.ux_audit.get("spec_match"))
            if spec_match is not None:
                correctness = (correctness * 0.7) + (spec_match * 0.3)
        if ux_passed is False:
            correctness -= min(2.5, 1.0 + 0.5 * len(defects))
    elif out.tests_passed:
        correctness = 4.0
    else:
        correctness = 2.0 if out.exit_code == 0 else 1.0
    correctness = _clamp_score(correctness)

    # UX Polish (0-10)
    if ux_score is not None:
        ux_polish = ux_score
        if ux_passed is False and ux_polish > 5.5:
            ux_polish = 5.5
    elif has_shot:
        ux_polish = 6.5
    else:
        ux_polish = 5.0
    ux_polish = _clamp_score(ux_polish)

    # Simplicity (0-10)
    if out.diff_lines <= 0:
        simplicity = 0.0
    else:
        simplicity = max(4.0, round(9.5 - min(5.5, out.diff_lines / 450.0), 1))
        if out.duration_sec > 900:
            simplicity = max(4.0, simplicity - 0.3)
    simplicity = _clamp_score(simplicity)

    return correctness, ux_polish, simplicity


def _score_outcome(out: TrackOutcome) -> tuple[int, int, int, int, float, float]:
    """Higher tuple wins: (has_changes, tests_passed, zero_exit, ux_gate, rubric_total, -tie_breaker)."""
    has_changes = 1 if out.diff_lines > 0 else 0
    passed = 1 if out.tests_passed else 0
    zero_exit = 1 if out.exit_code == 0 else 0
    _, ux_passed, _ = _extract_ux_metrics(out)
    ux_gate = 1 if ux_passed is True else (-1 if ux_passed is False else 0)
    correctness, ux_polish, simplicity = _compute_empirical_scores(out)
    total_rubric = round(correctness + ux_polish + simplicity, 3)
    tie_breaker = -(out.diff_lines * 0.01 + out.duration_sec * 0.1)
    return (has_changes, passed, zero_exit, ux_gate, total_rubric, tie_breaker)


def _parse_json_object(text: str) -> dict[str, Any] | None:
    s = (text or "").strip()
    if not s:
        return None
    if s.startswith("```"):
        s = re.sub(r"^```(?:json)?\s*", "", s)
        s = re.sub(r"\s*```$", "", s).strip()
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


def _parse_candidate_index(raw: Any) -> int | None:
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, int):
        return raw - 1
    m = re.search(r"\b([12])\b", str(raw))
    if m:
        return int(m.group(1)) - 1
    return None


def _extract_judge_json(stdout: str) -> dict[str, Any] | None:
    """Parse CLI JSON output from `agy` or `claude`, unwrapping envelope fields if present."""
    outer = _parse_json_object(stdout)
    if not outer:
        return None
    if "winner" in outer:
        return outer
    for key in ("result", "response", "content", "text", "output", "message"):
        val = outer.get(key)
        if isinstance(val, dict) and "winner" in val:
            return val
        if isinstance(val, str):
            inner = _parse_json_object(val)
            if inner and "winner" in inner:
                return inner
    return None


def _format_ux_audit_for_prompt(audit: dict[str, Any] | None) -> str:
    if not isinstance(audit, dict) or not audit:
        return "none"
    summary_parts: list[str] = []
    for key in ("passed", "overall_score", "visual_polish", "layout_contrast", "spec_match", "http_status", "mode"):
        if key in audit and audit[key] is not None:
            summary_parts.append(f"{key}={audit[key]}")
    defects = [str(d).strip() for d in (audit.get("defects") or []) if str(d).strip()]
    personas = audit.get("personas") or []
    persona_notes: list[str] = []
    if isinstance(personas, list):
        for p in personas[:3]:
            if isinstance(p, dict):
                persona_notes.append(f"{p.get('persona', 'user')}:{p.get('status', '?')} ({str(p.get('finding', ''))[:80]})")
    lines = [", ".join(summary_parts) or "present"]
    if defects:
        lines.append("defects: " + "; ".join(defects[:5]))
    if persona_notes:
        lines.append("personas: " + " | ".join(persona_notes))
    return "\n".join(lines)


def _build_blind_judge_prompt(
    tid: str,
    prompt: str,
    candidates: list[TrackOutcome],
    repo_root: Path | None = None,
) -> str:
    task_spec = (prompt or "").strip()[:1200] or "(no task prompt supplied)"
    header = (
        f"You are an impartial Blind Code + Visual Verifier evaluating anonymized competing implementations "
        f"for task `{tid}`.\n"
        f"Original task prompt:\n{task_spec}\n\n"
        "Judge strictly on correctness against the prompt, test evidence, UX/visual audit quality, "
        "and code simplicity/maintainability. Ignore candidate ordering.\n"
        "Return STRICT JSON only (no markdown fences, no extra prose) matching:\n"
        '{"winner": 1 or 2, '
        '"rationale": "2 crisp sentences explaining WHY winner beat loser", '
        '"rubric": ['
        '{"candidate": 1, "correctness": 0-10, "ux_polish": 0-10, "simplicity": 0-10}, '
        '{"candidate": 2, "correctness": 0-10, "ux_polish": 0-10, "simplicity": 0-10}], '
        '"risks_for_human": ["risk 1", "risk 2"], '
        '"rule_learned": "concise durable rule"}\n\n'
    )
    sections: list[str] = []
    for idx, o in enumerate(candidates, start=1):
        shot = _resolve_screenshot_for_prompt(o, repo_root=repo_root) or "none"
        diff_body = (o.unified_diff or o.diff_stat or "(empty diff)")[:3000]
        test_body = (o.test_output or "(no test output captured)")[:800]
        ux_body = _format_ux_audit_for_prompt(o.ux_audit)
        sections.append(
            f"=== Candidate {idx} ===\n"
            f"exit_code={o.exit_code}, tests_passed={o.tests_passed}, test_returncode={o.test_returncode}, "
            f"diff_lines={o.diff_lines}, duration_sec={o.duration_sec:.1f}, sandboxed={o.sandboxed}\n"
            f"preview_screenshot: {shot}\n"
            f"ux_audit:\n{ux_body}\n"
            f"diff_stat:\n{(o.diff_stat or '(none)')[:500]}\n"
            f"unified_diff:\n{diff_body}\n"
            f"test_output:\n{test_body}\n"
            f"summary:\n{(o.output_text or '(none)')[:600]}"
        )
    return header + "\n\n".join(sections)


def _compute_empirical_risks(
    outcomes: list[TrackOutcome],
    winner: TrackOutcome,
    losers: list[TrackOutcome],
    rubric_by_track: dict[str, dict[str, Any]],
    any_passed: bool,
) -> list[str]:
    risks: list[str] = []
    if not any_passed:
        zero_diff = [o.track for o in outcomes if o.diff_lines <= 0]
        failed_tests = [o.track for o in outcomes if not o.tests_passed]
        if zero_diff:
            risks.append(f"Empty change set on {', '.join(zero_diff)}; verify agent permissions and prompt clarity.")
        if failed_tests:
            risks.append(f"Automated checks failed on {', '.join(failed_tests)}; inspect test output before retrying.")
        if not risks:
            risks.append("No candidate track satisfied ship criteria (KILL ALL); manual diagnosis required.")
        return risks[:2]

    _, ux_passed, defects = _extract_ux_metrics(winner)
    if winner.ux_audit is None:
        risks.append(
            f"No UX/visual audit was run on `{winner.track}`; verify visual layout and interactions before merge."
        )
    elif defects:
        risks.append(f"UX audit flagged defects on `{winner.track}`: {'; '.join(defects[:2])}.")
    elif ux_passed is False:
        risks.append(f"UX audit did not pass on `{winner.track}`; inspect preview screenshots carefully.")

    if winner.diff_lines >= 200:
        risks.append(
            f"Large diff surface on `{winner.track}` ({winner.diff_lines} lines); review carefully for regressions."
        )

    passing_losers = [l for l in losers if l.tests_passed and l.exit_code == 0 and l.diff_lines > 0]
    if passing_losers:
        runner_up = passing_losers[0]
        w_total = float(rubric_by_track[winner.track]["total"])
        l_total = float(rubric_by_track[runner_up.track]["total"])
        if abs(w_total - l_total) <= 2.5 or runner_up.diff_lines < winner.diff_lines:
            risks.append(
                f"Close tradeoff vs `{runner_up.track}` ({runner_up.diff_lines}L, {runner_up.duration_sec:.1f}s "
                f"vs `{winner.track}` {winner.diff_lines}L, {winner.duration_sec:.1f}s); compare diffs if nuances matter."
            )

    if winner.test_returncode is None and len(risks) < 2:
        risks.append(f"No automated test suite ran for `{winner.track}` (test_returncode=None); validate behavior manually.")

    if not winner.sandboxed and len(risks) < 2:
        risks.append(f"Checks for `{winner.track}` ran outside a network-isolated container; verify host assumptions.")

    if not risks:
        risks.append(f"Verify edge cases in `{winner.track}` diff ({winner.diff_lines}L) before final merge.")

    return risks[:2]


def judge_competing_tracks(
    tid: str,
    outcomes: list[TrackOutcome],
    claude_bin: str | None = None,
    *,
    agy_bin: str | None = None,
    prompt: str = "",
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Blindly score competing tracks into a structured Code + Visual Decision Brief."""
    if not outcomes:
        msg = "No competing tracks were provided for evaluation (KILL ALL)."
        return {
            "decision": "KILL ALL",
            "winner_track": None,
            "loser_tracks": [],
            "evidence": msg,
            "verdict_rationale": msg,
            "scorecard": [],
            "rubric": [],
            "risks_for_human": ["No candidate tracks executed; verify orchestrator dispatch and runner setup."],
            "presentation_order": [],
            "screenshots": {},
            "rule_learned": f"Experiment `{tid}` produced no track outcomes.",
            "judge_mode": "empirical",
            "judge_fallback_reason": "No competing tracks were provided",
        }

    ranked = sorted(outcomes, key=_score_outcome, reverse=True)
    winner = ranked[0]
    losers = ranked[1:]
    passing = [o for o in outcomes if o.tests_passed and o.exit_code == 0 and o.diff_lines > 0]
    passing_count = len(passing)
    any_passed = passing_count > 0

    # Randomize candidate presentation order deterministically by tid to remove LLM position bias.
    candidates = list(passing[:2]) if passing_count >= 2 else list(outcomes[:2])
    seed_bytes = hashlib.sha256(f"{tid}:presentation".encode("utf-8")).digest()[:8]
    rng = random.Random(int.from_bytes(seed_bytes, "big"))
    rng.shuffle(candidates)
    presentation_order = [c.track for c in candidates]

    llm_rationale = ""
    llm_rule_learned = ""
    llm_risks: list[str] = []
    llm_rubric_by_track: dict[str, tuple[float, float, float]] = {}

    resolved_repo_root = Path(repo_root).expanduser().resolve() if repo_root is not None else None

    judge_bins: list[tuple[str, str]] = []
    if agy_bin:
        resolved_agy = agy_bin if Path(agy_bin).is_file() else resolve_agy_bin()
        if resolved_agy:
            judge_bins.append(("agy", resolved_agy))
    if claude_bin and Path(claude_bin).is_file():
        judge_bins.append(("claude", claude_bin))

    judge_mode = "empirical"
    judge_fallback_reason = ""
    if passing_count < 2:
        judge_fallback_reason = "Fewer than 2 passing tracks for blind LLM comparison"
    elif not judge_bins:
        judge_fallback_reason = "No LLM judge CLI configured"
    else:
        blind_prompt = _build_blind_judge_prompt(tid, prompt, candidates, repo_root=resolved_repo_root)
        add_dirs: list[Path] = []
        if resolved_repo_root is not None:
            add_dirs.append(resolved_repo_root)
        for cand in candidates:
            resolved_shot = _resolve_screenshot_for_prompt(cand, repo_root=resolved_repo_root)
            if resolved_shot:
                shot_parent = Path(resolved_shot).parent
                if shot_parent.exists():
                    add_dirs.append(shot_parent)

        attempt_errors: list[str] = []
        for judge_kind, bin_path in judge_bins:
            cmd = (
                build_agy_command(
                    bin_path,
                    blind_prompt,
                    output_format="json",
                    add_dirs=add_dirs,
                    effort="low",
                    skip_permissions=True,
                )
                if judge_kind == "agy"
                else [bin_path, "-p", blind_prompt, "--output-format", "json", "--tools", ""]
            )
            run_kwargs: dict[str, Any] = {
                "stdin": subprocess.DEVNULL,
                "capture_output": True,
                "text": True,
                "timeout": 90,
                "check": False,
            }
            if resolved_repo_root is not None:
                run_kwargs["cwd"] = str(resolved_repo_root)
            try:
                proc = subprocess.run(cmd, **run_kwargs)
                if proc.returncode != 0:
                    detail = (proc.stderr or proc.stdout or "").strip()[:160]
                    attempt_errors.append(
                        f"{judge_kind} exited with code {proc.returncode}" + (f": {detail}" if detail else "")
                    )
                    continue
                if not proc.stdout.strip():
                    attempt_errors.append(f"{judge_kind} returned empty output")
                    continue
                inner = _extract_judge_json(proc.stdout)
                if not inner:
                    attempt_errors.append(f"{judge_kind} returned unparseable JSON")
                    continue
                idx_pick = _parse_candidate_index(inner.get("winner"))
                if idx_pick is None or not (0 <= idx_pick < len(candidates) and candidates[idx_pick].tests_passed):
                    attempt_errors.append(f"{judge_kind} returned invalid winner index")
                    continue

                winner = candidates[idx_pick]
                losers = [o for o in outcomes if o.track != winner.track]
                llm_rationale = str(inner.get("rationale") or "").strip()
                llm_rule_learned = str(inner.get("rule_learned") or "").strip()
                raw_risks = inner.get("risks_for_human")
                if isinstance(raw_risks, list):
                    llm_risks = [str(r).strip() for r in raw_risks if str(r).strip()][:2]

                raw_rubric = inner.get("rubric")
                if isinstance(raw_rubric, list):
                    for entry in raw_rubric:
                        if not isinstance(entry, dict):
                            continue
                        cand_idx = _parse_candidate_index(entry.get("candidate"))
                        if cand_idx is None or not (0 <= cand_idx < len(candidates)):
                            continue
                        emp_c, emp_u, emp_s = _compute_empirical_scores(candidates[cand_idx])
                        c_score = _normalize_ten_scale(entry.get("correctness"))
                        u_score = _normalize_ten_scale(entry.get("ux_polish"))
                        s_score = _normalize_ten_scale(entry.get("simplicity"))
                        llm_rubric_by_track[candidates[cand_idx].track] = (
                            c_score if c_score is not None else emp_c,
                            u_score if u_score is not None else emp_u,
                            s_score if s_score is not None else emp_s,
                        )
                judge_mode = "llm"
                judge_fallback_reason = ""
                break
            except subprocess.TimeoutExpired:
                attempt_errors.append(f"{judge_kind} timed out after 90s")
                continue
            except Exception as exc:
                attempt_errors.append(f"{judge_kind} failed: {exc}")
                continue

        if judge_mode != "llm":
            judge_fallback_reason = "; ".join(attempt_errors) or "Blind LLM judge failed"
            logger.warning("Blind judge falling back to empirical mode for %s: %s", tid, judge_fallback_reason)

    loser_tracks = [l.track for l in losers]
    decision = f"SHIP {winner.track}" if any_passed else "KILL ALL"

    screenshots: dict[str, str] = {}
    scorecard: list[dict[str, Any]] = []
    rubric: list[dict[str, Any]] = []
    rubric_by_track: dict[str, dict[str, Any]] = {}

    for o in outcomes:
        shot = _resolve_screenshot(o)
        if shot:
            screenshots[o.track] = shot
        selected = o.track == winner.track and any_passed
        scorecard.append(
            {
                "track": o.track,
                "runner": o.runner,
                "tests_passed": o.tests_passed,
                "exit_code": o.exit_code,
                "diff_lines": o.diff_lines,
                "duration_sec": round(o.duration_sec, 1),
                "sandboxed": o.sandboxed,
                "selected": selected,
            }
        )
        if o.track in llm_rubric_by_track:
            c_score, u_score, s_score = llm_rubric_by_track[o.track]
        else:
            c_score, u_score, s_score = _compute_empirical_scores(o)
        rubric_entry = {
            "track": o.track,
            "runner": o.runner,
            "correctness": round(c_score, 1),
            "ux_polish": round(u_score, 1),
            "simplicity": round(s_score, 1),
            "total": round(c_score + u_score + s_score, 1),
            "tests_passed": o.tests_passed,
            "diff_lines": o.diff_lines,
            "duration_sec": round(o.duration_sec, 1),
            "selected": selected,
            "screenshot": shot,
        }
        rubric.append(rubric_entry)
        rubric_by_track[o.track] = rubric_entry

    if llm_rationale:
        verdict_rationale = llm_rationale
    elif any_passed:
        w_rubric = rubric_by_track[winner.track]
        w_ux_score, _, _ = _extract_ux_metrics(winner)
        ux_note = f", UX={w_ux_score:.1f}/10" if w_ux_score is not None else ""
        loser_notes: list[str] = []
        for l in losers:
            l_ux_score, l_ux_passed, _ = _extract_ux_metrics(l)
            if not l.tests_passed or l.exit_code != 0 or l.diff_lines <= 0:
                loser_notes.append(f"`{l.track}` (failed checks)")
            elif l_ux_passed is False:
                loser_notes.append(f"`{l.track}` (UX audit failed)")
            elif l_ux_score is not None:
                loser_notes.append(f"`{l.track}` (UX={l_ux_score:.1f}/10, {rubric_by_track[l.track]['total']:.1f}/30)")
            else:
                loser_notes.append(f"`{l.track}` ({rubric_by_track[l.track]['total']:.1f}/30)")
        verdict_rationale = (
            f"Selected `{winner.track}` (rubric {w_rubric['total']:.1f}/30, tests_passed={winner.tests_passed}"
            f"{ux_note}, diff={winner.diff_lines}L, {winner.duration_sec:.1f}s) "
            f"over {', '.join(loser_notes) or 'none'}."
        )
    else:
        verdict_rationale = "No competing track passed checks with non-empty code changes (KILL ALL)."

    risks_for_human = (
        llm_risks
        if llm_risks
        else _compute_empirical_risks(outcomes, winner, losers, rubric_by_track, any_passed)
    )
    rule_learned = llm_rule_learned or (
        f"Experiment `{tid}`: `{winner.track}` ({winner.runner}) outperformed alternatives ({verdict_rationale[:160]})."
        if any_passed
        else f"Experiment `{tid}`: all tracks killed because none produced passing non-empty changes."
    )

    return {
        "decision": decision,
        "winner_track": winner.track if any_passed else None,
        "loser_tracks": loser_tracks if any_passed else [o.track for o in outcomes],
        "evidence": verdict_rationale,
        "verdict_rationale": verdict_rationale,
        "scorecard": scorecard,
        "rubric": rubric,
        "risks_for_human": risks_for_human,
        "presentation_order": presentation_order,
        "screenshots": screenshots,
        "rule_learned": rule_learned,
        "judge_mode": judge_mode,
        "judge_fallback_reason": judge_fallback_reason,
    }
