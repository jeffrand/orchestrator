"""Preview Manager and SPA HTML path-prefix rewriter for prototype apps."""

from __future__ import annotations

import html as html_lib
import json
import os
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx
import redis as sync_redis

from orchestrator.config import OrchestratorConfig
from orchestrator.projects import ProjectRegistry

PREVIEWS_REDIS_KEY = "discord:previews"
_POOLS: dict[str, sync_redis.ConnectionPool] = {}
_HEAD_TAG_RE = re.compile(r"(<head\b[^>]*>)", re.IGNORECASE)
_HTML_TAG_RE = re.compile(r"(<html\b[^>]*>)", re.IGNORECASE)


def _redis_client(redis_url: str) -> sync_redis.Redis:
    pool = _POOLS.get(redis_url)
    if pool is None:
        pool = sync_redis.ConnectionPool.from_url(
            redis_url, decode_responses=True, max_connections=16
        )
        _POOLS[redis_url] = pool
    return sync_redis.Redis(connection_pool=pool)


def _allocate_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _is_port_open(port: int, host: str = "127.0.0.1", timeout: float = 0.2) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


_FRONTEND_SUBDIRS = ("web", "frontend", "client", "ui", "app", "site", "docs")
_BACKEND_SUBDIRS = ("backend", "server", "api")
_PORT_FLAG_RE = re.compile(r"(?:^|\s)(?:--port|-p)(?:=|\s+)\d+")
_FRAMEWORK_ASSET_ATTR_RE = re.compile(
    r"""(\b(?:src|href)=["'])(/(?:_nuxt|_next|@vite|@fs|@id|assets|static)/[^"']*["'])""",
    re.IGNORECASE,
)


@dataclass
class PreviewServiceSpec:
    name: str
    cmd: list[str]
    cwd: Path
    env: dict[str, str]
    port: int
    setup_cmd: list[str] | None = None
    setup_check_path: str | None = None
    setup_import_check: str | None = None
    startup_timeout: float = 8.0


@dataclass
class PreviewPlan:
    primary: PreviewServiceSpec
    companions: list[PreviewServiceSpec] = field(default_factory=list)
    source: str = "detected"  # "config", "detected", "placeholder"
    is_placeholder: bool = False


def _find_pyenv_python(service_dir: Path) -> str | None:
    pyver_file = service_dir / ".python-version"
    if not pyver_file.is_file():
        return None
    try:
        version = pyver_file.read_text(encoding="utf-8", errors="ignore").strip().splitlines()[0].strip()
    except (OSError, IndexError):
        return None
    if not version:
        return None
    cand = Path.home() / ".pyenv" / "versions" / version / "bin" / "python"
    if cand.is_file() and os.access(cand, os.X_OK):
        return str(cand)
    return None


def _find_python_executable(app_dir: Path, repo_root: Path | None = None) -> str:
    candidates: list[Path] = [
        app_dir / ".venv" / "bin" / "python",
        app_dir / "venv" / "bin" / "python",
    ]
    if repo_root is not None and repo_root != app_dir:
        candidates.extend(
            [
                repo_root / ".venv" / "bin" / "python",
                repo_root / "venv" / "bin" / "python",
            ]
        )
    for cand in candidates:
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand)
    pyenv_py = _find_pyenv_python(app_dir)
    if pyenv_py:
        return pyenv_py
    orch_venv = Path(__file__).resolve().parents[2] / ".venv" / "bin" / "python"
    if orch_venv.is_file() and os.access(orch_venv, os.X_OK):
        return str(orch_venv)
    return sys.executable


def _find_package_mains(app_dir: Path) -> list[Path]:
    skip = {"tests", "tests_runtime", "venv", ".venv", "node_modules", "__pycache__"}
    mains: list[Path] = []
    for child in sorted(app_dir.iterdir()):
        if not child.is_dir():
            continue
        if child.name.startswith(".") or child.name.startswith("_") or child.name in skip:
            continue
        main_file = child / "__main__.py"
        if main_file.is_file():
            mains.append(main_file)
    return mains


def _file_mentions_port_flag(path: Path) -> bool:
    try:
        return "--port" in path.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return False


def _rel_cwd(target_dir: Path, repo_root: Path) -> str:
    try:
        rel = target_dir.relative_to(repo_root)
        return "." if str(rel) == "." else rel.as_posix()
    except ValueError:
        return str(target_dir)


def _detect_node_service_config(pkg_dir: Path, repo_root: Path) -> dict[str, Any] | None:
    pkg_json = pkg_dir / "package.json"
    if not pkg_json.is_file():
        return None
    try:
        pkg_data = json.loads(pkg_json.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    scripts = pkg_data.get("scripts")
    if not isinstance(scripts, dict):
        return None

    chosen_script: str | None = None
    script_val = ""
    for script_name in ("dev", "start"):
        raw_val = scripts.get(script_name)
        if isinstance(raw_val, str) and raw_val.strip():
            chosen_script = script_name
            script_val = raw_val.strip()
            break
    if not chosen_script:
        return None

    lowered = script_val.lower()
    env: dict[str, str] = {
        "PORT": "{port}",
        "HOST": "127.0.0.1",
    }
    startup_timeout = 25.0

    if "nuxt" in lowered and chosen_script == "dev":
        cmd = ["npx", "--no-install", "nuxt", "dev", "--port", "{port}", "--host", "127.0.0.1"]
        env["NUXT_HOST"] = "127.0.0.1"
        env["NUXT_PORT"] = "{port}"
        startup_timeout = 45.0
    elif _PORT_FLAG_RE.search(script_val):
        if "next" in lowered:
            cmd = ["npx", "--no-install", "next", "dev", "-p", "{port}", "-H", "127.0.0.1"]
            startup_timeout = 35.0
        elif "vite" in lowered:
            cmd = ["npx", "--no-install", "vite", "--port", "{port}", "--host", "127.0.0.1"]
            startup_timeout = 25.0
        elif "astro" in lowered:
            cmd = ["npx", "--no-install", "astro", "dev", "--port", "{port}", "--host", "127.0.0.1"]
            startup_timeout = 25.0
        else:
            cmd = ["npm", "run", chosen_script, "--", "--port", "{port}", "--host", "127.0.0.1"]
    else:
        cmd = ["npm", "run", chosen_script]

    cfg: dict[str, Any] = {
        "cwd": _rel_cwd(pkg_dir, repo_root),
        "cmd": cmd,
        "env": env,
        "setup_cmd": ["npm", "install"],
        "setup_check_path": "node_modules",
        "startup_timeout": startup_timeout,
    }
    return cfg


def _detect_python_service_config(py_dir: Path, repo_root: Path) -> dict[str, Any] | None:
    # Django manage.py
    manage_py = py_dir / "manage.py"
    if manage_py.is_file():
        cfg: dict[str, Any] = {
            "cwd": _rel_cwd(py_dir, repo_root),
            "cmd": ["{python}", "manage.py", "runserver", "127.0.0.1:{port}", "--noreload"],
            "env": {"HOST": "127.0.0.1", "PORT": "{port}"},
            "startup_timeout": 20.0,
        }
        if (py_dir / "requirements.txt").is_file():
            cfg["setup_cmd"] = ["{python}", "-m", "pip", "install", "-r", "requirements.txt"]
            cfg["setup_check_path"] = ".venv"
            cfg["setup_import_check"] = "django"
        return cfg

    pkg_mains = _find_package_mains(py_dir)
    app_py = py_dir / "app.py"
    if app_py.is_file():
        cmd = ["{python}", str(app_py) if py_dir == repo_root else "app.py"]
        if _file_mentions_port_flag(app_py) or any(_file_mentions_port_flag(m) for m in pkg_mains):
            cmd.extend(["--port", "{port}"])
        return {
            "cwd": _rel_cwd(py_dir, repo_root),
            "cmd": cmd,
            "env": {"PYTHONPATH": "{cwd}"},
            "startup_timeout": 12.0,
        }

    if pkg_mains:
        main_file = pkg_mains[0]
        cmd = ["{python}", "-m", main_file.parent.name]
        if _file_mentions_port_flag(main_file):
            cmd.extend(["--port", "{port}"])
        return {
            "cwd": _rel_cwd(py_dir, repo_root),
            "cmd": cmd,
            "env": {"PYTHONPATH": "{cwd}"},
            "startup_timeout": 12.0,
        }

    return None


def _detect_static_service_config(html_dir: Path, repo_root: Path) -> dict[str, Any] | None:
    static_index = html_dir / "static" / "index.html"
    if static_index.is_file():
        target = str(html_dir / "static") if html_dir == repo_root else "static"
        return {
            "cwd": _rel_cwd(html_dir, repo_root),
            "cmd": [
                "{sys_python}",
                "-m",
                "http.server",
                "{port}",
                "--bind",
                "127.0.0.1",
                "--directory",
                target,
            ],
            "env": {},
            "startup_timeout": 8.0,
        }

    root_index = html_dir / "index.html"
    if root_index.is_file():
        target = str(html_dir) if html_dir == repo_root else "."
        return {
            "cwd": _rel_cwd(html_dir, repo_root),
            "cmd": [
                "{sys_python}",
                "-m",
                "http.server",
                "{port}",
                "--bind",
                "127.0.0.1",
                "--directory",
                target,
            ],
            "env": {},
            "startup_timeout": 8.0,
        }

    return None


def detect_preview_config_dict(app_dir: Path) -> dict[str, Any] | None:
    """Detect a portable preview configuration dict for a real runnable stack in `app_dir`.

    Does NOT read `.orchestrator/preview.json`; checks:
    1. Root Python (`manage.py`, `app.py`, `<pkg>/__main__.py`)
    2. Root Node (`package.json` `scripts.dev` / `scripts.start`)
    3. Root static HTML (`static/index.html` or `index.html`)
    4. Split frontend (`web/`, `frontend/`, ...) + optional backend (`backend/`, `server/`, `api/`)
    5. Orchestrator web dashboard (`src/orchestrator/web_dashboard.py`)
    """
    if not app_dir.is_dir():
        return None

    # 1. Root Python
    py_cfg = _detect_python_service_config(app_dir, app_dir)
    if py_cfg is not None:
        return py_cfg

    # 2. Root Node
    node_cfg = _detect_node_service_config(app_dir, app_dir)
    if node_cfg is not None:
        return node_cfg

    # 3. Root Static HTML
    static_cfg = _detect_static_service_config(app_dir, app_dir)
    if static_cfg is not None:
        return static_cfg

    # 4. Subdirectory frontend / backend detection
    frontend_cfg: dict[str, Any] | None = None
    for sub in _FRONTEND_SUBDIRS:
        sub_dir = app_dir / sub
        if not sub_dir.is_dir():
            continue
        frontend_cfg = (
            _detect_node_service_config(sub_dir, app_dir)
            or _detect_python_service_config(sub_dir, app_dir)
            or _detect_static_service_config(sub_dir, app_dir)
        )
        if frontend_cfg is not None:
            break

    backend_cfg: dict[str, Any] | None = None
    for sub in _BACKEND_SUBDIRS:
        sub_dir = app_dir / sub
        if not sub_dir.is_dir():
            continue
        backend_cfg = (
            _detect_python_service_config(sub_dir, app_dir)
            or _detect_node_service_config(sub_dir, app_dir)
        )
        if backend_cfg is not None:
            break

    if frontend_cfg is not None and backend_cfg is not None:
        combined = dict(frontend_cfg)
        env = dict(combined.get("env") or {})
        env.setdefault("NUXT_API_PROXY_TARGET", "http://127.0.0.1:{backend_port}")
        env.setdefault("API_PROXY_TARGET", "http://127.0.0.1:{backend_port}")
        env.setdefault("BACKEND_URL", "http://127.0.0.1:{backend_port}")
        combined["env"] = env
        comp = dict(backend_cfg)
        comp["name"] = "backend"
        combined["companions"] = [comp]
        return combined

    if frontend_cfg is not None:
        return frontend_cfg
    if backend_cfg is not None:
        return backend_cfg

    # 5. Orchestrator repo dashboard
    if (app_dir / "src" / "orchestrator" / "web_dashboard.py").is_file():
        return {
            "cwd": ".",
            "cmd": ["{python}", "-m", "orchestrator", "dashboard", "--host", "127.0.0.1", "--port", "{port}"],
            "env": {"PYTHONPATH": "{repo}/src"},
            "startup_timeout": 12.0,
        }

    return None


def _resolve_placeholders(value: str, mapping: dict[str, str]) -> str:
    result = value
    for key, replacement in mapping.items():
        result = result.replace("{" + key + "}", replacement)
    return result


def _resolve_binary_token(token: str) -> str:
    if token in {"npm", "npx", "node"}:
        return shutil.which(token) or token
    return token


def _spec_from_raw_dict(
    raw: dict[str, Any],
    app_dir: Path,
    port: int,
    *,
    name: str,
    companion_ports: dict[str, int] | None = None,
) -> PreviewServiceSpec | None:
    raw_cwd = raw.get("cwd")
    if isinstance(raw_cwd, str) and raw_cwd.strip():
        cand = Path(raw_cwd)
        service_cwd = cand.resolve() if cand.is_absolute() else (app_dir / cand).resolve()
    else:
        service_cwd = app_dir.resolve()

    python_exe = _find_python_executable(service_cwd, repo_root=app_dir)
    placeholders: dict[str, str] = {
        "port": str(port),
        "python": python_exe,
        "sys_python": sys.executable,
        "repo": str(app_dir.resolve()),
        "cwd": str(service_cwd),
    }
    for comp_name, comp_port in (companion_ports or {}).items():
        placeholders[f"{comp_name}_port"] = str(comp_port)

    raw_cmd = raw.get("cmd")
    if isinstance(raw_cmd, str) and raw_cmd.strip():
        cmd = [_resolve_placeholders(part, placeholders) for part in shlex.split(raw_cmd)]
    elif isinstance(raw_cmd, list) and raw_cmd:
        cmd = [_resolve_placeholders(str(part), placeholders) for part in raw_cmd]
    else:
        return None
    if cmd:
        cmd[0] = _resolve_binary_token(cmd[0])

    env: dict[str, str] = {
        "PORT": str(port),
        "APP_PORT": str(port),
        "CHIRP_PORT": str(port),
        "HOST": "127.0.0.1",
    }
    raw_env = raw.get("env")
    if isinstance(raw_env, dict):
        for k, v in raw_env.items():
            env[str(k)] = _resolve_placeholders(str(v), placeholders)

    setup_cmd: list[str] | None = None
    raw_setup = raw.get("setup_cmd")
    if isinstance(raw_setup, str) and raw_setup.strip():
        setup_cmd = [_resolve_placeholders(part, placeholders) for part in shlex.split(raw_setup)]
    elif isinstance(raw_setup, list) and raw_setup:
        setup_cmd = [_resolve_placeholders(str(part), placeholders) for part in raw_setup]
    if setup_cmd:
        setup_cmd[0] = _resolve_binary_token(setup_cmd[0])

    raw_check = raw.get("setup_check_path")
    setup_check_path = str(raw_check).strip() if isinstance(raw_check, str) and raw_check.strip() else None
    raw_imp = raw.get("setup_import_check")
    setup_import_check = str(raw_imp).strip() if isinstance(raw_imp, str) and raw_imp.strip() else None

    try:
        timeout = float(raw.get("startup_timeout") or 8.0)
    except (TypeError, ValueError):
        timeout = 8.0

    return PreviewServiceSpec(
        name=name,
        cmd=cmd,
        cwd=service_cwd,
        env=env,
        port=port,
        setup_cmd=setup_cmd,
        setup_check_path=setup_check_path,
        setup_import_check=setup_import_check,
        startup_timeout=max(2.0, timeout),
    )


def _plan_from_config_dict(
    raw: dict[str, Any],
    app_dir: Path,
    port: int,
    *,
    source: str,
    is_placeholder: bool = False,
) -> PreviewPlan | None:
    companions: list[PreviewServiceSpec] = []
    companion_ports: dict[str, int] = {}

    raw_companions = raw.get("companions")
    if isinstance(raw_companions, list):
        for idx, comp_raw in enumerate(raw_companions):
            if not isinstance(comp_raw, dict):
                continue
            comp_name = str(comp_raw.get("name") or f"companion{idx + 1}").strip()
            comp_port = _allocate_free_port() if port > 0 else 0
            spec = _spec_from_raw_dict(comp_raw, app_dir, comp_port, name=comp_name)
            if spec is not None:
                companions.append(spec)
                companion_ports[comp_name] = comp_port

    primary = _spec_from_raw_dict(
        raw,
        app_dir,
        port,
        name=str(raw.get("name") or "primary"),
        companion_ports=companion_ports,
    )
    if primary is None:
        return None
    return PreviewPlan(
        primary=primary,
        companions=companions,
        source=source,
        is_placeholder=is_placeholder,
    )


def detect_preview_plan(app_dir: Path, port: int) -> PreviewPlan | None:
    """Detect a full `PreviewPlan` (primary + optional companion services) for `app_dir`."""
    if not app_dir.is_dir():
        return None

    preview_cfg = app_dir / ".orchestrator" / "preview.json"
    if preview_cfg.is_file():
        try:
            raw = json.loads(preview_cfg.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            raw = {}
        if isinstance(raw, dict) and raw.get("cmd"):
            is_auto_placeholder = bool(raw.get("auto_generated")) and raw.get("kind") == "placeholder"
            if is_auto_placeholder:
                # Auto-upgrade if a real runnable stack now exists in the repo.
                real_detected = detect_preview_config_dict(app_dir)
                if real_detected is not None:
                    plan = _plan_from_config_dict(real_detected, app_dir, port, source="detected", is_placeholder=False)
                    if plan is not None:
                        return plan
            plan = _plan_from_config_dict(
                raw,
                app_dir,
                port,
                source="placeholder" if is_auto_placeholder else "config",
                is_placeholder=is_auto_placeholder,
            )
            if plan is not None:
                return plan

    detected = detect_preview_config_dict(app_dir)
    if detected is None:
        return None
    return _plan_from_config_dict(detected, app_dir, port, source="detected", is_placeholder=False)


def detect_preview_command(app_dir: Path, port: int) -> tuple[list[str], dict[str, str]] | None:
    """Detect how to launch a prototype app in `app_dir` on `port`.

    Checks in order:
    1. `.orchestrator/preview.json` (`cmd`, `env`, optional `cwd`/`companions`)
    2. `manage.py`, `app.py`, or `<pkg>/__main__.py`
    3. `package.json` (`scripts.dev` or `scripts.start`)
    4. `static/index.html` or `index.html` (`python -m http.server <port>`)
    5. Split frontend (`web/`, `frontend/`, ...) and/or backend (`backend/`, `server/`, `api/`) subdirs
    """
    plan = detect_preview_plan(app_dir, port)
    if plan is None:
        return None
    return plan.primary.cmd, plan.primary.env


def _write_placeholder_html(repo_path: Path, project_name: str) -> Path:
    placeholder_dir = repo_path / ".orchestrator" / "preview_placeholder"
    placeholder_dir.mkdir(parents=True, exist_ok=True)
    readme_excerpt = ""
    readme_file = repo_path / "README.md"
    if readme_file.is_file():
        try:
            readme_excerpt = readme_file.read_text(encoding="utf-8", errors="ignore").strip()[:2000]
        except OSError:
            readme_excerpt = ""

    safe_name = html_lib.escape(project_name)
    safe_repo = html_lib.escape(str(repo_path))
    safe_readme = html_lib.escape(readme_excerpt or "(No README.md content yet.)")
    page = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>{safe_name} — Preview Placeholder</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #0f172a; color: #e2e8f0; margin: 0; padding: 2rem; }}
    .card {{ max-width: 780px; margin: 0 auto; background: #1e293b; border: 1px solid #334155; border-radius: 12px; padding: 1.5rem 2rem; }}
    h1 {{ margin-top: 0; color: #38bdf8; font-size: 1.5rem; }}
    code {{ background: #0f172a; padding: 0.15rem 0.4rem; border-radius: 4px; color: #f8fafc; }}
    pre {{ background: #0f172a; padding: 1rem; border-radius: 8px; overflow-x: auto; white-space: pre-wrap; color: #cbd5e1; }}
    .muted {{ color: #94a3b8; font-size: 0.9rem; }}
  </style>
</head>
<body>
  <main class="card">
    <h1>{safe_name}</h1>
    <p class="muted">Orchestrator placeholder preview for <code>{safe_repo}</code>.</p>
    <p>No runnable web app was detected when this project was onboarded. Once you add an app (e.g. <code>app.py</code>, <code>web/package.json</code>, or <code>index.html</code>) or customize <code>.orchestrator/preview.json</code>, previews will automatically launch your app.</p>
    <h2>README.md</h2>
    <pre>{safe_readme}</pre>
  </main>
</body>
</html>
"""
    index_path = placeholder_dir / "index.html"
    index_path.write_text(page, encoding="utf-8")
    return index_path


def ensure_preview_config(
    repo_path: Path,
    *,
    project_name: str | None = None,
    force: bool = False,
) -> tuple[Path, str]:
    """Ensure `<repo_path>/.orchestrator/preview.json` exists for a project.

    - Preserves any user-authored or already-detected config unless `force=True`.
    - Automatically detects single-dir and split frontend/backend stacks.
    - Upgrades auto-generated placeholders once a real runnable stack exists.
    - Generates a self-contained static HTML placeholder preview if no runnable stack exists yet.

    Returns `(preview_json_path, status)` where `status` is one of:
    `"existing"`, `"created"`, `"upgraded"`, or `"placeholder"`.
    """
    resolved = Path(repo_path).expanduser().resolve()
    resolved.mkdir(parents=True, exist_ok=True)
    cfg_dir = resolved / ".orchestrator"
    cfg_path = cfg_dir / "preview.json"

    was_placeholder = False
    if cfg_path.is_file() and not force:
        try:
            existing = json.loads(cfg_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            existing = {}
        if isinstance(existing, dict) and existing.get("cmd"):
            if bool(existing.get("auto_generated")) and existing.get("kind") == "placeholder":
                was_placeholder = True
            else:
                return cfg_path, "existing"

    detected = detect_preview_config_dict(resolved)
    cfg_dir.mkdir(parents=True, exist_ok=True)
    if detected is not None:
        payload = dict(detected)
        payload["auto_generated"] = True
        payload["kind"] = "detected"
        # Make repo-relative static/app paths portable in saved preview.json
        if payload.get("cwd") == ".":
            portable_cmd: list[str] = []
            for part in payload.get("cmd", []):
                s = str(part)
                if s == str(resolved):
                    s = "."
                elif s.startswith(str(resolved) + os.sep):
                    s = s[len(str(resolved)) + 1 :]
                portable_cmd.append(s)
            payload["cmd"] = portable_cmd
        cfg_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        return cfg_path, ("upgraded" if was_placeholder else "created")

    name = (project_name or resolved.name).strip() or "project"
    _write_placeholder_html(resolved, name)
    placeholder_cfg = {
        "auto_generated": True,
        "kind": "placeholder",
        "cwd": ".",
        "cmd": [
            "{sys_python}",
            "-m",
            "http.server",
            "{port}",
            "--bind",
            "127.0.0.1",
            "--directory",
            ".orchestrator/preview_placeholder",
        ],
        "env": {
            "HOST": "127.0.0.1",
            "PORT": "{port}",
        },
        "startup_timeout": 8.0,
    }
    cfg_path.write_text(json.dumps(placeholder_cfg, indent=2) + "\n", encoding="utf-8")
    return cfg_path, "placeholder"


def rewrite_html_for_preview(html_bytes: bytes, prefix: str) -> bytes:
    """Inject `<base>` and a root-relative URL rewrite shim for reverse-proxied SPAs."""
    html = html_bytes.decode("utf-8", errors="replace")
    if 'data-preview-shim="1"' in html:
        return html_bytes

    clean_prefix = "/" + prefix.strip("/") if prefix.strip("/") else ""
    base_href = f"{clean_prefix}/" if clean_prefix else "/"

    injection = (
        f'<base href="{base_href}">'
        '<script data-preview-shim="1">'
        "(function(){"
        f"var P={json.dumps(clean_prefix)};"
        "function rw(u){"
        'if(typeof u!=="string")return u;'
        'if(u.startsWith("/")&&!u.startsWith("//")&&u!==P&&!u.startsWith(P+"/")&&!u.startsWith("/preview/")){'
        "return P+u;"
        "}"
        "return u;"
        "}"
        "if(window.fetch){"
        "var _f=window.fetch;"
        "window.fetch=function(input,init){"
        'if(typeof input==="string"){input=rw(input);}'
        'else if(input&&typeof Request!=="undefined"&&input instanceof Request){'
        "var o=window.location.origin;"
        "if(input.url&&input.url.startsWith(o+\"/\")){"
        "var np=rw(input.url.slice(o.length));"
        "if(np!==input.url.slice(o.length)){input=new Request(o+np,input);}"
        "}"
        "}"
        "return _f.call(this,input,init);"
        "};"
        "}"
        "if(window.XMLHttpRequest&&XMLHttpRequest.prototype.open){"
        "var _o=XMLHttpRequest.prototype.open;"
        "XMLHttpRequest.prototype.open=function(m,u){"
        "var a=Array.prototype.slice.call(arguments);"
        'if(typeof u==="string"){a[1]=rw(u);}'
        "return _o.apply(this,a);"
        "};"
        "}"
        "if(window.EventSource){"
        "var _E=window.EventSource;"
        "window.EventSource=function(u,c){"
        'return new _E(typeof u==="string"?rw(u):u,c);'
        "};"
        "window.EventSource.prototype=_E.prototype;"
        "}"
        "})();"
        "</script>"
    )

    if _HEAD_TAG_RE.search(html):
        rewritten = _HEAD_TAG_RE.sub(lambda m: m.group(1) + injection, html, count=1)
    elif _HTML_TAG_RE.search(html):
        rewritten = _HTML_TAG_RE.sub(lambda m: m.group(1) + injection, html, count=1)
    else:
        rewritten = injection + html

    if clean_prefix:
        rewritten = _FRAMEWORK_ASSET_ATTR_RE.sub(
            lambda m: f"{m.group(1)}{clean_prefix}{m.group(2)}",
            rewritten,
        )
        root_attr_re = re.compile(
            r"""((?:src|href|action)\s*=\s*["'])(/(?!/|preview/)[^"']*)(["'])""",
            re.IGNORECASE,
        )

        def _rewrite_root_attr(match: re.Match[str]) -> str:
            path_val = match.group(2)
            if path_val == clean_prefix or path_val.startswith(clean_prefix + "/"):
                return match.group(0)
            return f"{match.group(1)}{clean_prefix}{path_val}{match.group(3)}"

        rewritten = root_attr_re.sub(_rewrite_root_attr, rewritten)

    return rewritten.encode("utf-8")


class PreviewManager:
    """Manages local prototype preview processes and their Redis registry."""

    def __init__(self, redis_url: str, config: OrchestratorConfig | None = None) -> None:
        self.redis_url = redis_url
        self.config = config
        self._client = _redis_client(redis_url)

    def _public_base_url(self) -> str:
        if self.config and self.config.dashboard_url:
            return self.config.dashboard_url.rstrip("/")
        return os.environ.get("ORCHESTRATOR_DASHBOARD_URL", "http://127.0.0.1:8765").rstrip("/")

    @staticmethod
    def _is_healthy(meta: dict[str, Any]) -> bool:
        try:
            pid = int(meta.get("pid") or 0)
            port = int(meta.get("port") or 0)
        except (TypeError, ValueError):
            return False
        if not (pid > 0 and port > 0 and _is_pid_alive(pid) and _is_port_open(port)):
            return False
        for raw_cpid in meta.get("companion_pids") or []:
            try:
                if not _is_pid_alive(int(raw_cpid)):
                    return False
            except (TypeError, ValueError):
                return False
        return True

    def get_preview(self, target_id: str) -> dict[str, Any] | None:
        raw = self._client.hget(PREVIEWS_REDIS_KEY, target_id)
        if not raw:
            return None
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return None
        if not isinstance(data, dict):
            return None
        data["status"] = "running" if self._is_healthy(data) else "stopped"
        return data

    def list_previews(self) -> list[dict[str, Any]]:
        raw_all = self._client.hgetall(PREVIEWS_REDIS_KEY)
        items: list[dict[str, Any]] = []
        for raw in raw_all.values():
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if isinstance(data, dict):
                data["status"] = "running" if self._is_healthy(data) else "stopped"
                items.append(data)
        items.sort(key=lambda item: str(item.get("target_id", "")))
        return items

    @staticmethod
    def _ensure_service_dependencies(service: PreviewServiceSpec, log_path: Path) -> None:
        """Bootstrap missing local dependencies (e.g. `node_modules` or `.venv`) before launch."""
        if not service.setup_cmd:
            return

        if service.setup_import_check and service.cmd:
            check_py = service.cmd[0]
            try:
                probe = subprocess.run(
                    [check_py, "-c", f"import {service.setup_import_check}"],
                    cwd=str(service.cwd),
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=10.0,
                    check=False,
                )
                if probe.returncode == 0:
                    return
            except (OSError, subprocess.TimeoutExpired):
                pass
        elif service.setup_check_path and (service.cwd / service.setup_check_path).exists():
            return

        setup_cmd = list(service.setup_cmd)
        if service.setup_check_path == ".venv":
            venv_dir = service.cwd / ".venv"
            venv_python = venv_dir / "bin" / "python"
            if not venv_python.is_file():
                base_py = _find_pyenv_python(service.cwd) or sys.executable
                with open(log_path, "ab") as log_handle:
                    log_handle.write(f"\n[preview] creating virtualenv in {venv_dir}\n".encode("utf-8"))
                    venv_proc = subprocess.run(
                        [base_py, "-m", "venv", str(venv_dir)],
                        cwd=str(service.cwd),
                        stdin=subprocess.DEVNULL,
                        stdout=log_handle,
                        stderr=subprocess.STDOUT,
                        timeout=60.0,
                        check=False,
                    )
                if venv_proc.returncode != 0 or not venv_python.is_file():
                    raise RuntimeError(f"Failed to create virtualenv in {venv_dir}")
            old_py = service.cmd[0] if service.cmd else ""
            service.cmd = [str(venv_python) if tok == old_py else tok for tok in service.cmd]
            setup_cmd = [str(venv_python) if tok == old_py or tok.endswith("python") else tok for tok in setup_cmd]

        with open(log_path, "ab") as log_handle:
            log_handle.write(
                f"\n[preview] bootstrapping dependencies for {service.name}: {' '.join(setup_cmd)}\n".encode("utf-8")
            )
            setup_proc = subprocess.run(
                setup_cmd,
                cwd=str(service.cwd),
                stdin=subprocess.DEVNULL,
                stdout=log_handle,
                stderr=subprocess.STDOUT,
                timeout=180.0,
                check=False,
            )
        if setup_proc.returncode != 0:
            tail = ""
            try:
                tail = log_path.read_text(encoding="utf-8", errors="replace")[-500:]
            except OSError:
                pass
            raise RuntimeError(
                f"Dependency bootstrap failed ({setup_proc.returncode}) for {service.name}: {tail.strip()}"
            )

    def _spawn_and_wait(
        self,
        target_id: str,
        service: PreviewServiceSpec,
        log_path: Path,
        *,
        timeout_override: float | None = None,
    ) -> subprocess.Popen[bytes]:
        self._ensure_service_dependencies(service, log_path)
        proc_env = os.environ.copy()
        proc_env.update(service.env)

        log_handle = open(log_path, "ab")
        try:
            log_handle.write(
                f"\n[preview] starting {service.name} in {service.cwd} on port {service.port}: {' '.join(service.cmd)}\n".encode(
                    "utf-8"
                )
            )
            proc = subprocess.Popen(
                service.cmd,
                cwd=str(service.cwd),
                env=proc_env,
                stdin=subprocess.DEVNULL,
                stdout=log_handle,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        finally:
            log_handle.close()

        effective_timeout = timeout_override if timeout_override is not None else service.startup_timeout
        deadline = time.monotonic() + effective_timeout
        while time.monotonic() < deadline:
            if _is_port_open(service.port):
                return proc
            if proc.poll() is not None:
                tail = ""
                try:
                    tail = log_path.read_text(encoding="utf-8", errors="replace")[-500:]
                except OSError:
                    pass
                raise RuntimeError(
                    f"Preview process ({service.name}) exited early ({proc.returncode}) for {target_id}: {tail.strip()}"
                )
            time.sleep(0.08)

        self._terminate_pid(proc.pid)
        tail = ""
        try:
            tail = log_path.read_text(encoding="utf-8", errors="replace")[-300:]
        except OSError:
            pass
        suffix = f" ({tail.strip()})" if tail.strip() else ""
        raise RuntimeError(
            f"Preview process ({service.name}) for {target_id} did not listen on port {service.port} within {effective_timeout}s{suffix}"
        )

    def start_preview(
        self,
        target_id: str,
        app_dir: Path,
        *,
        project: str | None = None,
        task_id: str | None = None,
        port: int | None = None,
        startup_timeout: float | None = None,
        allow_placeholder: bool = True,
    ) -> dict[str, Any]:
        resolved_dir = Path(app_dir).expanduser().resolve()
        existing = self.get_preview(target_id)
        if (
            existing is not None
            and existing.get("status") == "running"
            and existing.get("app_dir") == str(resolved_dir)
            and (port is None or int(existing.get("port", 0)) == port)
        ):
            return existing

        if existing is not None:
            self.stop_preview(target_id)

        chosen_port = int(port) if port is not None else _allocate_free_port()
        plan = detect_preview_plan(resolved_dir, chosen_port)
        if plan is None and allow_placeholder:
            ensure_preview_config(resolved_dir, project_name=project or target_id)
            plan = detect_preview_plan(resolved_dir, chosen_port)
        if plan is None:
            raise RuntimeError(f"No runnable preview command detected in {resolved_dir}")

        safe_name = re.sub(r"[^A-Za-z0-9_.-]+", "_", target_id)
        log_path = Path(tempfile.gettempdir()) / f"orchestrator-preview-{safe_name}.log"

        started_companions: list[tuple[PreviewServiceSpec, subprocess.Popen[bytes]]] = []
        try:
            for comp in plan.companions:
                comp_proc = self._spawn_and_wait(
                    target_id,
                    comp,
                    log_path,
                    timeout_override=max(startup_timeout, comp.startup_timeout) if startup_timeout is not None else None,
                )
                started_companions.append((comp, comp_proc))

            primary_timeout = (
                max(startup_timeout, plan.primary.startup_timeout) if startup_timeout is not None else None
            )
            proc = self._spawn_and_wait(target_id, plan.primary, log_path, timeout_override=primary_timeout)
        except Exception:
            for _, comp_proc in started_companions:
                self._terminate_pid(comp_proc.pid)
            raise

        preview_path = f"/preview/{target_id}/"
        public_base = self._public_base_url()
        meta: dict[str, Any] = {
            "target_id": target_id,
            "port": chosen_port,
            "pid": proc.pid,
            "companion_pids": [cp.pid for _, cp in started_companions],
            "companions": [
                {"name": spec.name, "port": spec.port, "pid": cp.pid, "cwd": str(spec.cwd)}
                for spec, cp in started_companions
            ],
            "app_dir": str(resolved_dir),
            "cwd": str(plan.primary.cwd),
            "preview_kind": plan.source,
            "project": project,
            "task_id": task_id,
            "local_url": f"http://127.0.0.1:{chosen_port}",
            "preview_path": preview_path,
            "public_url": f"{public_base}{preview_path}",
            "status": "running",
        }
        self._client.hset(PREVIEWS_REDIS_KEY, target_id, json.dumps(meta))
        return meta

    @staticmethod
    def _reap_pid(pid: int) -> None:
        try:
            os.waitpid(pid, os.WNOHANG)
        except OSError:
            pass

    @classmethod
    def _terminate_pid(cls, pid: int) -> None:
        if not _is_pid_alive(pid):
            return
        try:
            os.killpg(pid, signal.SIGTERM)
        except OSError:
            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                return

        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline:
            cls._reap_pid(pid)
            if not _is_pid_alive(pid):
                return
            time.sleep(0.05)

        try:
            os.killpg(pid, signal.SIGKILL)
        except OSError:
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
        reap_deadline = time.monotonic() + 0.5
        while time.monotonic() < reap_deadline:
            cls._reap_pid(pid)
            if not _is_pid_alive(pid):
                return
            time.sleep(0.02)

    def stop_preview(self, target_id: str) -> bool:
        raw = self._client.hget(PREVIEWS_REDIS_KEY, target_id)
        if not raw:
            return False
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            data = {}
        pids: list[Any] = []
        if isinstance(data, dict):
            if data.get("pid"):
                pids.append(data["pid"])
            for cpid in data.get("companion_pids") or []:
                pids.append(cpid)
        for pid in pids:
            try:
                self._terminate_pid(int(pid))
            except (TypeError, ValueError):
                pass
        self._client.hdel(PREVIEWS_REDIS_KEY, target_id)
        return True

    def resolve_target_dir(
        self, target_id: str, projects_registry: ProjectRegistry
    ) -> tuple[Path | None, str | None, str | None]:
        """Resolve a project name or task_id to `(app_dir, project_name, task_id)`."""
        proj = projects_registry.get_by_name(target_id)
        if proj is not None and proj.repo_path.is_dir():
            return proj.repo_path, proj.name, None

        project_name: str | None = None
        winning_track: str | None = None
        try:
            project_name = self._client.hget("discord:task_projects", target_id)
            winning_track = self._client.hget("discord:task_winning_track", target_id)
        except sync_redis.RedisError:
            pass

        proj = projects_registry.get_by_name(project_name) if project_name else None
        if proj is None:
            for candidate in projects_registry.list_projects():
                if (candidate.repo_path / ".worktrees" / target_id).is_dir():
                    proj = candidate
                    break

        if proj is None:
            return None, None, None

        wt_root = proj.repo_path / ".worktrees" / target_id
        if wt_root.is_dir():
            preferred: list[str] = []
            if winning_track:
                preferred.append(winning_track)
            preferred.extend(["coordinator", "main"])
            for track in preferred:
                cand = wt_root / track
                if cand.is_dir():
                    return cand, proj.name, target_id
            for child in sorted(wt_root.iterdir()):
                if child.is_dir() and not child.name.startswith("."):
                    return child, proj.name, target_id

        if proj.repo_path.is_dir():
            return proj.repo_path, proj.name, target_id
        return None, None, None

    def verify_preview(
        self,
        target_id: str,
        *,
        screenshot_path: Path | None = None,
        timeout_sec: float = 25.0,
    ) -> dict[str, Any]:
        """Run live browser verification against a running preview and store the result in Redis."""
        info = self.get_preview(target_id)
        if not info or info.get("status") != "running":
            return {
                "passed": False,
                "url": "",
                "http_status": 0,
                "latency_ms": 0,
                "title": "",
                "assets_checked": 0,
                "failed_assets": [],
                "dom_text_len": 0,
                "interactive_elements": 0,
                "chrome_verified": False,
                "screenshot_path": None,
                "errors": [f"Preview `{target_id}` is not running."],
                "checked_at": datetime.now(timezone.utc).isoformat(),
            }

        public_url = str(info.get("public_url") or "").strip()
        local_url = str(info.get("local_url") or "").strip()
        target_url = public_url or local_url
        if public_url and local_url and public_url != local_url:
            try:
                probe = httpx.get(public_url, follow_redirects=False, timeout=4.0)
                if probe.status_code != 200:
                    target_url = local_url
            except httpx.HTTPError:
                target_url = local_url

        result = verify_preview_in_browser(
            target_url,
            screenshot_path=screenshot_path,
            timeout_sec=timeout_sec,
        )
        info["browser_verification"] = result
        try:
            self._client.hset(PREVIEWS_REDIS_KEY, target_id, json.dumps(info))
        except sync_redis.RedisError:
            pass
        return result


_BROWSER_VERIFY_KEYWORDS = (
    "browser verify",
    "verify in browser",
    "live browser",
    "browser verification",
    "e2e browser",
    "visual verify",
    "check in browser",
    "test in browser",
)
_WEB_UI_BUILD_RE = re.compile(
    r"\b(?:"
    r"website"
    r"|web[\s-]+app"
    r"|webapp"
    r"|landing\s+page"
    r"|frontend"
    r"|front[\s-]+end"
    r"|dashboard"
    r"|web[\s-]+ui"
    r"|web[\s-]+interface"
    r")\b",
    re.IGNORECASE,
)
_SKIP_BROWSER_VERIFY_RE = re.compile(
    r"\b(?:"
    r"skip\s+(?:the\s+)?browser(?:\s+verif(?:y|ication))?"
    r"|no\s+browser(?:\s+verif(?:y|ication))?"
    r"|without\s+(?:a\s+|the\s+)?browser(?:\s+verif(?:y|ication))?"
    r"|(?:don'?t|do\s+not)\s+(?:verify|check|test)\s+(?:it\s+|this\s+)?in\s+(?:the\s+|a\s+)?browser"
    r")\b",
    re.IGNORECASE,
)
_ASSET_ATTR_RE = re.compile(
    r"""<(?:script\b[^>]*\bsrc|link\b[^>]*\brel=["']?stylesheet["']?[^>]*\bhref|link\b[^>]*\bhref=["'][^"']+["'][^>]*\brel=["']?stylesheet["']?)[^>]*?=["']([^"']+)["']""",
    re.IGNORECASE,
)
_SCRIPT_SRC_RE = re.compile(r"""<script\b[^>]*\bsrc=["']([^"']+)["']""", re.IGNORECASE)
_STYLE_HREF_RE = re.compile(r"""<link\b[^>]*\bhref=["']([^"']+\.css(?:\?[^"']*)?)["']""", re.IGNORECASE)
_TITLE_RE = re.compile(r"<title\b[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)
_TAG_STRIP_RE = re.compile(r"<(?:script|style)\b[^>]*>.*?</(?:script|style)>|<[^>]+>", re.IGNORECASE | re.DOTALL)
_INTERACTIVE_RE = re.compile(r"<(?:button|a|input|textarea|select|form)\b", re.IGNORECASE)


def should_browser_verify(prompt: str, explicit_flag: Any = None) -> bool:
    """Return True if live browser verification was explicitly requested or implied by the prompt."""
    if isinstance(explicit_flag, bool):
        return explicit_flag
    if isinstance(explicit_flag, str) and explicit_flag.strip():
        val = explicit_flag.strip().lower()
        if val in {"1", "true", "yes", "on", "browser"}:
            return True
        if val in {"0", "false", "no", "off", "none"}:
            return False
    text = prompt or ""
    if _SKIP_BROWSER_VERIFY_RE.search(text):
        return False
    lowered = text.lower()
    if any(kw in lowered for kw in _BROWSER_VERIFY_KEYWORDS):
        return True
    return bool(_WEB_UI_BUILD_RE.search(text))


def _find_chrome_binary() -> str | None:
    candidates = [
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        shutil.which("google-chrome"),
        shutil.which("chromium"),
        shutil.which("chromium-browser"),
    ]
    for cand in candidates:
        if cand and Path(cand).is_file():
            return str(cand)
    return None


def _chrome_launch_prefix(chrome_bin: str) -> list[str]:
    """Ensure Chrome launches arm64-native on Apple Silicon even from a Rosetta Python venv."""
    if sys.platform == "darwin" and shutil.which("arch") and Path("/usr/bin/arch").exists():
        try:
            if subprocess.run(["/usr/bin/arch", "-arm64", "/usr/bin/true"], capture_output=True, check=False).returncode == 0:
                return ["/usr/bin/arch", "-arm64", chrome_bin]
        except OSError:
            pass
    return [chrome_bin]


def verify_preview_in_browser(
    url: str,
    *,
    screenshot_path: Path | None = None,
    timeout_sec: float = 25.0,
) -> dict[str, Any]:
    """Verify a live prototype URL via HTTP/asset checks and headless Chrome DOM + screenshot capture."""
    errors: list[str] = []
    failed_assets: list[str] = []
    assets_checked = 0
    http_status = 0
    latency_ms = 0
    html_text = ""
    title = ""
    dom_text_len = 0
    interactive_elements = 0
    chrome_verified = False
    saved_shot: str | None = None

    started = time.monotonic()
    try:
        with httpx.Client(follow_redirects=True, timeout=min(10.0, timeout_sec)) as client:
            resp = client.get(url)
            http_status = resp.status_code
            latency_ms = int((time.monotonic() - started) * 1000)
            html_text = resp.text or ""
            if http_status != 200:
                errors.append(f"HTTP {http_status} from {url}")
            if not html_text.strip():
                errors.append("Empty response body")
            if "Traceback (most recent call last)" in html_text or "502 Bad Gateway" in html_text:
                errors.append("Server error page detected in HTML body")

            parsed_base = urlparse(str(resp.url))
            raw_assets = list(dict.fromkeys(_SCRIPT_SRC_RE.findall(html_text) + _STYLE_HREF_RE.findall(html_text)))
            for asset in raw_assets[:12]:
                if asset.startswith(("data:", "javascript:", "mailto:")):
                    continue
                resolved = urljoin(str(resp.url), asset)
                if urlparse(resolved).netloc != parsed_base.netloc:
                    continue
                assets_checked += 1
                try:
                    a_resp = client.get(resolved)
                    if a_resp.status_code >= 400:
                        failed_assets.append(f"{asset} (HTTP {a_resp.status_code})")
                except httpx.HTTPError as exc:
                    failed_assets.append(f"{asset} ({type(exc).__name__})")
    except httpx.HTTPError as exc:
        latency_ms = int((time.monotonic() - started) * 1000)
        errors.append(f"HTTP request failed: {exc}")

    if failed_assets:
        errors.append(f"Failed assets: {', '.join(failed_assets[:3])}")

    title_match = _TITLE_RE.search(html_text)
    if title_match:
        title = re.sub(r"\s+", " ", title_match.group(1)).strip()[:120]

    chrome_bin = _find_chrome_binary()
    if chrome_bin and http_status == 200:
        with tempfile.TemporaryDirectory(prefix="orch-chrome-") as chrome_profile:
            chrome_base_args = [
                *_chrome_launch_prefix(chrome_bin),
                "--headless=new",
                "--disable-gpu",
                "--no-first-run",
                "--no-default-browser-check",
                f"--user-data-dir={chrome_profile}",
                "--window-size=1280,800",
            ]
            dom_file = Path(chrome_profile) / "dom.html"
            try:
                with dom_file.open("wb") as dom_fh:
                    dom_proc = subprocess.run(
                        [*chrome_base_args, "--dump-dom", url],
                        stdin=subprocess.DEVNULL,
                        stdout=dom_fh,
                        stderr=subprocess.DEVNULL,
                        timeout=min(20.0, timeout_sec),
                        check=False,
                    )
                dom_text = dom_file.read_text(encoding="utf-8", errors="ignore") if dom_file.is_file() else ""
                if dom_proc.returncode == 0 and dom_text.strip():
                    chrome_verified = True
                    dom = dom_text
                    dom_title = _TITLE_RE.search(dom)
                    if dom_title:
                        title = re.sub(r"\s+", " ", dom_title.group(1)).strip()[:120]
                    visible = re.sub(r"\s+", " ", _TAG_STRIP_RE.sub(" ", dom)).strip()
                    dom_text_len = len(visible)
                    interactive_elements = len(_INTERACTIVE_RE.findall(dom))
                    if dom_text_len == 0:
                        errors.append("Headless Chrome rendered an empty DOM body")
            except (OSError, subprocess.TimeoutExpired) as exc:
                errors.append(f"Headless Chrome DOM check failed: {exc}")

            if screenshot_path is not None:
                try:
                    screenshot_path.parent.mkdir(parents=True, exist_ok=True)
                    shot_proc = subprocess.run(
                        [*chrome_base_args, f"--screenshot={screenshot_path}", url],
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=min(15.0, timeout_sec),
                        check=False,
                    )
                    if shot_proc.returncode == 0 and screenshot_path.is_file() and screenshot_path.stat().st_size > 0:
                        saved_shot = str(screenshot_path)
                except (OSError, subprocess.TimeoutExpired):
                    pass
    elif html_text:
        visible = re.sub(r"\s+", " ", _TAG_STRIP_RE.sub(" ", html_text)).strip()
        dom_text_len = len(visible)
        interactive_elements = len(_INTERACTIVE_RE.findall(html_text))

    passed = http_status == 200 and not failed_assets and not errors and dom_text_len > 0
    return {
        "passed": passed,
        "url": url,
        "http_status": http_status,
        "latency_ms": latency_ms,
        "title": title,
        "assets_checked": assets_checked,
        "failed_assets": failed_assets,
        "dom_text_len": dom_text_len,
        "interactive_elements": interactive_elements,
        "chrome_verified": chrome_verified,
        "screenshot_path": saved_shot,
        "errors": errors,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }
