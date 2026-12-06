"""Preview Manager and SPA HTML path-prefix rewriter for prototype apps."""

from __future__ import annotations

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


def _find_python_executable(app_dir: Path) -> str:
    app_venv = app_dir / ".venv" / "bin" / "python"
    if app_venv.is_file() and os.access(app_venv, os.X_OK):
        return str(app_venv)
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


def detect_preview_command(app_dir: Path, port: int) -> tuple[list[str], dict[str, str]] | None:
    """Detect how to launch a prototype app in `app_dir` on `port`.

    Checks in order:
    1. `.orchestrator/preview.json` (`cmd`, `env`)
    2. `app.py` or `<pkg>/__main__.py`
    3. `package.json` (`scripts.dev` or `scripts.start`)
    4. `static/index.html` or `index.html` (`python -m http.server <port>`)
    """
    if not app_dir.is_dir():
        return None

    base_env: dict[str, str] = {
        "PORT": str(port),
        "APP_PORT": str(port),
        "CHIRP_PORT": str(port),
        "HOST": "127.0.0.1",
    }

    # 1. Explicit .orchestrator/preview.json
    preview_cfg = app_dir / ".orchestrator" / "preview.json"
    if preview_cfg.is_file():
        try:
            raw = json.loads(preview_cfg.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            raw = {}
        raw_cmd = raw.get("cmd")
        if isinstance(raw_cmd, str) and raw_cmd.strip():
            cmd = [part.replace("{port}", str(port)) for part in shlex.split(raw_cmd)]
        elif isinstance(raw_cmd, list) and raw_cmd:
            cmd = [str(part).replace("{port}", str(port)) for part in raw_cmd]
        else:
            cmd = []
        if cmd:
            env = dict(base_env)
            raw_env = raw.get("env")
            if isinstance(raw_env, dict):
                for k, v in raw_env.items():
                    env[str(k)] = str(v).replace("{port}", str(port))
            return cmd, env

    # 2. Python app.py or <pkg>/__main__.py
    python_exe = _find_python_executable(app_dir)
    pkg_mains = _find_package_mains(app_dir)
    app_py = app_dir / "app.py"
    if app_py.is_file():
        cmd = [python_exe, str(app_py)]
        if _file_mentions_port_flag(app_py) or any(_file_mentions_port_flag(m) for m in pkg_mains):
            cmd.extend(["--port", str(port)])
        env = dict(base_env)
        env["PYTHONPATH"] = str(app_dir)
        return cmd, env

    if pkg_mains:
        main_file = pkg_mains[0]
        cmd = [python_exe, "-m", main_file.parent.name]
        if _file_mentions_port_flag(main_file):
            cmd.extend(["--port", str(port)])
        env = dict(base_env)
        env["PYTHONPATH"] = str(app_dir)
        return cmd, env

    # 3. Node package.json (scripts.dev / scripts.start)
    pkg_json = app_dir / "package.json"
    if pkg_json.is_file():
        try:
            pkg_data = json.loads(pkg_json.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            pkg_data = {}
        scripts = pkg_data.get("scripts")
        if isinstance(scripts, dict):
            for script_name in ("dev", "start"):
                if isinstance(scripts.get(script_name), str) and scripts[script_name].strip():
                    npm_bin = shutil.which("npm") or "npm"
                    return [npm_bin, "run", script_name], dict(base_env)

    # 4. Static HTML fallback
    static_index = app_dir / "static" / "index.html"
    if static_index.is_file():
        return [
            sys.executable,
            "-m",
            "http.server",
            str(port),
            "--bind",
            "127.0.0.1",
            "--directory",
            str(app_dir / "static"),
        ], dict(base_env)

    root_index = app_dir / "index.html"
    if root_index.is_file():
        return [
            sys.executable,
            "-m",
            "http.server",
            str(port),
            "--bind",
            "127.0.0.1",
            "--directory",
            str(app_dir),
        ], dict(base_env)

    return None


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
        return pid > 0 and port > 0 and _is_pid_alive(pid) and _is_port_open(port)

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

    def start_preview(
        self,
        target_id: str,
        app_dir: Path,
        *,
        project: str | None = None,
        task_id: str | None = None,
        port: int | None = None,
        startup_timeout: float = 8.0,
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
        detected = detect_preview_command(resolved_dir, chosen_port)
        if detected is None:
            raise RuntimeError(f"No runnable preview command detected in {resolved_dir}")

        cmd, extra_env = detected
        proc_env = os.environ.copy()
        proc_env.update(extra_env)

        safe_name = re.sub(r"[^A-Za-z0-9_.-]+", "_", target_id)
        log_path = Path(tempfile.gettempdir()) / f"orchestrator-preview-{safe_name}.log"
        log_handle = open(log_path, "ab")
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=str(resolved_dir),
                env=proc_env,
                stdin=subprocess.DEVNULL,
                stdout=log_handle,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        finally:
            log_handle.close()

        deadline = time.monotonic() + startup_timeout
        while time.monotonic() < deadline:
            if _is_port_open(chosen_port):
                break
            if proc.poll() is not None:
                tail = ""
                try:
                    tail = log_path.read_text(encoding="utf-8", errors="replace")[-500:]
                except OSError:
                    pass
                raise RuntimeError(
                    f"Preview process exited early ({proc.returncode}) for {target_id}: {tail.strip()}"
                )
            time.sleep(0.08)
        else:
            self._terminate_pid(proc.pid)
            raise RuntimeError(
                f"Preview process for {target_id} did not listen on port {chosen_port} within {startup_timeout}s"
            )

        preview_path = f"/preview/{target_id}/"
        public_base = self._public_base_url()
        meta: dict[str, Any] = {
            "target_id": target_id,
            "port": chosen_port,
            "pid": proc.pid,
            "app_dir": str(resolved_dir),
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
    def _terminate_pid(pid: int) -> None:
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

    def stop_preview(self, target_id: str) -> bool:
        raw = self._client.hget(PREVIEWS_REDIS_KEY, target_id)
        if not raw:
            return False
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            data = {}
        pid = data.get("pid") if isinstance(data, dict) else None
        if pid:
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
                probe = httpx.get(public_url, follow_redirects=True, timeout=4.0)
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
    """Return True if live browser verification was explicitly requested or implied in the prompt."""
    if isinstance(explicit_flag, bool):
        return explicit_flag
    if isinstance(explicit_flag, str) and explicit_flag.strip():
        val = explicit_flag.strip().lower()
        if val in {"1", "true", "yes", "on", "browser"}:
            return True
        if val in {"0", "false", "no", "off", "none"}:
            return False
    lowered = (prompt or "").lower()
    return any(kw in lowered for kw in _BROWSER_VERIFY_KEYWORDS)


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
