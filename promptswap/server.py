"""HTTP API and static web server for PromptSwap."""

from __future__ import annotations

import argparse
import http.cookies
import json
import mimetypes
import os
import re
import secrets
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from promptswap.store import (
    VALID_CATEGORIES,
    VALID_MODELS,
    ConflictError,
    NotFoundError,
    PromptSwapStore,
    ValidationError,
)

STATIC_DIR = Path(__file__).resolve().parent / "static"
MAX_BODY_BYTES = 128 * 1024

_APP_DETAIL_RE = re.compile(r"^/api/apps/([a-z0-9-]+)$")
_APP_PROMPTS_RE = re.compile(r"^/api/apps/([a-z0-9-]+)/prompts$")
_APP_CANONICAL_RE = re.compile(r"^/api/apps/([a-z0-9-]+)/canonical$")
_PROMPT_VOTE_RE = re.compile(r"^/api/prompts/(\d+)/vote$")
_PROMPT_ENDORSE_RE = re.compile(r"^/api/prompts/(\d+)/endorse-canonical$")
_PROMPT_COPY_RE = re.compile(r"^/api/prompts/(\d+)/copy$")


class PromptSwapHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        store: PromptSwapStore,
    ) -> None:
        self.store = store
        super().__init__(server_address, PromptSwapHandler)


class PromptSwapHandler(BaseHTTPRequestHandler):
    server: PromptSwapHTTPServer

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        if os.environ.get("PROMPTSWAP_QUIET") == "1":
            return
        super().log_message(format, *args)

    def _get_voter_id(self) -> tuple[str, str | None]:
        header_id = (self.headers.get("X-Voter-Id") or "").strip()
        if header_id and len(header_id) <= 80:
            return header_id, None

        raw_cookie = self.headers.get("Cookie") or ""
        if raw_cookie:
            jar = http.cookies.SimpleCookie()
            try:
                jar.load(raw_cookie)
                if "promptswap_voter" in jar:
                    val = jar["promptswap_voter"].value.strip()
                    if val and len(val) <= 80:
                        return val, None
            except http.cookies.CookieError:
                pass

        generated = f"v_{secrets.token_hex(12)}"
        return generated, generated

    def _send_json(
        self,
        status: int,
        payload: dict[str, Any],
        *,
        set_voter_cookie: str | None = None,
    ) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "same-origin")
        if set_voter_cookie:
            self.send_header(
                "Set-Cookie",
                f"promptswap_voter={set_voter_cookie}; Path=/; SameSite=Lax; Max-Age=31536000",
            )
        self.end_headers()
        self.wfile.write(body)

    def _send_bytes(
        self,
        status: int,
        body: bytes,
        content_type: str,
        *,
        cache_control: str = "no-cache",
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", cache_control)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "same-origin")
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        raw_len = self.headers.get("Content-Length")
        if not raw_len:
            return {}
        try:
            length = int(raw_len)
        except ValueError as exc:
            raise ValidationError("Invalid Content-Length header.") from exc
        if length < 0 or length > MAX_BODY_BYTES:
            raise ValidationError("Request body exceeds size limit.")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValidationError("Invalid JSON request body.") from exc
        if not isinstance(data, dict):
            raise ValidationError("JSON body must be an object.")
        return data

    def _serve_static(self, rel_path: str) -> None:
        target = (STATIC_DIR / rel_path.lstrip("/")).resolve()
        try:
            target.relative_to(STATIC_DIR.resolve())
        except ValueError:
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "Forbidden"})
            return
        if not target.is_file():
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "File not found"})
            return
        mime, _ = mimetypes.guess_type(str(target))
        if mime is None:
            mime = "application/octet-stream"
        if mime.startswith("text/") or mime in ("application/javascript", "image/svg+xml"):
            mime = f"{mime}; charset=utf-8"
        self._send_bytes(HTTPStatus.OK, target.read_bytes(), mime)

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = unquote(parsed.path)
        query = parse_qs(parsed.query)
        voter_id, new_cookie = self._get_voter_id()

        try:
            if path == "/healthz":
                self._send_json(HTTPStatus.OK, {"status": "ok"})
                return

            if path == "/api/meta":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "categories": list(VALID_CATEGORIES),
                        "models": list(VALID_MODELS),
                        "voter_id": voter_id,
                    },
                    set_voter_cookie=new_cookie,
                )
                return

            if path == "/api/apps":
                q = (query.get("q") or [""])[0]
                category = (query.get("category") or [""])[0]
                sort = (query.get("sort") or ["popular"])[0]
                payload = self.server.store.list_apps(
                    query=q, category=category, sort=sort, voter_id=voter_id
                )
                payload["categories_all"] = list(VALID_CATEGORIES)
                payload["models_all"] = list(VALID_MODELS)
                self._send_json(HTTPStatus.OK, payload, set_voter_cookie=new_cookie)
                return

            m_app = _APP_DETAIL_RE.match(path)
            if m_app:
                slug = m_app.group(1)
                prompt_sort = (query.get("sort") or ["top"])[0]
                payload = self.server.store.get_app(
                    slug, prompt_sort=prompt_sort, voter_id=voter_id
                )
                self._send_json(HTTPStatus.OK, payload, set_voter_cookie=new_cookie)
                return

            if path == "/favicon.ico":
                self.send_response(HTTPStatus.NO_CONTENT)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return

            if path in ("/", "/index.html"):
                self._serve_static("index.html")
                return

            if path.startswith("/static/"):
                self._serve_static(path[len("/static/") :])
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
        except NotFoundError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
        except ValidationError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = unquote(parsed.path)
        voter_id, new_cookie = self._get_voter_id()

        try:
            body = self._read_json_body()

            if path == "/api/apps":
                app_data = self.server.store.create_app(
                    name=str(body.get("name", "")),
                    category=str(body.get("category", "Productivity")),
                    tagline=str(body.get("tagline", "")),
                    monthly_cost=body.get("monthly_cost", 0),
                    website_domain=str(body.get("website_domain", "")),
                    initial_prompt=body.get("initial_prompt")
                    if isinstance(body.get("initial_prompt"), dict)
                    else None,
                    voter_id=voter_id,
                )
                self._send_json(HTTPStatus.CREATED, app_data, set_voter_cookie=new_cookie)
                return

            m_prompts = _APP_PROMPTS_RE.match(path)
            if m_prompts:
                slug = m_prompts.group(1)
                forked_raw = body.get("forked_from_id")
                forked_id = int(forked_raw) if forked_raw not in (None, "", 0) else None
                result = self.server.store.create_prompt(
                    app_slug=slug,
                    title=str(body.get("title", "")),
                    summary=str(body.get("summary", "")),
                    prompt_body=str(body.get("prompt_body", "")),
                    target_model=str(body.get("target_model", "Any LLM")),
                    replaces_features=body.get("replaces_features"),
                    author=str(body.get("author", "community")),
                    forked_from_id=forked_id,
                    voter_id=voter_id,
                )
                self._send_json(HTTPStatus.CREATED, result, set_voter_cookie=new_cookie)
                return

            m_canon = _APP_CANONICAL_RE.match(path)
            if m_canon:
                slug = m_canon.group(1)
                raw_pid = body.get("prompt_id")
                prompt_id = int(raw_pid) if raw_pid is not None else None
                app_data = self.server.store.set_pinned_canonical(
                    app_slug=slug, prompt_id=prompt_id, voter_id=voter_id
                )
                self._send_json(HTTPStatus.OK, app_data, set_voter_cookie=new_cookie)
                return

            m_vote = _PROMPT_VOTE_RE.match(path)
            if m_vote:
                prompt_id = int(m_vote.group(1))
                try:
                    value = int(body.get("value"))
                except (TypeError, ValueError) as exc:
                    raise ValidationError("Vote value must be -1, 0, or 1.") from exc
                result = self.server.store.vote_prompt(
                    prompt_id=prompt_id, voter_id=voter_id, value=value
                )
                self._send_json(HTTPStatus.OK, result, set_voter_cookie=new_cookie)
                return

            m_endorse = _PROMPT_ENDORSE_RE.match(path)
            if m_endorse:
                prompt_id = int(m_endorse.group(1))
                result = self.server.store.toggle_canonical_endorsement(
                    prompt_id=prompt_id, voter_id=voter_id
                )
                self._send_json(HTTPStatus.OK, result, set_voter_cookie=new_cookie)
                return

            m_copy = _PROMPT_COPY_RE.match(path)
            if m_copy:
                prompt_id = int(m_copy.group(1))
                result = self.server.store.increment_copy_count(prompt_id)
                self._send_json(HTTPStatus.OK, result, set_voter_cookie=new_cookie)
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
        except NotFoundError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
        except ConflictError as exc:
            self._send_json(HTTPStatus.CONFLICT, {"error": str(exc)})
        except ValidationError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})


def resolve_port(cli_port: int | None = None) -> int:
    if cli_port is not None:
        return cli_port
    for env_key in ("PORT", "APP_PORT"):
        raw = os.environ.get(env_key)
        if raw and raw.strip().isdigit():
            return int(raw.strip())
    return 8000


def create_server(
    host: str = "127.0.0.1",
    port: int = 8000,
    db_path: str | Path | None = None,
) -> PromptSwapHTTPServer:
    resolved_db = (
        Path(db_path)
        if db_path is not None
        else Path(
            os.environ.get(
                "PROMPTSWAP_DB",
                str(Path(__file__).resolve().parent.parent / "data" / "promptswap.db"),
            )
        )
    )
    store = PromptSwapStore(resolved_db, seed=True)
    return PromptSwapHTTPServer((host, port), store)


def run_server(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run the PromptSwap web application.")
    parser.add_argument("--host", default=os.environ.get("HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--db", default=None, help="Path to SQLite database file.")
    args = parser.parse_args(argv)

    port = resolve_port(args.port)
    server = create_server(host=args.host, port=port, db_path=args.db)
    print(f"PromptSwap listening on http://{args.host}:{server.server_address[1]}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        server.store.close()
