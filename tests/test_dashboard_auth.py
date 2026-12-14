from __future__ import annotations

import threading
import time
from http.server import ThreadingHTTPServer
from urllib.parse import urlencode

import httpx

from orchestrator.web_dashboard import (
    _AUTH_COOKIE_NAME,
    _make_auth_token,
    _sanitize_next_path,
    _verify_auth_token,
    make_handler,
)


def _start_test_server(
    auth_password: str = "",
    login_max_attempts: int = 10,
    login_window_sec: float = 300.0,
):
    handler = make_handler(
        "redis://127.0.0.1:6379/0",
        auth_password=auth_password,
        login_max_attempts=login_max_attempts,
        login_window_sec=login_window_sec,
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    return server, f"http://127.0.0.1:{port}"


def test_token_roundtrip_and_expiry():
    now = 1_700_000_000.0
    tok = _make_auth_token("s3cret", now=now)
    assert _verify_auth_token(tok, "s3cret", now=now + 60)
    assert not _verify_auth_token(tok, "wrong", now=now + 60)
    assert not _verify_auth_token(tok, "s3cret", now=now + 31 * 24 * 3600)
    assert not _verify_auth_token("v1.bad.sig", "s3cret", now=now)


def test_sanitize_next_path_blocks_open_redirects():
    assert _sanitize_next_path("/projects/pace703") == "/projects/pace703"
    assert _sanitize_next_path("/preview/pace703/?athleteId=2") == "/preview/pace703/?athleteId=2"
    assert _sanitize_next_path("//evil.com") == "/"
    assert _sanitize_next_path("https://evil.com/x") == "/"
    assert _sanitize_next_path("/login?next=/foo") == "/"
    assert _sanitize_next_path("/logout") == "/"


def test_external_requests_require_login_and_localhost_bypasses():
    server, base = _start_test_server(auth_password="test-mc-password")
    try:
        ext_headers = {"CF-Connecting-IP": "203.0.113.10", "X-Forwarded-Proto": "https"}
        with httpx.Client(follow_redirects=False) as client:
            # 1. Direct localhost bypasses auth
            r_local = client.get(f"{base}/api/previews")
            assert r_local.status_code == 200

            # 2. External browser GET redirects to /login with safe next
            r_redir = client.get(f"{base}/projects/pace703", headers=ext_headers)
            assert r_redir.status_code == 302
            assert r_redir.headers["location"] == "/login?next=/projects/pace703"

            # 3. External API GET returns 401 JSON
            r_api = client.get(f"{base}/api/previews", headers=ext_headers)
            assert r_api.status_code == 401
            assert r_api.json()["ok"] is False

            # 4. Wrong password returns 401
            r_bad = client.post(
                f"{base}/login",
                headers={**ext_headers, "Content-Type": "application/x-www-form-urlencoded"},
                content=urlencode({"password": "nope", "next": "/projects/pace703"}),
            )
            assert r_bad.status_code == 401
            assert "Incorrect password" in r_bad.text

            # 5. Correct password sets HttpOnly Secure cookie and redirects to next
            r_ok = client.post(
                f"{base}/login",
                headers={**ext_headers, "Content-Type": "application/x-www-form-urlencoded"},
                content=urlencode({"password": "test-mc-password", "next": "/projects/pace703"}),
            )
            assert r_ok.status_code == 303
            assert r_ok.headers["location"] == "/projects/pace703"
            set_cookie = r_ok.headers.get("set-cookie", "")
            assert f"{_AUTH_COOKIE_NAME}=" in set_cookie
            assert "HttpOnly" in set_cookie
            assert "Secure" in set_cookie
            cookie_val = r_ok.cookies.get(_AUTH_COOKIE_NAME)
            assert cookie_val

            # 6. Authenticated external API call succeeds
            r_authed = client.get(
                f"{base}/api/previews",
                headers={**ext_headers, "Cookie": f"{_AUTH_COOKIE_NAME}={cookie_val}"},
            )
            assert r_authed.status_code == 200

            # 7. Logout clears cookie
            r_out = client.get(
                f"{base}/logout",
                headers={**ext_headers, "Cookie": f"{_AUTH_COOKIE_NAME}={cookie_val}"},
            )
            assert r_out.status_code == 303
            assert "Max-Age=0" in r_out.headers.get("set-cookie", "")
    finally:
        server.shutdown()
        server.server_close()


def test_login_rate_limiting_per_ip_and_reset_on_success():
    server, base = _start_test_server(
        auth_password="test-mc-password",
        login_max_attempts=3,
        login_window_sec=60.0,
    )
    try:
        ip_a = {
            "CF-Connecting-IP": "198.51.100.10",
            "X-Forwarded-Proto": "https",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        ip_b = {
            "CF-Connecting-IP": "198.51.100.20",
            "X-Forwarded-Proto": "https",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        with httpx.Client(follow_redirects=False) as client:
            # 3 failed attempts from IP A -> 401
            for _ in range(3):
                r = client.post(f"{base}/login", headers=ip_a, content=urlencode({"password": "wrong"}))
                assert r.status_code == 401

            # 4th attempt from IP A -> 429 even with the correct password
            r_blocked = client.post(
                f"{base}/login",
                headers=ip_a,
                content=urlencode({"password": "test-mc-password"}),
            )
            assert r_blocked.status_code == 429
            assert int(r_blocked.headers.get("retry-after", "0")) >= 1
            assert "Too many failed login attempts" in r_blocked.text

            # IP B is unaffected: 2 failures + 1 success clears its counter
            for _ in range(2):
                assert (
                    client.post(f"{base}/login", headers=ip_b, content=urlencode({"password": "wrong"})).status_code
                    == 401
                )
            r_ok = client.post(
                f"{base}/login",
                headers=ip_b,
                content=urlencode({"password": "test-mc-password"}),
            )
            assert r_ok.status_code == 303

            # After successful login, IP B can fail twice again without hitting 429
            for _ in range(2):
                assert (
                    client.post(f"{base}/login", headers=ip_b, content=urlencode({"password": "wrong"})).status_code
                    == 401
                )
    finally:
        server.shutdown()
        server.server_close()
