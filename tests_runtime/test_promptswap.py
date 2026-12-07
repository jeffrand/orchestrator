"""Comprehensive store and HTTP API tests for PromptSwap."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from promptswap.server import create_server, resolve_port
from promptswap.store import ConflictError, PromptSwapStore, ValidationError, extract_variables


def _http_json(
    url: str,
    *,
    method: str = "GET",
    payload: dict | None = None,
    voter_id: str | None = None,
) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if voter_id is not None:
        headers["X-Voter-Id"] = voter_id
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


@pytest.fixture()
def store(tmp_path: Path):
    s = PromptSwapStore(tmp_path / "test.db", seed=True)
    yield s
    s.close()


@pytest.fixture()
def live_server(tmp_path: Path):
    srv = create_server(host="127.0.0.1", port=0, db_path=tmp_path / "api.db")
    port = srv.server_address[1]
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{port}"
    srv.shutdown()
    srv.server_close()
    srv.store.close()


def test_seed_has_many_prompts_per_app_and_canonical_resolution(store: PromptSwapStore) -> None:
    listing = store.list_apps()
    assert listing["stats"]["app_count"] >= 8
    assert listing["stats"]["prompt_count"] >= 20
    for app in listing["apps"]:
        assert app["prompt_count"] >= 2
        assert app["canonical_prompt"] is not None
        assert app["canonical_mode"] == "auto"

    grammarly = store.get_app("grammarly")
    assert grammarly["prompt_count"] == 3
    assert grammarly["canonical_prompt"]["is_canonical"] is True
    assert grammarly["canonical_prompt"]["canonical_source"] == "auto"
    assert len(grammarly["alternatives"]) == 2
    assert all(not p["is_canonical"] for p in grammarly["alternatives"])


def test_extract_variables_deduplicates_in_order() -> None:
    body = "Rewrite {{your_text}} for {{audience}} using {{tone}} and keep {{your_text}} clear."
    assert extract_variables(body) == ["your_text", "audience", "tone"]


def test_many_prompts_voting_and_auto_canonical_dethroning(tmp_path: Path) -> None:
    s = PromptSwapStore(tmp_path / "fresh.db", seed=False)
    try:
        app = s.create_app(
            name="Expensify",
            category="Finance",
            tagline="Extract receipts into clean expense spreadsheets.",
            monthly_cost=9,
            initial_prompt={
                "title": "Basic Receipt Parser",
                "summary": "Extracts merchant, date, and amount.",
                "prompt_body": "Parse {{receipt_text}} into merchant, date, category, and USD total.",
                "author": "alice",
            },
            voter_id="alice",
        )
        assert app["prompt_count"] == 1
        p1_id = app["canonical_prompt"]["id"]
        assert app["canonical_prompt"]["score"] == 1

        # Add a competing second prompt to the same app (forked from p1)
        res2 = s.create_prompt(
            app_slug="expensify",
            title="Multi-Currency Receipt & Policy Auditor",
            summary="Parses receipts, converts currency, and flags policy violations.",
            prompt_body="Parse {{receipt_text}}, convert to {{base_currency}}, and flag out-of-policy items.",
            replaces_features=["OCR parsing", "FX conversion", "Policy check"],
            author="bob",
            forked_from_id=p1_id,
            voter_id="bob",
        )
        p2_id = res2["prompt"]["id"]
        assert res2["prompt"]["forked_from_id"] == p1_id
        assert res2["prompt"]["forked_from_title"] == "Basic Receipt Parser"
        assert res2["app"]["prompt_count"] == 2
        # Tied at score=1 -> earlier prompt p1 remains canonical
        assert res2["app"]["canonical_prompt_id"] == p1_id

        # Third voter upvotes p2 -> p2 overtakes p1 and automatically becomes Canonical!
        vote_res = s.vote_prompt(prompt_id=p2_id, voter_id="carol", value=1)
        assert vote_res["canonical_changed"] is True
        assert vote_res["app"]["canonical_prompt_id"] == p2_id
        assert vote_res["prompt"]["score"] == 2
        assert vote_res["prompt"]["is_canonical"] is True

        # Carol toggles her upvote off -> tie restored -> p1 reclaims canonical
        toggle_off = s.vote_prompt(prompt_id=p2_id, voter_id="carol", value=1)
        assert toggle_off["prompt"]["score"] == 1
        assert toggle_off["prompt"]["user_vote"] == 0
        assert toggle_off["canonical_changed"] is True
        assert toggle_off["app"]["canonical_prompt_id"] == p1_id

        # Canonical endorsement tie-breaker: carol endorses p2 as canonical while scores are tied at 1
        endorse = s.toggle_canonical_endorsement(prompt_id=p2_id, voter_id="carol")
        assert endorse["prompt"]["canonical_votes"] == 1
        assert endorse["prompt"]["user_endorsed_canonical"] is True
        assert endorse["canonical_changed"] is True
        assert endorse["app"]["canonical_prompt_id"] == p2_id

        # Endorsing p1 moves carol's single per-app canonical endorsement from p2 -> p1
        move_endorse = s.toggle_canonical_endorsement(prompt_id=p1_id, voter_id="carol")
        assert move_endorse["app"]["canonical_prompt_id"] == p1_id
        p2_after = next(p for p in move_endorse["app"]["prompts"] if p["id"] == p2_id)
        assert p2_after["canonical_votes"] == 0

        # Explicit pin overrides auto-voting even if p2 is downvoted
        s.vote_prompt(prompt_id=p2_id, voter_id="dave", value=-1)
        pinned = s.set_pinned_canonical(app_slug="expensify", prompt_id=p2_id)
        assert pinned["canonical_mode"] == "pinned"
        assert pinned["canonical_prompt_id"] == p2_id
        assert pinned["canonical_prompt"]["canonical_source"] == "pinned"

        # Unpinning reverts cleanly to Auto (p1 wins again)
        unpinned = s.set_pinned_canonical(app_slug="expensify", prompt_id=None)
        assert unpinned["canonical_mode"] == "auto"
        assert unpinned["canonical_prompt_id"] == p1_id
    finally:
        s.close()


def test_validation_and_conflict_errors(store: PromptSwapStore) -> None:
    with pytest.raises(ConflictError):
        store.create_app(
            name="Grammarly",
            category="Writing",
            tagline="Duplicate app should be rejected cleanly.",
        )

    with pytest.raises(ValidationError):
        store.create_prompt(
            app_slug="grammarly",
            title="Too short",
            summary="Fine summary",
            prompt_body="Too short",
        )


def test_http_api_end_to_end(live_server: str) -> None:
    # Health check
    status, health = _http_json(f"{live_server}/healthz")
    assert status == 200
    assert health["status"] == "ok"

    # Serve HTML & static assets
    with urllib.request.urlopen(f"{live_server}/", timeout=5) as resp:
        html = resp.read().decode("utf-8")
        assert resp.status == 200
        assert "PromptSwap" in html
        assert 'closedby="any"' in html
        assert 'name="color-scheme"' in html

    with urllib.request.urlopen(f"{live_server}/static/styles.css", timeout=5) as resp:
        css = resp.read().decode("utf-8")
        assert resp.status == 200
        assert "light-dark(" in css
        assert "overscroll-behavior: contain" in css

    # List & filter apps
    status, data = _http_json(f"{live_server}/api/apps?category=Finance")
    assert status == 200
    assert len(data["apps"]) == 1
    assert data["apps"][0]["slug"] == "ynab"

    # Search inside prompt body / features
    status, search_data = _http_json(f"{live_server}/api/apps?q=timezone")
    assert status == 200
    assert any(a["slug"] == "calendly" for a in search_data["apps"])

    # Create a new app via API
    status, created = _http_json(
        f"{live_server}/api/apps",
        method="POST",
        voter_id="tester_1",
        payload={
            "name": "Superhuman",
            "category": "Communication",
            "tagline": "Keyboard-fast inbox triage and crisp 2-sentence email replies.",
            "monthly_cost": 30,
            "website_domain": "superhuman.com",
            "initial_prompt": {
                "title": "Split-Inbox Triage & Instant Reply",
                "summary": "Classifies emails by urgency and drafts concise replies.",
                "prompt_body": "Triage this inbox dump into VIP, Action Needed, and Archive, then draft 2-sentence replies for {{emails}}.",
            },
        },
    )
    assert status == 201
    assert created["slug"] == "superhuman"
    assert created["prompt_count"] == 1
    p1 = created["canonical_prompt"]["id"]

    # Add second prompt to Superhuman
    status, second = _http_json(
        f"{live_server}/api/apps/superhuman/prompts",
        method="POST",
        voter_id="tester_2",
        payload={
            "title": "Cold Outreach Unsubscribe & Decline Bot",
            "summary": "Writes polite, firm declines for sales pitches.",
            "prompt_body": "Read the cold pitch below and write a 1-sentence polite decline with zero follow-up ambiguity: {{pitch_email}}",
            "target_model": "Claude",
            "replaces_features": ["Instant decline", "Snippets"],
            "author": "tester_2",
        },
    )
    assert status == 201
    p2 = second["prompt"]["id"]
    assert second["app"]["prompt_count"] == 2

    # Vote via API & verify auto-canonical change
    status, voted = _http_json(
        f"{live_server}/api/prompts/{p2}/vote",
        method="POST",
        voter_id="tester_3",
        payload={"value": 1},
    )
    assert status == 200
    assert voted["canonical_changed"] is True
    assert voted["app"]["canonical_prompt_id"] == p2

    # Pin p1 explicitly via API
    status, pinned = _http_json(
        f"{live_server}/api/apps/superhuman/canonical",
        method="POST",
        voter_id="tester_1",
        payload={"prompt_id": p1},
    )
    assert status == 200
    assert pinned["canonical_mode"] == "pinned"
    assert pinned["canonical_prompt_id"] == p1

    # Endorse p2 via API
    status, endorsed = _http_json(
        f"{live_server}/api/prompts/{p2}/endorse-canonical",
        method="POST",
        voter_id="tester_3",
        payload={},
    )
    assert status == 200
    assert endorsed["prompt"]["canonical_votes"] == 1

    # Copy count increment
    status, copied = _http_json(
        f"{live_server}/api/prompts/{p1}/copy",
        method="POST",
        payload={},
    )
    assert status == 200
    assert copied["copy_count"] == 1

    # Validation error returns 400
    status, err = _http_json(
        f"{live_server}/api/prompts/{p1}/vote",
        method="POST",
        voter_id="tester_1",
        payload={"value": 99},
    )
    assert status == 400
    assert "error" in err


def test_resolve_port_priority(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PORT", raising=False)
    monkeypatch.delenv("APP_PORT", raising=False)
    assert resolve_port(None) == 8000

    monkeypatch.setenv("APP_PORT", "8123")
    assert resolve_port(None) == 8123

    monkeypatch.setenv("PORT", "9456")
    assert resolve_port(None) == 9456
    assert resolve_port(7777) == 7777
