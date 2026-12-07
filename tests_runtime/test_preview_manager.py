"""Unit tests for preview browser-verification intent detection (`orchestrator.preview`)."""

from __future__ import annotations

import pytest

from orchestrator.preview import should_browser_verify


@pytest.mark.parametrize(
    "prompt",
    [
        "Build a portfolio website",
        "Create a recipe web app with search",
        "Build a webapp for expense tracking",
        "Design a SaaS landing page",
        "Build a React frontend for the store",
        "Create an analytics dashboard",
        "Build a web UI for monitoring jobs",
        "Build a clean web interface for notes",
        "Update styles and verify in browser",
        "Run browser verification on checkout",
    ],
)
def test_should_browser_verify_auto_detects_web_ui_prompts(prompt: str) -> None:
    assert should_browser_verify(prompt) is True
    assert should_browser_verify(prompt, explicit_flag=None) is True


@pytest.mark.parametrize(
    "prompt",
    [
        "Build a website, skip browser verification",
        "Build an analytics dashboard with no browser check",
        "Create a landing page without browser verification",
        "Build a web app and don't verify in browser",
        "Build a frontend and do not check in browser",
        "Add SQLite index on users table",
        "Refactor CSV parser CLI utility",
    ],
)
def test_should_browser_verify_respects_negation_and_non_ui_prompts(prompt: str) -> None:
    assert should_browser_verify(prompt) is False
    assert should_browser_verify(prompt, explicit_flag=None) is False


def test_should_browser_verify_explicit_flags_take_precedence() -> None:
    # explicit_flag=False overrides web UI and browser-verify prompts
    assert should_browser_verify("Build a marketing website and verify in browser", explicit_flag=False) is False
    assert should_browser_verify("Build a dashboard", explicit_flag="false") is False

    # explicit_flag=True overrides non-UI and negated prompts
    assert should_browser_verify("Add SQLite index", explicit_flag=True) is True
    assert should_browser_verify("Build a website, skip browser", explicit_flag=True) is True
    assert should_browser_verify("Refactor CLI", explicit_flag="true") is True
