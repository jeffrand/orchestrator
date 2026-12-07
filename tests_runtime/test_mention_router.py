from __future__ import annotations

import json
import subprocess
from unittest.mock import MagicMock

import pytest

from orchestrator.mention_router import (
    SUPPORTED_COMMANDS,
    RoutedIntent,
    extract_task_id,
    infer_browser_verify,
    is_plan_revision_intent,
    route_mention_intent,
    should_browser_verify,
    should_use_experiment_mode,
    strip_bot_mention,
)


def test_strip_bot_mention_variants():
    assert strip_bot_mention("<@12345> build a login page", ["12345"]) == "build a login page"
    assert strip_bot_mention("<@!12345>   status  ", ["12345"]) == "status"
    assert strip_bot_mention("<@12345>, approve", ["12345"]) == "approve"
    assert strip_bot_mention("<@!99999>:   check   preview", ["12345", "99999"]) == "check preview"
    assert strip_bot_mention("hey <@12345>   what's the status?", ["12345"]) == "hey what's the status?"
    # Unrelated user mention is preserved
    assert strip_bot_mention("<@12345> ask <@77777> about auth", ["12345"]) == "ask <@77777> about auth"
    assert strip_bot_mention("<@12345>   ", ["12345"]) == ""
    assert strip_bot_mention("", ["12345"]) == ""


def test_extract_task_id():
    assert extract_task_id("approve task_20261206_a1b2c3") == "task_20261206_a1b2c3"
    assert extract_task_id("check login-page-a1b2 status") == "login-page-a1b2"
    # Plain English hyphenated words without digits in suffix are not treated as task IDs
    assert extract_task_id("build a real-time-cafe app") is None


@pytest.mark.parametrize(
    "text",
    [
        "approve",
        "merge",
        "ship it",
        "lgtm merge",
        "looks good merge",
        "looks good, merge it",
        "LGTM, ship it!",
    ],
)
def test_heuristic_approve_in_thread(text: str):
    intent = route_mention_intent(text, in_thread=True, task_id="login-a1b2", use_llm=False)
    assert isinstance(intent, RoutedIntent)
    assert intent.command == "approve"
    assert intent.options == {"task_id": "login-a1b2"}
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9


def test_heuristic_approve_requires_thread_or_task_id():
    # Outside thread with no task_id -> should NOT trigger approve
    intent = route_mention_intent("looks good merge", in_thread=False, task_id=None, use_llm=False)
    assert intent.command == "task"
    assert intent.method == "fallback"

    # Outside thread WITH explicit inline task_id -> approves that task
    intent2 = route_mention_intent("approve login-a1b2", in_thread=False, task_id=None, use_llm=False)
    assert intent2.command == "approve"
    assert intent2.options == {"task_id": "login-a1b2"}
    assert intent2.method == "heuristic"


@pytest.mark.parametrize(
    "text",
    [
        "don't merge yet",
        "do not approve this",
        "looks good, but change the button color",
        "before we merge fix the header",
    ],
)
def test_heuristic_approve_blocks_negation_and_caveats(text: str):
    intent = route_mention_intent(text, in_thread=True, task_id="login-a1b2", use_llm=False)
    assert intent.command == "steer"
    assert intent.method == "fallback"


@pytest.mark.parametrize(
    ("text", "expected_action"),
    [
        ("preview", "start"),
        ("open live app", "start"),
        ("run this externally", "start"),
        ("start preview", "start"),
        ("verify in browser", "verify"),
        ("check preview", "verify"),
        ("test preview", "verify"),
        ("stop preview", "stop"),
        ("kill preview", "stop"),
        ("restart preview", "restart"),
        ("refresh preview", "restart"),
        ("preview status", "status"),
        ("is preview running?", "status"),
    ],
)
def test_heuristic_preview_actions(text: str, expected_action: str):
    intent = route_mention_intent(
        text,
        in_thread=False,
        task_id=None,
        project_name="chirp",
        use_llm=False,
    )
    assert intent.command == "preview"
    assert intent.options == {"action": expected_action, "target": "chirp"}
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9

    # Inside thread, task_id takes precedence over project_name
    thread_intent = route_mention_intent(
        text,
        in_thread=True,
        task_id="chirp-ui-1a2b",
        project_name="chirp",
        use_llm=False,
    )
    assert thread_intent.command == "preview"
    assert thread_intent.options == {"action": expected_action, "target": "chirp-ui-1a2b"}


def test_heuristic_kill_extracts_reason():
    intent = route_mention_intent(
        "kill this, upstream API is deprecated",
        in_thread=True,
        task_id="api-sync-12ab",
        use_llm=False,
    )
    assert intent.command == "kill"
    assert intent.options == {"reason": "upstream API is deprecated", "task_id": "api-sync-12ab"}
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9

    intent2 = route_mention_intent("drop this because we switched to SQLite", in_thread=True, task_id="db-9f01", use_llm=False)
    assert intent2.command == "kill"
    assert intent2.options["reason"] == "we switched to SQLite"

    intent3 = route_mention_intent("abandon spike", in_thread=True, task_id="sp-0011", use_llm=False)
    assert intent3.command == "kill"
    assert intent3.options["reason"] == "spike"


@pytest.mark.parametrize("text", ["abort", "cancel", "stop task", "cancel this"])
def test_heuristic_abort_in_thread(text: str):
    intent = route_mention_intent(text, in_thread=True, task_id="task_20261206_abcdef", use_llm=False)
    assert intent.command == "abort"
    assert intent.options == {"task_id": "task_20261206_abcdef"}
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9

    # Outside thread with no task_id -> should not trigger abort
    outside = route_mention_intent(text, in_thread=False, task_id=None, use_llm=False)
    assert outside.command == "task"
    assert outside.method == "fallback"


@pytest.mark.parametrize("text", ["status", "what's the status", "how is it going?", "progress?"])
def test_heuristic_status(text: str):
    intent = route_mention_intent(text, in_thread=True, task_id="t-1234", use_llm=False)
    assert intent.command == "status"
    assert intent.options == {"task_id": "t-1234"}
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9


@pytest.mark.parametrize("text", ["dashboard", "mission control", "open ui"])
def test_heuristic_dashboard(text: str):
    intent = route_mention_intent(text, in_thread=False, use_llm=False)
    assert intent.command == "dashboard"
    assert intent.options == {}
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9


@pytest.mark.parametrize("text", ["list projects", "show projects", "what projects"])
def test_heuristic_projects(text: str):
    intent = route_mention_intent(text, in_thread=False, use_llm=False)
    assert intent.command == "projects"
    assert intent.options == {}
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9


@pytest.mark.parametrize("text", ["help", "commands", "what can you do?", ""])
def test_heuristic_help(text: str):
    intent = route_mention_intent(text, in_thread=False, use_llm=False)
    assert intent.command == "help"
    assert intent.options == {}
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9


def test_contextual_fallback_thread_and_channel():
    steer = route_mention_intent(
        "make the navbar sticky and use slate-900",
        in_thread=True,
        task_id="ui-4f2a",
        use_llm=False,
    )
    assert steer.command == "steer"
    assert steer.options == {"message": "make the navbar sticky and use slate-900", "task_id": "ui-4f2a"}
    assert steer.method == "fallback"

    task_plain = route_mention_intent(
        "build a markdown notes editor",
        in_thread=False,
        project_name="notes",
        use_llm=False,
    )
    assert task_plain.command == "task"
    assert task_plain.options == {
        "prompt": "build a markdown notes editor",
        "browser_verify": None,
        "mode": "auto",
    }
    assert task_plain.method == "fallback"

    task_browser = route_mention_intent(
        "build a dark mode toggle and verify in browser",
        in_thread=False,
        project_name="chirp",
        use_llm=False,
    )
    assert task_browser.command == "task"
    assert task_browser.options["browser_verify"] is True
    assert task_browser.options["mode"] == "auto"

    task_exp = route_mention_intent(
        "try two competing approaches for the feed ranking algorithm",
        in_thread=False,
        project_name="chirp",
        use_llm=False,
    )
    assert task_exp.command == "task"
    assert task_exp.options["mode"] == "experiment"
    assert task_exp.options["browser_verify"] is None


def test_helper_detectors():
    assert should_browser_verify("please verify in browser after building") is True
    assert should_browser_verify("just add unit tests") is False
    assert should_use_experiment_mode("run an A/B experiment on checkout UI") is True
    assert should_use_experiment_mode("fix typo in README") is False
    assert len(SUPPORTED_COMMANDS) == 14
    assert {"explore", "heal", "plan", "plan_revise"}.issubset(SUPPORTED_COMMANDS)


def test_llm_classifier_direct_json_and_flag_preservation(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("orchestrator.mention_router.shutil.which", lambda name: "/usr/local/bin/agy" if name == "agy" else None)

    mock_proc = MagicMock(
        returncode=0,
        stdout=json.dumps(
            {
                "command": "task",
                "options": {"prompt": "Build settings drawer", "browser_verify": False, "mode": "auto"},
                "rationale": "User requested a new UI feature",
            }
        ),
        stderr="",
    )
    calls: list[tuple[list[str], dict]] = []

    def fake_run(cmd, **kwargs):
        calls.append((cmd, kwargs))
        return mock_proc

    monkeypatch.setattr("orchestrator.mention_router.subprocess.run", fake_run)

    intent = route_mention_intent(
        "Build a settings drawer using two competing approaches and verify in browser",
        in_thread=False,
        project_name="chirp",
        use_llm=True,
        llm_timeout=7.5,
    )

    assert len(calls) == 1
    cmd, kwargs = calls[0]
    agy_idx = 2 if cmd[:2] == ["/usr/bin/arch", "-arm64"] else 0
    assert cmd[agy_idx] == "/usr/local/bin/agy"
    assert "-p" in cmd
    assert "--mode" in cmd and "auto" in cmd
    assert "--effort" in cmd and "low" in cmd
    assert "--output-format" in cmd and "json" in cmd
    assert "--dangerously-skip-permissions" not in cmd
    assert kwargs["stdin"] == subprocess.DEVNULL
    assert kwargs["timeout"] == 7.5

    assert intent.command == "task"
    assert intent.method == "llm"
    assert intent.rationale == "User requested a new UI feature"
    # Preserved from user text even though LLM returned False / "auto"
    assert intent.options["browser_verify"] is True
    assert intent.options["mode"] == "experiment"


def test_llm_classifier_envelope_json(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("orchestrator.mention_router.shutil.which", lambda _: "/usr/local/bin/agy")

    inner = '```json\n{"command": "preview", "options": {"action": "verify"}, "rationale": "Wants browser check"}\n```'
    mock_proc = MagicMock(returncode=0, stdout=json.dumps({"result": inner}), stderr="")
    monkeypatch.setattr("orchestrator.mention_router.subprocess.run", lambda *a, **kw: mock_proc)

    intent = route_mention_intent(
        "could you pull up the running site and inspect it visually?",
        in_thread=True,
        task_id="chirp-44a1",
        project_name="chirp",
        use_llm=True,
    )
    assert intent.command == "preview"
    assert intent.options == {"action": "verify", "target": "chirp-44a1"}
    assert intent.method == "llm"


def test_llm_classifier_invalid_output_or_timeout_falls_back(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("orchestrator.mention_router.shutil.which", lambda _: "/usr/local/bin/agy")

    # 1. Invalid command rejected -> falls back to steer in thread
    bad_cmd = MagicMock(returncode=0, stdout=json.dumps({"command": "rm_rf", "options": {}}), stderr="")
    monkeypatch.setattr("orchestrator.mention_router.subprocess.run", lambda *a, **kw: bad_cmd)
    intent = route_mention_intent("tweak the spacing", in_thread=True, task_id="t-1234", use_llm=True)
    assert intent.command == "steer"
    assert intent.method == "fallback"

    # 2. Timeout -> falls back cleanly
    def raise_timeout(*a, **kw):
        raise subprocess.TimeoutExpired(cmd="agy", timeout=1.0)

    monkeypatch.setattr("orchestrator.mention_router.subprocess.run", raise_timeout)
    intent2 = route_mention_intent("add search bar", in_thread=False, project_name="chirp", use_llm=True)
    assert intent2.command == "task"
    assert intent2.method == "fallback"

    # 3. Missing agy binary -> falls back cleanly without calling subprocess
    monkeypatch.setattr("orchestrator.mention_router.resolve_agy_bin", lambda explicit_bin=None: None)
    intent3 = route_mention_intent("add search bar", in_thread=False, project_name="chirp", use_llm=True)
    assert intent3.command == "task"
    assert intent3.method == "fallback"


def test_resolve_agy_bin_local_fallback_and_arm64_prefix(tmp_path, monkeypatch: pytest.MonkeyPatch):
    from orchestrator import mention_router

    fake_home = tmp_path / "home"
    local_agy = fake_home / ".local" / "bin" / "agy"
    local_agy.parent.mkdir(parents=True)
    local_agy.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")

    monkeypatch.setattr(mention_router.shutil, "which", lambda _: None)
    monkeypatch.setattr(mention_router.Path, "home", classmethod(lambda cls: fake_home))
    assert mention_router.resolve_agy_bin() == str(local_agy)

    monkeypatch.setattr(mention_router, "_needs_arm64_arch_prefix", lambda: True)
    cmd_rosetta = mention_router.build_agy_command(str(local_agy), "hello", skip_permissions=False)
    assert cmd_rosetta[:3] == ["/usr/bin/arch", "-arm64", str(local_agy)]
    assert "--dangerously-skip-permissions" not in cmd_rosetta

    cmd_exec = mention_router.build_agy_command(str(local_agy), "hello", skip_permissions=True)
    assert cmd_exec[:3] == ["/usr/bin/arch", "-arm64", str(local_agy)]
    assert "--dangerously-skip-permissions" in cmd_exec
    assert "--mode" in cmd_exec and "auto" in cmd_exec
    assert "--effort" in cmd_exec and "low" in cmd_exec


@pytest.mark.parametrize(
    "text",
    [
        "build a marketing website",
        "build a habit tracker web app",
        "create a webapp for recipes",
        "design a SaaS landing page",
        "build the React frontend for orders",
        "build an analytics dashboard",
        "build a web UI for managing queues",
        "create a clean web interface for search",
    ],
)
def test_tristate_browser_verify_web_ui_and_skip(text: str):
    assert infer_browser_verify(text) is True
    assert should_browser_verify(text) is True

    intent = route_mention_intent(text, in_thread=False, project_name="demo", use_llm=False)
    assert intent.command == "task"
    assert intent.options["browser_verify"] is True

    for skip_suffix in ("skip browser", "no browser", "without browser"):
        skipped_text = f"{text}, {skip_suffix}"
        assert infer_browser_verify(skipped_text) is False
        assert should_browser_verify(skipped_text) is False
        skipped_intent = route_mention_intent(skipped_text, in_thread=False, project_name="demo", use_llm=False)
        assert skipped_intent.command == "task"
        assert skipped_intent.options["browser_verify"] is False


def test_llm_classifier_passes_greenfield_and_spec_context_and_tristate_bv(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("orchestrator.mention_router.shutil.which", lambda name: "/usr/local/bin/agy" if name == "agy" else None)

    mock_proc = MagicMock(
        returncode=0,
        stdout=json.dumps(
            {
                "command": "task",
                "options": {"prompt": "Add SQLite index", "browser_verify": False, "mode": "auto"},
                "rationale": "Backend indexing task",
            }
        ),
        stderr="",
    )
    calls: list[list[str]] = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        return mock_proc

    monkeypatch.setattr("orchestrator.mention_router.subprocess.run", fake_run)

    intent = route_mention_intent(
        "Add SQLite index on posts",
        in_thread=False,
        project_name="chirp",
        use_llm=True,
        repo_is_greenfield=True,
        has_spec=True,
    )
    assert len(calls) == 1
    cmd = calls[0]
    assert "--dangerously-skip-permissions" not in cmd
    prompt_arg = cmd[cmd.index("-p") + 1]
    assert '"repo_is_greenfield": true' in prompt_arg
    assert '"has_spec": true' in prompt_arg
    # Generic backend prompt with no explicit skip remains None (tri-state), not hardcoded False
    assert intent.command == "task"
    assert intent.options["browser_verify"] is None

    # Explicit skip in text produces False even if LLM returned True
    mock_proc_true = MagicMock(
        returncode=0,
        stdout=json.dumps(
            {
                "command": "task",
                "options": {"prompt": "Build dashboard", "browser_verify": True, "mode": "auto"},
                "rationale": "UI task",
            }
        ),
        stderr="",
    )
    monkeypatch.setattr("orchestrator.mention_router.subprocess.run", lambda *a, **kw: mock_proc_true)
    skipped = route_mention_intent(
        "Build a dashboard, skip browser verification",
        in_thread=False,
        project_name="chirp",
        use_llm=True,
    )
    assert skipped.command == "task"
    assert skipped.options["browser_verify"] is False


@pytest.mark.parametrize(
    ("text", "expected_goal_substr"),
    [
        ("plan out a prompt directory with voting and search", "prompt directory with voting"),
        ("create a plan for building a habit tracker web app", "habit tracker web app"),
        ("break down a SaaS analytics dashboard into tasks", "SaaS analytics dashboard"),
        ("plan: build auth, billing, and admin dashboard", "build auth, billing, and admin dashboard"),
        ("plan a multi-tenant notes app", "multi-tenant notes app"),
    ],
)
def test_heuristic_channel_plan_routing(text: str, expected_goal_substr: str):
    intent = route_mention_intent(
        text,
        in_thread=False,
        project_name="demo",
        use_llm=False,
    )
    assert intent.command == "plan"
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9
    assert expected_goal_substr in intent.options["goal"]
    assert intent.options["auto_advance"] is True

    # Non-plan build requests still fall through to task
    non_plan = route_mention_intent(
        "build a task planner app",
        in_thread=False,
        project_name="demo",
        use_llm=False,
    )
    assert non_plan.command == "task"


def test_heuristic_plan_manual_advance_flag():
    intent = route_mention_intent(
        "plan out checkout redesign without auto-advance",
        in_thread=False,
        project_name="demo",
        use_llm=False,
    )
    assert intent.command == "plan"
    assert intent.options["auto_advance"] is False


@pytest.mark.parametrize(
    "text",
    [
        "drop stage 2",
        "drop stage 3 and add CSV export",
        "abandon task voting-a1b2",
        "skip voting and add CSV export",
        "revise the plan to include OAuth",
        "change the plan: drop billing",
        "add a follow-up task for dark mode",
    ],
)
def test_heuristic_thread_plan_revise_routing(text: str):
    assert is_plan_revision_intent(text) is True
    intent = route_mention_intent(
        text,
        in_thread=True,
        task_id="stage1-a1b2",
        project_name="demo",
        use_llm=False,
    )
    assert intent.command == "plan_revise"
    assert intent.method == "heuristic"
    assert intent.confidence >= 0.9
    assert intent.options["task_id"] == "stage1-a1b2"
    assert intent.options["feedback"] == text


def test_thread_non_plan_precedence_preserved():
    # Existing steer / approve / kill / preview behavior in threads must remain intact
    assert route_mention_intent("looks good, merge it", in_thread=True, task_id="t-1234", use_llm=False).command == "approve"
    assert route_mention_intent("abandon spike", in_thread=True, task_id="t-1234", use_llm=False).command == "kill"
    assert route_mention_intent("drop this because it failed", in_thread=True, task_id="t-1234", use_llm=False).command == "kill"
    assert route_mention_intent("stop preview", in_thread=True, task_id="t-1234", use_llm=False).command == "preview"
    assert route_mention_intent("make the header sticky", in_thread=True, task_id="t-1234", use_llm=False).command == "steer"

