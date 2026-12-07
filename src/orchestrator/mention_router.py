"""LLM-native + fast-path intent router for Discord @mention messages."""

from __future__ import annotations

import ctypes
import functools
import json
import platform
import re
import shutil
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

SUPPORTED_COMMANDS: frozenset[str] = frozenset(
    {
        "task",
        "steer",
        "approve",
        "status",
        "preview",
        "kill",
        "abort",
        "dashboard",
        "projects",
        "help",
        "explore",
        "heal",
        "plan",
        "plan_revise",
    }
)

PREVIEW_ACTIONS: frozenset[str] = frozenset({"start", "verify", "stop", "restart", "status"})
TASK_MODES: frozenset[str] = frozenset({"auto", "single", "experiment"})

# Matches canonical task IDs:
# - task_YYYYMMDD_<6-12 hex>
# - <slug>-<4-8 hex with at least one digit to avoid matching plain English words like "real-time-cafe">
_TASK_ID_INLINE_RE = re.compile(
    r"(?<![A-Za-z0-9_-])"
    r"(task_\d{8}_[a-f0-9]{6,12}|[a-z0-9][a-z0-9-]{1,36}-(?=[a-f0-9]{4,8}\b)(?=[a-f0-9]*\d)[a-f0-9]{4,8})"
    r"(?![A-Za-z0-9_-])"
)

_BROWSER_VERIFY_RE = re.compile(
    r"\b(?:"
    r"verify\s+(?:it\s+|this\s+)?in\s+(?:the\s+|a\s+)?browser"
    r"|browser[\s-]+verif(?:y|ication)"
    r"|check\s+(?:it\s+|this\s+)?in\s+(?:the\s+|a\s+)?(?:browser|chrome)"
    r"|test\s+(?:it\s+|this\s+)?in\s+(?:the\s+|a\s+)?(?:browser|chrome)"
    r"|headless\s+chrome"
    r"|visual(?:ly)?\s+verify"
    r"|verify\s+(?:the\s+)?(?:live\s+)?preview"
    r"|verify\s+live\s+app"
    r")\b",
    re.IGNORECASE,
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

_EXPERIMENT_MODE_RE = re.compile(
    r"\b(?:"
    r"experiment(?:al)?"
    r"|a\s*/\s*b(?:\s+test)?"
    r"|ab\s+test"
    r"|competing\s+(?:approaches|tracks|implementations|solutions|options|variants)"
    r"|(?:two|2)\s+(?:competing\s+)?(?:approaches|tracks|variants|implementations)"
    r"|compare\s+(?:two|2|multiple|competing)?\s*approaches"
    r"|try\s+both\s+approaches"
    r"|parallel\s+approaches"
    r")\b",
    re.IGNORECASE,
)

_NEGATION_OR_CAVEAT_RE = re.compile(
    r"\b(?:don'?t|do\s+not|not\s+yet|wait|hold\s+off|before\s+(?:we\s+)?merge|but|however|except)\b",
    re.IGNORECASE,
)

# Leading action verbs that indicate a feature/task request rather than a standalone preview command.
_TASK_LEAD_RE = re.compile(
    r"^(?:please\s+|can\s+you\s+|could\s+you\s+)?(?:build|create|implement|add|fix|refactor|update|change|make|write|design|migrate|debug|investigate|optimize|remove|delete|rename|wire)\b",
    re.IGNORECASE,
)

_APPROVE_RE = re.compile(
    r"^(?:please\s+|ok(?:ay)?[\s,]+|yes[\s,]+|yep[\s,]+|yeah[\s,]+)?"
    r"(?:"
    r"approve(?:\s+(?:it|this|pr|the\s+pr|task|the\s+task))?"
    r"|approved"
    r"|merge(?:\s+(?:it|this|pr|the\s+pr|now|please))?"
    r"|ship(?:\s+it)?"
    r"|lgtm(?:[\s,!.-]+(?:merge(?:\s+it)?|ship(?:\s+it)?|approve(?:\s+it)?))?"
    r"|looks\s+(?:good|great)(?:[\s,!.-]+(?:to\s+)?(?:merge(?:\s+it)?|ship(?:\s+it)?|approve(?:\s+it)?))"
    r")"
    r"(?:\s+(?:task\s+)?[a-z0-9_-]+)?[\s!.?]*$",
    re.IGNORECASE,
)

_PREVIEW_STOP_RE = re.compile(
    r"^(?:please\s+|can\s+you\s+)?(?:stop|close|kill|shut\s*down|teardown|tear\s+down|turn\s+off|end)\s+"
    r"(?:the\s+)?(?:live\s+|external\s+)?(?:preview|live\s+app)(?:\s+for\s+\S+|\s+\S+)?[\s!.?]*$",
    re.IGNORECASE,
)

_PREVIEW_RESTART_RE = re.compile(
    r"^(?:please\s+|can\s+you\s+)?(?:restart|refresh|reload|relaunch|reboot)\s+"
    r"(?:the\s+)?(?:live\s+|external\s+)?(?:preview|live\s+app)(?:\s+for\s+\S+|\s+\S+)?[\s!.?]*$",
    re.IGNORECASE,
)

_PREVIEW_STATUS_RE = re.compile(
    r"^(?:please\s+|can\s+you\s+)?(?:"
    r"(?:check\s+|show\s+|get\s+)?preview\s+status"
    r"|status\s+of\s+(?:the\s+)?preview"
    r"|is\s+(?:the\s+)?preview\s+(?:running|up|live)"
    r")(?:\s+for\s+\S+|\s+\S+)?[\s!.?]*$",
    re.IGNORECASE,
)

_PREVIEW_VERIFY_RE = re.compile(
    r"^(?:please\s+|can\s+you\s+)?(?:"
    r"(?:verify|check|test)\s+(?:it\s+|this\s+)?in\s+(?:the\s+|a\s+)?(?:browser|chrome)"
    r"|(?:verify|check|test)\s+(?:the\s+)?(?:live\s+|external\s+)?(?:preview|live\s+app)"
    r"|browser[\s-]+verify(?:\s+(?:it|this|preview))?"
    r")(?:\s+for\s+\S+|\s+\S+)?[\s!.?]*$",
    re.IGNORECASE,
)

_PREVIEW_START_RE = re.compile(
    r"^(?:please\s+|can\s+you\s+)?(?:"
    r"preview(?:\s+(?:this|it|url|link|app))?"
    r"|(?:start|open|launch|show|spin\s+up|run)\s+(?:the\s+|a\s+)?(?:live\s+|external\s+)?(?:preview|live\s+app)"
    r"|(?:live|external)\s+preview"
    r"|run\s+(?:this\s+|it\s+)?externally"
    r"|open\s+live\s+app"
    r")(?:\s+for\s+\S+|\s+\S+)?[\s!.?]*$",
    re.IGNORECASE,
)

_KILL_RE = re.compile(
    r"^(?:please\s+)?(?P<verb>kill|drop\s+this|drop\s+(?:the\s+)?task|drop\s+it|abandon)"
    r"(?:\s+(?:this(?:\s+task)?|the\s+task|task|it))?"
    r"(?:[\s,:;-]+(?P<rest>.+))?$",
    re.IGNORECASE,
)

_ABORT_RE = re.compile(
    r"^(?:please\s+)?(?:abort|cancel|stop\s+(?:this\s+|the\s+)?task|halt(?:\s+(?:this\s+|the\s+)?task)?)"
    r"(?:\s+(?:this|it|task|the\s+task|[a-z0-9_-]+))?[\s!.?]*$",
    re.IGNORECASE,
)

_STATUS_RE = re.compile(
    r"^(?:please\s+)?(?:"
    r"(?:check\s+|show\s+|get\s+)?(?:task\s+)?status(?:\s+of\s+\S+|\s+\S+)?"
    r"|what(?:'s|s|\s+is)\s+(?:the\s+)?status(?:\s+of\s+\S+)?"
    r"|how(?:'s|s|\s+is)\s+(?:it|this|the\s+task)\s+going"
    r"|progress"
    r"|any\s+updates?"
    r"|where\s+are\s+we(?:\s+at)?"
    r")[\s!.?]*$",
    re.IGNORECASE,
)

_DASHBOARD_RE = re.compile(
    r"^(?:please\s+)?(?:"
    r"(?:open\s+|show\s+|get\s+)?(?:the\s+)?(?:workflow\s+)?dashboard(?:\s+url|\s+link)?"
    r"|(?:open\s+|show\s+)?mission\s+control"
    r"|open\s+(?:the\s+)?(?:web\s+)?ui"
    r"|web\s+ui"
    r")[\s!.?]*$",
    re.IGNORECASE,
)

_PROJECTS_RE = re.compile(
    r"^(?:please\s+)?(?:"
    r"projects"
    r"|(?:list|show|get)\s+(?:all\s+|my\s+)?projects"
    r"|(?:what|which)\s+projects(?:\s+(?:do\s+we\s+have|are\s+registered|exist))?"
    r")[\s!.?]*$",
    re.IGNORECASE,
)

_HELP_RE = re.compile(
    r"^(?:please\s+)?(?:"
    r"help(?:\s+me)?"
    r"|(?:list\s+|show\s+)?commands"
    r"|what\s+can\s+you\s+do"
    r"|how\s+do\s+i\s+use\s+(?:you|this)"
    r"|usage"
    r")[\s!.?]*$",
    re.IGNORECASE,
)

_EXPLORE_RE = re.compile(
    r"^(?:please\s+|can\s+you\s+|could\s+you\s+)?"
    r"(?:"
    r"explore(?:\s+(?:2|two)\s+(?:directions|options|prototypes|concepts))?(?:\s+(?:for|of))?"
    r"|(?:prototype|sketch|mock\s*up)\s+(?:2|two)\s+(?:throwaway\s+)?(?:directions|options|prototypes|concepts)(?:\s+(?:for|of))?"
    r"|(?:2|two)\s+throwaway\s+prototypes(?:\s+(?:for|of))?"
    r"|throwaway\s+prototypes?(?:\s+(?:for|of))?"
    r")"
    r"(?:[\s,:;-]+(?P<goal>.+))?$",
    re.IGNORECASE,
)

_HEAL_PREFIX_RE = re.compile(
    r"^(?:please\s+|can\s+you\s+|could\s+you\s+)?"
    r"(?:"
    r"heal(?:\s+(?:error|incident|crash|bug|failure))?"
    r"|self[\s-]+heal(?:\s+(?:error|incident|crash|bug|failure))?"
    r"|auto[\s-]+fix(?:\s+(?:error|incident|crash|bug|failure))?"
    r")"
    r"(?:[\s,:;-]+(?P<error>.+))?$",
    re.IGNORECASE,
)

_HEAL_HTTP_OR_RUNTIME_RE = re.compile(
    r"^(?:please\s+|can\s+you\s+|could\s+you\s+)?"
    r"(?:fix|resolve|investigate\s+and\s+fix|patch)\s+"
    r"(?:the\s+|this\s+|a\s+)?"
    r"(?P<error>(?:(?:http\s+)?5\d\d(?:\s+(?:error|exception|crash|failure|bug|response))?|(?:runtime|server|production)\s+(?:error|exception|traceback|crash|failure)|traceback)\b.*)$",
    re.IGNORECASE,
)

_NO_AUTO_ADVANCE_RE = re.compile(
    r"\b(?:no\s+auto[\s-]?advance|without\s+auto[\s-]?advance|manual(?:ly)?\s+advance|(?:don'?t|do\s+not)\s+auto[\s-]?advance)\b",
    re.IGNORECASE,
)

_PLAN_RE = re.compile(
    r"^(?:please\s+|can\s+you\s+|could\s+you\s+|let'?s\s+)?"
    r"(?:"
    r"(?:create|make|build|draft|generate|start)\s+(?:a\s+|an\s+)?(?:living\s+|initiative\s+|multi[\s-]?(?:task|stage)\s+)?plan(?:\s+(?:for|to))?(?:[\s,:;-]+(?P<goal_create>.+))?"
    r"|living\s+plan(?:\s+(?:for|to))?(?:[\s,:;-]+(?P<goal_living>.+))?"
    r"|(?:break\s+down|decompose)\s+(?:(?P<goal_bd>.+?)\s+into\s+(?:tasks|stages|steps|subtasks)(?:[\s,:;-]+(?P<goal_bd_tail>.+))?|into\s+(?:tasks|stages|steps|subtasks)(?:[\s,:;-]+(?P<goal_bd_after>.+)))"
    r"|plan\s+out(?:[\s,:;-]+(?P<goal_out>.+))?"
    r"|plan(?:[\s,:;-]+(?P<goal_lead>.+))"
    r")$",
    re.IGNORECASE,
)

_PLAN_REVISE_RE = re.compile(
    r"(?:"
    r"\b(?:revise|change|update|modify|edit|adjust|reorder)\s+(?:the\s+|this\s+)?(?:living\s+)?plan\b"
    r"|\bre[\s-]?plan\b"
    r"|\b(?:drop|remove|skip|cut|cancel|delete|split|reorder|defer)\s+(?:stage|step)\s*(?:\d+|[a-z0-9_-]+)\b"
    r"|\b(?:drop|remove|skip|cut|abandon)\s+(?:the\s+)?remaining\s+(?:tasks?|stages?|steps?|plan)\b"
    r"|\babandon\s+(?:stage\s+\S+|task\s+(?!because\b)\S+)"
    r"|\bskip\s+(?!browser\b).+?\s+and\s+add\s+\S+"
    r"|\b(?:drop|remove)\s+(?!this\b|it\b|the\s+task\b).+?\s+and\s+add\s+\S+"
    r"|\badd\s+(?:a\s+|an\s+)?(?:new\s+)?(?:follow[\s-]?up\s+|next\s+|extra\s+)?(?:task|stage)(?:\s+(?:for|to|about|:|-|\S+))?"
    r")",
    re.IGNORECASE,
)


@dataclass
class RoutedIntent:
    """Resolved orchestrator slash command and structured options for a Discord @mention."""

    command: str
    options: dict[str, Any] = field(default_factory=dict)
    confidence: float = 0.0
    rationale: str = ""
    method: str = "fallback"


def strip_bot_mention(content: str, bot_ids: Sequence[str]) -> str:
    """Remove `<@ID>` / `<@!ID>` bot mentions from Discord message content and normalize whitespace."""
    if not content:
        return ""
    cleaned = content
    unique_ids = [str(bid).strip() for bid in bot_ids if bid is not None and str(bid).strip()]
    if unique_ids:
        id_pattern = "|".join(re.escape(bid) for bid in unique_ids)
        # Strip mention plus any immediate separator comma/colon right after a leading mention
        cleaned = re.sub(rf"<@!?(?:{id_pattern})>\s*[,:]?(?=\s|$)", " ", cleaned)
        cleaned = re.sub(rf"<@!?(?:{id_pattern})>", " ", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


def extract_task_id(text: str) -> str | None:
    """Extract a canonical orchestrator task_id from natural-language text if present."""
    if not text:
        return None
    match = _TASK_ID_INLINE_RE.search(text)
    return match.group(1) if match else None


def infer_browser_verify(text: str) -> bool | None:
    """Infer tri-state browser verification intent: True, False (explicit skip), or None (unset)."""
    if not text:
        return None
    if _SKIP_BROWSER_VERIFY_RE.search(text):
        return False
    if _BROWSER_VERIFY_RE.search(text) or _WEB_UI_BUILD_RE.search(text):
        return True
    return None


def should_browser_verify(text: str) -> bool:
    """Return True if the user explicitly asks to verify in a browser or build a web UI (unless skipped)."""
    return infer_browser_verify(text) is True


def should_use_experiment_mode(text: str) -> bool:
    """Return True if the user asks for competing approaches, A/B testing, or experiment mode."""
    return bool(text and _EXPERIMENT_MODE_RE.search(text))


def is_plan_revision_intent(text: str) -> bool:
    """Return True if text expresses a Living Plan revision (drop/skip/add/revise stages)."""
    return bool(text and _PLAN_REVISE_RE.search(text))


def _extract_plan_goal(match: re.Match[str], fallback: str) -> str:
    for group_name in ("goal_create", "goal_living", "goal_bd", "goal_bd_after", "goal_out", "goal_lead"):
        val = (match.group(group_name) or "").strip()
        if val:
            if group_name == "goal_bd":
                tail = (match.group("goal_bd_tail") or "").strip()
                if tail:
                    val = f"{val} {tail}".strip()
            return val.rstrip(" ?")
    return fallback.strip()


def _heuristic_route(
    cleaned: str,
    *,
    in_thread: bool,
    effective_task_id: str | None,
    project_name: str | None,
) -> RoutedIntent | None:
    if not cleaned:
        return RoutedIntent(
            command="help",
            options={},
            confidence=0.95,
            rationale="Empty mention text",
            method="heuristic",
        )

    # 1. Preview commands (checked before kill/abort/status so "stop preview",
    # "kill preview", and "preview status" route to preview rather than kill/abort/status).
    preview_target = effective_task_id or project_name
    if _PREVIEW_STOP_RE.match(cleaned):
        return RoutedIntent(
            command="preview",
            options={"action": "stop", "target": preview_target},
            confidence=0.96,
            rationale="Matched preview stop heuristic",
            method="heuristic",
        )
    if _PREVIEW_RESTART_RE.match(cleaned):
        return RoutedIntent(
            command="preview",
            options={"action": "restart", "target": preview_target},
            confidence=0.96,
            rationale="Matched preview restart heuristic",
            method="heuristic",
        )
    if _PREVIEW_STATUS_RE.match(cleaned):
        return RoutedIntent(
            command="preview",
            options={"action": "status", "target": preview_target},
            confidence=0.95,
            rationale="Matched preview status heuristic",
            method="heuristic",
        )
    if not _TASK_LEAD_RE.match(cleaned):
        if _PREVIEW_VERIFY_RE.match(cleaned):
            return RoutedIntent(
                command="preview",
                options={"action": "verify", "target": preview_target},
                confidence=0.94,
                rationale="Matched preview browser-verify heuristic",
                method="heuristic",
            )
        if _PREVIEW_START_RE.match(cleaned):
            return RoutedIntent(
                command="preview",
                options={"action": "start", "target": preview_target},
                confidence=0.95,
                rationale="Matched preview start heuristic",
                method="heuristic",
            )

    # 2. Explore (throwaway A/B prototype discovery).
    explore_match = _EXPLORE_RE.match(cleaned)
    if explore_match:
        goal = (explore_match.group("goal") or "").strip()
        return RoutedIntent(
            command="explore",
            options={"goal": goal},
            confidence=0.95,
            rationale="Matched explore/prototype discovery heuristic",
            method="heuristic",
        )

    # 3. Heal (error-to-PR self-healing ops).
    heal_match = _HEAL_PREFIX_RE.match(cleaned)
    if heal_match:
        error_text = (heal_match.group("error") or "").strip()
        return RoutedIntent(
            command="heal",
            options={"error": error_text},
            confidence=0.95,
            rationale="Matched heal/auto-fix ops heuristic",
            method="heuristic",
        )
    heal_err_match = _HEAL_HTTP_OR_RUNTIME_RE.match(cleaned)
    if heal_err_match:
        error_text = (heal_err_match.group("error") or cleaned).strip()
        return RoutedIntent(
            command="heal",
            options={"error": error_text},
            confidence=0.94,
            rationale="Matched 5xx/runtime error self-healing heuristic",
            method="heuristic",
        )

    # 3b. Thread-level Living Plan revision (checked before kill/steer so
    # "drop stage 3 and add CSV export" / "abandon task ..." routes to plan_revise,
    # while preserving approve/kill/abort/preview for non-plan thread mentions).
    if in_thread and _PLAN_REVISE_RE.search(cleaned):
        opts = {"feedback": cleaned, "message": cleaned}
        if effective_task_id:
            opts["task_id"] = effective_task_id
        return RoutedIntent(
            command="plan_revise",
            options=opts,
            confidence=0.95,
            rationale="Matched thread-level Living Plan revision heuristic",
            method="heuristic",
        )

    # 3c. Channel-level Living Plan initiative creation.
    if not in_thread:
        plan_match = _PLAN_RE.match(cleaned)
        if plan_match:
            goal = _extract_plan_goal(plan_match, cleaned)
            auto_advance = not bool(_NO_AUTO_ADVANCE_RE.search(cleaned))
            return RoutedIntent(
                command="plan",
                options={"goal": goal, "auto_advance": auto_advance},
                confidence=0.95,
                rationale="Matched Living Plan initiative heuristic",
                method="heuristic",
            )

    # 4. Approve (only inside a task thread or when a task_id is present/extracted).
    if (in_thread or effective_task_id) and not _NEGATION_OR_CAVEAT_RE.search(cleaned):
        if _APPROVE_RE.match(cleaned):
            opts: dict[str, Any] = {}
            if effective_task_id:
                opts["task_id"] = effective_task_id
            return RoutedIntent(
                command="approve",
                options=opts,
                confidence=0.96,
                rationale="Matched approval/merge heuristic",
                method="heuristic",
            )

    # 3. Kill (extracts reason).
    kill_match = _KILL_RE.match(cleaned)
    if kill_match:
        rest = (kill_match.group("rest") or "").strip()
        # Strip leading "because" / "reason:" connectors if present
        rest = re.sub(r"^(?:because|reason\s*:)\s+", "", rest, flags=re.IGNORECASE).strip()
        if effective_task_id and rest.startswith(effective_task_id):
            rest = rest[len(effective_task_id) :].lstrip(" ,:-").strip()
        reason = rest or "Killed via @mention"
        opts = {"reason": reason}
        if effective_task_id:
            opts["task_id"] = effective_task_id
        return RoutedIntent(
            command="kill",
            options=opts,
            confidence=0.93,
            rationale="Matched kill/abandon heuristic",
            method="heuristic",
        )

    # 4. Abort (inside a thread or with an explicit task_id).
    if (in_thread or effective_task_id) and _ABORT_RE.match(cleaned):
        opts = {}
        if effective_task_id:
            opts["task_id"] = effective_task_id
        return RoutedIntent(
            command="abort",
            options=opts,
            confidence=0.95,
            rationale="Matched abort/cancel heuristic",
            method="heuristic",
        )

    # 5. Status.
    if _STATUS_RE.match(cleaned):
        opts = {}
        if effective_task_id:
            opts["task_id"] = effective_task_id
        return RoutedIntent(
            command="status",
            options=opts,
            confidence=0.94,
            rationale="Matched status heuristic",
            method="heuristic",
        )

    # 6. Dashboard.
    if _DASHBOARD_RE.match(cleaned):
        return RoutedIntent(
            command="dashboard",
            options={},
            confidence=0.96,
            rationale="Matched dashboard heuristic",
            method="heuristic",
        )

    # 7. Projects.
    if _PROJECTS_RE.match(cleaned):
        return RoutedIntent(
            command="projects",
            options={},
            confidence=0.95,
            rationale="Matched projects heuristic",
            method="heuristic",
        )

    # 8. Help.
    if _HELP_RE.match(cleaned):
        return RoutedIntent(
            command="help",
            options={},
            confidence=0.96,
            rationale="Matched help heuristic",
            method="heuristic",
        )

    return None


def _build_llm_prompt(
    text: str,
    *,
    in_thread: bool,
    task_id: str | None,
    project_name: str | None,
    repo_is_greenfield: bool = False,
    has_spec: bool = False,
) -> str:
    payload = json.dumps(
        {
            "message": text,
            "in_thread": in_thread,
            "task_id": task_id,
            "project_name": project_name,
            "repo_is_greenfield": repo_is_greenfield,
            "has_spec": has_spec,
        },
        ensure_ascii=False,
    )
    return (
        "You are a strict intent classifier for a Discord coding orchestrator bot.\n"
        "Classify the user message into exactly one command from:\n"
        "task, steer, approve, status, preview, kill, abort, dashboard, projects, help, explore, heal, plan, plan_revise.\n\n"
        "Rules:\n"
        "- Do not run tools or modify files. Output ONLY a single JSON object with keys:\n"
        '  {"command": "<cmd>", "options": {...}, "rationale": "<short reason>"}\n'
        "- Command option schemas:\n"
        '  - task: {"prompt": "<text>", "browser_verify": true|false|null, "mode": "auto"|"single"|"experiment"}\n'
        '  - plan: {"goal": "<text>", "auto_advance": true|false}\n'
        '  - plan_revise: {"feedback": "<text>", "task_id": "<id or null>"}\n'
        '  - steer: {"message": "<text>", "task_id": "<id or null>"}\n'
        '  - approve: {"task_id": "<id or null>"}\n'
        '  - status: {"task_id": "<id or null>"}\n'
        '  - preview: {"action": "start"|"verify"|"stop"|"restart"|"status", "target": "<id or project or null>"}\n'
        '  - kill: {"reason": "<text>", "task_id": "<id or null>"}\n'
        '  - abort: {"task_id": "<id or null>"}\n'
        '  - explore: {"goal": "<text>"}\n'
        '  - heal: {"error": "<text>"}\n'
        "  - dashboard / projects / help: {}\n"
        "- Set browser_verify=true if the user asks to verify/test in a browser or build a website/web app/UI; "
        "false only if they explicitly skip browser verification; otherwise null.\n"
        '- Set mode="experiment" if the user asks for competing approaches, A/B testing, or an experiment.\n'
        "- Only choose approve, abort, or plan_revise when in_thread is true or task_id is present.\n\n"
        f"Input:\n{payload}\n"
    )


def _parse_json_object(raw: str) -> dict[str, Any] | None:
    """Extract a JSON object from raw text, tolerating markdown fences or surrounding text."""
    s = (raw or "").strip()
    if not s:
        return None
    # Strip markdown code fences if present
    fence_match = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", s, flags=re.DOTALL)
    if fence_match:
        s = fence_match.group(1).strip()
    try:
        parsed = json.loads(s)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass
    # Fallback: locate first '{' ... last '}'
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


def _extract_llm_payload(stdout: str) -> dict[str, Any] | None:
    """Parse `agy --output-format json` stdout, unwrapping common CLI JSON envelopes."""
    outer = _parse_json_object(stdout)
    if not outer:
        return None
    if isinstance(outer.get("command"), str):
        return outer
    for key in ("result", "response", "content", "text", "output", "message"):
        val = outer.get(key)
        if isinstance(val, dict) and isinstance(val.get("command"), str):
            return val
        if isinstance(val, str):
            inner = _parse_json_object(val)
            if inner and isinstance(inner.get("command"), str):
                return inner
    return None


def _normalize_llm_intent(
    data: dict[str, Any],
    *,
    cleaned: str,
    in_thread: bool,
    effective_task_id: str | None,
    project_name: str | None,
) -> RoutedIntent | None:
    command = data.get("command")
    if not isinstance(command, str):
        return None
    command = command.strip().lower()
    if command not in SUPPORTED_COMMANDS:
        return None

    raw_options = data.get("options", {})
    if raw_options is None:
        raw_options = {}
    if not isinstance(raw_options, dict):
        return None

    rationale = str(data.get("rationale") or "Classified by LLM").strip()
    raw_conf = data.get("confidence", 0.85)
    try:
        confidence = max(0.0, min(1.0, float(raw_conf)))
    except (TypeError, ValueError):
        confidence = 0.85

    options: dict[str, Any] = dict(raw_options)

    if command == "task":
        prompt = options.get("prompt")
        if not isinstance(prompt, str) or not prompt.strip():
            options["prompt"] = cleaned
        inferred_bv = infer_browser_verify(cleaned)
        raw_bv = options.get("browser_verify")
        if inferred_bv is False:
            options["browser_verify"] = False
        elif inferred_bv is True or raw_bv is True:
            options["browser_verify"] = True
        else:
            options["browser_verify"] = None
        mode = str(options.get("mode") or "").strip().lower()
        if should_use_experiment_mode(cleaned) or mode == "experiment":
            options["mode"] = "experiment"
        elif mode in TASK_MODES:
            options["mode"] = mode
        else:
            options["mode"] = "auto"
    elif command == "steer":
        msg = options.get("message")
        if not isinstance(msg, str) or not msg.strip():
            options["message"] = cleaned
        options["task_id"] = options.get("task_id") or effective_task_id
    elif command == "preview":
        action = str(options.get("action") or "start").strip().lower()
        options["action"] = action if action in PREVIEW_ACTIONS else "start"
        options["target"] = options.get("target") or effective_task_id or project_name
    elif command == "kill":
        reason = options.get("reason")
        if not isinstance(reason, str) or not reason.strip():
            options["reason"] = cleaned
        if effective_task_id or options.get("task_id"):
            options["task_id"] = options.get("task_id") or effective_task_id
    elif command in {"approve", "abort"}:
        resolved_tid = options.get("task_id") or effective_task_id
        if not in_thread and not resolved_tid:
            return None
        if resolved_tid:
            options["task_id"] = resolved_tid
    elif command == "status":
        if effective_task_id or options.get("task_id"):
            options["task_id"] = options.get("task_id") or effective_task_id
    elif command == "explore":
        goal = options.get("goal")
        if not isinstance(goal, str) or not goal.strip():
            options["goal"] = cleaned
    elif command == "heal":
        err = options.get("error")
        if not isinstance(err, str) or not err.strip():
            options["error"] = cleaned
    elif command == "plan":
        goal = options.get("goal")
        if not isinstance(goal, str) or not goal.strip():
            options["goal"] = cleaned
        raw_aa = options.get("auto_advance")
        if isinstance(raw_aa, bool):
            options["auto_advance"] = raw_aa
        else:
            options["auto_advance"] = not bool(_NO_AUTO_ADVANCE_RE.search(cleaned))
    elif command == "plan_revise":
        if not in_thread and not effective_task_id:
            return None
        fb = options.get("feedback") or options.get("message")
        if not isinstance(fb, str) or not fb.strip():
            fb = cleaned
        options["feedback"] = fb
        options["message"] = fb
        resolved_tid = options.get("task_id") or effective_task_id
        if resolved_tid:
            options["task_id"] = resolved_tid
    elif command in {"dashboard", "projects", "help"}:
        options = {}

    return RoutedIntent(
        command=command,
        options=options,
        confidence=confidence,
        rationale=rationale,
        method="llm",
    )


@functools.lru_cache(maxsize=1)
def _needs_arm64_arch_prefix() -> bool:
    """Return True when running under Rosetta (x86_64) on Apple Silicon macOS with /usr/bin/arch available."""
    if platform.system() != "Darwin" or not Path("/usr/bin/arch").exists():
        return False
    if platform.machine() != "x86_64":
        return False
    try:
        libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        translated = ctypes.c_int(0)
        size = ctypes.c_size_t(ctypes.sizeof(translated))
        rc = libc.sysctlbyname(
            b"sysctl.proc_translated",
            ctypes.byref(translated),
            ctypes.byref(size),
            None,
            0,
        )
        return rc == 0 and translated.value == 1
    except OSError:
        return False


def _arm64_launch_prefix() -> list[str]:
    """Return `['/usr/bin/arch', '-arm64']` when running under Rosetta on Apple Silicon."""
    if _needs_arm64_arch_prefix():
        return ["/usr/bin/arch", "-arm64"]
    return []


def resolve_agy_bin(explicit_bin: str | None = None) -> str | None:
    """Resolve the `agy` CLI path via PATH or `~/.local/bin/agy` fallback."""
    if explicit_bin:
        if Path(explicit_bin).is_file():
            return explicit_bin
        if explicit_bin != "agy":
            return None
    found = shutil.which("agy")
    if found:
        return found
    local_agy = Path.home() / ".local" / "bin" / "agy"
    if local_agy.exists():
        return str(local_agy)
    return None


def build_agy_command(
    agy_bin: str,
    prompt: str,
    *,
    output_format: str = "json",
    add_dirs: Sequence[str | Path] | None = None,
    effort: str = "low",
    skip_permissions: bool = True,
) -> list[str]:
    """Build a non-interactive, arm64-safe `agy -p` command."""
    cmd: list[str] = [
        *_arm64_launch_prefix(),
        agy_bin,
        "-p",
        prompt,
        "--mode",
        "auto",
    ]
    if skip_permissions:
        cmd.append("--dangerously-skip-permissions")
    cmd.extend(["--effort", effort, "--output-format", output_format])
    if add_dirs:
        seen: set[str] = set()
        for d in add_dirs:
            d_str = str(Path(d).expanduser().resolve())
            if d_str and d_str not in seen:
                seen.add(d_str)
                cmd.extend(["--add-dir", d_str])
    return cmd


def _llm_route(
    cleaned: str,
    *,
    in_thread: bool,
    effective_task_id: str | None,
    project_name: str | None,
    llm_timeout: float,
    repo_is_greenfield: bool = False,
    has_spec: bool = False,
) -> RoutedIntent | None:
    agy_bin = resolve_agy_bin()
    if not agy_bin:
        return None

    prompt = _build_llm_prompt(
        cleaned,
        in_thread=in_thread,
        task_id=effective_task_id,
        project_name=project_name,
        repo_is_greenfield=repo_is_greenfield,
        has_spec=has_spec,
    )
    cmd = build_agy_command(
        agy_bin,
        prompt,
        output_format="json",
        effort="low",
        skip_permissions=False,
    )
    try:
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=llm_timeout,
            check=False,
        )
    except (subprocess.TimeoutExpired, OSError):
        return None

    if proc.returncode != 0 or not proc.stdout:
        return None

    parsed = _extract_llm_payload(proc.stdout)
    if not parsed:
        return None

    return _normalize_llm_intent(
        parsed,
        cleaned=cleaned,
        in_thread=in_thread,
        effective_task_id=effective_task_id,
        project_name=project_name,
    )


def _contextual_fallback(
    cleaned: str,
    *,
    in_thread: bool,
    effective_task_id: str | None,
) -> RoutedIntent:
    if in_thread:
        return RoutedIntent(
            command="steer",
            options={"message": cleaned, "task_id": effective_task_id},
            confidence=0.6,
            rationale="Defaulted to steer inside task thread",
            method="fallback",
        )
    return RoutedIntent(
        command="task",
        options={
            "prompt": cleaned,
            "browser_verify": infer_browser_verify(cleaned),
            "mode": "experiment" if should_use_experiment_mode(cleaned) else "auto",
        },
        confidence=0.6,
        rationale="Defaulted to task outside thread",
        method="fallback",
    )


def route_mention_intent(
    text: str,
    *,
    in_thread: bool,
    task_id: str | None = None,
    project_name: str | None = None,
    use_llm: bool = True,
    llm_timeout: float = 10.0,
    repo_is_greenfield: bool = False,
    has_spec: bool = False,
) -> RoutedIntent:
    """Route a mention-stripped Discord message to a structured orchestrator slash command.

    Resolution order:
    1. Fast-path high-confidence heuristics (`confidence >= 0.9`, `method="heuristic"`).
    2. Optional headless `agy -p ... --output-format json` LLM classifier (`method="llm"`).
    3. Contextual fallback (`steer` in thread, `task` outside thread; `method="fallback"`).
    """
    cleaned = re.sub(r"\s+", " ", (text or "")).strip()
    effective_task_id = task_id or extract_task_id(cleaned)

    heuristic = _heuristic_route(
        cleaned,
        in_thread=in_thread,
        effective_task_id=effective_task_id,
        project_name=project_name,
    )
    if heuristic is not None and heuristic.confidence >= 0.9:
        return heuristic

    if use_llm:
        llm_intent = _llm_route(
            cleaned,
            in_thread=in_thread,
            effective_task_id=effective_task_id,
            project_name=project_name,
            llm_timeout=llm_timeout,
            repo_is_greenfield=repo_is_greenfield,
            has_spec=has_spec,
        )
        if llm_intent is not None:
            return llm_intent

    return _contextual_fallback(
        cleaned,
        in_thread=in_thread,
        effective_task_id=effective_task_id,
    )
