"""Path 2 Experiment Engine: Dynamic Track Planner, Container Verification & Blind Verifier."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from orchestrator.config import OrchestratorConfig
from orchestrator.container import ContainerRunner
from orchestrator.worktree import WorktreeHandle, WorktreeManager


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


def plan_task_tracks(
    prompt: str,
    explicit_mode: str = "auto",
    claude_bin: str | None = None,
    agy_bin: str | None = None,
    explicit_runner: str = "auto",
) -> list[TrackSpec]:
    """Plan either a single execution track or 2 competing hypothesis tracks."""
    req_runner = (explicit_runner or "auto").strip().lower()
    if req_runner == "agy" and agy_bin:
        default_runner = "agy"
    elif req_runner == "claude" and claude_bin:
        default_runner = "claude"
    else:
        default_runner = "claude" if claude_bin and not agy_bin else ("agy" if agy_bin else "none")
    if not _should_experiment(prompt, explicit_mode):
        return [
            TrackSpec(
                track="track-main",
                runner=default_runner,
                hypothesis="Direct single-track implementation matching request specification.",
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
    return [
        TrackSpec(
            track="track-a",
            runner=runner_a,
            hypothesis="Track A: Minimal, modular change set prioritizing simplicity and fast test greenness.",
            app_port=WorktreeManager.allocate_free_port(),
        ),
        TrackSpec(
            track="track-b",
            runner=runner_b,
            hypothesis="Track B: Defensive, extensible design prioritizing edge-case coverage and UX polish.",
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
    has_python_tests = (handle.path / "pyproject.toml").exists() or (handle.path / "tests").is_dir()
    if not has_python_tests:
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

    import sys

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


def _score_outcome(out: TrackOutcome) -> tuple[int, int, int, int, float]:
    """Higher tuple wins: (has_changes, tests_passed, zero_exit, has_screenshots, -diff_complexity)."""
    has_shots = 1 if any(a.endswith((".png", ".webp", ".jpg")) for a in out.artifacts) else 0
    return (
        1 if out.diff_lines > 0 else 0,
        1 if out.tests_passed else 0,
        1 if out.exit_code == 0 else 0,
        has_shots,
        -(out.diff_lines * 0.01 + out.duration_sec),
    )


def judge_competing_tracks(
    tid: str,
    outcomes: list[TrackOutcome],
    claude_bin: str | None = None,
) -> dict[str, Any]:
    """Blindly score competing tracks on empirical signals and optional LLM diff review."""
    ranked = sorted(outcomes, key=_score_outcome, reverse=True)
    winner = ranked[0]
    losers = ranked[1:]
    any_passed = any(o.tests_passed and o.exit_code == 0 and o.diff_lines > 0 for o in outcomes)

    blind_reason = ""
    passing_count = sum(1 for o in outcomes if o.tests_passed and o.exit_code == 0 and o.diff_lines > 0)
    if claude_bin and Path(claude_bin).is_file() and passing_count >= 2:
        blind_prompt = (
            "You are a Blind Verifier comparing two anonymized implementation tracks for task "
            f"`{tid}`. Pick Candidate 1 or Candidate 2 based strictly on test reliability, "
            "simplicity, and cleanliness. Return strict JSON: "
            '{"winner": 1 or 2, "rationale": "one sentence", "rule_learned": "concise rule"}.\n\n'
            + "\n\n".join(
                f"=== Candidate {idx + 1} ===\nexit={o.exit_code}, tests_passed={o.tests_passed}, "
                f"diff_lines={o.diff_lines}, artifacts={len(o.artifacts)}\n"
                f"Diff stat:\n{o.diff_stat[:500]}\nSummary:\n{o.output_text[:600]}"
                for idx, o in enumerate(outcomes[:2])
            )
        )
        try:
            proc = subprocess.run(
                [claude_bin, "-p", blind_prompt, "--output-format", "json", "--tools", ""],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                parsed = json.loads(proc.stdout)
                text_val = parsed.get("result") if isinstance(parsed, dict) else None
                if isinstance(text_val, str) and "{" in text_val:
                    inner = json.loads(text_val[text_val.find("{") : text_val.rfind("}") + 1])
                    idx_pick = int(inner.get("winner", 1)) - 1
                    if 0 <= idx_pick < len(outcomes) and outcomes[idx_pick].tests_passed:
                        winner = outcomes[idx_pick]
                        losers = [o for o in outcomes if o.track != winner.track]
                        blind_reason = str(inner.get("rationale") or "")
        except Exception:
            pass

    loser_tracks = [l.track for l in losers]
    decision = f"SHIP {winner.track}" if any_passed else "KILL ALL"
    scorecard = [
        {
            "track": o.track,
            "runner": o.runner,
            "tests_passed": o.tests_passed,
            "exit_code": o.exit_code,
            "diff_lines": o.diff_lines,
            "duration_sec": round(o.duration_sec, 1),
            "sandboxed": o.sandboxed,
            "selected": o.track == winner.track and any_passed,
        }
        for o in outcomes
    ]
    evidence = blind_reason or (
        (
            f"Selected `{winner.track}` (tests_passed={winner.tests_passed}, "
            f"diff={winner.diff_lines}L, {winner.duration_sec:.1f}s) over {', '.join(loser_tracks) or 'none'}."
        )
        if any_passed
        else "No competing track passed checks with non-empty code changes (KILL ALL)."
    )
    return {
        "decision": decision,
        "winner_track": winner.track if any_passed else None,
        "loser_tracks": loser_tracks if any_passed else [o.track for o in outcomes],
        "evidence": evidence,
        "scorecard": scorecard,
        "rule_learned": f"Experiment `{tid}`: `{winner.track}` ({winner.runner}) outperformed alternatives ({evidence[:160]}).",
    }
