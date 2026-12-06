"""IC-2: Git Worktree & Stacked-PR Manager."""

from __future__ import annotations

import hashlib
import socket
import subprocess
from dataclasses import dataclass
from pathlib import Path

from orchestrator.ic1 import TASK_ID_RE, TRACK_RE


@dataclass(frozen=True)
class WorktreeHandle:
    task_id: str
    track: str
    branch: str
    path: Path
    port_slot: int


class WorktreeManager:
    """Manages isolated .worktrees/<task_id>/<track> checkouts on swarm/<task_id>/<track>."""

    def __init__(self, repo_root: Path, worktree_dir_name: str = ".worktrees") -> None:
        self.repo_root = repo_root.resolve()
        self.worktrees_root = self.repo_root / worktree_dir_name

    def _run_git(self, args: list[str], cwd: Path | None = None, timeout: int = 120) -> str:
        proc = subprocess.run(
            ["git", *args],
            cwd=str(cwd or self.repo_root),
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout).strip()
            raise RuntimeError(f"git {' '.join(args)} failed ({proc.returncode}): {detail}")
        return proc.stdout.strip()

    @staticmethod
    def ensure_gitignore(repo_dir: Path) -> None:
        """Ensure .artifacts/ and .worktrees/ are excluded before staging files."""
        gi = repo_dir / ".gitignore"
        existing = gi.read_text(encoding="utf-8") if gi.is_file() else ""
        lines = existing.splitlines()
        additions = [entry for entry in (".artifacts/", ".worktrees/") if entry not in lines]
        if additions:
            prefix = (existing.rstrip("\n") + "\n") if existing.strip() else ""
            gi.write_text(prefix + "\n".join(additions) + "\n", encoding="utf-8")

    @staticmethod
    def allocate_free_port() -> int:
        """Bind an OS-assigned ephemeral TCP port so parallel tracks never collide."""
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])

    @staticmethod
    def branch_name(task_id: str, track: str) -> str:
        return f"swarm/{task_id}/{track}"

    @staticmethod
    def compute_port_slot(task_id: str, track: str) -> int:
        # Collision-resistant blake2b slot in [0, 999] -> APP_PORT = 8000 + slot
        digest = hashlib.blake2b(f"{task_id}:{track}".encode("utf-8"), digest_size=4).digest()
        return int.from_bytes(digest, "big") % 1000

    def worktree_path(self, task_id: str, track: str) -> Path:
        if not TASK_ID_RE.match(task_id):
            raise ValueError(f"Invalid task_id: {task_id!r}")
        if not TRACK_RE.match(track):
            raise ValueError(f"Invalid track: {track!r}")
        return self.worktrees_root / task_id / track

    def create_worktree(self, task_id: str, track: str, base_ref: str = "HEAD") -> WorktreeHandle:
        wt_path = self.worktree_path(task_id, track)
        branch = self.branch_name(task_id, track)
        wt_path.parent.mkdir(parents=True, exist_ok=True)

        if not wt_path.exists():
            self._run_git(
                [
                    "worktree",
                    "add",
                    "--lock",
                    "--reason",
                    f"swarm:{task_id}:{track}",
                    "-b",
                    branch,
                    str(wt_path),
                    base_ref,
                ]
            )
            (wt_path / ".artifacts" / "screenshots").mkdir(parents=True, exist_ok=True)
            (wt_path / ".artifacts" / "reports").mkdir(parents=True, exist_ok=True)

        return WorktreeHandle(
            task_id=task_id,
            track=track,
            branch=branch,
            path=wt_path,
            port_slot=self.compute_port_slot(task_id, track),
        )

    def park_task_worktrees(self, task_id: str) -> list[Path]:
        """Detach active linked worktrees for task_id to HEAD before git rebase --update-refs."""
        task_dir = self.worktrees_root / task_id
        parked: list[Path] = []
        if not task_dir.is_dir():
            return parked
        for child in sorted(task_dir.iterdir()):
            if child.is_dir() and (child / ".git").exists():
                self._run_git(["checkout", "--detach", "HEAD"], cwd=child)
                parked.append(child)
        return parked

    def remove_worktree(self, task_id: str, track: str, delete_branch: bool = False) -> None:
        wt_path = self.worktree_path(task_id, track)
        branch = self.branch_name(task_id, track)
        if wt_path.exists():
            try:
                self._run_git(["worktree", "unlock", str(wt_path)])
            except RuntimeError:
                pass
            self._run_git(["worktree", "remove", "--force", str(wt_path)])
        if delete_branch:
            try:
                self._run_git(["branch", "-D", branch])
            except RuntimeError:
                pass

    def commit_and_push(self, task_id: str, track: str, message: str) -> tuple[str | None, bool]:
        """Stage code changes (excluding .artifacts/), commit if dirty, and push branch to origin."""
        wt_path = self.worktree_path(task_id, track)
        if not wt_path.is_dir():
            raise FileNotFoundError(f"Worktree not found: {wt_path}")

        self.ensure_gitignore(wt_path)
        self._run_git(["add", "-A"], cwd=wt_path)
        for excluded in (".artifacts", ".worktrees"):
            try:
                self._run_git(["reset", "-q", "--", excluded], cwd=wt_path)
            except RuntimeError:
                pass
        staged = self._run_git(["diff", "--cached", "--name-only"], cwd=wt_path)
        committed = False
        if staged.strip():
            self._run_git(["commit", "-m", message], cwd=wt_path)
            committed = True

        sha = self._run_git(["rev-parse", "--short", "HEAD"], cwd=wt_path)
        branch = self.branch_name(task_id, track)
        try:
            self._run_git(["push", "-u", "origin", branch], cwd=wt_path)
            pushed = True
        except RuntimeError:
            pushed = False
        return (sha if committed or sha else None), pushed
