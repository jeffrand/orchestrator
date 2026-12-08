"""Host-only configuration loader for the orchestrator.

Secrets (such as DISCORD_BOT_TOKEN) are loaded strictly on the host and
MUST NEVER be passed into task containers or written to worktrees.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _parse_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key:
            values[key] = val
    return values


@dataclass(frozen=True)
class OrchestratorConfig:
    repo_root: Path
    redis_url: str = "redis://127.0.0.1:6379/0"
    worktree_dir_name: str = ".worktrees"
    discord_bot_token: str = ""
    discord_application_id: str = ""
    discord_guild_id: str = "1578730902522040320"
    discord_channel_id: str = "1578730904258347120"
    feedback_channel_id: str = ""
    litellm_base_url: str = "http://127.0.0.1:8080/v1"
    dashboard_url: str = "http://127.0.0.1:8765"
    dashboard_password: str = ""
    allowed_user_ids: tuple[str, ...] = ()
    github_org: str = ""
    github_base_branch: str = "main"
    container_image: str = "python:3.13-slim"
    container_memory: str = "2g"
    container_cpus: str = "2.0"
    container_pids_limit: int = 256
    secret_env_keys: tuple[str, ...] = field(
        default=(
            "DISCORD_BOT_TOKEN",
            "GITHUB_TOKEN",
            "GH_TOKEN",
            "OPENAI_API_KEY",
            "ANTHROPIC_API_KEY",
            "GEMINI_API_KEY",
            "ORCHESTRATOR_DASHBOARD_PASSWORD",
        )
    )

    @property
    def worktrees_root(self) -> Path:
        return self.repo_root / self.worktree_dir_name

    @classmethod
    def from_env(
        cls,
        repo_root: Path | None = None,
        env_file: Path | None = None,
    ) -> "OrchestratorConfig":
        resolved_root = (repo_root or Path.cwd()).resolve()
        default_env = Path.home() / ".config" / "orchestrator" / ".env"
        file_vals = _parse_env_file(env_file or default_env)

        def get(key: str, default: str = "") -> str:
            return os.environ.get(key) or file_vals.get(key) or default

        raw_allowed = get("ORCHESTRATOR_ALLOWED_USER_IDS", "")
        allowed_users = tuple(u.strip() for u in raw_allowed.split(",") if u.strip())
        return cls(
            repo_root=resolved_root,
            redis_url=get("ORCHESTRATOR_REDIS_URL", "redis://127.0.0.1:6379/0"),
            discord_bot_token=get("DISCORD_BOT_TOKEN", ""),
            discord_application_id=get("DISCORD_APPLICATION_ID", ""),
            discord_guild_id=get("DISCORD_GUILD_ID", "1578730902522040320"),
            discord_channel_id=get("DISCORD_CHANNEL_ID", "1578730904258347120"),
            feedback_channel_id=get("ORCHESTRATOR_FEEDBACK_CHANNEL_ID", ""),
            litellm_base_url=get("LITELLM_BASE_URL", "http://127.0.0.1:8080/v1"),
            dashboard_url=get("ORCHESTRATOR_DASHBOARD_URL", "http://127.0.0.1:8765"),
            dashboard_password=get("ORCHESTRATOR_DASHBOARD_PASSWORD", ""),
            allowed_user_ids=allowed_users,
            github_org=get("ORCHESTRATOR_GITHUB_ORG", ""),
            github_base_branch=get("ORCHESTRATOR_BASE_BRANCH", "main"),
            container_image=get("ORCHESTRATOR_CONTAINER_IMAGE", "python:3.13-slim"),
        )
