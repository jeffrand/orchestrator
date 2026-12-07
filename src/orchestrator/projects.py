"""Host-side Project Registry mapping Discord channels 1:1 to repositories."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, replace
from pathlib import Path


@dataclass(frozen=True)
class ProjectConfig:
    name: str
    channel_id: str
    repo_root: str
    channel_type: str = "forum"  # "forum" (type 15) or "text" (type 0)
    default_branch: str = "main"
    container_image: str = "python:3.13-slim"
    feedback_mode: bool = False
    archived: bool = False

    @property
    def repo_path(self) -> Path:
        return Path(self.repo_root).expanduser().resolve()


class ProjectRegistry:
    """Loads and persists channel_id -> ProjectConfig mappings at ~/.config/orchestrator/projects.json."""

    def __init__(self, registry_path: Path | None = None) -> None:
        self.path = registry_path or (Path.home() / ".config" / "orchestrator" / "projects.json")
        self._by_channel: dict[str, ProjectConfig] = {}
        self.load()

    def load(self) -> None:
        if not self.path.is_file():
            self._by_channel = {}
            return
        raw = json.loads(self.path.read_text(encoding="utf-8"))
        self._by_channel = {
            str(item["channel_id"]): ProjectConfig(**item)
            for item in raw.get("projects", [])
        }

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {"projects": [asdict(p) for p in self._by_channel.values()]}
        self.path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    def register(self, project: ProjectConfig) -> None:
        self._by_channel[project.channel_id] = project
        self.save()

    def get_by_channel(self, channel_id: str) -> ProjectConfig | None:
        return self._by_channel.get(str(channel_id))

    def get_by_name(self, name: str) -> ProjectConfig | None:
        for proj in self._by_channel.values():
            if proj.name == name:
                return proj
        return None

    def list_projects(self, *, include_archived: bool = True) -> list[ProjectConfig]:
        projects = list(self._by_channel.values())
        if include_archived:
            return projects
        return [p for p in projects if not p.archived]

    def set_archived(self, name: str, archived: bool) -> ProjectConfig | None:
        if self.path.is_file():
            self.load()
        for ch_id, proj in list(self._by_channel.items()):
            if proj.name == name:
                updated = replace(proj, archived=bool(archived))
                self._by_channel[ch_id] = updated
                self.save()
                return updated
        return None
