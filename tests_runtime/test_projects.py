"""Tests for per-project Discord channel registry and routing."""

from __future__ import annotations

from pathlib import Path
import subprocess

import httpx
import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.discord_bridge import DiscordGatewayClient, DiscordRestClient
from orchestrator.ic1 import RedisEventBus
from orchestrator.projects import ProjectConfig, ProjectRegistry


def test_project_registry_persistence(tmp_path: Path) -> None:
    reg_file = tmp_path / "projects.json"
    reg = ProjectRegistry(reg_file)
    assert reg.list_projects() == []

    proj = ProjectConfig(
        name="webapp",
        channel_id="999000111",
        repo_root=str(tmp_path / "webapp"),
        channel_type="forum",
    )
    reg.register(proj)

    reloaded = ProjectRegistry(reg_file)
    got = reloaded.get_by_channel("999000111")
    assert got is not None
    assert got.name == "webapp"
    assert got.channel_type == "forum"


@pytest.mark.asyncio
async def test_gateway_routes_task_to_registered_project(redis_url: str, tmp_path: Path) -> None:
    reg = ProjectRegistry(tmp_path / "projects.json")
    repo_dir = tmp_path / "my-api"
    repo_dir.mkdir()
    reg.register(ProjectConfig(name="my-api", channel_id="chan_api_1", repo_root=str(repo_dir), channel_type="forum"))

    def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"id": "ok"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(repo_root=tmp_path, discord_bot_token="fake", discord_application_id="app_1")
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=reg)

    try:
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_proj",
                "token": "tok_proj",
                "channel_id": "chan_api_1",
                "member": {"user": {"id": "user_1"}},
                "data": {"name": "task", "options": [{"name": "prompt", "value": "Add /healthz"}]},
            },
        )
        assert env is not None
        assert env.payload.model_extra["project"] == "my-api"
        assert env.payload.model_extra["repo_root"] == str(repo_dir.resolve())
    finally:
        await rest.close()
        await bus.close()


@pytest.mark.asyncio
async def test_slash_project_add_creates_forum_and_inits_repo(redis_url: str, tmp_path: Path) -> None:
    reg = ProjectRegistry(tmp_path / "projects.json")
    new_repo = tmp_path / "brand-new-app"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/callback"):
            return httpx.Response(204, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        if request.url.path.endswith("/channels"):
            return httpx.Response(201, json={"id": "777888999", "name": "proj-brand-new-app", "type": 15}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})
        return httpx.Response(200, json={"id": "ok"}, headers={"X-RateLimit-Remaining": "5", "X-RateLimit-Reset-After": "0.1"})

    cfg = OrchestratorConfig(repo_root=tmp_path, discord_bot_token="fake", discord_application_id="app_1", discord_guild_id="g_1")
    bus = RedisEventBus(redis_url)
    rest = DiscordRestClient("fake", "app_1", tmp_path, transport=httpx.MockTransport(handler))
    gw = DiscordGatewayClient(config=cfg, bus=bus, rest=rest, projects=reg)

    try:
        env = await gw.handle_dispatch(
            "INTERACTION_CREATE",
            {
                "id": "int_padd",
                "token": "tok_padd",
                "channel_id": "1578730904258347120",
                "member": {"user": {"id": "user_1"}},
                "data": {
                    "name": "project-add",
                    "options": [
                        {"name": "name", "value": "brand-new-app"},
                        {"name": "repo", "value": str(new_repo)},
                    ],
                },
            },
        )
        assert env is None
        assert (new_repo / ".git").is_dir()
        assert (new_repo / ".orchestrator" / "preview.json").is_file()
        assert (new_repo / ".orchestrator" / "preview_placeholder" / "index.html").is_file()
        saved = reg.get_by_channel("777888999")
        assert saved is not None
        assert saved.name == "brand-new-app"
        assert saved.channel_type == "text"
    finally:
        await rest.close()
        await bus.close()


def test_cli_project_add_and_ensure_previews(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import json

    from orchestrator import cli

    reg_path = tmp_path / "projects.json"
    monkeypatch.setattr(cli, "ProjectRegistry", lambda: ProjectRegistry(reg_path))

    split_repo = tmp_path / "split-app"
    (split_repo / "web").mkdir(parents=True)
    (split_repo / "backend").mkdir(parents=True)
    (split_repo / "web" / "package.json").write_text(
        json.dumps({"scripts": {"dev": "nuxt dev --port 3001"}}),
        encoding="utf-8",
    )
    (split_repo / "backend" / "manage.py").write_text("# django\n", encoding="utf-8")

    rc = cli.main(["project", "add", "split-app", "--repo", str(split_repo), "--channel-id", "chan_split"])
    assert rc == 0
    cfg_file = split_repo / ".orchestrator" / "preview.json"
    assert cfg_file.is_file()
    cfg = json.loads(cfg_file.read_text(encoding="utf-8"))
    assert cfg["kind"] == "detected"
    assert cfg["cwd"] == "web"
    assert len(cfg["companions"]) == 1
    assert cfg["companions"][0]["cwd"] == "backend"

    # Also test ensure-previews on a previously registered repo that lacked preview.json
    plain_repo = tmp_path / "plain-app"
    plain_repo.mkdir()
    (plain_repo / "README.md").write_text("# Plain\n", encoding="utf-8")
    ProjectRegistry(reg_path).register(
        ProjectConfig(name="plain-app", channel_id="chan_plain", repo_root=str(plain_repo), channel_type="text")
    )
    rc2 = cli.main(["project", "ensure-previews"])
    assert rc2 == 0
    assert (plain_repo / ".orchestrator" / "preview.json").is_file()
    plain_cfg = json.loads((plain_repo / ".orchestrator" / "preview.json").read_text(encoding="utf-8"))
    assert plain_cfg["kind"] == "placeholder"


def test_setup_project_repo_defers_github_creation_by_default(tmp_path: Path, monkeypatch) -> None:
    """Adding a project must NOT create a GitHub repo eagerly during setup/planning."""
    gh_calls: list[list[str]] = []
    real_run = subprocess.run

    def _spy_run(cmd, *args, **kwargs):
        if isinstance(cmd, list) and cmd and "gh" in str(cmd[0]):
            gh_calls.append([str(c) for c in cmd])
            return subprocess.CompletedProcess(cmd, 0, stdout="https://github.com/test/demo\n", stderr="")
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr("orchestrator.discord_bridge.shutil.which", lambda name: "/usr/local/bin/gh" if name == "gh" else None)
    monkeypatch.setattr("orchestrator.discord_bridge.subprocess.run", _spy_run)

    local_dir = tmp_path / "idea-app"
    repo_path, note = DiscordGatewayClient._setup_project_repo("idea-app", str(local_dir))
    assert repo_path == local_dir.resolve()
    assert (repo_path / ".git").is_dir()
    assert gh_calls == []
    assert "deferred" in note.lower()


@pytest.mark.asyncio
async def test_coordinator_lazily_creates_github_remote_on_first_pr(tmp_path: Path, monkeypatch) -> None:
    """GitHub repo is created lazily only when _ensure_github_remote runs on first code PR."""
    from orchestrator.coordinator import HostCoordinator

    class _StubBus:
        def __init__(self) -> None:
            self.published: list[tuple[str, object]] = []

        def discord_outbound_stream(self, tid: str) -> str:
            return f"discord:outbound:{tid}"

        async def publish(self, stream: str, env: object) -> None:
            self.published.append((stream, env))

    repo = tmp_path / "lazy-tri"
    repo.mkdir()
    subprocess.run(["git", "init", "-b", "main"], cwd=str(repo), check=True, capture_output=True)
    (repo / "README.md").write_text("# lazy-tri\n", encoding="utf-8")
    subprocess.run(["git", "add", "README.md"], cwd=str(repo), check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "Initial commit"], cwd=str(repo), check=True, capture_output=True)

    bus = _StubBus()
    cfg = OrchestratorConfig(repo_root=repo, redis_url="redis://localhost:6379/0")
    coord = HostCoordinator(cfg, bus=bus)  # type: ignore[arg-type]

    monkeypatch.setenv("ORCHESTRATOR_AUTO_CREATE_GITHUB_REPO", "1")
    monkeypatch.setattr("orchestrator.coordinator.shutil.which", lambda name: "/usr/local/bin/gh" if name == "gh" else None)

    created_cmds: list[list[str]] = []
    origin_url = {"val": ""}

    def _fake_run(cmd, *, cwd=None, timeout=60):
        cmd_s = [str(c) for c in cmd]
        if cmd_s[:3] == ["git", "remote", "get-url"]:
            if origin_url["val"]:
                return subprocess.CompletedProcess(cmd_s, 0, stdout=origin_url["val"] + "\n", stderr="")
            return subprocess.CompletedProcess(cmd_s, 2, stdout="", stderr="No such remote 'origin'")
        if "gh" in cmd_s[0] and cmd_s[1:3] == ["repo", "create"]:
            created_cmds.append(cmd_s)
            origin_url["val"] = "https://github.com/jeffrand/lazy-tri.git"
            return subprocess.CompletedProcess(cmd_s, 0, stdout=origin_url["val"] + "\n", stderr="")
        return subprocess.CompletedProcess(cmd_s, 0, stdout="", stderr="")

    monkeypatch.setattr(coord, "_run_subprocess_timeout", _fake_run)

    # First call creates private GitHub repo lazily
    url1 = await coord._ensure_github_remote(repo, tid="lazy-tri-1a2b", project_name="lazy-tri")
    assert url1 == "https://github.com/jeffrand/lazy-tri.git"
    assert len(created_cmds) == 1
    assert "--private" in created_cmds[0] and "--push" in created_cmds[0]

    # Second call is a no-op because origin already exists
    url2 = await coord._ensure_github_remote(repo, tid="lazy-tri-1a2b", project_name="lazy-tri")
    assert url2 == "https://github.com/jeffrand/lazy-tri.git"
    assert len(created_cmds) == 1
