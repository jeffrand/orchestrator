"""CLI entrypoint for the orchestrator host service."""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path

from orchestrator.agent_mcp import serve_agent_mcp_stdio
from orchestrator.config import OrchestratorConfig
from orchestrator.coordinator import HostCoordinator
from orchestrator.discord_bridge import DiscordGatewayClient, DiscordRestClient
from orchestrator.ic1 import RedisEventBus
from orchestrator.mcp_app import serve_mcp_stdio
from orchestrator.preview import ensure_preview_config
from orchestrator.projects import ProjectConfig, ProjectRegistry
from orchestrator.web_dashboard import serve_dashboard


async def _run_discord_bridge(config: OrchestratorConfig) -> None:
    if not config.discord_bot_token:
        raise SystemExit("DISCORD_BOT_TOKEN is not set (export it or put it in ~/.config/orchestrator/.env)")
    bus = RedisEventBus(config.redis_url)
    coord = HostCoordinator(config, bus=bus)
    rest = DiscordRestClient(
        bot_token=config.discord_bot_token,
        application_id=config.discord_application_id,
        repo_root=config.repo_root,
    )
    gw = DiscordGatewayClient(config=config, bus=bus, rest=rest, on_inbound=coord.handle_inbound_event)
    stop_event = asyncio.Event()
    try:
        print(f"Discord bridge starting (guild={config.discord_guild_id}, channel={config.discord_channel_id})...", flush=True)
        await asyncio.gather(
            gw.run_forever(stop_event=stop_event),
            gw.run_outbound_pump(stop_event=stop_event),
            coord.run_inbound_loop(stop_event=stop_event),
        )
    finally:
        stop_event.set()
        await rest.close()
        await bus.close()


async def _run_smoke(config: OrchestratorConfig, command: list[str], use_docker: bool) -> None:
    coord = HostCoordinator(config)
    try:
        res = await coord.execute_container_track(command=command, track="smoke", use_docker=use_docker)
        print(f"task_id={res.task_id} exit_code={res.container_result.exit_code} msg_id={res.outbound_msg_id}")
    finally:
        await coord.bus.close()


async def _run_ping_discord(config: OrchestratorConfig) -> None:
    if not config.discord_bot_token:
        raise SystemExit("DISCORD_BOT_TOKEN is not set")
    rest = DiscordRestClient(
        bot_token=config.discord_bot_token,
        application_id=config.discord_application_id,
        repo_root=config.repo_root,
    )
    try:
        me = await rest.get_current_user()
        ch = await rest.get_channel(config.discord_channel_id)
        print(f"bot={me.get('username')}#{me.get('discriminator')} id={me.get('id')}")
        print(f"channel={ch.get('name')} id={ch.get('id')} type={ch.get('type')} guild={ch.get('guild_id')}")
    finally:
        await rest.close()


async def _run_register_commands(config: OrchestratorConfig) -> None:
    if not config.discord_bot_token or not config.discord_application_id:
        raise SystemExit("DISCORD_BOT_TOKEN and DISCORD_APPLICATION_ID must be set")
    rest = DiscordRestClient(
        bot_token=config.discord_bot_token,
        application_id=config.discord_application_id,
        repo_root=config.repo_root,
    )
    try:
        cmds = await rest.register_guild_commands(config.discord_guild_id)
        names = [c.get("name") for c in cmds]
        print(f"registered_commands={names} guild_id={config.discord_guild_id}")
    finally:
        await rest.close()


async def _run_project_add(
    config: OrchestratorConfig,
    name: str,
    repo_path: Path,
    channel_id: str | None,
    create_forum: bool,
    feedback_mode: bool = False,
) -> None:
    registry = ProjectRegistry()
    resolved_channel_id = channel_id or ""
    channel_type = "forum"
    if create_forum:
        if not config.discord_bot_token:
            raise SystemExit("DISCORD_BOT_TOKEN must be set to create a Discord Forum channel")
        rest = DiscordRestClient(
            bot_token=config.discord_bot_token,
            application_id=config.discord_application_id,
            repo_root=config.repo_root,
        )
        try:
            ch = await rest.create_forum_channel(
                guild_id=config.discord_guild_id,
                name=f"proj-{name}".lower().replace("_", "-"),
                topic=f"Orchestrator tasks for {name} ({repo_path.resolve()})",
            )
            resolved_channel_id = str(ch["id"])
            channel_type = "forum"
        finally:
            await rest.close()
    elif not resolved_channel_id:
        raise SystemExit("Provide --channel-id or --create-forum")
    else:
        channel_type = "text"

    proj = ProjectConfig(
        name=name,
        channel_id=resolved_channel_id,
        repo_root=str(repo_path.resolve()),
        channel_type=channel_type,
        feedback_mode=feedback_mode or ("feedback" in name.lower()),
    )
    registry.register(proj)
    cfg_path, preview_status = ensure_preview_config(repo_path.resolve(), project_name=name)
    mode_tag = " [feedback]" if proj.feedback_mode else ""
    print(
        f"registered project={proj.name}{mode_tag} channel_id={proj.channel_id} "
        f"type={proj.channel_type} repo={proj.repo_root} preview={preview_status} ({cfg_path})"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="orchestrator", description="Host orchestrator CLI")
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    sub = parser.add_subparsers(dest="subcommand", required=True)

    sub.add_parser("discord-bridge", help="Run the Discord Gateway v10 bridge")
    sub.add_parser("ping-discord", help="Verify Discord bot auth and target channel access")
    sub.add_parser("register-commands", help="Register /task, /status, /steer, /approve, /abort, /projects in guild")
    sub.add_parser("mcp-app", help="Run the Antigravity Sidecar Widget MCP App over stdio")
    amcp = sub.add_parser("agent-mcp", help="Run the Agent-to-Orchestrator stdio MCP server for workers")
    amcp.add_argument("--task-id", required=True)
    amcp.add_argument("--track", default="track-main")

    dash = sub.add_parser("dashboard", help="Start the Workflow DAG / Kanban / Timeline web UI")
    dash.add_argument("--host", default="127.0.0.1")
    dash.add_argument("--port", type=int, default=8765)

    proj_parser = sub.add_parser("project", help="Manage per-project Discord channel mappings")
    proj_sub = proj_parser.add_subparsers(dest="project_cmd", required=True)
    proj_sub.add_parser("list", help="List registered projects")
    proj_add = proj_sub.add_parser("add", help="Register a project channel")
    proj_add.add_argument("name", help="Project name (e.g. orchestrator)")
    proj_add.add_argument("--repo", type=Path, required=True, help="Path to local git repository")
    proj_add.add_argument("--channel-id", default=None, help="Existing Discord channel ID")
    proj_add.add_argument("--create-forum", action="store_true", help="Create a new GUILD_FORUM channel in Discord")
    proj_add.add_argument(
        "--feedback-mode",
        action="store_true",
        help="Enable clarify-first feedback mode (confirm understanding + solution via direct question before editing)",
    )
    proj_previews = proj_sub.add_parser(
        "ensure-previews",
        help="Ensure .orchestrator/preview.json exists for registered projects",
    )
    proj_previews.add_argument("--project", default=None, help="Only update a single registered project by name")
    proj_previews.add_argument("--force", action="store_true", help="Regenerate even if a non-placeholder config exists")

    smoke = sub.add_parser("smoke", help="Run a single isolated worktree/container smoke task")
    smoke.add_argument("--no-docker", action="store_true", help="Run directly in worktree without Docker")
    smoke.add_argument("cmd", nargs=argparse.REMAINDER, help="Command to execute")

    args = parser.parse_args(argv)
    config = OrchestratorConfig.from_env(repo_root=args.repo_root)

    if args.subcommand == "discord-bridge":
        asyncio.run(_run_discord_bridge(config))
        return 0
    if args.subcommand == "ping-discord":
        asyncio.run(_run_ping_discord(config))
        return 0
    if args.subcommand == "register-commands":
        asyncio.run(_run_register_commands(config))
        return 0
    if args.subcommand == "dashboard":
        serve_dashboard(
            config.redis_url,
            host=args.host,
            port=args.port,
            auth_password=config.dashboard_password,
        )
        return 0
    if args.subcommand == "mcp-app":
        serve_mcp_stdio(config.redis_url)
        return 0
    if args.subcommand == "agent-mcp":
        serve_agent_mcp_stdio(config.redis_url, task_id=args.task_id, track=args.track, repo_root=config.repo_root)
        return 0
    if args.subcommand == "project":
        if args.project_cmd == "list":
            for p in ProjectRegistry().list_projects():
                mode_tag = " [feedback]" if p.feedback_mode else ""
                print(f"{p.name}{mode_tag}: channel={p.channel_id} ({p.channel_type}) repo={p.repo_root}")
            return 0
        if args.project_cmd == "add":
            asyncio.run(_run_project_add(config, args.name, args.repo, args.channel_id, args.create_forum, args.feedback_mode))
            return 0
        if args.project_cmd == "ensure-previews":
            registry = ProjectRegistry()
            targets = (
                [p for p in registry.list_projects() if p.name == args.project]
                if args.project
                else registry.list_projects()
            )
            if args.project and not targets:
                raise SystemExit(f"Unknown project: {args.project}")
            seen_roots: set[Path] = set()
            for p in targets:
                rp = p.repo_path
                if rp in seen_roots or not rp.is_dir():
                    continue
                seen_roots.add(rp)
                cfg_path, status = ensure_preview_config(rp, project_name=p.name, force=args.force)
                print(f"{p.name}: preview={status} ({cfg_path})")
            return 0
    if args.subcommand == "smoke":
        cmd = [c for c in args.cmd if c != "--"] or ["python3", "-c", "print('ok')"]
        asyncio.run(_run_smoke(config, cmd, use_docker=not args.no_docker))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
