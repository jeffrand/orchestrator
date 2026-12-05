"""CLI entrypoint for the orchestrator host service."""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path

from orchestrator.config import OrchestratorConfig
from orchestrator.coordinator import HostCoordinator
from orchestrator.discord_bridge import DiscordGatewayClient, DiscordRestClient
from orchestrator.ic1 import RedisEventBus


async def _run_discord_bridge(config: OrchestratorConfig) -> None:
    if not config.discord_bot_token:
        raise SystemExit("DISCORD_BOT_TOKEN is not set (export it or put it in ~/.config/orchestrator/.env)")
    bus = RedisEventBus(config.redis_url)
    rest = DiscordRestClient(
        bot_token=config.discord_bot_token,
        application_id=config.discord_application_id,
        repo_root=config.repo_root,
    )
    gw = DiscordGatewayClient(config=config, bus=bus, rest=rest)
    try:
        await gw.run_forever()
    finally:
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="orchestrator", description="Host orchestrator CLI")
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    sub = parser.add_subparsers(dest="subcommand", required=True)

    sub.add_parser("discord-bridge", help="Run the Discord Gateway v10 bridge")
    sub.add_parser("ping-discord", help="Verify Discord bot auth and target channel access")
    sub.add_parser("register-commands", help="Register /task, /status, /steer, /approve, /abort in guild")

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
    if args.subcommand == "smoke":
        cmd = [c for c in args.cmd if c != "--"] or ["python3", "-c", "print('ok')"]
        asyncio.run(_run_smoke(config, cmd, use_docker=not args.no_docker))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
