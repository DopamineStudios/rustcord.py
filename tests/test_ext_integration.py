from __future__ import annotations

import asyncio
from pathlib import Path
import pytest

import rustcord as discord
from rustcord.ext import commands
from rustcord.ext.tasks import loop
from rustcord import __main__ as cli_main


def test_cooldown_mapping() -> None:
    mapping = commands.CooldownMapping(commands.Cooldown(1, 5.0), commands.BucketType.default)
    bucket = mapping.get_bucket(None)  # type: ignore
    assert bucket is not None
    assert bucket.rate == 1
    assert bucket.per == 5.0


def test_flag_converter() -> None:
    class MyFlags(commands.FlagConverter):
        name: str = commands.flag(default="test")
        age: int = commands.flag(default=18)

    assert MyFlags is not None


class DummyCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.loaded = False

    async def cog_load(self):
        self.loaded = True


@pytest.mark.asyncio
async def test_bot_extension_lifecycle(tmp_path: Path) -> None:
    intents = discord.Intents.default()
    bot = commands.Bot(command_prefix="!", intents=intents)
    assert bot is not None

    cog = DummyCog(bot)
    await bot.add_cog(cog)
    assert bot.get_cog("DummyCog") is cog
    assert cog.loaded is True

    await bot.remove_cog("DummyCog")
    assert bot.get_cog("DummyCog") is None


def test_loop_task() -> None:
    counter = 0

    @loop(seconds=0.01, count=2)
    async def my_task():
        nonlocal counter
        counter += 1

    assert my_task.is_running() is False
    assert my_task.seconds == 0.01


def test_cli_newbot_and_newcog(tmp_path: Path) -> None:
    class Args:
        name = "testbot"
        directory = tmp_path
        prefix = "!"
        sharded = False
        no_git = False
        version = False
        subcommand = "newbot"
        func = cli_main.newbot

    parser = cli_main.argparse.ArgumentParser()
    cli_main.newbot(parser, Args())  # type: ignore

    bot_dir = tmp_path / "testbot"
    assert bot_dir.exists()
    assert (bot_dir / "config.py").exists()
    assert (bot_dir / "bot.py").exists()

    class CogArgs:
        name = "mycog"
        directory = bot_dir / "cogs"
        class_name = None
        display_name = None
        hide_commands = False
        full = True
        subcommand = "newcog"
        func = cli_main.newcog

    cli_main.newcog(parser, CogArgs())  # type: ignore
    assert (bot_dir / "cogs" / "mycog.py").exists()
