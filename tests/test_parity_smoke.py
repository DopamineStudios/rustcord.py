from __future__ import annotations

import inspect

import discord
import discord.ext.commands as d_commands
import rustcord
import rustcord.ext.commands as r_commands


def test_version() -> None:
    assert rustcord.__version__ == "2.7.1b11"
    assert rustcord.version_info.major == 2
    assert rustcord.version_info.minor == 7


def test_rust_extension() -> None:
    assert "rustcord-core" in rustcord.rust_version()


def test_top_level_exports_parity() -> None:
    d_pub = {k for k in vars(discord) if not k.startswith("_")}
    r_pub = {k for k in vars(rustcord) if not k.startswith("_")}
    assert d_pub - r_pub == set()
    # Only intentional rustcord-specific helper should be extra.
    assert r_pub - d_pub == {"rust_version"}


def test_ext_commands_namespace_and_doc() -> None:
    assert r_commands.__doc__ is not None
    assert "discord" not in vars(r_commands)
    assert {k for k in vars(d_commands) if not k.startswith("_")} == {
        k for k in vars(r_commands) if not k.startswith("_")
    }


def test_flags_negative_overflow_and_signatures() -> None:
    assert rustcord.Intents(-1).value == -1
    assert rustcord.Permissions(-1).value == -1
    assert rustcord.MessageFlags._from_value(-1).value == -1
    assert rustcord.Intents(1 << 128).value == 1 << 128
    assert inspect.signature(rustcord.Intents.__init__) is not None
    assert inspect.signature(rustcord.MemberCacheFlags.__init__) is not None
