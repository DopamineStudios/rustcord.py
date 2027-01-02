from __future__ import annotations

from types import SimpleNamespace
from typing import Optional

import pytest
import rustcord as discord
from rustcord.ext import commands
from rustcord.ext.commands.converter import MemberConverter, ObjectConverter
from rustcord.ext.commands.errors import (
    MemberNotFound,
    MissingRequiredArgument,
    MissingRequiredAttachment,
    ObjectNotFound,
    TooManyArguments,
)
from rustcord.ext.commands.view import StringView


@pytest.mark.asyncio
async def test_object_and_member_converter_ws_ratelimit_fallback() -> None:
    ctx = SimpleNamespace()
    obj = await ObjectConverter().convert(ctx, "<@!80088516616269824>")  # type: ignore[arg-type]
    assert isinstance(obj, discord.Object)
    assert obj.id == 80088516616269824

    with pytest.raises(ObjectNotFound):
        await ObjectConverter().convert(ctx, "not-an-id")  # type: ignore[arg-type]

    fetched_member = SimpleNamespace(id=123456789012345678)
    added: list[object] = []

    class FakeGuild:
        shard_id = 0
        _state = SimpleNamespace(member_cache_flags=SimpleNamespace(joined=True))

        def get_member(self, _uid: int):
            return None

        async def fetch_member(self, uid: int):
            if uid == 123456789012345678:
                return fetched_member
            resp = SimpleNamespace(status=404, reason="Not Found")
            raise discord.HTTPException(resp, "missing")  # type: ignore[arg-type]

        def _add_member(self, member) -> None:
            added.append(member)

    class FakeBot:
        def _get_websocket(self, shard_id: int | None = None):
            return SimpleNamespace(is_ratelimited=lambda: True)

    member_ctx = SimpleNamespace(
        bot=FakeBot(),
        guild=FakeGuild(),
        message=SimpleNamespace(mentions=[]),
    )

    conv = MemberConverter()
    res = await conv.convert(member_ctx, "123456789012345678")  # type: ignore[arg-type]
    assert res is fetched_member
    assert added == [fetched_member]

    with pytest.raises(MemberNotFound):
        await conv.convert(member_ctx, "999999999999999999")  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_command_transform_attachments_greedy_and_errors() -> None:
    @commands.command()
    async def att_cmd(
        ctx, req_att: discord.Attachment, opt_att: Optional[discord.Attachment] = None
    ):
        return req_att, opt_att

    @commands.command(ignore_extra=False)
    async def greedy_cmd(ctx, nums: commands.Greedy[int], tail: str):
        return nums, tail

    def make_ctx(content: str, attachments: list[object]):
        return SimpleNamespace(
            view=StringView(content),
            message=SimpleNamespace(attachments=attachments),
            prefix="!",
            bot=SimpleNamespace(),
            args=[],
            kwargs={},
            current_parameter=None,
            current_argument=None,
        )

    # Missing required attachment raises MissingRequiredAttachment
    ctx_no_att = make_ctx("", [])
    with pytest.raises(MissingRequiredAttachment):
        await att_cmd._parse_arguments(ctx_no_att)  # type: ignore[arg-type]

    # Required attachment consumed; Optional[Attachment] returns None when exhausted
    a1 = SimpleNamespace(id=1)
    ctx_one_att = make_ctx("", [a1])
    await att_cmd._parse_arguments(ctx_one_att)  # type: ignore[arg-type]
    assert ctx_one_att.args[1] is a1
    assert ctx_one_att.args[2] is None

    # Greedy[int] consumes ints, undoes on non-int so `tail` receives it
    ctx_greedy = make_ctx("1 2 3 hello", [])
    await greedy_cmd._parse_arguments(ctx_greedy)  # type: ignore[arg-type]
    assert ctx_greedy.args[1] == [1, 2, 3]
    assert ctx_greedy.args[2] == "hello"

    # MissingRequiredArgument when required tail is absent
    ctx_missing = make_ctx("1 2", [])
    with pytest.raises(MissingRequiredArgument):
        await greedy_cmd._parse_arguments(ctx_missing)  # type: ignore[arg-type]

    # TooManyArguments when ignore_extra=False and extra tokens remain
    ctx_extra = make_ctx("1 hello extra", [])
    with pytest.raises(TooManyArguments):
        await greedy_cmd._parse_arguments(ctx_extra)  # type: ignore[arg-type]


def test_bot_hybrid_command_add_and_remove_guards() -> None:
    bot = commands.Bot(command_prefix="!", intents=discord.Intents.default())

    @bot.hybrid_command(name="ping")
    async def ping_cmd(ctx) -> None:
        pass

    assert bot.get_command("ping") is ping_cmd
    assert bot.tree.get_command("ping") is not None

    removed = bot.remove_command("ping")
    assert removed is ping_cmd
    assert bot.get_command("ping") is None
    assert bot.tree.get_command("ping") is None

    # Cog marked __cog_is_app_commands_group__ must not recursively register/remove on tree
    class GroupCog(commands.Cog):
        __cog_is_app_commands_group__ = True

    cog = GroupCog()

    @commands.hybrid_command(name="sub")
    async def sub_cmd(self, ctx) -> None:
        pass

    sub_cmd.cog = cog
    bot.add_command(sub_cmd)
    assert bot.get_command("sub") is sub_cmd
    assert bot.tree.get_command("sub") is None
    bot.remove_command("sub")
    assert bot.get_command("sub") is None
