from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from rustcord.abc import PrivateChannel
from rustcord.ext.commands.cooldowns import (
    BucketType,
    Cooldown,
    CooldownMapping,
    DynamicCooldownMapping,
    MaxConcurrency,
    _Semaphore,
)
from rustcord.ext.commands.errors import (
    ExpectedClosingQuoteError,
    InvalidEndOfQuotedStringError,
    MaxConcurrencyReached,
    UnexpectedQuoteError,
)
from rustcord.ext.commands.view import StringView


def test_string_view_basic_and_quoted_words() -> None:
    view = StringView('  "hello \\"world\\"" “unicode” 「jp」 plain\\x')
    assert view.skip_ws() is True
    assert view.get_quoted_word() == 'hello "world"'
    assert view.skip_ws() is True
    assert view.get_quoted_word() == "unicode"
    assert view.skip_ws() is True
    assert view.get_quoted_word() == "jp"
    assert view.skip_ws() is True
    assert view.get_quoted_word() == "plain\\x"
    assert view.eof is True
    assert view.current is None
    assert view.get_quoted_word() is None


def test_string_view_quote_errors_and_undo() -> None:
    v_unclosed = StringView('"unclosed')
    with pytest.raises(ExpectedClosingQuoteError) as exc_unclosed:
        v_unclosed.get_quoted_word()
    assert exc_unclosed.value.close_quote == '"'

    v_trailing_backslash_quoted = StringView('"abc\\')
    with pytest.raises(ExpectedClosingQuoteError):
        v_trailing_backslash_quoted.get_quoted_word()

    v_trailing_backslash_unquoted = StringView("abc\\")
    assert v_trailing_backslash_unquoted.get_quoted_word() == "abc"

    v_unexpected = StringView('foo"bar')
    with pytest.raises(UnexpectedQuoteError) as exc_unexpected:
        v_unexpected.get_quoted_word()
    assert exc_unexpected.value.quote == '"'

    v_invalid_end = StringView('"abc"def')
    with pytest.raises(InvalidEndOfQuotedStringError) as exc_end:
        v_invalid_end.get_quoted_word()
    assert exc_end.value.char == "d"

    v_ops = StringView("prefix rest")
    assert v_ops.skip_string("pre") is True
    assert v_ops.skip_string("nope") is False
    v_ops.undo()
    assert v_ops.read(6) == "prefix"
    assert v_ops.read_rest() == " rest"


def test_cooldown_mapping_buckets_and_expiry() -> None:
    class DummyDM(PrivateChannel):
        def __init__(self, cid: int) -> None:
            self.id = cid

    dm_msg = SimpleNamespace(
        author=SimpleNamespace(id=10, top_role=SimpleNamespace(id=99)),
        guild=None,
        channel=DummyDM(20),
    )
    guild_msg = SimpleNamespace(
        author=SimpleNamespace(id=10, top_role=SimpleNamespace(id=99)),
        guild=SimpleNamespace(id=30),
        channel=SimpleNamespace(id=40, category=SimpleNamespace(id=50)),
    )

    assert BucketType.user.get_key(dm_msg) == 10  # type: ignore[arg-type]
    assert BucketType.guild.get_key(dm_msg) == 10  # type: ignore[arg-type]
    assert BucketType.guild.get_key(guild_msg) == 30  # type: ignore[arg-type]
    assert BucketType.member.get_key(guild_msg) == (30, 10)  # type: ignore[arg-type]
    assert BucketType.category.get_key(guild_msg) == 50  # type: ignore[arg-type]
    assert BucketType.role.get_key(dm_msg) == 20  # type: ignore[arg-type]
    assert BucketType.role.get_key(guild_msg) == 99  # type: ignore[arg-type]

    mapping = CooldownMapping.from_cooldown(1, 10.0, BucketType.user)
    assert mapping.valid is True
    assert mapping.update_rate_limit(guild_msg, current=100.0) is None  # type: ignore[arg-type]
    retry_after = mapping.update_rate_limit(guild_msg, current=101.0)  # type: ignore[arg-type]
    assert retry_after is not None and retry_after > 0.0
    assert 10 in mapping._cache

    # Expired buckets are pruned on next access
    mapping._verify_cache_integrity(current=115.0)
    assert 10 not in mapping._cache

    dyn = DynamicCooldownMapping(
        lambda m: None if m.author.id == 10 else Cooldown(1, 5.0),
        BucketType.user,
    )
    assert dyn.valid is True
    assert dyn.update_rate_limit(guild_msg, current=100.0) is None  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_max_concurrency_and_semaphore_cancellation() -> None:
    with pytest.raises(ValueError):
        MaxConcurrency(0, per=BucketType.user, wait=False)
    with pytest.raises(TypeError):
        MaxConcurrency(1, per="bad", wait=False)  # type: ignore[arg-type]

    msg = SimpleNamespace(author=SimpleNamespace(id=1), guild=None, channel=SimpleNamespace(id=2))
    mc_nowait = MaxConcurrency(1, per=BucketType.user, wait=False)
    await mc_nowait.acquire(msg)  # type: ignore[arg-type]
    with pytest.raises(MaxConcurrencyReached):
        await mc_nowait.acquire(msg)  # type: ignore[arg-type]
    await mc_nowait.release(msg)  # type: ignore[arg-type]
    assert 1 not in mc_nowait._mapping

    # Cancelled waiter must not swallow wakeup when semaphore is released
    sem = _Semaphore(1)
    assert await sem.acquire(wait=False) is True

    t1 = asyncio.create_task(sem.acquire(wait=True))
    t2 = asyncio.create_task(sem.acquire(wait=True))
    await asyncio.sleep(0)

    t1.cancel()
    sem.release()
    with pytest.raises(asyncio.CancelledError):
        await t1
    assert await asyncio.wait_for(t2, timeout=1.0) is True
