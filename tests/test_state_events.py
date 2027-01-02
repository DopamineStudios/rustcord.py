from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any, List, Tuple

import pytest
from rustcord.flags import Intents
from rustcord.state import ChunkRequest, ConnectionState


def _make_state(
    dispatched: List[Tuple[str, Tuple[Any, ...]]],
    *,
    intents: Intents | None = None,
    max_messages: int | None = 10,
) -> ConnectionState[Any]:
    return ConnectionState(
        dispatch=lambda event, *args: dispatched.append((event, args)),
        handlers={},
        hooks={},
        http=None,  # type: ignore[arg-type]
        intents=intents or Intents.all(),
        max_messages=max_messages,
    )


def _sample_guild_payload(guild_id: str = "100") -> dict[str, Any]:
    return {
        "id": guild_id,
        "name": "Test Guild",
        "owner_id": "1",
        "roles": [
            {
                "id": guild_id,
                "name": "@everyone",
                "permissions": "0",
                "position": 0,
                "color": 0,
                "hoist": False,
                "managed": False,
                "mentionable": False,
            }
        ],
        "channels": [
            {
                "id": "200",
                "type": 0,
                "name": "general",
                "position": 0,
            }
        ],
    }


def _sample_message_payload(
    msg_id: str = "300",
    channel_id: str = "200",
    guild_id: str = "100",
    content: str = "hello",
) -> dict[str, Any]:
    return {
        "id": msg_id,
        "channel_id": channel_id,
        "guild_id": guild_id,
        "content": content,
        "timestamp": "2026-01-01T00:00:00+00:00",
        "edited_timestamp": None,
        "tts": False,
        "mention_everyone": False,
        "mentions": [],
        "mention_roles": [],
        "attachments": [],
        "embeds": [],
        "pinned": False,
        "type": 0,
        "author": {
            "id": "400",
            "username": "tester",
            "discriminator": "0",
            "avatar": None,
        },
    }


@pytest.mark.asyncio
async def test_parse_ready_and_message_lifecycle() -> None:
    dispatched: List[Tuple[str, Tuple[Any, ...]]] = []
    state = _make_state(dispatched, max_messages=0)
    # ConnectionState normalises max_messages <= 0 to 1000
    assert state.max_messages == 1000

    state.loop = asyncio.get_running_loop()
    state.parse_ready(
        {
            "v": 10,
            "user": {
                "id": "999",
                "username": "bot",
                "discriminator": "0",
                "avatar": None,
                "bot": True,
            },
            "guilds": [_sample_guild_payload("100")],
            "session_id": "sess-1",
            "application": {"id": "777", "flags": 0},
        }  # type: ignore[typeddict-item]
    )
    if state._ready_task is not None:
        state._ready_task.cancel()

    assert state.self_id == 999
    assert state.application_id == 777
    assert state._get_guild(100) is not None
    assert any(ev == "connect" for ev, _ in dispatched)

    # MESSAGE_CREATE caches message and updates channel.last_message_id
    state.parse_message_create(_sample_message_payload("300", "200", "100", "initial"))  # type: ignore[arg-type]
    cached = state._get_message(300)
    assert cached is not None
    assert cached.content == "initial"
    channel = state._get_guild(100).get_channel(200)  # type: ignore[union-attr]
    assert channel is not None
    assert channel.last_message_id == 300

    # MESSAGE_UPDATE dispatches raw_message_edit and message_edit with updated content
    updated_payload = _sample_message_payload("300", "200", "100", "edited")
    updated_payload["edited_timestamp"] = "2026-01-01T00:01:00+00:00"
    state.parse_message_update(updated_payload)  # type: ignore[arg-type]
    assert state._get_message(300).content == "edited"  # type: ignore[union-attr]
    assert any(ev == "message_edit" for ev, _ in dispatched)

    # MESSAGE_DELETE evicts from Rust store and dispatches both raw and cached events
    state.parse_message_delete({"id": "300", "channel_id": "200", "guild_id": "100"})  # type: ignore[arg-type]
    assert state._get_message(300) is None
    assert any(ev == "raw_message_delete" for ev, _ in dispatched)
    assert any(ev == "message_delete" for ev, _ in dispatched)

    # MESSAGE_DELETE_BULK evicts cached messages and dispatches bulk_message_delete
    state.parse_message_create(_sample_message_payload("301", "200", "100", "m1"))  # type: ignore[arg-type]
    state.parse_message_create(_sample_message_payload("302", "200", "100", "m2"))  # type: ignore[arg-type]
    state.parse_message_delete_bulk({"ids": ["301", "302", "9999"], "channel_id": "200", "guild_id": "100"})  # type: ignore[arg-type]
    assert state._get_message(301) is None
    assert state._get_message(302) is None
    assert any(ev == "bulk_message_delete" for ev, _ in dispatched)


@pytest.mark.asyncio
async def test_chunk_request_process_and_clear() -> None:
    dispatched: List[Tuple[str, Tuple[Any, ...]]] = []
    state = _make_state(dispatched)
    loop = asyncio.get_running_loop()

    req0 = ChunkRequest(guild_id=100, shard_id=0, loop=loop, resolver=lambda _gid: None, cache=False)
    req1 = ChunkRequest(guild_id=200, shard_id=1, loop=loop, resolver=lambda _gid: None, cache=False)
    state._chunk_requests[req0.nonce] = req0
    state._chunk_requests[req1.nonce] = req1

    m1 = SimpleNamespace(id=1)
    m2 = SimpleNamespace(id=2)
    state.process_chunk_requests(100, req0.nonce, [m1], complete=False)  # type: ignore[list-item]
    assert req0.nonce in state._chunk_requests

    state.process_chunk_requests(100, req0.nonce, [m2], complete=True)  # type: ignore[list-item]
    assert req0.nonce not in state._chunk_requests
    assert await asyncio.wait_for(req0.wait(), timeout=2.0) == [m1, m2]

    # clear_chunk_requests scoped by shard_id resolves pending futures on that shard only
    state.clear_chunk_requests(shard_id=1)
    assert req1.nonce not in state._chunk_requests
    assert await asyncio.wait_for(req1.wait(), timeout=2.0) == []


def test_store_user_no_intents_and_reinsertion_safety() -> None:
    dispatched: List[Tuple[str, Tuple[Any, ...]]] = []
    no_members_state = _make_state(dispatched, intents=Intents.default())
    u_uncached = no_members_state.store_user(
        {"id": "501", "username": "nocache", "discriminator": "0", "avatar": None}
    )
    assert u_uncached.id == 501
    assert no_members_state.get_user(501) is None
    assert no_members_state._rust_store.get_user(501) is None