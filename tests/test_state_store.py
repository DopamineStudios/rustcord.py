from __future__ import annotations

import gc

import rustcord._rustcord as rust_ext
from rustcord.flags import Intents
from rustcord.state import ConnectionState


def test_state_store_py_bindings() -> None:
    store = rust_ext.StateStore(max_messages=10)
    store.add_user_raw(123456789, "discord_user", "1234", False)

    user = rust_ext.PyUser(store, 123456789)
    assert user.id == 123456789
    assert user.name == "discord_user"
    assert hash(user) == 123456789 >> 22
    assert user == rust_ext.PyUser(store, 123456789)
    assert (user == 123456789) is False
    assert repr(user) == "<PyUser id=123456789>"
    assert store.get_user(999999) is None

    store.add_guild_raw(987654321, "Test Guild", 123456789)
    guild = rust_ext.PyGuild(store, 987654321)
    assert guild.name == "Test Guild"
    assert hash(guild) == 987654321 >> 22
    assert (guild == user) is False

    store.add_channel_raw(111 << 22, 987654321, "general", 0)
    chan = rust_ext.PyChannel(store, 111 << 22)
    assert chan.name == "general"
    assert hash(chan) == 111

    store.add_role_raw(222 << 22, 987654321, "Admin", 0xFF0000)
    role = rust_ext.PyRole(store, 222 << 22)
    assert role.name == "Admin"
    assert hash(role) == 222

    store.add_member_raw(123456789, 987654321, "CoolNick")
    member = rust_ext.PyMember(store, 987654321, 123456789)
    other_guild_member = rust_ext.PyMember(store, 555555, 123456789)
    assert member.nick == "CoolNick"
    assert hash(member) == 123456789 >> 22
    # Cross-guild member and user equality matches discord.py _UserTag semantics
    assert member == other_guild_member
    assert member == user
    assert user == member
    assert (member == guild) is False

    store.add_message_raw(333 << 22, 111 << 22, 123456789, "Hello World")
    msg = rust_ext.PyMessage(store, 111 << 22, 333 << 22)
    assert msg.channel_id == 111 << 22
    assert msg.content == "Hello World"
    assert hash(msg) == 333
    assert store.get_message(333 << 22) is not None
    assert store.message_count() == 1
    assert store.message_order_count() == 1

    # Cascading guild removal cleans up channels, roles, members, messages, AND message_order
    store.remove_guild(987654321)
    assert store.get_guild(987654321) is None
    assert store.get_channel(111 << 22) is None
    assert store.get_role(222 << 22) is None
    assert store.get_member(987654321, 123456789) is None
    assert store.get_message(333 << 22) is None
    assert store.message_count() == 0
    assert store.message_order_count() == 0


def test_state_store_global_message_cap() -> None:
    store = rust_ext.StateStore(max_messages=2)
    store.add_message_raw(1, 10, 1, "a")
    store.add_message_raw(2, 20, 1, "b")
    store.add_message_raw(3, 30, 1, "c")
    assert store.message_count() == 2
    assert store.message_order_count() == 2
    assert store.get_message(1) is None
    assert store.get_message(2) is not None
    assert store.get_message(3) is not None

    store.remove_message(20, 2)
    assert store.message_count() == 1
    assert store.message_order_count() == 1


def test_connection_state_user_weakref_eviction() -> None:
    state = ConnectionState(
        dispatch=lambda *args, **kwargs: None,
        handlers={},
        hooks={},
        http=None,  # type: ignore[arg-type]
        intents=Intents.all(),
    )
    user = state.store_user(
        {"id": "424242", "username": "ephemeral", "discriminator": "0", "avatar": None}
    )
    assert state._rust_store.get_user(424242) is not None
    del user
    gc.collect()
    assert state._rust_store.get_user(424242) is None
