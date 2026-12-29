from __future__ import annotations

import rustcord._rustcord as rust_ext


def test_state_store_py_bindings() -> None:
    store = rust_ext.StateStore(max_messages=10)
    store.add_user_raw(123456789, "discord_user", "1234", False)

    user = rust_ext.PyUser(store, 123456789)
    assert user.id == 123456789
    assert user.name == "discord_user"
    assert hash(user) == 123456789
    assert user == rust_ext.PyUser(store, 123456789)
    assert repr(user) == "<PyUser id=123456789>"

    store.add_guild_raw(987654321, "Test Guild", 123456789)
    guild = rust_ext.PyGuild(store, 987654321)
    assert guild.name == "Test Guild"

    store.add_channel_raw(111, 987654321, "general", 0)
    chan = rust_ext.PyChannel(store, 111)
    assert chan.name == "general"

    store.add_role_raw(222, 987654321, "Admin", 0xFF0000)
    role = rust_ext.PyRole(store, 222)
    assert role.name == "Admin"

    store.add_member_raw(123456789, 987654321, "CoolNick")
    member = rust_ext.PyMember(store, 987654321, 123456789)
    assert member.nick == "CoolNick"

    store.add_message_raw(333, 111, 123456789, "Hello World")
    msg = rust_ext.PyMessage(store, 111, 333)
    assert msg.channel_id == 111
    assert msg.content == "Hello World"
    assert store.get_message(333) is not None
    assert store.message_count() == 1

    # Cascading guild removal cleans up channels, roles, members, and messages
    store.remove_guild(987654321)
    assert store.get_guild(987654321) is None
    assert store.get_channel(111) is None
    assert store.get_role(222) is None
    assert store.get_member(987654321, 123456789) is None
    assert store.get_message(333) is None
    assert store.message_count() == 0


def test_state_store_global_message_cap() -> None:
    store = rust_ext.StateStore(max_messages=2)
    store.add_message_raw(1, 10, 1, "a")
    store.add_message_raw(2, 20, 1, "b")
    store.add_message_raw(3, 30, 1, "c")
    assert store.message_count() == 2
    assert store.get_message(1) is None
    assert store.get_message(2) is not None
    assert store.get_message(3) is not None
