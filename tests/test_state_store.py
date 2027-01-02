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


def test_connection_state_and_guild_cache_ownership() -> None:
    from types import SimpleNamespace

    from rustcord.guild import Guild

    state = ConnectionState(
        dispatch=lambda *args, **kwargs: None,
        handlers={},
        hooks={},
        http=None,  # type: ignore[arg-type]
        intents=Intents.all(),
        max_messages=2,
    )
    # Python dicts/deques are completely removed
    assert not hasattr(state, "_guilds")
    assert not hasattr(state, "_messages")

    guild = Guild(
        data={
            "id": "100",
            "name": "Owned Guild",
            "owner_id": "1",
            "roles": [
                {
                    "id": "100",
                    "name": "@everyone",
                    "permissions": "0",
                    "position": 0,
                    "color": 0,
                    "hoist": False,
                    "managed": False,
                    "mentionable": False,
                }
            ],
        },  # type: ignore[typeddict-item]
        state=state,
    )
    assert not hasattr(guild, "_channels")
    assert not hasattr(guild, "_members")
    assert not hasattr(guild, "_roles")

    state._add_guild(guild)
    assert state._get_guild(100) is guild
    assert list(state.guilds) == [guild]
    assert guild.get_role(100) is not None
    assert len(guild.roles) == 1

    fake_channel = SimpleNamespace(id=200, name="general", type=0, guild=guild)
    guild._add_channel(fake_channel)  # type: ignore[arg-type]
    assert guild.get_channel(200) is fake_channel
    assert list(guild.channels) == [fake_channel]

    fake_member = SimpleNamespace(id=300, nick="Rusty")
    guild._add_member(fake_member)  # type: ignore[arg-type]
    assert guild.get_member(300) is fake_member
    assert list(guild.members) == [fake_member]

    # Global max_messages=2 eviction removes old Python message objects from Rust
    m1 = SimpleNamespace(id=1, channel=fake_channel, author=fake_member, content="one", guild=guild)
    m2 = SimpleNamespace(id=2, channel=fake_channel, author=fake_member, content="two", guild=guild)
    m3 = SimpleNamespace(
        id=3, channel=fake_channel, author=fake_member, content="three", guild=guild
    )
    for m in (m1, m2, m3):
        state._rust_store.put_message_obj(m.id, m.channel.id, m.author.id, m.content, m, guild.id)

    assert state._get_message(1) is None
    assert state._get_message(2) is m2
    assert state._get_message(3) is m3
    assert state._rust_store.message_count() == 2
    assert state._rust_store.message_order_count() == 2

    # Cascading guild removal cleans up guild, channel, role, member, and messages
    state._remove_guild(guild)
    assert state._get_guild(100) is None
    assert guild.get_channel(200) is None
    assert guild.get_role(100) is None
    assert guild.get_member(300) is None
    assert state._get_message(2) is None
    assert state._get_message(3) is None
    assert state._rust_store.message_count() == 0
    assert state._rust_store.message_order_count() == 0


def test_guild_scoping_channel_and_role_isolation() -> None:
    from types import SimpleNamespace

    from rustcord.guild import Guild

    state = ConnectionState(
        dispatch=lambda *args, **kwargs: None,
        handlers={},
        hooks={},
        http=None,  # type: ignore[arg-type]
        intents=Intents.all(),
    )

    guild_a = Guild(
        data={"id": "100", "name": "Guild A", "owner_id": "1"},  # type: ignore[typeddict-item]
        state=state,
    )
    guild_b = Guild(
        data={"id": "200", "name": "Guild B", "owner_id": "2"},  # type: ignore[typeddict-item]
        state=state,
    )
    state._add_guild(guild_a)
    state._add_guild(guild_b)

    ch_a = SimpleNamespace(id=101, name="chan-a", type=0, guild=guild_a)
    ch_b = SimpleNamespace(id=201, name="chan-b", type=0, guild=guild_b)
    guild_a._add_channel(ch_a)  # type: ignore[arg-type]
    guild_b._add_channel(ch_b)  # type: ignore[arg-type]

    role_a = SimpleNamespace(
        id=102,
        name="role-a",
        guild=guild_a,
        colour=SimpleNamespace(value=0),
        position=1,
    )
    role_b = SimpleNamespace(
        id=202,
        name="role-b",
        guild=guild_b,
        colour=SimpleNamespace(value=0),
        position=1,
    )
    guild_a._add_role(role_a)  # type: ignore[arg-type]
    guild_b._add_role(role_b)  # type: ignore[arg-type]

    # Scoped lookups return corresponding objects
    assert guild_a.get_channel(101) is ch_a
    assert guild_b.get_channel(201) is ch_b
    assert guild_a.get_role(102) is role_a
    assert guild_b.get_role(202) is role_b

    # Cross-guild lookups must return None
    assert guild_a.get_channel(201) is None
    assert guild_b.get_channel(101) is None
    assert guild_a.get_role(202) is None
    assert guild_b.get_role(102) is None
    assert guild_a.get_channel(999999) is None
    assert guild_a.get_role(999999) is None


def test_remove_guild_evicts_thread_messages() -> None:
    from types import SimpleNamespace

    from rustcord.guild import Guild

    state = ConnectionState(
        dispatch=lambda *args, **kwargs: None,
        handlers={},
        hooks={},
        http=None,  # type: ignore[arg-type]
        intents=Intents.all(),
        max_messages=10,
    )

    guild = Guild(
        data={"id": "300", "name": "Guild With Thread", "owner_id": "1"},  # type: ignore[typeddict-item]
        state=state,
    )
    state._add_guild(guild)

    fake_thread = SimpleNamespace(id=399, name="thread-discussion", guild=guild)
    author = SimpleNamespace(id=301, nick="Author")

    # Thread message with channel_id 399 not registered in guild_channels
    thread_msg = SimpleNamespace(
        id=3001,
        channel=fake_thread,
        author=author,
        content="thread reply",
        guild=guild,
    )
    state._rust_store.put_message_obj(
        thread_msg.id,
        thread_msg.channel.id,
        thread_msg.author.id,
        thread_msg.content,
        thread_msg,
        guild.id,
    )

    assert state._get_message(3001) is thread_msg
    assert state._rust_store.get_message_obj(3001) is thread_msg
    assert state._rust_store.message_count() == 1

    # Removing the guild must evict thread messages
    state._remove_guild(guild)

    assert state._get_message(3001) is None
    assert state._rust_store.get_message_obj(3001) is None
    assert state._rust_store.message_count() == 0
    assert state._rust_store.message_order_count() == 0


def test_state_store_gc_cycle_traversal_and_clear() -> None:
    import weakref

    class CyclicObj:
        def __init__(self) -> None:
            self.self_ref: CyclicObj | None = self

    store = rust_ext.StateStore(max_messages=5)
    cyclic = CyclicObj()
    weak_cyclic = weakref.ref(cyclic)
    weak_store = weakref.ref(store)

    # Create a reference cycle between StateStore and CyclicObj
    cyclic.store_ref = store  # type: ignore[attr-defined]
    store.put_guild_obj(9001, "Cyclic Guild", 1, cyclic)

    del cyclic
    del store
    gc.collect()

    assert weak_cyclic() is None
    assert weak_store() is None

