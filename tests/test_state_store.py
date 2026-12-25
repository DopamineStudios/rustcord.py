from __future__ import annotations

import rustcord._rustcord as rust_ext


def test_state_store_py_bindings() -> None:
    store = rust_ext.StateStore(max_messages=10)
    store.add_user_raw(123456789, "discord_user", "1234", False)
    assert store.get_username(123456789) == "discord_user"

    store.add_guild_raw(987654321, "Test Guild", 123456789)
    assert store.get_guild_name(987654321) == "Test Guild"
