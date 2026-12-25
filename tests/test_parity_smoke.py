from __future__ import annotations

import rustcord


def test_version() -> None:
    assert rustcord.__version__ == "2.8.0a"
    assert rustcord.version_info.major == 2
    assert rustcord.version_info.minor == 8


def test_rust_extension() -> None:
    assert "rustcord-core" in rustcord.rust_version()
