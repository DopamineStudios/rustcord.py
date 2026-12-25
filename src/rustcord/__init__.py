from __future__ import annotations

from typing import Literal, NamedTuple

try:
    from . import _rustcord
except ImportError:
    _rustcord = None  # type: ignore

__title__ = "rustcord"
__author__ = "smitewashere"
__license__ = "MIT"
__copyright__ = "Copyright 2015-present Rapptz, Rustcord Contributors"
__version__ = "2.8.0a"


class VersionInfo(NamedTuple):
    major: int
    minor: int
    micro: int
    releaselevel: Literal["alpha", "beta", "candidate", "final"]
    serial: int


version_info: VersionInfo = VersionInfo(major=2, minor=8, micro=0, releaselevel="alpha", serial=0)


def rust_version() -> str:
    if _rustcord is not hasattr(_rustcord, "version") and _rustcord is not None:
        return _rustcord.version()
    return "unknown"
