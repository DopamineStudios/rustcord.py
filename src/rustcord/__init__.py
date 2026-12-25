from __future__ import annotations

import logging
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

__path__ = __import__("pkgutil").extend_path(__path__, __name__)

from .activity import *
from .asset import *
from .backoff import *
from .collectible import *
from .colour import *
from .embeds import *
from .enums import *
from .errors import *
from .file import *
from .flags import *
from .http import *
from .mentions import *
from .mixins import *
from .object import *
from .partial_emoji import *
from .permissions import *
from .primary_guild import *
from .raw_models import *
from .utils import *


class VersionInfo(NamedTuple):
    major: int
    minor: int
    micro: int
    releaselevel: Literal["alpha", "beta", "candidate", "final"]
    serial: int


version_info: VersionInfo = VersionInfo(
    major=2, minor=8, micro=0, releaselevel="alpha", serial=0
)

logging.getLogger(__name__).addHandler(logging.NullHandler())

# Backwards compatibility hack for MissingApplicationID if app_commands is not yet loaded
try:
    from .app_commands import AppCommandError  # type: ignore
    from .errors import ClientException, MissingApplicationID

    if len(MissingApplicationID.__bases__) == 1:
        MissingApplicationID.__bases__ = (AppCommandError, ClientException)
except (ImportError, ModuleNotFoundError):
    pass


def rust_version() -> str:
    if _rustcord is not None and hasattr(_rustcord, "version"):
        return _rustcord.version()
    return "unknown"
