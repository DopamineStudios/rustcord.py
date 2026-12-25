from __future__ import annotations

import logging
import sys
from typing import Literal, NamedTuple

sys.modules['discord'] = sys.modules[__name__]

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

from .abc import *
from .activity import *
from .appinfo import *
from .asset import *
from .audit_logs import *
from .automod import *
from .backoff import *
from .channel import *
from .client import *
from .collectible import *
from .colour import *
from .context_managers import *
from .embeds import *
from .emoji import *
from .enums import *
from .errors import *
from .file import *
from .flags import *
from .gateway import *
from .guild import *
from .http import *
from .integrations import *
from .invite import *
from .member import *
from .mentions import *
from .message import *
from .mixins import *
from .object import *
from .onboarding import *
from .partial_emoji import *
from .permissions import *
from .poll import *
from .presences import *
from .primary_guild import *
from .raw_models import *
from .reaction import *
from .role import *
from .scheduled_event import *
from .shard import *
from .sku import *
from .soundboard import *
from .stage_instance import *
from .state import *
from .sticker import *
from .subscription import *
from .team import *
from .template import *
from .threads import *
from .user import *
from .utils import *
from .voice_state import *
from .welcome_screen import *
from .widget import *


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
