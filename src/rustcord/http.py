"""
The MIT License (MIT)

Copyright (c) 2015-present Rapptz

Permission is hereby granted, free of charge, to any person obtaining a
copy of this software and associated documentation files (the "Software"),
to deal in the Software without restriction, including without limitation
the rights to use, copy, modify, merge, publish, distribute, sublicense,
and/or sell copies of the Software, and to permit persons to whom the
Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
DEALINGS IN THE SOFTWARE.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from typing import Any, ClassVar, Dict, List, NamedTuple, Optional, Sequence, Tuple, Union
import aiohttp

from ._rustcord import HttpClient as _PyHttpClient
from .errors import (
    DiscordServerError,
    Forbidden,
    HTTPException,
    NotFound,
    RateLimited,
    GatewayNotFound,
)
from .utils import MISSING
from . import __version__

_log = logging.getLogger(__name__)


async def json_or_text(response: aiohttp.ClientResponse) -> Union[Dict[str, Any], str]:
    text = await response.text(encoding="utf-8")
    try:
        if response.headers.get("content-type", "").startswith("application/json"):
            return json.loads(text)
    except Exception:
        pass
    return text


class MultipartParameters(NamedTuple):
    payload: Optional[Dict[str, Any]]
    multipart: Optional[List[Dict[str, Any]]]
    files: Optional[Sequence[Any]]

    def __enter__(self) -> MultipartParameters:
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        if self.files:
            for file in self.files:
                if hasattr(file, "close"):
                    file.close()


def handle_message_parameters(
    content: Optional[str] = MISSING,
    *,
    username: str = MISSING,
    avatar_url: Any = MISSING,
    tts: bool = False,
    nonce: Optional[Union[int, str]] = None,
    flags: Any = MISSING,
    file: Any = MISSING,
    files: Any = MISSING,
    embed: Optional[Any] = MISSING,
    embeds: Optional[Any] = MISSING,
    attachments: Optional[Any] = MISSING,
    view: Optional[Any] = MISSING,
    allowed_mentions: Optional[Any] = MISSING,
    message_reference: Optional[Any] = MISSING,
    stickers: Optional[Any] = MISSING,
    previous_allowed_mentions: Optional[Any] = None,
    mention_author: Optional[bool] = None,
    thread_name: str = MISSING,
    channel_payload: Any = MISSING,
    applied_tags: Optional[Any] = MISSING,
    poll: Optional[Any] = MISSING,
) -> MultipartParameters:
    if files is not MISSING and file is not MISSING:
        raise TypeError("Cannot mix file and files keyword arguments.")
    if embeds is not MISSING and embed is not MISSING:
        raise TypeError("Cannot mix embed and embeds keyword arguments.")

    if file is not MISSING:
        files = [file]

    payload: Dict[str, Any] = {}
    if embeds is not MISSING and embeds is not None:
        payload["embeds"] = [e.to_dict() for e in embeds]
    if embed is not MISSING:
        if embed is None:
            payload["embeds"] = []
        else:
            payload["embeds"] = [embed.to_dict()]
    if content is not MISSING and content is not None:
        payload["content"] = str(content)
    if tts:
        payload["tts"] = True
    if allowed_mentions is not MISSING and allowed_mentions is not None:
        payload["allowed_mentions"] = allowed_mentions.to_dict()
    if poll is not MISSING and poll is not None:
        payload["poll"] = poll.to_dict() if hasattr(poll, "to_dict") else poll

    return MultipartParameters(
        payload=payload, multipart=None, files=files if files is not MISSING else None
    )


class Route:
    BASE: ClassVar[str] = "https://discord.com/api/v10"

    def __init__(
        self, method: str, path: str, *, metadata: Optional[str] = None, **parameters: Any
    ) -> None:
        self.path: str = path
        self.method: str = method
        self.metadata: Optional[str] = metadata
        url = self.BASE + self.path
        if parameters:
            url = url.format_map({k: str(v) for k, v in parameters.items()})
        self.url: str = url
        self.channel_id: Optional[Any] = parameters.get("channel_id")
        self.guild_id: Optional[Any] = parameters.get("guild_id")
        self.webhook_id: Optional[Any] = parameters.get("webhook_id")
        self.webhook_token: Optional[str] = parameters.get("webhook_token")

    @property
    def key(self) -> str:
        if self.metadata:
            return f"{self.method} {self.path}:{self.metadata}"
        return f"{self.method} {self.path}"

    @property
    def major_parameters(self) -> str:
        return "+".join(
            str(k)
            for k in (self.channel_id, self.guild_id, self.webhook_id, self.webhook_token)
            if k is not None
        )


INTERNAL_API_VERSION = 10


class Ratelimit:
    pass


class HTTPClient:
    def __init__(
        self,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        connector: Optional[aiohttp.BaseConnector] = None,
        *,
        proxy: Optional[str] = None,
        proxy_auth: Optional[aiohttp.BasicAuth] = None,
        unsync_clock: bool = True,
        http_trace: Optional[aiohttp.TraceConfig] = None,
        max_ratelimit_timeout: Optional[float] = None,
    ) -> None:
        try:
            self.loop: asyncio.AbstractEventLoop = loop or asyncio.get_running_loop()
        except RuntimeError:
            try:
                self.loop = loop or asyncio.get_event_loop()
            except RuntimeError:
                self.loop = asyncio.new_event_loop()
                asyncio.set_event_loop(self.loop)
        self.connector: Optional[aiohttp.BaseConnector] = connector
        self._client = _PyHttpClient()
        self._session_obj: Optional[aiohttp.ClientSession] = None
        self.token: Optional[str] = None
        self.proxy: Optional[str] = proxy
        self.proxy_auth: Optional[aiohttp.BasicAuth] = proxy_auth
        self.max_ratelimit_timeout: Optional[float] = max_ratelimit_timeout

        user_agent = (
            "DiscordBot (https://github.com/Rapptz/discord.py {0}) Python/{1[0]}.{1[1]} aiohttp/{2}"
        )
        self.user_agent: str = user_agent.format(__version__, sys.version_info, aiohttp.__version__)

    @property
    def session(self) -> aiohttp.ClientSession:
        if self._session_obj is None or self._session_obj.closed:
            try:
                self.loop = asyncio.get_running_loop()
            except RuntimeError:
                pass
            self._session_obj = aiohttp.ClientSession(
                connector=self.connector, connector_owner=self.connector is None
            )
        return self._session_obj

    @property
    def _HTTPClient__session(self) -> aiohttp.ClientSession:
        return self.session

    @_HTTPClient__session.setter
    def _HTTPClient__session(self, value: Optional[aiohttp.ClientSession]) -> None:
        self._session_obj = value

    async def close(self) -> None:
        if self._session_obj and not self._session_obj.closed:
            await self._session_obj.close()

    def clear(self) -> None:
        pass

    async def static_login(self, token: str, *, bot: bool = True) -> Dict[str, Any]:
        self.token = token
        await self._client.set_token(token)
        data = await self.request(Route("GET", "/users/@me"))
        return data

    async def ws_connect(self, url: str, *, compress: int = 0) -> aiohttp.ClientWebSocketResponse:
        kwargs = {
            "proxy": self.proxy,
            "proxy_auth": self.proxy_auth,
            "max_msg_size": 0,
            "timeout": 30.0,
            "autoclose": False,
            "headers": {"User-Agent": self.user_agent},
        }
        if compress:
            kwargs["compress"] = compress
        return await self.session.ws_connect(url, **kwargs)

    async def request(
        self,
        route: Route,
        *,
        json: Optional[Dict[str, Any]] = None,
        files: Optional[Any] = None,
        reason: Optional[str] = None,
    ) -> Any:
        method = route.method
        path = route.url[len(Route.BASE) :]
        json_str = json.dumps(json) if json is not None else None

        headers = {"User-Agent": self.user_agent}
        if reason is not None:
            headers["X-Audit-Log-Reason"] = reason

        try:
            res_str = await self._client.request(method, path, json_str)
            if res_str is None:
                return None
            return json.loads(res_str) if res_str else None
        except RuntimeError as e:
            err_msg = str(e)
            if "Forbidden:" in err_msg:
                raise Forbidden(None, err_msg)  # type: ignore
            elif "NotFound:" in err_msg:
                raise NotFound(None, err_msg)  # type: ignore
            elif "RateLimited:" in err_msg:
                raise RateLimited(None, err_msg)  # type: ignore
            elif "DiscordServerError:" in err_msg:
                raise DiscordServerError(None, err_msg)  # type: ignore
            else:
                raise HTTPException(None, err_msg)  # type: ignore

    async def get_bot_gateway(self) -> Tuple[int, str, Any]:
        try:
            data = await self.request(Route("GET", "/gateway/bot"))
        except HTTPException as exc:
            raise GatewayNotFound() from exc
        return data["shards"], data["url"], data["session_start_limit"]

    def get_global_commands(self, application_id: Any) -> Any:
        return self.request(
            Route("GET", "/applications/{application_id}/commands", application_id=application_id)
        )

    def get_global_command(self, application_id: Any, command_id: Any) -> Any:
        r = Route(
            "GET",
            "/applications/{application_id}/commands/{command_id}",
            application_id=application_id,
            command_id=command_id,
        )
        return self.request(r)

    def upsert_global_command(self, application_id: Any, payload: Any) -> Any:
        r = Route("POST", "/applications/{application_id}/commands", application_id=application_id)
        return self.request(r, json=payload)

    def edit_global_command(self, application_id: Any, command_id: Any, payload: Any) -> Any:
        r = Route(
            "PATCH",
            "/applications/{application_id}/commands/{command_id}",
            application_id=application_id,
            command_id=command_id,
        )
        return self.request(r, json=payload)

    def delete_global_command(self, application_id: Any, command_id: Any) -> Any:
        r = Route(
            "DELETE",
            "/applications/{application_id}/commands/{command_id}",
            application_id=application_id,
            command_id=command_id,
        )
        return self.request(r)

    def bulk_upsert_global_commands(self, application_id: Any, payload: Any) -> Any:
        r = Route("PUT", "/applications/{application_id}/commands", application_id=application_id)
        return self.request(r, json=payload)

    def get_guild_commands(self, application_id: Any, guild_id: Any) -> Any:
        r = Route(
            "GET",
            "/applications/{application_id}/guilds/{guild_id}/commands",
            application_id=application_id,
            guild_id=guild_id,
        )
        return self.request(r)

    def get_guild_command(self, application_id: Any, guild_id: Any, command_id: Any) -> Any:
        r = Route(
            "GET",
            "/applications/{application_id}/guilds/{guild_id}/commands/{command_id}",
            application_id=application_id,
            guild_id=guild_id,
            command_id=command_id,
        )
        return self.request(r)

    def upsert_guild_command(self, application_id: Any, guild_id: Any, payload: Any) -> Any:
        r = Route(
            "POST",
            "/applications/{application_id}/guilds/{guild_id}/commands",
            application_id=application_id,
            guild_id=guild_id,
        )
        return self.request(r, json=payload)

    def edit_guild_command(
        self, application_id: Any, guild_id: Any, command_id: Any, payload: Any
    ) -> Any:
        r = Route(
            "PATCH",
            "/applications/{application_id}/guilds/{guild_id}/commands/{command_id}",
            application_id=application_id,
            guild_id=guild_id,
            command_id=command_id,
        )
        return self.request(r, json=payload)

    def delete_guild_command(self, application_id: Any, guild_id: Any, command_id: Any) -> Any:
        r = Route(
            "DELETE",
            "/applications/{application_id}/guilds/{guild_id}/commands/{command_id}",
            application_id=application_id,
            guild_id=guild_id,
            command_id=command_id,
        )
        return self.request(r)

    def bulk_upsert_guild_commands(self, application_id: Any, guild_id: Any, payload: Any) -> Any:
        r = Route(
            "PUT",
            "/applications/{application_id}/guilds/{guild_id}/commands",
            application_id=application_id,
            guild_id=guild_id,
        )
        return self.request(r, json=payload)

    def get_application_command_permissions(
        self, application_id: Any, guild_id: Any, command_id: Any
    ) -> Any:
        r = Route(
            "GET",
            "/applications/{application_id}/guilds/{guild_id}/commands/{command_id}/permissions",
            application_id=application_id,
            guild_id=guild_id,
            command_id=command_id,
        )
        return self.request(r)

    def get_guild_application_command_permissions(self, application_id: Any, guild_id: Any) -> Any:
        r = Route(
            "GET",
            "/applications/{application_id}/guilds/{guild_id}/commands/permissions",
            application_id=application_id,
            guild_id=guild_id,
        )
        return self.request(r)
