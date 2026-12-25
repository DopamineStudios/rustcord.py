from __future__ import annotations

import json
from typing import Any, ClassVar, Dict, Optional, Union

from ._rustcord import HttpClient as _PyHttpClient
from .errors import DiscordServerError, Forbidden, HTTPException, NotFound, RateLimited


class Route:
    BASE: ClassVar[str] = 'https://discord.com/api/v10'

    def __init__(self, method: str, path: str, **parameters: Any) -> None:
        self.method: str = method
        self.path: str = path
        self.parameters = parameters
        if parameters:
            self.url: str = f'{self.BASE}{path.format(**parameters)}'
        else:
            self.url: str = f'{self.BASE}{path}'

        self.major_parameters: tuple[Any, ...] = ()
        if 'channel_id' in parameters:
            self.major_parameters += (parameters['channel_id'],)
        if 'guild_id' in parameters:
            self.major_parameters += (parameters['guild_id'],)
        if 'webhook_id' in parameters:
            self.major_parameters += (parameters['webhook_id'],)


class HTTPClient:
    def __init__(self) -> None:
        self._client = _PyHttpClient()

    async def token(self, token: str, *, bot: bool = True) -> None:
        await self._client.set_token(token)

    async def request(
        self,
        route: Route,
        *,
        json: Optional[Dict[str, Any]] = None,
        files: Optional[Any] = None,
        reason: Optional[str] = None,
    ) -> Any:
        method = route.method
        # Extract path relative to BASE
        path = route.url[len(Route.BASE):]
        json_str = json.dumps(json) if json is not None else None

        if reason is not None:
            # handle audit log reason header if needed
            pass

        try:
            res_str = await self._client.request(method, path, json_str)
            if res_str is None:
                return None
            return json.loads(res_str) if res_str else None
        except RuntimeError as e:
            err_msg = str(e)
            if 'Forbidden:' in err_msg:
                raise Forbidden(None, err_msg)  # type: ignore
            elif 'NotFound:' in err_msg:
                raise NotFound(None, err_msg)  # type: ignore
            elif 'RateLimited:' in err_msg:
                raise RateLimited(None, err_msg)  # type: ignore
            elif 'DiscordServerError:' in err_msg:
                raise DiscordServerError(None, err_msg)  # type: ignore
            else:
                raise HTTPException(None, err_msg)  # type: ignore

    async def close(self) -> None:
        pass
