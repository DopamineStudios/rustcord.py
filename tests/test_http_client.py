from __future__ import annotations

from unittest.mock import AsyncMock

import discord.http as d_http
import pytest
from rustcord.errors import DiscordServerError, Forbidden, HTTPException, NotFound, RateLimited
from rustcord.http import HTTPClient, Ratelimit, Route, handle_message_parameters


def test_route() -> None:
    route = Route(
        "GET", "/channels/{channel_id}/messages/{msg}", channel_id=123, msg="hello world/x"
    )
    assert route.method == "GET"
    assert route.url == "https://discord.com/api/v10/channels/123/messages/hello%20world%2Fx"
    assert route.major_parameters == "123"


def test_http_client_surface_parity() -> None:
    d_pub = {k for k in dir(d_http.HTTPClient) if not k.startswith("_")}
    r_pub = {k for k in dir(HTTPClient) if not k.startswith("_")}
    assert d_pub - r_pub == set()
    assert Ratelimit.__init__ is not object.__init__


@pytest.mark.asyncio
async def test_http_client_init() -> None:
    client = HTTPClient()
    assert client is not None
    await client.close()


@pytest.mark.asyncio
async def test_http_client_request_json_and_errors() -> None:
    client = HTTPClient()
    fake = AsyncMock()
    client._rust_client = fake  # type: ignore[assignment]
    fake.request = AsyncMock(return_value=(200, "OK", '{"id": "1"}'))
    data = await client.request(
        Route("POST", "/channels/{channel_id}/messages", channel_id=1),
        json={"content": "hi"},
        reason="audit reason",
    )
    assert data == {"id": "1"}
    call_args = fake.request.call_args.args
    assert call_args[0] == "POST"
    assert call_args[2] == '{"content":"hi"}'
    assert ("X-Audit-Log-Reason", "audit reason") in call_args[3]

    for status, reason, exc_cls in (
        (403, "Forbidden", Forbidden),
        (404, "Not Found", NotFound),
        (500, "Internal Server Error", DiscordServerError),
        (400, "Bad Request", HTTPException),
    ):
        fake.request = AsyncMock(return_value=(status, reason, '{"code": 50001, "message": "err"}'))
        with pytest.raises(exc_cls) as exc_info:
            await client.request(Route("GET", "/users/@me"))
        assert exc_info.value.status == status
        assert exc_info.value.code == 50001

    fake.request = AsyncMock(side_effect=TimeoutError("12.5"))
    with pytest.raises(RateLimited) as rl_info:
        await client.request(Route("GET", "/users/@me"))
    assert rl_info.value.retry_after == 12.5

    params = handle_message_parameters(content="hello", tts=True)
    assert params.payload == {"content": "hello", "tts": True}
    await client.close()
