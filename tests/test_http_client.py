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


@pytest.mark.asyncio
async def test_rust_py_http_client_end_to_end() -> None:
    import asyncio
    from rustcord import _rustcord

    async def handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        raw = await reader.readuntil(b"\r\n\r\n")
        first_line = raw.decode("latin1").split("\r\n")[0]
        if "GET /ok " in first_line:
            body = b'{"hello":"rust"}'
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
                + str(len(body)).encode("ascii")
                + b"\r\n\r\n"
                + body
            )
        elif "DELETE /empty " in first_line:
            writer.write(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
        elif "GET /ratelimit " in first_line:
            body = b'{"retry_after": 5.0, "global": false}'
            writer.write(
                b"HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: "
                + str(len(body)).encode("ascii")
                + b"\r\n\r\n"
                + body
            )
        else:
            writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle_conn, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    base = f"http://127.0.0.1:{port}"

    async with server:
        rust_http = _rustcord.HttpClient()
        await rust_http.set_token("test-token")

        status, reason, body = await rust_http.request("GET", f"{base}/ok")
        assert status == 200
        assert reason == "OK"
        assert body == '{"hello":"rust"}'

        status_204, _, body_204 = await rust_http.request("DELETE", f"{base}/empty")
        assert status_204 == 200
        assert body_204 is None

        status_404, _, body_404 = await rust_http.request("GET", f"{base}/missing")
        assert status_404 == 404
        assert body_404 is None

        with pytest.raises(ValueError):
            await rust_http.request("POST", f"{base}/ok", "{not-valid-json")

        with pytest.raises(TimeoutError):
            await rust_http.request(
                "GET",
                f"{base}/ratelimit",
                max_ratelimit_timeout=0.05,
            )

        with pytest.raises(OSError):
            await rust_http.request("TRACE", f"{base}/ok")


@pytest.mark.asyncio
async def test_static_login_401_restores_previous_token() -> None:
    from rustcord.errors import LoginFailure

    client = HTTPClient()
    client.token = "previous-token"
    fake = AsyncMock()
    client._rust_client = fake  # type: ignore[assignment]
    fake.set_token = AsyncMock()
    fake.request = AsyncMock(return_value=(401, "Unauthorized", '{"message": "401: Unauthorized"}'))

    with pytest.raises(LoginFailure):
        await client.static_login("bad-token")

    assert client.token == "previous-token"
    assert fake.set_token.await_count == 2
    assert fake.set_token.await_args_list[0].args == ("bad-token",)
    assert fake.set_token.await_args_list[1].args == ("previous-token",)
    await client.close()


def test_handle_message_parameters_validation_and_flags() -> None:
    import io
    from rustcord.embeds import Embed
    from rustcord.file import File
    from rustcord.flags import MessageFlags
    from rustcord.mentions import AllowedMentions

    f1 = File(io.BytesIO(b"a"), filename="a.txt")
    f2 = File(io.BytesIO(b"b"), filename="b.txt")
    e1 = Embed(title="one")

    with pytest.raises(TypeError):
        handle_message_parameters(file=f1, files=[f2])
    with pytest.raises(TypeError):
        handle_message_parameters(embed=e1, embeds=[e1])
    with pytest.raises(TypeError):
        handle_message_parameters(attachments=[f1], files=[f2])
    with pytest.raises(ValueError):
        handle_message_parameters(files=[File(io.BytesIO(b"x"), filename=f"{i}.txt") for i in range(11)])
    with pytest.raises(ValueError):
        handle_message_parameters(embeds=[e1] * 11)

    prev = AllowedMentions(users=False, roles=True)
    curr = AllowedMentions(users=True)
    params = handle_message_parameters(
        content="hi",
        nonce=12345,
        flags=MessageFlags(suppress_embeds=True),
        previous_allowed_mentions=prev,
        allowed_mentions=curr,
        mention_author=False,
    )
    assert params.payload is not None
    assert params.payload["nonce"] == "12345"
    assert params.payload["enforce_nonce"] is True
    assert params.payload["allowed_mentions"]["replied_user"] is False
    assert "users" in params.payload["allowed_mentions"]["parse"]
