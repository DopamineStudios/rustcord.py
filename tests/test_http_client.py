from __future__ import annotations

import pytest
import rustcord


def test_route() -> None:
    route = rustcord.Route('GET', '/channels/{channel_id}', channel_id=123)
    assert route.method == 'GET'
    assert route.url == 'https://discord.com/api/v10/channels/123'
    assert route.major_parameters == (123,)


@pytest.mark.asyncio
async def test_http_client_init() -> None:
    client = rustcord.HTTPClient()
    assert client is not None
    await client.close()
