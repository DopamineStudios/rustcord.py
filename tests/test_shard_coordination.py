from __future__ import annotations

import pytest
import asyncio
from rustcord import _rustcord
from rustcord.shard import AutoShardedClient, Shard
from rustcord.errors import ConnectionClosed, HTTPException

@pytest.mark.asyncio
async def test_identify_limiter_concurrency():
    limiter = _rustcord.IdentifyLimiter(max_concurrency=2)
    assert limiter.max_concurrency() == 2
    assert limiter.bucket_for(4) == 0
    assert limiter.bucket_for(5) == 1

    start = asyncio.get_running_loop().time()
    await asyncio.gather(limiter.acquire(0), limiter.acquire(1))
    elapsed = asyncio.get_running_loop().time() - start
    assert elapsed < 1.0

def test_shard_coordinator_classify():
    coordinator = _rustcord.ShardCoordinator(16)
    assert coordinator.classify_disconnect(0, 1000, None) == "reconnect"
    assert coordinator.classify_disconnect(0, 4014, None) == "terminate"
    assert coordinator.classify_disconnect(0, 4004, None) == "close"
    assert coordinator.classify_disconnect(0, None, 54) == "resume"
    assert coordinator.classify_disconnect(0, None, 10054) == "resume"
    assert coordinator.classify_disconnect(0, None, None) == "reconnect"

def test_shard_coordinator_backoff_and_status():
    coordinator = _rustcord.ShardCoordinator(1)
    delay1 = coordinator.get_backoff_delay(0)
    delay2 = coordinator.get_backoff_delay(0)
    assert delay1 >= 0.0
    assert delay2 >= 0.0

    coordinator.reset_backoff(0)

    assert coordinator.get_status(0) == "disconnected"
    coordinator.set_status(0, "connected")
    assert coordinator.get_status(0) == "connected"

    coordinator.set_status(0, "closed", 4004)
    assert coordinator.get_status(0) == "closed"

    with pytest.raises(ValueError):
        coordinator.set_status(0, "invalid_status")

    coordinator.set_max_concurrency(4)
    assert coordinator.max_concurrency() == 4

@pytest.mark.asyncio
async def test_shard_handle_disconnect_exception():
    class MockClient:
        def __init__(self):
            self._coordinator = _rustcord.ShardCoordinator(1)
            self._reconnect = True
        def is_closed(self):
            return False
        def dispatch(self, *args, **kwargs):
            pass

    class MockWs:
        shard_id = 0

    client = MockClient()
    ws = MockWs()
    shard = Shard(ws, client, lambda item: None)

    exc = ConnectionClosed(None, shard_id=0, code=4004, reason="error")
    await shard._handle_disconnect(exc)
    assert True

@pytest.mark.asyncio
async def test_autosharded_client_init_and_launch():
    from rustcord import Intents
    client = AutoShardedClient(intents=Intents.default(), shard_count=2, shard_ids=[0])
    assert client._coordinator is not None
    assert client._coordinator.max_concurrency() == 1
