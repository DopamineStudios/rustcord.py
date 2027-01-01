from __future__ import annotations

import asyncio
import pytest
from rustcord import Intents, _rustcord
from rustcord.errors import ConnectionClosed, HTTPException
from rustcord.shard import AutoShardedClient, EventType, Shard


@pytest.mark.asyncio
async def test_identify_limiter_same_bucket_serialises():
    limiter = _rustcord.IdentifyLimiter(max_concurrency=1)
    assert limiter.max_concurrency() == 1
    assert limiter.bucket_for(0) == 0
    assert limiter.bucket_for(1) == 0

    loop = asyncio.get_running_loop()
    finish_times: list[float] = []

    async def worker(shard_id: int) -> None:
        await limiter.acquire(shard_id)
        finish_times.append(loop.time())

    start = loop.time()
    await asyncio.gather(worker(0), worker(1))
    total = loop.time() - start
    assert total >= 4.9
    assert len(finish_times) == 2
    assert finish_times[1] - finish_times[0] >= 4.9


@pytest.mark.asyncio
async def test_identify_limiter_different_buckets_parallel():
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
    delays = [coordinator.get_backoff_delay(0) for _ in range(10)]
    assert all(d >= 0.0 for d in delays)
    assert max(delays) - min(delays) > 0.0

    coordinator.reset_backoff(0)
    post_reset = coordinator.get_backoff_delay(0)
    assert 0.0 <= post_reset <= 2.0

    assert coordinator.get_status(0) == "disconnected"
    coordinator.set_status(0, "connected")
    assert coordinator.get_status(0) == "connected"

    coordinator.set_status(0, "closed", 4004)
    assert coordinator.get_status(0) == "closed"

    with pytest.raises(ValueError):
        coordinator.set_status(0, "invalid_status")

    coordinator.set_max_concurrency(4)
    assert coordinator.max_concurrency() == 4
    assert coordinator.bucket_for(5) == 1


@pytest.mark.asyncio
async def test_shard_handle_disconnect_exception_guards(monkeypatch):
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

    async def no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr(asyncio, "sleep", no_sleep)

    queued = []
    client = MockClient()
    shard = Shard(MockWs(), client, queued.append)

    ws_exc = ConnectionClosed(None, shard_id=0, code=4004, reason="error")
    await shard._handle_disconnect(ws_exc)
    assert len(queued) == 1
    assert queued[0].type == EventType.close

    fake_resp = type("Resp", (), {"status": 403, "reason": "Forbidden"})()
    http_exc = HTTPException(fake_resp, {"code": 4004, "message": "not a ws close"})
    await shard._handle_disconnect(http_exc)
    assert len(queued) == 2
    assert queued[1].type == EventType.reconnect


@pytest.mark.asyncio
async def test_autosharded_client_init_and_manual_launch(monkeypatch):
    client = AutoShardedClient(intents=Intents.default(), shard_count=2, shard_ids=[0])
    assert client._coordinator is not None
    assert client._coordinator.max_concurrency() == 1

    async def forbid_get_bot_gateway():
        raise AssertionError("get_bot_gateway must not be called when shard_count is manual")

    launched: list[tuple[int, bool]] = []

    async def fake_launch_shard(gateway, shard_id: int, *, initial: bool = False) -> None:
        launched.append((shard_id, initial))

    monkeypatch.setattr(client.http, "get_bot_gateway", forbid_get_bot_gateway)
    monkeypatch.setattr(client, "launch_shard", fake_launch_shard)

    await client.launch_shards()
    assert launched == [(0, True)]
    assert client._coordinator.max_concurrency() == 1
