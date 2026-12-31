from __future__ import annotations

import pytest
import asyncio
from rustcord import _rustcord

@pytest.mark.asyncio
async def test_identify_limiter():
    limiter = _rustcord.IdentifyLimiter(max_concurrency=2)
    await limiter.acquire(0)
    await limiter.acquire(1)
    assert True

def test_shard_coordinator_classify():
    coordinator = _rustcord.ShardCoordinator(16)
    assert coordinator.classify_disconnect(0, 4014, None) == "terminate"
    assert coordinator.classify_disconnect(0, 4004, None) == "close"
    assert coordinator.classify_disconnect(0, None, 54) == "resume"
    assert coordinator.classify_disconnect(0, None, None) == "reconnect"

def test_shard_coordinator_backoff():
    coordinator = _rustcord.ShardCoordinator(1)
    delay1 = coordinator.get_backoff_delay(0)
    delay2 = coordinator.get_backoff_delay(0)
    assert delay1 >= 0.0
    assert delay2 >= 0.0
