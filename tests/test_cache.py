from __future__ import annotations

import asyncio

import pytest

from metrics_service.cache import TTLCache


async def answer(value):
    return value


async def test_expires():
    cache = TTLCache(ttl_seconds=10)
    now = 0.0
    cache._now = lambda: now
    assert await cache.get_or_run("k", lambda: answer(1)) == 1
    now = 9.0
    assert await cache.get_or_run("k", lambda: answer(2)) == 1
    now = 11.0
    assert await cache.get_or_run("k", lambda: answer(3)) == 3


async def test_drops_the_oldest_when_full():
    cache = TTLCache(max_entries=2)
    for key in "abc":
        await cache.get_or_run(key, lambda: answer(key))
    assert cache.stats()["size"] == 2
    assert cache.stats()["evictions"] == 1
    assert await cache.get_or_run("a", lambda: answer("again")) == "again"


async def test_a_failed_query_is_not_kept():
    cache = TTLCache()

    async def broken():
        raise OSError("gone")

    with pytest.raises(OSError):
        await cache.get_or_run("k", broken)
    assert await cache.get_or_run("k", lambda: answer(1)) == 1


async def test_an_answer_from_before_an_invalidation_is_not_kept():
    cache = TTLCache()
    started, finish = asyncio.Event(), asyncio.Event()

    async def slow():
        started.set()
        await finish.wait()
        return "old"

    first = asyncio.create_task(cache.get_or_run("k", slow))
    await started.wait()
    cache.invalidate()
    assert await cache.get_or_run("k", lambda: answer("new")) == "new"
    finish.set()
    assert await first == "old"
    assert await cache.get_or_run("k", lambda: answer("newer")) == "new"


async def test_one_client_hanging_up_does_not_stop_the_others():
    cache = TTLCache()
    finish = asyncio.Event()

    async def slow():
        await finish.wait()
        return 1

    first = asyncio.create_task(cache.get_or_run("k", slow))
    second = asyncio.create_task(cache.get_or_run("k", slow))
    await asyncio.sleep(0)
    first.cancel()
    await asyncio.sleep(0)
    finish.set()
    assert await second == 1
