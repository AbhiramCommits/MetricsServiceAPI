import asyncio
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from typing import Any


class TTLCache:
    """Keeps query results in this process for a while.

    Requests for the same missing key wait for one query instead of each running their
    own. The oldest entries go first when the cache is full.
    """

    def __init__(self, ttl_seconds: float = 60, max_entries: int = 1_000):
        self.ttl_seconds = ttl_seconds
        self.max_entries = max_entries
        self._entries: OrderedDict[str, tuple[Any, float]] = OrderedDict()
        self._running: dict[str, asyncio.Future] = {}
        self._generation = 0
        self.hits = 0
        self.misses = 0
        self.shared = 0
        self.evictions = 0

    def _now(self) -> float:
        return time.monotonic()

    async def get_or_run(self, key: str, query: Callable[[], Awaitable[Any]]) -> Any:
        entry = self._entries.get(key)
        if entry and self._now() - entry[1] <= self.ttl_seconds:
            self.hits += 1
            return entry[0]
        if key in self._running:
            self.shared += 1
            return await asyncio.shield(self._running[key])
        self.misses += 1
        # A task of its own: it goes on when the client that started it hangs up.
        task = asyncio.ensure_future(self._run(key, query, self._generation))
        self._running[key] = task
        return await asyncio.shield(task)

    async def _run(self, key: str, query, generation: int) -> Any:
        try:
            value = await query()
            # Data may have changed while the query ran. Then don't keep the answer.
            if generation == self._generation and self.ttl_seconds > 0:
                self._entries.pop(key, None)
                self._entries[key] = (value, self._now())
                if len(self._entries) > self.max_entries:
                    self._entries.popitem(last=False)
                    self.evictions += 1
            return value
        finally:
            if self._running.get(key) is asyncio.current_task():
                del self._running[key]

    def invalidate(self, prefix: str | None = None) -> int:
        keys = [k for k in self._entries if prefix is None or k.startswith(prefix)]
        for key in keys:
            del self._entries[key]
        self._generation += 1
        self._running.clear()
        return len(keys)

    def stats(self) -> dict[str, Any]:
        requests = self.hits + self.misses + self.shared
        return {
            "hits": self.hits,
            "misses": self.misses,
            "shared": self.shared,
            "hit_rate": round(self.hits / requests, 4) if requests else 0.0,
            "size": len(self._entries),
            "evictions": self.evictions,
        }
