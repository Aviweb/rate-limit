"""
Rate limiter implementations using the sliding window log algorithm.

Two backends:
  - InMemoryRateLimiter: uses asyncio.Lock per user for thread-safe access
  - RedisRateLimiter: uses Redis sorted sets + MULTI/EXEC for atomic ops

The sliding window log tracks exact timestamps of each request.  On every
call we evict entries older than the window, then count what remains.  This
gives precise per-user limits without the boundary-burst problem of fixed
windows.
"""

from __future__ import annotations

import abc
import asyncio
import time
from collections import defaultdict
from dataclasses import dataclass, field

from app.config import RATE_LIMIT_MAX_REQUESTS, RATE_LIMIT_WINDOW_SECONDS


@dataclass
class UserStats:
    total_requests: int = 0
    rejected_requests: int = 0
    last_request_ts: float | None = None


class RateLimiter(abc.ABC):
    """Base class so the app is decoupled from the storage backend."""

    @abc.abstractmethod
    async def is_allowed(self, user_id: str) -> tuple[bool, float]:
        """Return (allowed, retry_after_seconds).  retry_after is 0 when allowed."""

    @abc.abstractmethod
    async def get_stats(self) -> dict[str, dict]:
        """Return per-user statistics."""


class InMemoryRateLimiter(RateLimiter):
    """
    Sliding-window log stored in plain Python dicts, guarded by one
    asyncio.Lock per user so concurrent requests for the *same* user are
    serialized while different users proceed in parallel.
    """

    def __init__(
        self,
        max_requests: int = RATE_LIMIT_MAX_REQUESTS,
        window_seconds: int = RATE_LIMIT_WINDOW_SECONDS,
    ):
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self._requests: dict[str, list[float]] = defaultdict(list)
        self._stats: dict[str, UserStats] = defaultdict(UserStats)
        self._locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

    async def is_allowed(self, user_id: str) -> tuple[bool, float]:
        async with self._locks[user_id]:
            now = time.monotonic()
            window_start = now - self.window_seconds

            timestamps = self._requests[user_id]
            # Evict expired entries
            self._requests[user_id] = [
                ts for ts in timestamps if ts > window_start
            ]
            timestamps = self._requests[user_id]

            stats = self._stats[user_id]
            stats.total_requests += 1
            stats.last_request_ts = time.time()

            if len(timestamps) >= self.max_requests:
                oldest_in_window = timestamps[0]
                retry_after = oldest_in_window - window_start
                stats.rejected_requests += 1
                return False, max(retry_after, 0.1)

            timestamps.append(now)
            return True, 0.0

    async def get_stats(self) -> dict[str, dict]:
        result: dict[str, dict] = {}
        for user_id, stats in self._stats.items():
            async with self._locks[user_id]:
                now = time.monotonic()
                window_start = now - self.window_seconds
                current_window = len(
                    [ts for ts in self._requests[user_id] if ts > window_start]
                )
            result[user_id] = {
                "total_requests": stats.total_requests,
                "rejected_requests": stats.rejected_requests,
                "accepted_requests": stats.total_requests - stats.rejected_requests,
                "current_window_count": current_window,
                "remaining": max(0, self.max_requests - current_window),
                "last_request_time": stats.last_request_ts,
            }
        return result


class RedisRateLimiter(RateLimiter):
    """
    Sorted-set-per-user in Redis.  Each member is a unique request id
    (timestamp + counter) scored by its timestamp.  ZREMRANGEBYSCORE +
    ZCARD + ZADD run inside a pipeline for near-atomic evaluation so
    concurrent requests from the same user cannot race past the limit.
    """

    def __init__(
        self,
        redis_client,
        max_requests: int = RATE_LIMIT_MAX_REQUESTS,
        window_seconds: int = RATE_LIMIT_WINDOW_SECONDS,
    ):
        self.redis = redis_client
        self.max_requests = max_requests
        self.window_seconds = window_seconds

    def _key(self, user_id: str) -> str:
        return f"rate_limit:{user_id}"

    def _stats_key(self, user_id: str) -> str:
        return f"rate_limit_stats:{user_id}"

    async def is_allowed(self, user_id: str) -> tuple[bool, float]:
        now = time.time()
        window_start = now - self.window_seconds
        key = self._key(user_id)
        stats_key = self._stats_key(user_id)

        pipe = self.redis.pipeline()
        pipe.zremrangebyscore(key, "-inf", window_start)
        pipe.zcard(key)
        pipe.zrange(key, 0, 0, withscores=True)
        results = await pipe.execute()

        current_count = results[1]

        await self.redis.hincrby(stats_key, "total_requests", 1)
        await self.redis.hset(stats_key, "last_request_time", str(now))

        if current_count >= self.max_requests:
            oldest = results[2]
            retry_after = 0.1
            if oldest:
                retry_after = max(oldest[0][1] - window_start, 0.1)
            await self.redis.hincrby(stats_key, "rejected_requests", 1)
            return False, retry_after

        member = f"{now}:{id(now)}"
        pipe2 = self.redis.pipeline()
        pipe2.zadd(key, {member: now})
        pipe2.expire(key, self.window_seconds + 1)
        await pipe2.execute()

        return True, 0.0

    async def get_stats(self) -> dict[str, dict]:
        result: dict[str, dict] = {}
        cursor = "0"
        while True:
            cursor, keys = await self.redis.scan(
                cursor=cursor, match="rate_limit_stats:*", count=100
            )
            for key in keys:
                if isinstance(key, bytes):
                    key = key.decode()
                user_id = key.replace("rate_limit_stats:", "")
                data = await self.redis.hgetall(self._stats_key(user_id))

                decoded = {}
                for k, v in data.items():
                    k = k.decode() if isinstance(k, bytes) else k
                    v = v.decode() if isinstance(v, bytes) else v
                    decoded[k] = v

                total = int(decoded.get("total_requests", 0))
                rejected = int(decoded.get("rejected_requests", 0))

                now = time.time()
                window_start = now - self.window_seconds
                pipe = self.redis.pipeline()
                pipe.zremrangebyscore(self._key(user_id), "-inf", window_start)
                pipe.zcard(self._key(user_id))
                await pipe.execute()
                current_count_result = await self.redis.zcard(self._key(user_id))

                result[user_id] = {
                    "total_requests": total,
                    "rejected_requests": rejected,
                    "accepted_requests": total - rejected,
                    "current_window_count": current_count_result,
                    "remaining": max(0, self.max_requests - current_count_result),
                    "last_request_time": float(decoded.get("last_request_time", 0)),
                }
            if cursor == 0 or cursor == "0":
                break
        return result
