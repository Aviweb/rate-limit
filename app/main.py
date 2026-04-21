from contextlib import asynccontextmanager

from fastapi import FastAPI, Response, status
from fastapi.responses import JSONResponse

from app.config import (
    BACKEND,
    RATE_LIMIT_MAX_REQUESTS,
    RATE_LIMIT_WINDOW_SECONDS,
    REDIS_URL,
)
from app.models import (
    RateLimitError,
    RequestPayload,
    RequestResponse,
    StatsResponse,
)
from app.rate_limiter import InMemoryRateLimiter, RateLimiter, RedisRateLimiter

limiter: RateLimiter | None = None
_redis_client = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global limiter, _redis_client

    if BACKEND == "redis":
        import redis.asyncio as aioredis

        _redis_client = aioredis.from_url(REDIS_URL, decode_responses=False)
        limiter = RedisRateLimiter(_redis_client)
    else:
        limiter = InMemoryRateLimiter()

    yield

    if _redis_client is not None:
        await _redis_client.aclose()


app = FastAPI(
    title="Rate-Limited API Service",
    description="API with per-user sliding-window rate limiting",
    version="1.0.0",
    lifespan=lifespan,
)


@app.post(
    "/request",
    response_model=RequestResponse,
    responses={429: {"model": RateLimitError}},
)
async def handle_request(body: RequestPayload, response: Response):
    allowed, retry_after = await limiter.is_allowed(body.user_id)

    if not allowed:
        return JSONResponse(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            content={
                "status": "error",
                "message": f"Rate limit exceeded for user '{body.user_id}'. "
                f"Max {RATE_LIMIT_MAX_REQUESTS} requests per "
                f"{RATE_LIMIT_WINDOW_SECONDS}s window.",
                "retry_after": round(retry_after, 2),
            },
            headers={"Retry-After": str(int(retry_after) + 1)},
        )

    remaining = RATE_LIMIT_MAX_REQUESTS - 1
    stats = await limiter.get_stats()
    user_stats = stats.get(body.user_id)
    if user_stats:
        remaining = user_stats["remaining"]

    response.headers["X-RateLimit-Limit"] = str(RATE_LIMIT_MAX_REQUESTS)
    response.headers["X-RateLimit-Remaining"] = str(remaining)
    response.headers["X-RateLimit-Window"] = f"{RATE_LIMIT_WINDOW_SECONDS}s"

    return RequestResponse(
        status="success",
        message="Request processed successfully",
        user_id=body.user_id,
        payload=body.payload,
    )


@app.get("/stats", response_model=StatsResponse)
async def get_stats():
    stats = await limiter.get_stats()
    return StatsResponse(
        rate_limit_config={
            "max_requests": RATE_LIMIT_MAX_REQUESTS,
            "window_seconds": RATE_LIMIT_WINDOW_SECONDS,
            "backend": BACKEND,
        },
        users=stats,
    )


@app.get("/health")
async def health_check():
    return {"status": "healthy", "backend": BACKEND}
