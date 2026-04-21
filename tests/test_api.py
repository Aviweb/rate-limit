"""
Tests covering:
  - Basic rate limiting (accept up to max, then reject)
  - Concurrent requests from the same user (no race conditions)
  - Per-user isolation (user A's limit doesn't affect user B)
  - Stats accuracy after mixed accept/reject traffic
  - Retry-After header presence on 429 responses
"""

import asyncio

import pytest
from httpx import ASGITransport, AsyncClient

from app.main import app, limiter
from app.rate_limiter import InMemoryRateLimiter


@pytest.fixture(autouse=True)
def _fresh_limiter():
    """Replace the global limiter with a fresh instance for every test."""
    import app.main as main_module

    main_module.limiter = InMemoryRateLimiter(max_requests=5, window_seconds=60)
    yield


@pytest.fixture
async def client():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


@pytest.mark.asyncio
async def test_accepts_up_to_limit(client):
    for i in range(5):
        resp = await client.post(
            "/request", json={"user_id": "user1", "payload": {"seq": i}}
        )
        assert resp.status_code == 200
        assert resp.json()["status"] == "success"


@pytest.mark.asyncio
async def test_rejects_after_limit(client):
    for _ in range(5):
        await client.post("/request", json={"user_id": "user1", "payload": {}})

    resp = await client.post(
        "/request", json={"user_id": "user1", "payload": {}}
    )
    assert resp.status_code == 429
    body = resp.json()
    assert body["status"] == "error"
    assert "retry_after" in body
    assert resp.headers.get("Retry-After") is not None


@pytest.mark.asyncio
async def test_different_users_independent(client):
    for _ in range(5):
        await client.post("/request", json={"user_id": "alice", "payload": {}})

    resp = await client.post(
        "/request", json={"user_id": "alice", "payload": {}}
    )
    assert resp.status_code == 429

    resp = await client.post(
        "/request", json={"user_id": "bob", "payload": {}}
    )
    assert resp.status_code == 200


@pytest.mark.asyncio
async def test_concurrent_requests_same_user(client):
    """
    Fire 20 concurrent requests for a single user.
    Exactly 5 must succeed and 15 must be rejected — proving that the
    per-user lock serializes access and no race condition lets extra
    requests slip through.
    """
    tasks = [
        client.post("/request", json={"user_id": "racer", "payload": {"i": i}})
        for i in range(20)
    ]
    responses = await asyncio.gather(*tasks)

    ok = [r for r in responses if r.status_code == 200]
    rejected = [r for r in responses if r.status_code == 429]

    assert len(ok) == 5, f"Expected exactly 5 accepted, got {len(ok)}"
    assert len(rejected) == 15, f"Expected exactly 15 rejected, got {len(rejected)}"


@pytest.mark.asyncio
async def test_concurrent_requests_multiple_users(client):
    """
    Three users each fire 10 concurrent requests.
    Each user should get exactly 5 accepted and 5 rejected.
    """
    users = ["u1", "u2", "u3"]
    all_tasks = []
    for uid in users:
        for i in range(10):
            all_tasks.append(
                client.post("/request", json={"user_id": uid, "payload": {}})
            )
    responses = await asyncio.gather(*all_tasks)

    per_user: dict[str, dict[str, int]] = {u: {"ok": 0, "rejected": 0} for u in users}
    for resp in responses:
        body = resp.json()
        uid = body.get("user_id") or "unknown"
        if resp.status_code == 200:
            per_user[uid]["ok"] += 1
        elif resp.status_code == 429:
            msg = body.get("message", "")
            for u in users:
                if u in msg:
                    uid = u
                    break
            per_user[uid]["rejected"] += 1

    for uid in users:
        assert per_user[uid]["ok"] == 5, (
            f"{uid}: expected 5 accepted, got {per_user[uid]['ok']}"
        )
        assert per_user[uid]["rejected"] == 5, (
            f"{uid}: expected 5 rejected, got {per_user[uid]['rejected']}"
        )


@pytest.mark.asyncio
async def test_stats_reflect_traffic(client):
    for _ in range(3):
        await client.post("/request", json={"user_id": "stat_user", "payload": {}})

    resp = await client.get("/stats")
    assert resp.status_code == 200
    body = resp.json()
    user_stats = body["users"]["stat_user"]
    assert user_stats["total_requests"] == 3
    assert user_stats["accepted_requests"] == 3
    assert user_stats["rejected_requests"] == 0
    assert user_stats["current_window_count"] == 3
    assert user_stats["remaining"] == 2


@pytest.mark.asyncio
async def test_stats_after_rejection(client):
    for _ in range(7):
        await client.post("/request", json={"user_id": "over", "payload": {}})

    resp = await client.get("/stats")
    body = resp.json()
    user_stats = body["users"]["over"]
    assert user_stats["total_requests"] == 7
    assert user_stats["accepted_requests"] == 5
    assert user_stats["rejected_requests"] == 2


@pytest.mark.asyncio
async def test_rate_limit_headers_on_success(client):
    resp = await client.post(
        "/request", json={"user_id": "hdr_user", "payload": {}}
    )
    assert resp.status_code == 200
    assert "X-RateLimit-Limit" in resp.headers
    assert "X-RateLimit-Remaining" in resp.headers
    assert "X-RateLimit-Window" in resp.headers


@pytest.mark.asyncio
async def test_empty_stats_initially(client):
    resp = await client.get("/stats")
    assert resp.status_code == 200
    body = resp.json()
    assert body["users"] == {}


@pytest.mark.asyncio
async def test_invalid_payload_missing_user_id(client):
    resp = await client.post("/request", json={"payload": {}})
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_health_endpoint(client):
    resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "healthy"
