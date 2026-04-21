# Rate-Limited API Service

A production-considerate API service with per-user sliding-window rate limiting, built with **FastAPI**. Supports an in-memory backend (default) and an optional **Redis** backend for distributed deployments.

## Features

- **POST /request** — accepts `{ user_id, payload }`, enforces per-user rate limits
- **GET /stats** — returns per-user request statistics
- **Sliding window log** algorithm — no boundary-burst problem unlike fixed windows
- **Per-user async locks** — concurrent requests for the same user are serialized; different users proceed in parallel
- **Redis backend** (optional) — sorted sets with pipelined commands for near-atomic evaluation
- **Retry-After header** — 429 responses include `Retry-After` so clients know when to retry
- **Rate limit headers** — successful responses include `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Window`

## Quick Start

### Prerequisites

- Python 3.11+

### Setup & Run

```bash
# Clone and enter the project
https://github.com/Aviweb/rate-limit.git
cd rate-limit

# Create virtual environment and install dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Start the server
uvicorn app.main:app --reload
```

The API is now running at **http://127.0.0.1:8000**.

### Configuration (environment variables)

| Variable | Default | Description |
|---|---|---|
| `RATE_LIMIT_MAX_REQUESTS` | `5` | Max requests per user per window |
| `RATE_LIMIT_WINDOW_SECONDS` | `60` | Window size in seconds |
| `REDIS_URL` | *(empty)* | Set to a Redis URL (e.g. `redis://localhost:6379`) to use the Redis backend |

### Using Redis (optional)

```bash
# Start Redis (Docker example)
docker run -d -p 6379:6379 redis:7

# Run the API with Redis backend
REDIS_URL=redis://localhost:6379 uvicorn app.main:app --reload
```

## API Usage

### POST /request

```bash
curl -X POST http://127.0.0.1:8000/request \
  -H "Content-Type: application/json" \
  -d '{"user_id": "alice", "payload": {"action": "click"}}'
```

**200 OK** (within limit):
```json
{
  "status": "success",
  "message": "Request processed successfully",
  "user_id": "alice",
  "payload": {"action": "click"}
}
```

**429 Too Many Requests** (limit exceeded):
```json
{
  "status": "error",
  "message": "Rate limit exceeded for user 'alice'. Max 5 requests per 60s window.",
  "retry_after": 42.17
}
```

### GET /stats

```bash
curl http://127.0.0.1:8000/stats
```

```json
{
  "rate_limit_config": {
    "max_requests": 5,
    "window_seconds": 60,
    "backend": "memory"
  },
  "users": {
    "alice": {
      "total_requests": 7,
      "rejected_requests": 2,
      "accepted_requests": 5,
      "current_window_count": 5,
      "remaining": 0,
      "last_request_time": 1713700000.0
    }
  }
}
```

### GET /health

```bash
curl http://127.0.0.1:8000/health
```

## Running Tests

```bash
source .venv/bin/activate
python -m pytest tests/ -v
```

The test suite includes:
- Basic accept/reject behavior
- Per-user isolation
- **Concurrent requests from the same user** (20 parallel requests, exactly 5 accepted)
- **Concurrent requests across multiple users** (3 users x 10 parallel requests each)
- Stats accuracy after mixed traffic
- Rate limit header verification
- Input validation (422 on missing fields)

## Deploy to Google Cloud Run (Free Tier)

### Prerequisites

- [Google Cloud SDK](https://cloud.google.com/sdk/docs/install) installed
- A GCP project with billing enabled (free tier still requires a billing account — no charges within limits)

### Deploy

```bash
# Authenticate and set your project
gcloud auth login
gcloud config set project YOUR_PROJECT_ID

# Deploy directly from source (builds the Dockerfile via Cloud Build)
gcloud run deploy rate-limit-api \
  --source . \
  --region us-central1 \
  --allow-unauthenticated \
  --set-env-vars RATE_LIMIT_MAX_REQUESTS=5,RATE_LIMIT_WINDOW_SECONDS=60
```

This single command builds the container image, pushes it to Artifact Registry, and deploys to Cloud Run. The output will include your live service URL.

### Note

Cloud Run scales to zero after inactivity, which clears in-memory rate limit state. This is fine for a demo. For persistence, connect the Redis backend to [Memorystore for Redis](https://cloud.google.com/memorystore) via the `REDIS_URL` env var.

## Design Decisions

### Why Sliding Window Log (not Fixed Window or Token Bucket)?

Fixed windows suffer from boundary bursts — a user can send 5 requests at 0:59 and 5 more at 1:01, effectively 10 in 2 seconds. The sliding window log tracks exact timestamps so the limit is enforced over any rolling 60-second period. The trade-off is O(n) storage per user per window, but with a max of 5 entries that cost is negligible.

### Concurrency: Per-User asyncio.Lock

A single global lock would serialize all users, destroying throughput. Instead, each user gets their own `asyncio.Lock`. This means:
- Concurrent requests **from the same user** are serialized (guaranteeing the count is accurate)
- Concurrent requests **from different users** execute in parallel (no contention)

This is critical for correctness — without per-user locking, two simultaneous requests could both read count=4, both pass the check, and both increment to 6, violating the limit.

### Why `time.monotonic()` for In-Memory, `time.time()` for Redis?

`time.monotonic()` is immune to system clock adjustments (NTP jumps), making it the correct choice for in-process timing. Redis sorted sets need wall-clock timestamps since they're shared across processes/machines that each have their own monotonic clock.

### Backend Abstraction

The `RateLimiter` abstract base class lets the app swap between in-memory and Redis without changing any endpoint code. The backend is selected at startup via the `REDIS_URL` environment variable.

## Limitations

- **In-memory backend is single-process only**: if you run multiple uvicorn workers or containers, each has its own rate limit state. Use the Redis backend for multi-process/distributed deployments.
- **No persistence**: in-memory state is lost on restart. Redis state survives restarts but sorted set keys expire after `window_seconds + 1`.
- **No authentication**: the API trusts the `user_id` in the request body. A production system would extract the user identity from an auth token.
- **Memory growth**: stats accumulate indefinitely for the in-memory backend. A production system should add TTL-based eviction for inactive users.

## What I Would Improve With More Time

1. **Distributed rate limiting with Lua scripts** — replace Redis pipeline with a single `EVAL` Lua script for true atomicity (the current pipeline is near-atomic but not fully).
2. **Queueing with backpressure** — instead of rejecting, queue excess requests with a bounded queue and process them as capacity frees up (e.g., using `asyncio.Queue` or a dedicated task queue like Celery).
3. **Configurable per-user limits** — store rate limit tiers (free/pro/enterprise) so different users have different quotas.
4. **Graceful degradation** — if Redis is unreachable, fall back to in-memory with a warning rather than returning 500s.
5. **Observability** — add Prometheus metrics (`rate_limit_accepted_total`, `rate_limit_rejected_total`, latency histograms) and structured JSON logging.
6. **Cloud scaling** — connect to Memorystore for Redis on GCP so rate limit state is shared across Cloud Run instances.
