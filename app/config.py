import os


RATE_LIMIT_MAX_REQUESTS = int(os.environ.get("RATE_LIMIT_MAX_REQUESTS", "5"))
RATE_LIMIT_WINDOW_SECONDS = int(os.environ.get("RATE_LIMIT_WINDOW_SECONDS", "60"))

REDIS_URL = os.environ.get("REDIS_URL", "")

BACKEND = "redis" if REDIS_URL else "memory"
