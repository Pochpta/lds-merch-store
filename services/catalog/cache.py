import os
import json
import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
redis_client = redis.from_url(REDIS_URL, decode_responses=True)

CACHE_TTL_SECONDS = 60

def cache_get(key: str):
    raw = redis_client.get(key)
    if raw is None:
        return None
    return json.loads(raw)

def cache_set(key: str, value, ttl: int = CACHE_TTL_SECONDS):
    redis_client.setex(key, ttl, json.dumps(value, default=str))

def cache_delete_pattern(pattern: str):
    keys = redis_client.keys(pattern)
    if keys:
        redis_client.delete(*keys)