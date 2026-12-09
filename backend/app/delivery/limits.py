from dataclasses import dataclass
from math import isfinite

from redis.asyncio import Redis

# Redis 7 standalone. Compute every decision before debiting any bucket.
SCRIPT = """
local stamp = redis.call('TIME')
local now = tonumber(stamp[1]) + tonumber(stamp[2]) / 1000000
local tokens, times, ttls = {}, {}, {}
local wait = 0
for i, key in ipairs(KEYS) do
    local rate = tonumber(ARGV[2*i-1])
    local cap = tonumber(ARGV[2*i])
    local old = redis.call('HMGET', key, 'tokens', 'at')
    local last = tonumber(old[2]) or now
    local elapsed = math.max(0, now-last)
    tokens[i] = math.min(cap, (tonumber(old[1]) or 1) + elapsed*rate)
    times[i] = math.max(now, last)
    ttls[i] = math.max(60000, math.ceil((cap/rate + times[i]-now + 1)*1000))
    if tokens[i] < 1 then
        wait = math.max(wait, times[i]-now + (1-tokens[i])/rate)
    end
end
for i, key in ipairs(KEYS) do
    local balance = tokens[i]
    if wait == 0 then balance = balance - 1 end
    redis.call('HSET', key, 'tokens', tostring(balance), 'at', string.format('%.6f', times[i]))
    redis.call('PEXPIRE', key, ttls[i])
end
return math.ceil(wait*1000)
"""


@dataclass(frozen=True)
class Bucket:
    key: str
    rate: float
    capacity: int

    def __post_init__(self) -> None:
        if not isfinite(self.rate) or not 0.001 <= self.rate <= 10000:
            raise ValueError("Invalid rate-limit refill rate")
        if not 1 <= self.capacity <= 10000:
            raise ValueError("Invalid rate-limit capacity")


async def acquire(redis: Redis, buckets: list[Bucket]) -> float:
    arguments = [item for bucket in buckets for item in (bucket.rate, bucket.capacity)]
    delay_ms = await redis.eval(SCRIPT, len(buckets), *(b.key for b in buckets), *arguments)
    return max(0.05, delay_ms / 1000) if delay_ms else 0
