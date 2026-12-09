# Distributed rate limiting

```mermaid
flowchart LR
  A[Worker claim] --> B[Lua reads Redis time]
  B --> C[Refill endpoint and optional producer/global buckets]
  C --> D{All have one token?}
  D -->|Yes| E[Debit all and then start signed attempt]
  D -->|No| F[Commit deferral and release claim]
  B -.->|Redis unavailable| F
  F --> G[Scheduler creates next outbox generation when due]
```

Endpoint settings determine refill rate and capacity. Optional producer and global buckets use paired `DELIVERY_PRODUCER_RATE` and `DELIVERY_PRODUCER_BURST`, or `DELIVERY_GLOBAL_RATE` and `DELIVERY_GLOBAL_BURST`. Share the same `DELIVERY_RATE_NAMESPACE` and configuration across workers. Standalone Redis is required. Redis Cluster multi-key operation is outside the supported deployment.

The Redis script admits requests only when all buckets have one token. Redis TIME drives fractional credit with a capacity cap. Backward clock movement does not mint tokens. A missing bucket starts at one token, including after Redis state loss. Keys expire only after enough time for full refill plus a margin. State loss and arbitrary clock jumps do not provide strict continuity. An admitted worker that crashes before sending may lose the token conservatively. [Lua implementation](../backend/app/delivery/limits.py) · [Redis atomic scripts](https://redis.io/docs/latest/develop/programmability/eval-intro/)

The worker persists denied rate grants as `RETRY_SCHEDULED` with `deferral_reason=rate_limited` and increments a separate deferral counter. No attempt row or HTTP retry budget is consumed. Redis failure uses a one-second `limiter_unavailable` deferral and never bypasses the limiter. Claim tokens protect the transition. The scheduler creates a new outbox generation when due. Old notifications cannot override the schedule. [Dispatch](../backend/app/delivery/dispatch.py)

A semaphore limits concurrent requests. A token bucket limits starts over time while allowing accumulated bursts. It does not guarantee a sliding one-second window. Actual HTTP arrivals lag and can bunch relative to Redis grant times.

## Native benchmark

Each run used 60 events on one endpoint, real worker subprocesses with concurrency five each, and 50 ms of receiver latency. PostgreSQL 16.9, Redis 7.4.9, and Python 3.12.11 ran on macOS arm64. Timing excluded ingestion and worker startup.

| Workers | Concurrency each | Rate/s | Capacity | Completed | Seconds | Deliveries/s | Peak arrivals in 100 ms | Deferrals | HTTP attempts | Duplicate effects |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 5 | 10,000 | 100 | 60 | 0.903 | 66.41 | 10 | 0 | 60 | 0 |
| 3 | 5 | 10,000 | 100 | 60 | 0.416 | 144.12 | 27 | 0 | 60 | 0 |
| 3 | 5 | 20 | 3 | 60 | 3.100 | 19.35 | 3 | 637 | 60 | 0 |

No run had a dead letter. The restrictive run met the sustained envelope and exercised competition among many queued jobs. Frequent polling and competing due jobs produced substantial extra deferral transactions. The harness checks the elapsed lower bound with 100 ms tolerance and allows two additional receiver arrivals per 100 ms for dispatch timing. Separate Redis tests assert atomic grant behavior. These are local measurements, not production sizing data. [Benchmark harness](../backend/tests/benchmark_rate_limit.py)
