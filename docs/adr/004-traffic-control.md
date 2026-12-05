# 004 Distributed traffic control

**Status** Proposed.

Use an atomic Redis token bucket per endpoint. A process-local policy would multiply the permitted rate when workers scale. The bucket allows a configured burst when full and refills at the configured sustained rate. Optionally apply a shared platform budget. Persist a delayed retry when capacity is unavailable and leave the HTTP attempt budget intact. If Redis is unavailable, defer with a bounded delay to preserve the shared limit.

Combine this with bounded worker concurrency and bounded prefetch. Each mechanism controls a different resource. Coordinating workers through Redis adds a network dependency, so fail closed for delivery while maintaining authoritative scheduling in PostgreSQL.
