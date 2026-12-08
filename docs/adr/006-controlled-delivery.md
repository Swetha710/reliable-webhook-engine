# 006 Controlled delivery, leases and notification recovery

**Status** Implemented in Milestone 3.

Commit durable ownership before Redis or HTTP calls. Use separate tokens for outbox publications and delivery jobs, because they have independent failure windows. Persist the observed Redis entry ID on the outbox and use group progress and pending state to repair only missing notifications after a grace period. Repair is eventual and intentionally duplicates work when a broker or process fails in an ambiguous state.

Keep the original URL on each job and check it against the active endpoint at dispatch. Reject legacy jobs with no routing snapshot. Limit actual outbound requests to exact operator-approved loopback paths without proxies or redirects. Compose supplies isolation by sharing the demo receiver's namespace with the worker. This verifies transport behavior using real HTTP while keeping unrestricted external delivery gated on a full security design.

Use a fixed HTTP deadline below the processing lease and a single renewal just before sending. This avoids a background renewal protocol for short demo requests. Late or crashed attempts remain auditable and are resolved during reclaim. Observed failure is terminal in this milestone, while unknown expired attempts can be retried within budget.
