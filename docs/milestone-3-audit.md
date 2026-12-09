# Milestone 3 completion audit

The matrix covers the requirements supplied for this audit. Test names below are in [test_delivery_live.py](../backend/tests/test_delivery_live.py) unless linked separately.

| Requirement | Classification | Source and evidence |
| --- | --- | --- |
| Relay crash before XADD and after XADD before PostgreSQL commit | Implemented and verified | `test_relay_crash_reclaims_and_rejects_stale_token[False/True]` stops at each commit boundary in the test process, expires the lease and resumes. [Relay](../backend/app/delivery/relay.py) |
| Worker crash after claim before HTTP | Implemented and verified | `test_worker_lease_recovery_fences_stale_completion[False]` leaves an acquired job, expires its lease and reclaims the Redis reference. [Dispatch](../backend/app/delivery/dispatch.py) |
| Worker crash after receiver success before PostgreSQL outcome commit | Implemented and verified | `test_worker_lease_recovery_fences_stale_completion[True]` receives a real 2xx and omits completion. `test_worker_sigkill_after_receiver_commit_recovers_without_duplicate_effect` additionally kills a real worker before its response arrives. [Dispatch](../backend/app/delivery/dispatch.py) |
| Worker crash after PostgreSQL commit before XACK | Implemented and verified | `test_crash_after_durable_completion_before_ack_does_not_resend` stops after commit with a pending entry and verifies the next handler acknowledges without sending. [Dispatch](../backend/app/delivery/dispatch.py) |
| Expired leases and stale relay/worker ownership | Implemented and verified | The relay and worker lease tests create fresh claims and reject stale completions. `test_unknown_attempt_at_budget_exhaustion_reaches_terminal_state` verifies terminal disposition. [Relay](../backend/app/delivery/relay.py) · [Dispatch](../backend/app/delivery/dispatch.py) |
| XAUTOCLAIM pending-entry recovery | Implemented and verified | `test_stream_group_reads_existing_entries_and_reclaims_pending` claims an idle Redis entry. The SIGKILL case uses the replacement worker's real recovery loop. [Streams](../backend/app/delivery/streams.py) |
| PostgreSQL repair after lost notification and concurrent recovery | Implemented and verified | `test_postgres_repairs_lost_stream_without_amplifying_healthy_work` checks healthy unread and pending notifications, deletes the isolated stream, then races two independent PostgreSQL transactions on one probe. Only one replacement generation commits. [Relay](../backend/app/delivery/relay.py) |
| Durable deduplication and atomic business effect | Implemented and verified | Previously missing. `test_receiver_effect_failure_rolls_back_dedup_key` proves an injected SQLite effect failure rolls back the processed-event row, then verifies a repeat does not create another effect. [Demo receiver](../backend/app/delivery/demo_receiver.py) |
| Receiver commit without a usable response | Implemented and verified | The SIGKILL test observes the durable effect, confirms the PostgreSQL attempt is still open, kills the first worker before the delayed response and waits for a second process to reclaim. Two HTTP requests create one business effect. [Demo receiver](../backend/app/delivery/demo_receiver.py) |
| Reusable HTTPX client, bounded concurrency and bounded prefetch | Implemented and verified | `run_worker` owns one pooled client and limits reads to free slots. `test_worker_bounds_prefetch_and_drains_on_shutdown` checks receiver concurrency and Redis pending count. [Runtime](../backend/app/delivery/runtime.py) |
| Separate sessions and short transactions | Implemented and verified | Each claim/finalize helper uses a fresh session from the factory with its own transaction. `test_slow_receiver_does_not_block_unrelated_delivery` and `test_relay_releases_database_lock_before_xadd` acquire PostgreSQL locks during blocked I/O. [Dispatch](../backend/app/delivery/dispatch.py) · [Relay](../backend/app/delivery/relay.py) |
| Slow receiver isolation | Implemented and verified | `test_slow_receiver_does_not_block_unrelated_delivery` sees a second destination complete while the first receiver remains blocked. Isolation depends on available worker slots. [Runtime](../backend/app/delivery/runtime.py) |
| Graceful shutdown and interrupted work | Implemented and verified | The drain test signals the worker loop cooperatively. The SIGKILL test uses actual abrupt process termination. `test_database_completion_error_leaves_pending_message` separately injects a PostgreSQL trigger exception and verifies recovery. [Runtime](../backend/app/delivery/runtime.py) |
| Malformed Redis messages | Implemented and verified | `test_poison_entries_are_discarded_without_touching_postgres` verifies a binary malformed entry is acknowledged and no HTTP request occurs. [Streams](../backend/app/delivery/streams.py) · [Dispatch](../backend/app/delivery/dispatch.py) |
| Exact demo allowlist, redirects and environment proxy restrictions | Implemented and verified | `test_destination_changes_and_unapproved_urls_never_send`, `test_http_failures_are_terminal_and_redirect_is_not_followed`, `test_approved_delivery_ignores_environment_proxy`, and the [URL validation tests](../backend/tests/test_delivery_unit.py). [Dispatch](../backend/app/delivery/dispatch.py) · [Runtime](../backend/app/delivery/runtime.py) |
| Endpoint deactivation and historical routing | Implemented and verified | The destination test deactivates an endpoint and separately edits its URL after enqueue. Both produce a terminal job with no HTTP attempt. [Dispatch](../backend/app/delivery/dispatch.py) |
| Performance demonstration | Implemented and verified | Three controlled runs with real worker subprocesses, PostgreSQL, Redis, and loopback HTTP. [Benchmark harness](../backend/tests/benchmark_delivery.py) |
| Documentation | Implemented and verified | At-least-once, acknowledgment, leases, duplicate notifications, deduplication, recovery, concurrency versus rate limiting and retention. [Delivery guide](delivery.md) · [PostgreSQL and Redis trade-offs](adr/002-transport.md) |
| Docker and hosted CI execution | Blocked by environment for local container execution. Hosted CI was outside this audit run. | Native macOS processes and services supplied the live evidence. |

## Local benchmark

One run per configuration on macOS arm64, Python 3.12.11, PostgreSQL 16.9, and Redis 7.4.9. Each configuration processed 60 pre-ingested events with one delivery each in a fresh PostgreSQL database and an isolated Redis stream. The receiver added 50 ms of asynchronous latency to every request and committed the same kind of SQLite effect. The clock ran from relay start to observation of all outcomes in PostgreSQL, excluding ingestion and worker startup. Failures count terminal dead letters. Duplicate HTTP requests count requests beyond the first per event. Duplicate effects count extra effect rows for the same event.

| Workers × concurrency | Events | Completed | Time (s) | Deliveries/s | Peak HTTP in flight | Duplicate HTTP | Effects | Duplicate effects | Failures |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 × 1 | 60 | 60 | 3.862 | 15.53 | 1 | 0 | 60 | 0 | 0 |
| 1 × 5 | 60 | 60 | 0.805 | 74.57 | 5 | 0 | 60 | 0 | 0 |
| 3 × 5 | 60 | 60 | 0.366 | 163.74 | 15 | 0 | 60 | 0 | 0 |

These are local measurements for one small workload. The multi-worker case also increases total concurrency. Zero duplicate sends in these healthy runs is compatible with at-least-once failure behavior.

From `backend/`, with `DATABASE_URL` and `REDIS_URL` pointing to disposable instances, run `python -m pytest` for regression and `python -m pytest -s tests/benchmark_delivery.py` for the benchmark. The test role must be able to create isolated PostgreSQL databases.
