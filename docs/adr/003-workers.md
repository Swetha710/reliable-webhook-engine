# 003 At-least-once processing and asyncio workers

**Status** Bounded asyncio workers and controlled receiver dispatch implemented.

An HTTP receiver and a PostgreSQL delivery update have independent commit boundaries. Use at-least-once processing with finite retry budgets and explicit dead-letter outcomes. A leased job and token-guarded state transitions prevent stale workers from overwriting a new claim. Acknowledging after a durable outcome lets workers recover after a crash. The receiver can deduplicate with stable event identity even when an HTTP response was lost.

Use asyncio and pooled HTTP connections for I/O-heavy delivery. Compared with thread-per-request execution, this allows many independent waits with fewer OS threads. It requires explicit deadlines, cancellation handling and avoiding synchronous operations on the event loop. Bound prefetch and active work to cap memory and connection usage.
