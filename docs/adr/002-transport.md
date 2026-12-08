# 002 Redis Streams transport

**Status** Redis Streams adapter and database-driven notification recovery implemented.

Use Redis Streams consumer groups for distributed work assignment, pending-entry inspection and abandoned-message reclaim. Publish identifiers and keep delivery decisions in the database. Database reconciliation repairs missing notifications after data loss or stream trimming.

A PostgreSQL-only queue with indexed due rows and skip-locked claims would reduce operational dependencies and make enqueue atomic. Polling and queue churn would share resources with ingestion and history queries. Redis is already needed for shared rate limits. A transport interface keeps the database-only option available.
