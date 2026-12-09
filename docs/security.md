# Webhook security

## Signing and verification

```mermaid
sequenceDiagram
  participant W as Worker
  participant V as Signing vault
  participant R as Demo receiver
  W->>V: Read active endpoint key at authorization
  V-->>W: Decrypt with configured Fernet key
  W->>W: Serialize once and sign exact bytes
  W->>R: POST original bytes and signature headers
  R->>R: Resolve key and compare HMAC in constant time
  R->>R: Verify timestamp and authenticated identities
  R->>R: Commit deduplication key and business effect
```

The signature is `v1=` followed by lowercase hexadecimal HMAC-SHA256. Its input starts with the ASCII lines below, each terminated by one LF, followed immediately by the raw request body. The order is fixed.

```text
v1
X-Webhook-Timestamp (integer Unix seconds)
X-Webhook-Event-Id
X-Webhook-Delivery-Id
X-Webhook-Attempt-Id
X-Webhook-Key-Id
X-Webhook-Producer-Id
X-Webhook-Endpoint-Id
```

UUIDs are canonical lowercase. For a test vector, use secret bytes 00 through 1f, timestamp `1800000000`, UUID integers 1 through 6 in the order listed, and body `{"id":"00000000-0000-0000-0000-000000000001","data":{"a":1}}`. The expected signature is `v1=d8798d49c1e40e3950fb6d0d6f0838d19d80e0616cb2b93f624447f1b235939b`. [Signer and verifier](../backend/app/signing.py)

The receiver verifies required headers, freshness, the key's producer and endpoint bindings, the MAC, and the body event ID. It rejects timestamps more than 300 seconds in either direction by default. The raw request read is bounded to 256 KiB. A duplicate capture inside the window can authenticate. A durable key scoped by producer and event inside the receiver's database suppresses the second effect. Pre-signing ledger entries retain their original deduplication coverage. Legitimate retries and explicit manual replay reuse logical IDs with a new attempt ID and a newly computed signature. [Demo receiver](../backend/app/delivery/demo_receiver.py)

## Provision, activate and revoke

```mermaid
stateDiagram-v2
  [*] --> Staged: provision and return secret once
  Staged --> Current: authorized activation
  Current --> Previous: activate successor and set overlap
  Previous --> Rejected: overlap expires
  Staged --> Rejected: revoke
  Current --> Rejected: revoke
  Previous --> Rejected: revoke
```

Use producer authentication with `POST /api/v1/endpoints/{id}/signing-keys` to stage a key. The plaintext response has `Cache-Control: no-store`. Configure the receiver with that key and endpoint/producer bindings before calling `POST /api/v1/endpoints/{id}/signing-keys/{key_id}/activate?overlap_seconds=300`. Then retire the old key at its cutoff or use `DELETE /api/v1/endpoints/{id}/signing-keys/{key_id}` to revoke immediately. Credential IDs and timestamps are saved with each lifecycle action. Endpoint row locks and a partial unique index serialize activation and dispatch authorization. An already authorized send can still use an old key. Receivers must coordinate activation, overlap and revocation independently. The isolated demo loads active and overlapping keys from the engine database for convenience.

Secrets contain 32 random bytes independent of producer credentials. Fernet encrypts and authenticates them with endpoint/key context under `SIGNING_MASTER_KEY`. Keep the stable master in deployment secret storage and back it up separately from PostgreSQL. Losing it prevents decryption. Compromise exposes all secrets encrypted with it. Master-key re-encryption and external key-distribution automation are outside this milestone. Existing endpoints receive no default signing key and fail closed before an attempt starts. [Key APIs](../backend/app/api/endpoints.py) · [Key resolution](../backend/app/signing_keys.py) · [Fernet](https://cryptography.io/en/46.0.7/fernet/)

## Outbound destination policy

```mermaid
flowchart LR
  A[Active endpoint and exact historical URL] --> B[Explicit demo mode and allowlist]
  B --> C[Canonical numeric IPv4 loopback and approved port/path]
  C --> D[HTTPX transport rechecks before socket or pool use]
  B -.-> E[External destinations rejected before DNS]
  D --> F[No redirects or environment proxies]
```

A malicious producer can supply a destination. Dispatch and the transport both require an exact operator-approved `http://127.0.0.1:<high-port>/<path>` in development or test. IPv6 aliases, noncanonical IPv4, external DNS names, embedded credentials, proxies, and automatic redirects cannot select an outbound destination. Rechecking before each request covers pool reuse. HTTPX certificate verification remains enabled, but the demo uses plaintext loopback HTTP. **External DNS resolution and HTTPS dispatch remain disabled.** A future external mode requires verifying all resolved addresses and pinning the chosen address while preserving Host, TLS SNI and certificate verification, or equivalent independently enforced egress controls. The hostile-resolver test verifies rejection before DNS, not safe external connection pinning. [Outbound transport](../backend/app/delivery/outbound.py)

```mermaid
flowchart LR
  C[Captured signed request] --> W{Timestamp within window?}
  W -->|No| R[Reject]
  W -->|Yes| M{HMAC and key binding valid?}
  M -->|No| R
  M -->|Yes| L[Atomic producer/event ledger]
  L -->|First receipt| E[Commit business effect]
  L -->|Duplicate| A[Success without another effect]
```
