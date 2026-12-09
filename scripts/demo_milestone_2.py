#!/usr/bin/env python3
"""Exercise Milestone 2 against a running API using disposable producer resources."""

import argparse
import asyncio
import os
from typing import Any
from uuid import uuid4

from httpx import AsyncClient, Response

API_PREFIX = "/api/v1"


def require(response: Response, status: int) -> dict[str, Any]:
    if response.status_code != status:
        raise RuntimeError(f"{response.request.url.path} returned HTTP {response.status_code}")
    return response.json()


def verify(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


async def activate_demo_key(http: AsyncClient, endpoint_id: str, auth: dict) -> None:
    keys = f"{API_PREFIX}/endpoints/{endpoint_id}/signing-keys"
    issued = require(await http.post(keys, headers=auth), 201)
    require(await http.post(f"{keys}/{issued['id']}/activate", headers=auth), 200)


async def demo(base_url: str, admin_key: str, expect_redis_down: bool) -> None:
    async with AsyncClient(base_url=base_url, timeout=15) as client:
        require(await client.get("/ready/ingestion"), 200)
        if expect_redis_down:
            availability = require(await client.get("/ready"), 503)
            verify(availability["postgres"] and not availability["redis"], "Expected Redis outage")

        admin = {"Authorization": f"Bearer {admin_key}"}
        producer = require(
            await client.post(
                f"{API_PREFIX}/producers",
                json={"name": f"PayFlow demo {uuid4().hex[:8]}"},
                headers=admin,
            ),
            201,
        )
        credential = require(
            await client.post(
                f"{API_PREFIX}/producers/{producer['id']}/credentials", json={}, headers=admin
            ),
            201,
        )
        headers = {"Authorization": f"Bearer {credential['api_key']}"}
        destinations = [
            ("ShopKart", "shopkart.example", ["payment.succeeded", "payment.failed"]),
            ("Accounting", "accounting.example", ["payment.succeeded"]),
            ("Analytics", "analytics.example", ["order.created"]),
        ]
        endpoints = []
        for name, host, event_types in destinations:
            endpoint = require(
                await client.post(
                    f"{API_PREFIX}/endpoints",
                    headers=headers,
                    json={"name": name, "url": f"https://{host}/webhook"},
                ),
                201,
            )
            endpoints.append(endpoint["id"])
            for event_type in event_types:
                require(
                    await client.post(
                        f"{API_PREFIX}/endpoints/{endpoint['id']}/subscriptions",
                        headers=headers,
                        json={"event_type": event_type},
                    ),
                    201,
                )

        async def publish(key: str, amount: int = 2000) -> Response:
            return await client.post(
                f"{API_PREFIX}/events",
                headers={**headers, "Idempotency-Key": key},
                json={
                    "event_type": "payment.succeeded",
                    "data": {"payment_id": "PAY001", "amount": amount, "currency": "INR"},
                },
            )

        async def verify_deliveries(accepted: dict[str, Any]) -> None:
            path = f"{API_PREFIX}/events/{accepted['event_id']}"
            event = require(await client.get(path, headers=headers), 200)
            verify(event["event_type"] == "payment.succeeded", "Unexpected event type")
            jobs = require(await client.get(f"{path}/deliveries", headers=headers), 200)["items"]
            verify(len(jobs) == accepted["delivery_count"] == 2, "Expected two deliveries")
            verify({job["endpoint_id"] for job in jobs} == set(endpoints[:2]), "Incorrect fan-out")
            verify(
                all(job["status"] == "PENDING" and job["attempt_count"] == 0 for job in jobs),
                "Jobs must remain pending with no attempts",
            )

        accepted = require(await publish("payment-PAY001"), 202)
        await verify_deliveries(accepted)
        same = require(await publish("payment-PAY001"), 202)
        verify(same == accepted, "An identical request changed acceptance")
        conflict = require(await publish("payment-PAY001", amount=9999), 409)
        verify(conflict["error"]["code"] == "idempotency_conflict", "Unexpected conflict")

        responses = await asyncio.gather(*(publish("parallel-PAY001") for _ in range(20)))
        concurrent = [require(response, 202) for response in responses]
        verify(all(result == concurrent[0] for result in concurrent), "Concurrent divergence")
        await verify_deliveries(concurrent[0])
        persisted = require(await client.get(f"{API_PREFIX}/events", headers=headers), 200)
        verify(
            len(persisted["items"]) == 2
            and {item["id"] for item in persisted["items"]}
            == {accepted["event_id"], concurrent[0]["event_id"]},
            "Expected exactly two persisted logical events",
        )
        all_jobs = require(await client.get(f"{API_PREFIX}/deliveries", headers=headers), 200)
        verify(len(all_jobs["items"]) == 4, "Expected four persisted delivery jobs")

        print(f"Accepted {accepted['event_id']} with two pending jobs. The duplicate matched.")
        print("Conflicting payload returned HTTP 409.")
        print(f"20 concurrent requests resolved to {concurrent[0]['event_id']}.")
        print(f"Producer {producer['id']} has two events and four pending jobs.")
        if expect_redis_down:
            print("Redis was unavailable and PostgreSQL-backed ingestion stayed ready.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--expect-redis-down", action="store_true")
    args = parser.parse_args()
    key = os.environ.get("ADMIN_API_KEY")
    if not key:
        parser.error("Set ADMIN_API_KEY in the environment")
    asyncio.run(demo(args.base_url, key, args.expect_redis_down))


if __name__ == "__main__":
    main()
