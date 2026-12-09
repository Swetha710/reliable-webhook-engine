#!/usr/bin/env python3
"""Verify signed delivery and shared endpoint deferrals through the running API."""

import argparse
import asyncio
import os
from uuid import uuid4

from demo_milestone_2 import API_PREFIX, activate_demo_key, require, verify
from httpx import AsyncClient


async def demo(base_url: str, receiver: str, admin_key: str) -> None:
    async with AsyncClient(base_url=base_url, timeout=5, trust_env=False) as client:
        admin = {"Authorization": f"Bearer {admin_key}"}
        producer = require(
            await client.post(
                f"{API_PREFIX}/producers",
                headers=admin,
                json={"name": f"Signed demo {uuid4().hex}"},
            ),
            201,
        )
        credential = require(
            await client.post(
                f"{API_PREFIX}/producers/{producer['id']}/credentials",
                headers=admin,
                json={},
            ),
            201,
        )
        auth = {"Authorization": f"Bearer {credential['api_key']}"}
        endpoint = require(
            await client.post(
                f"{API_PREFIX}/endpoints",
                headers=auth,
                json={
                    "name": "Limited receiver",
                    "url": f"{receiver}/webhook",
                    "rate_limit_per_second": 0.25,
                    "burst_capacity": 1,
                },
            ),
            201,
        )
        await activate_demo_key(client, endpoint["id"], auth)
        require(
            await client.post(
                f"{API_PREFIX}/endpoints/{endpoint['id']}/subscriptions",
                headers=auth,
                json={"event_type": "demo.signed"},
            ),
            201,
        )
        jobs = []
        for key in ("first", "second"):
            event = require(
                await client.post(
                    f"{API_PREFIX}/events",
                    headers={**auth, "Idempotency-Key": key},
                    json={"event_type": "demo.signed", "data": {"demo": True}},
                ),
                202,
            )
            items = require(
                await client.get(
                    f"{API_PREFIX}/events/{event['event_id']}/deliveries",
                    headers=auth,
                ),
                200,
            )["items"]
            (job,) = items
            jobs.append(f"{API_PREFIX}/deliveries/{job['id']}")
        announced = False
        async with asyncio.timeout(35):
            for _ in range(350):
                current = [require(await client.get(path, headers=auth), 200) for path in jobs]
                for job in current:
                    if job["deferral_reason"] and not announced:
                        verify(job["attempt_count"] == 0, "Rate denial consumed an HTTP attempt")
                        print(f"DEFERRED job={job['id']} attempts=0", flush=True)
                        announced = True
                if all(job["status"] == "DELIVERED" for job in current):
                    break
                await asyncio.sleep(0.1)
            else:
                raise RuntimeError("Signed jobs did not complete")
        verify(announced, "Expected a rate-limit deferral")
        for path in jobs:
            attempts = require(await client.get(f"{path}/attempts", headers=auth), 200)["items"]
            verify(
                len(attempts) == 1 and attempts[0]["http_status_code"] == 204,
                "Expected exactly one authenticated HTTP attempt",
            )
        print("Both signed deliveries completed with one HTTP attempt each.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--receiver", default="http://127.0.0.1:9081")
    args = parser.parse_args()
    key = os.environ.get("ADMIN_API_KEY")
    if not key:
        parser.error("Set ADMIN_API_KEY")
    asyncio.run(demo(args.base_url, args.receiver, key))


if __name__ == "__main__":
    main()
