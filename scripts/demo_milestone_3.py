#!/usr/bin/env python3
"""Publish demo deliveries and verify persisted success and failure through the API."""

import argparse
import asyncio
import os
from uuid import uuid4

from demo_milestone_2 import API_PREFIX, activate_demo_key, require, verify
from httpx import AsyncClient


async def demo(base_url: str, admin_key: str, receiver: str) -> None:
    async with AsyncClient(base_url=base_url, timeout=5, trust_env=False) as http:
        admin = {"Authorization": f"Bearer {admin_key}"}
        producer = require(
            await http.post(
                f"{API_PREFIX}/producers",
                headers=admin,
                json={"name": f"Delivery demo {uuid4().hex[:8]}"},
            ),
            201,
        )
        key = require(
            await http.post(
                f"{API_PREFIX}/producers/{producer['id']}/credentials",
                headers=admin,
                json={},
            ),
            201,
        )["api_key"]
        auth = {"Authorization": f"Bearer {key}"}
        modes = {"webhook": ("DELIVERED", 204), "failure": ("DEAD_LETTER", 503)}
        targets = {}
        for mode in modes:
            endpoint = require(
                await http.post(
                    f"{API_PREFIX}/endpoints",
                    headers=auth,
                    json={"name": mode, "url": f"{receiver}/{mode}", "max_attempts": 1},
                ),
                201,
            )
            await activate_demo_key(http, endpoint["id"], auth)
            targets[endpoint["id"]] = mode
            require(
                await http.post(
                    f"{API_PREFIX}/endpoints/{endpoint['id']}/subscriptions",
                    headers=auth,
                    json={"event_type": "demo.published"},
                ),
                201,
            )
        accepted = require(
            await http.post(
                f"{API_PREFIX}/events",
                headers={**auth, "Idempotency-Key": "delivery-demo"},
                json={"event_type": "demo.published", "data": {"test": True}},
            ),
            202,
        )
        verify(accepted["delivery_count"] == 2, "Expected two delivery jobs")
        event_id = accepted["event_id"]
        print(f"Accepted event {event_id} with two delivery jobs.", flush=True)
        async with asyncio.timeout(30):
            for _ in range(120):
                jobs = require(
                    await http.get(f"{API_PREFIX}/events/{event_id}/deliveries", headers=auth), 200
                )["items"]
                if len(jobs) == 2 and all(
                    job["status"] in {"DELIVERED", "DEAD_LETTER"} for job in jobs
                ):
                    break
                await asyncio.sleep(0.25)
            else:
                raise RuntimeError("Delivery jobs did not reach a terminal state")
        for job in jobs:
            mode = targets[job["endpoint_id"]]
            expected, status = modes[mode]
            attempts = require(
                await http.get(f"{API_PREFIX}/deliveries/{job['id']}/attempts", headers=auth), 200
            )["items"]
            verify(job["status"] == expected and len(attempts) == 1, "Unexpected delivery outcome")
            verify(attempts[0]["http_status_code"] == status, "Unexpected receiver status")
            print(f"{job['id']} {mode} {expected} HTTP {status} with one durable attempt.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--receiver", default="http://127.0.0.1:9081")
    args = parser.parse_args()
    key = os.environ.get("ADMIN_API_KEY")
    if not key:
        parser.error("Set ADMIN_API_KEY in the environment")
    asyncio.run(demo(args.base_url, key, args.receiver))


if __name__ == "__main__":
    main()
