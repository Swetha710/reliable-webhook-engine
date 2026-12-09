#!/usr/bin/env python3
"""Exercise retry and replay through the running producer API."""

import argparse
import asyncio
import os
from datetime import datetime, timedelta
from uuid import uuid4

from demo_milestone_2 import API_PREFIX, activate_demo_key, require, verify
from httpx import AsyncClient


async def demo(base_url: str, receiver: str, admin_key: str, outage: bool) -> None:
    async with AsyncClient(base_url=base_url, timeout=5, trust_env=False) as http:
        admin = {"Authorization": f"Bearer {admin_key}"}
        producer = require(
            await http.post(
                f"{API_PREFIX}/producers", headers=admin, json={"name": f"Retry {uuid4().hex}"}
            ),
            201,
        )
        issued = require(
            await http.post(
                f"{API_PREFIX}/producers/{producer['id']}/credentials", headers=admin, json={}
            ),
            201,
        )
        auth = {"Authorization": f"Bearer {issued['api_key']}"}
        modes = {
            "transient": ("DELIVERED", [503, 503, 200]),
            "permanent": ("DEAD_LETTER", [400]),
            "limited": ("DELIVERED", [429, 200]),
            "exhaust": ("DEAD_LETTER", [503, 503, 503]),
            "repair": ("DEAD_LETTER", [400]),
        }
        if outage:
            modes = {"outage": ("DELIVERED", [429, 200])}

        async def wait_for(path: str, states: set[str]) -> dict:
            async with asyncio.timeout(45):
                for _ in range(450):
                    job = require(await http.get(path, headers=auth), 200)
                    if job["status"] in states:
                        return job
                    await asyncio.sleep(0.1)
            raise RuntimeError("Delivery did not reach expected state")

        for mode, (status, expected_codes) in modes.items():
            event_type = f"demo.{mode}"
            endpoint = require(
                await http.post(
                    f"{API_PREFIX}/endpoints",
                    headers=auth,
                    json={
                        "name": mode,
                        "url": f"{receiver}/sequence/{mode}",
                        "max_attempts": 3,
                        "initial_retry_delay_seconds": 1,
                        "max_retry_delay_seconds": 1,
                    },
                ),
                201,
            )
            await activate_demo_key(http, endpoint["id"], auth)
            require(
                await http.post(
                    f"{API_PREFIX}/endpoints/{endpoint['id']}/subscriptions",
                    headers=auth,
                    json={"event_type": event_type},
                ),
                201,
            )
            event = require(
                await http.post(
                    f"{API_PREFIX}/events",
                    headers={**auth, "Idempotency-Key": mode},
                    json={"event_type": event_type, "data": {"demo": True}},
                ),
                202,
            )
            verify(event["delivery_count"] == 1, "Expected one delivery")
            items = require(
                await http.get(f"{API_PREFIX}/events/{event['event_id']}/deliveries", headers=auth),
                200,
            )["items"]
            (job,) = items
            path = f"{API_PREFIX}/deliveries/{job['id']}"
            if outage:
                await wait_for(path, {"RETRY_SCHEDULED"})
                print(f"RETRY_SCHEDULED job={job['id']}", flush=True)
            final = await wait_for(path, {"DELIVERED", "DEAD_LETTER"})
            history = require(await http.get(f"{path}/attempts", headers=auth), 200)["items"]
            codes = [entry["http_status_code"] for entry in history]
            verify(final["status"] == status and codes == expected_codes, f"Unexpected {mode}")
            verify(
                sum(a["retry_decision"] == "RETRY_SCHEDULED" for a in history) == len(codes) - 1,
                "Missing durable retry decisions",
            )
            if mode in {"limited", "outage"}:
                earliest = datetime.fromisoformat(history[0]["completed_at"]) + timedelta(
                    seconds=5 if outage else 1
                )
                verify(datetime.fromisoformat(history[1]["started_at"]) >= earliest, "Early retry")
            print(f"{mode} {final['status']} HTTP attempts {codes}")
            if mode == "repair":
                audit = require(
                    await http.post(
                        f"{path}/replay",
                        headers={**auth, "Idempotency-Key": "repair-once"},
                    ),
                    202,
                )
                after = await wait_for(path, {"DELIVERED"})
                replay_history = require(await http.get(f"{path}/attempts", headers=auth), 200)[
                    "items"
                ]
                verify(
                    after["event_id"] == event["event_id"]
                    and after["id"] == job["id"]
                    and audit["replay_generation"] == 1
                    and [a["http_status_code"] for a in replay_history] == [400, 200],
                    "Replay did not preserve delivery identity and history",
                )
                print("replay DELIVERED with original IDs and attempts 400, 200")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--receiver", default="http://127.0.0.1:9081")
    parser.add_argument("--outage", action="store_true")
    args = parser.parse_args()
    key = os.environ.get("ADMIN_API_KEY")
    if not key:
        parser.error("Set ADMIN_API_KEY")
    asyncio.run(demo(args.base_url, args.receiver, key, args.outage))


if __name__ == "__main__":
    main()
