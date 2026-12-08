from dataclasses import dataclass
from typing import Protocol, Self
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import ResponseError

FIELDS = {
    b"schema_version",
    b"delivery_id",
    b"outbox_id",
    b"publication_generation",
    b"correlation_id",
}


@dataclass(frozen=True, slots=True)
class Reference:
    delivery_id: UUID
    outbox_id: UUID
    generation: int

    def fields(self) -> dict[bytes, bytes]:
        delivery_id = str(self.delivery_id).encode("ascii")
        return {
            b"schema_version": b"1",
            b"delivery_id": delivery_id,
            b"outbox_id": str(self.outbox_id).encode("ascii"),
            b"publication_generation": str(self.generation).encode("ascii"),
            b"correlation_id": delivery_id,
        }

    @classmethod
    def parse(cls, fields: dict[bytes, bytes]) -> Self:
        if fields.keys() != FIELDS or fields[b"schema_version"] != b"1":
            raise ValueError("Unsupported stream message")
        delivery = fields[b"delivery_id"]
        outbox = fields[b"outbox_id"]
        generation = fields[b"publication_generation"]
        if (
            not generation.isdigit()
            or len(generation) > 10
            or len(delivery) != 36
            or len(outbox) != 36
            or fields[b"correlation_id"] != delivery
        ):
            raise ValueError("Invalid stream reference")
        number = int(generation)
        if number > 2_147_483_647:
            raise ValueError("Invalid publication generation")
        return cls(UUID(delivery.decode("ascii")), UUID(outbox.decode("ascii")), number)


@dataclass(frozen=True, slots=True)
class Message:
    entry_id: str
    fields: dict[bytes, bytes]


class Queue(Protocol):
    async def initialize(self) -> None: ...
    async def publish(self, reference: Reference) -> str: ...
    async def read(self, consumer: str, count: int, block_ms: int) -> list[Message]: ...
    async def pending_count(self) -> int: ...
    async def reclaim(
        self, consumer: str, idle_ms: int, start: str, count: int
    ) -> tuple[str, list[Message]]: ...
    async def acknowledge(self, entry_id: str) -> None: ...
    async def available(self, entry_id: str, reference: Reference) -> bool: ...
    async def ping(self) -> None: ...
    async def close(self) -> None: ...


def stream_id(value: bytes) -> tuple[int, ...]:
    return tuple(map(int, value.split(b"-")))


class RedisStreams:
    def __init__(self, client: Redis, stream: str, group: str) -> None:
        self.client = client
        self.stream = stream
        self.group = group

    async def initialize(self) -> None:
        try:
            await self.client.xgroup_create(self.stream, self.group, id="0-0", mkstream=True)
        except ResponseError as exc:
            if not str(exc).startswith("BUSYGROUP "):
                raise

    async def publish(self, reference: Reference) -> str:
        return (await self.client.xadd(self.stream, reference.fields())).decode("ascii")

    async def read(self, consumer: str, count: int, block_ms: int) -> list[Message]:
        result = await self.client.xreadgroup(
            self.group, consumer, {self.stream: ">"}, count=count, block=block_ms
        )
        return [
            Message(entry_id.decode("ascii"), fields)
            for _, messages in result
            for entry_id, fields in messages
        ]

    async def pending_count(self) -> int:
        return (await self.client.xpending(self.stream, self.group))["pending"]

    async def reclaim(
        self, consumer: str, idle_ms: int, start: str, count: int
    ) -> tuple[str, list[Message]]:
        cursor, entries, _deleted = await self.client.xautoclaim(
            self.stream, self.group, consumer, idle_ms, start_id=start, count=count
        )
        return cursor.decode("ascii"), [
            Message(entry_id.decode("ascii"), fields) for entry_id, fields in entries
        ]

    async def acknowledge(self, entry_id: str) -> None:
        await self.client.xack(self.stream, self.group, entry_id)

    async def available(self, entry_id: str, reference: Reference) -> bool:
        # Inspect entry, group position and PEL atomically with respect to Redis commands.
        async with self.client.pipeline(transaction=True) as pipeline:
            pipeline.xrange(self.stream, entry_id, entry_id, count=1)
            pipeline.xinfo_groups(self.stream)
            pipeline.xpending_range(self.stream, self.group, entry_id, entry_id, count=1)
            entries, groups, pending = await pipeline.execute()
        if not entries or entries[0][1] != reference.fields():
            return False
        group = next(item for item in groups if item["name"] == self.group.encode())
        return bool(pending) or stream_id(entry_id.encode()) > stream_id(group["last-delivered-id"])

    async def ping(self) -> None:
        await self.client.ping()

    async def close(self) -> None:
        await self.client.aclose()
