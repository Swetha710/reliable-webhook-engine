import re
from typing import Annotated

from pydantic import Field, model_validator

from app.config import Settings

# Numeric loopback suppresses DNS entirely. Exact literal URLs also prevent path,
# query, userinfo, port and scheme substitutions at dispatch.
DEMO_URL = re.compile(r"http://127\.0\.0\.1:([1-9][0-9]{3,4})(/[a-zA-Z0-9_-]+)+")


def valid_demo_url(url: str) -> bool:
    match = DEMO_URL.fullmatch(url)
    return match is not None and 1024 <= int(match[1]) <= 65535


class DeliverySettings(Settings):
    delivery_demo_mode: bool = False
    delivery_demo_urls: set[str] = Field(default_factory=set)
    delivery_stream: Annotated[str, Field(min_length=1, max_length=128)] = "webhooks:deliveries"
    delivery_group: Annotated[str, Field(min_length=1, max_length=128)] = "webhook-workers"
    delivery_identity_prefix: Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]{1,32}$")] = "webhook"
    delivery_read_ms: Annotated[int, Field(ge=10, le=5000)] = 500
    delivery_batch_size: Annotated[int, Field(ge=1, le=100)] = 16
    delivery_concurrency: Annotated[int, Field(ge=1, le=100)] = 8
    delivery_pending_idle_ms: Annotated[int, Field(ge=10, le=3_600_000)] = 35_000
    delivery_pending_interval: Annotated[float, Field(gt=0, le=300)] = 2
    delivery_recovery_batch_size: Annotated[int, Field(ge=1, le=100)] = 32
    delivery_recovery_interval: Annotated[float, Field(gt=0, le=300)] = 5
    delivery_notification_grace: Annotated[float, Field(gt=0, le=3600)] = 60
    delivery_poll_interval: Annotated[float, Field(gt=0, le=60)] = 0.5
    delivery_outbox_lease: Annotated[float, Field(gt=0, le=600)] = 15
    delivery_publication_retry: Annotated[float, Field(gt=0, le=300)] = 3
    delivery_processing_lease: Annotated[float, Field(gt=0, le=600)] = 30
    delivery_lease_margin: Annotated[float, Field(gt=0, le=60)] = 5
    delivery_http_deadline: Annotated[float, Field(gt=0, le=120)] = 10
    delivery_http_connect: Annotated[float, Field(gt=0, le=120)] = 2
    delivery_http_pool: Annotated[float, Field(gt=0, le=120)] = 1

    @model_validator(mode="after")
    def validate_delivery(self) -> "DeliverySettings":
        if self.delivery_demo_mode or self.delivery_demo_urls:
            if self.environment not in {"development", "test"} or not self.delivery_demo_mode:
                raise ValueError("Demo delivery requires explicit development or test mode")
            if not self.delivery_demo_urls or not all(map(valid_demo_url, self.delivery_demo_urls)):
                raise ValueError("Configure exact demo URLs on 127.0.0.1 using high ports")
        if self.delivery_http_deadline + self.delivery_lease_margin >= (
            self.delivery_processing_lease
        ):
            raise ValueError("HTTP deadline and completion margin must fit the processing lease")
        return self
