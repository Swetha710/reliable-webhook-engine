from typing import Annotated

from pydantic import Field, model_validator

from app.config import Settings


class DeliverySettings(Settings):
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

    delivery_rate_namespace: Annotated[str, Field(pattern=r"^[a-zA-Z0-9:_-]{1,80}$")] = (
        "webhooks:rate"
    )
    delivery_producer_rate: Annotated[float, Field(ge=0.001, le=10000)] | None = None
    delivery_producer_burst: Annotated[int, Field(ge=1, le=10000)] | None = None
    delivery_global_rate: Annotated[float, Field(ge=0.001, le=10000)] | None = None
    delivery_global_burst: Annotated[int, Field(ge=1, le=10000)] | None = None

    @model_validator(mode="after")
    def validate_delivery(self) -> "DeliverySettings":
        if self.delivery_http_deadline + self.delivery_lease_margin >= (
            self.delivery_processing_lease
        ):
            raise ValueError("HTTP deadline and completion margin must fit the processing lease")
        if any(
            (rate is None) != (burst is None)
            for rate, burst in (
                (self.delivery_producer_rate, self.delivery_producer_burst),
                (self.delivery_global_rate, self.delivery_global_burst),
            )
        ):
            raise ValueError("Optional rate and burst must be configured together")
        return self
