from datetime import UTC, datetime
from typing import Annotated, Any, Generic, Literal, TypeVar
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

from app.models import DeliveryStatus
from app.validation import canonical_json

Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]
Description = Annotated[str, StringConstraints(max_length=1000)]
URL = Annotated[str, StringConstraints(min_length=1, max_length=2048)]
EVENT_TYPE_PATTERN = r"^[a-zA-Z][a-zA-Z0-9_-]*(\.[a-zA-Z0-9_-]+)*$"
IDEMPOTENCY_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"
EventType = Annotated[str, StringConstraints(max_length=128, pattern=EVENT_TYPE_PATTERN)]
Rate = Annotated[float, Field(ge=0.001, le=10000, allow_inf_nan=False, strict=True)]
Burst = Annotated[int, Field(ge=1, le=10000, strict=True)]
RequestTimeout = Annotated[float, Field(gt=0, le=120, allow_inf_nan=False, strict=True)]
Attempts = Annotated[int, Field(ge=1, le=20, strict=True)]
RetryDelay = Annotated[int, Field(ge=1, le=86400, strict=True)]


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    @field_validator("*")
    @classmethod
    def reject_invalid_text(cls, value: Any) -> Any:
        if isinstance(value, str):
            if "\x00" in value:
                raise ValueError("NUL is not allowed")
            try:
                value.encode("utf-8")
            except UnicodeError as exc:
                raise ValueError("Use valid UTF-8 text") from exc
        return value


class Output(BaseModel):
    model_config = ConfigDict(from_attributes=True)


Item = TypeVar("Item")


class Page(BaseModel, Generic[Item]):
    items: list[Item]
    limit: int
    offset: int


class ErrorDetail(BaseModel):
    code: str
    message: str


class ErrorResponse(BaseModel):
    error: ErrorDetail


class ProducerCreate(Input):
    name: Name
    description: Description | None = None


class ProducerPatch(Input):
    name: Name | None = None
    description: Description | None = None
    is_active: bool | None = None

    @model_validator(mode="after")
    def validate_patch(self) -> "ProducerPatch":
        validate_patch(self)
        return self


class ProducerView(Output):
    id: UUID
    name: str
    description: str | None
    is_active: bool
    created_at: datetime
    updated_at: datetime


class CredentialCreate(Input):
    expires_at: AwareDatetime | None = None

    @field_validator("expires_at")
    @classmethod
    def future_expiry(cls, value: datetime | None) -> datetime | None:
        if value is not None and value <= datetime.now(UTC):
            raise ValueError("Credential expiration must be in the future")
        return value


class CredentialView(Output):
    id: UUID
    producer_id: UUID
    key_identifier: str
    is_active: bool
    created_at: datetime
    expires_at: datetime | None
    revoked_at: datetime | None


class IssuedCredential(CredentialView):
    api_key: str


class EndpointCreate(Input):
    name: Name
    url: URL
    description: Description | None = None
    is_active: bool = True
    rate_limit_per_second: Rate = 10
    burst_capacity: Burst = 10
    request_timeout_seconds: RequestTimeout = 10
    max_attempts: Attempts = 5
    initial_retry_delay_seconds: RetryDelay = 2
    max_retry_delay_seconds: RetryDelay = 300

    @model_validator(mode="after")
    def validate_retry_delays(self) -> "EndpointCreate":
        if self.initial_retry_delay_seconds > self.max_retry_delay_seconds:
            raise ValueError("Initial retry delay must be at most the maximum retry delay")
        return self


class EndpointPatch(Input):
    name: Name | None = None
    url: URL | None = None
    description: Description | None = None
    is_active: bool | None = None
    rate_limit_per_second: Rate | None = None
    burst_capacity: Burst | None = None
    request_timeout_seconds: RequestTimeout | None = None
    max_attempts: Attempts | None = None
    initial_retry_delay_seconds: RetryDelay | None = None
    max_retry_delay_seconds: RetryDelay | None = None

    @model_validator(mode="after")
    def validate_fields(self) -> "EndpointPatch":
        validate_patch(self)
        return self


def validate_patch(patch: Input) -> None:
    changes = patch.model_dump(exclude_unset=True)
    if not changes or any(value is None for key, value in changes.items() if key != "description"):
        raise ValueError("Provide at least one change and use null only for description")


class EndpointView(Output):
    id: UUID
    producer_id: UUID
    name: str
    url: str
    description: str | None
    is_active: bool
    rate_limit_per_second: float
    burst_capacity: int
    request_timeout_seconds: float
    max_attempts: int
    initial_retry_delay_seconds: int
    max_retry_delay_seconds: int
    created_at: datetime
    updated_at: datetime


class SubscriptionCreate(Input):
    event_type: EventType
    is_active: bool = True


class SubscriptionView(Output):
    id: UUID
    endpoint_id: UUID
    event_type: str
    is_active: bool
    created_at: datetime


class EventCreate(Input):
    event_type: EventType
    data: dict[str, Any]

    @field_validator("data")
    @classmethod
    def validate_payload(cls, value: dict[str, Any]) -> dict[str, Any]:
        canonical_json(value)
        return value


class Acceptance(BaseModel):
    event_id: UUID
    event_type: str
    status: Literal["ACCEPTED"] = "ACCEPTED"
    delivery_count: int
    created_at: datetime


class EventView(Output):
    id: UUID
    producer_id: UUID
    event_type: str
    data: dict[str, Any] = Field(validation_alias="payload")
    created_at: datetime


class DeliveryView(Output):
    deferral_reason: str | None
    rate_limit_deferrals: int
    retry_budget: int
    replay_generation: int
    generation_attempt_count: int
    dead_letter_at: datetime | None
    last_http_status: int | None
    last_attempt_id: UUID | None
    replay_eligible: bool
    id: UUID
    producer_id: UUID
    event_id: UUID
    endpoint_id: UUID
    status: DeliveryStatus
    attempt_count: int
    next_attempt_at: datetime | None
    delivered_at: datetime | None
    last_error: str | None
    created_at: datetime
    updated_at: datetime


class AttemptView(Output):
    replay_generation: int
    retry_at: datetime | None
    failure_classification: str | None
    id: UUID
    delivery_id: UUID
    attempt_number: int
    started_at: datetime
    completed_at: datetime | None
    http_status_code: int | None
    duration_ms: int | None
    outcome: str | None
    error_code: str | None
    sanitized_error_message: str | None
    retry_decision: str | None


class ReplayView(Output):
    id: UUID
    delivery_id: UUID
    replay_generation: int
    requested_by: UUID
    created_at: datetime
    previous_failure_reason: str
    previous_attempt_count: int
    retry_budget: int
    publication_id: UUID


class SigningKeyView(Output):
    id: UUID
    endpoint_id: UUID
    version: int
    is_current: bool
    created_at: datetime
    created_by: UUID
    activated_at: datetime | None
    activated_by: UUID | None
    accept_until: datetime | None
    revoked_at: datetime | None
    revoked_by: UUID | None


class IssuedSigningKey(SigningKeyView):
    secret: str
