from pydantic import BaseModel, Field


class RequestPayload(BaseModel):
    user_id: str = Field(..., min_length=1, description="Unique user identifier")
    payload: dict = Field(default_factory=dict, description="Arbitrary request data")


class RequestResponse(BaseModel):
    status: str
    message: str
    user_id: str
    payload: dict


class RateLimitError(BaseModel):
    status: str = "error"
    message: str
    retry_after: float


class UserStatsResponse(BaseModel):
    total_requests: int
    rejected_requests: int
    accepted_requests: int
    current_window_count: int
    remaining: int
    last_request_time: float | None


class StatsResponse(BaseModel):
    rate_limit_config: dict
    users: dict[str, UserStatsResponse]
