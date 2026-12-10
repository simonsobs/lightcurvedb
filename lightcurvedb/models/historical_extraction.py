"""Historical forced photometry requests and their progress."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel

HistoricalExtractionStatus = Literal["queued", "running", "completed", "failed"]


class HistoricalExtractionRun(BaseModel):
    extraction_id: UUID
    source_id: UUID
    status: HistoricalExtractionStatus
    created_at: datetime
    updated_at: datetime
    last_error: str | None
