"""
Source information
"""

from datetime import datetime
from typing import Any, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from uuid_extensions import uuid7

from lightcurvedb.models.flux_filter import FluxSummary


class CrossMatch(BaseModel):
    """
    A cross match between this source and another one.
    """

    model_config = ConfigDict(extra="allow")
    name: str


class SourceMetadata(BaseModel):
    """
    Additional metadata about sources stored as a JSONB
    column.
    """

    model_config = ConfigDict(extra="allow")
    cross_matches: list[CrossMatch] = Field(default_factory=list)
    flags: list[str] = Field(default_factory=list)
    simulation_scenario: str | None = None
    reference_name: str | None = None
    simulation_seed: int | None = None


class SourceProperties(BaseModel):
    """
    Additional properties about sources stored as a JSONB
    column.
    """

    # Keyed as f"{module}_{frequency}", e.g. "i1_90".
    model_config = ConfigDict(extra="allow")
    median_flux: dict[str, float] = Field(default_factory=dict)
    flux_summaries: dict[str, FluxSummary] = Field(default_factory=dict)


ReviewStatus = Literal["unmatched", "merged", "external_match", "novel", "noise"]


REVIEW_FIELDS = frozenset(
    {
        "first_seen",
        "last_seen",
        "status",
        "version",
        "reviewed_by",
        "reviewed_at",
        "review_metadata",
    }
)


def signed_ra(ra: float) -> float:
    """Convert signed or unsigned ICRS right ascension to [-180, 180) degrees."""
    if not -180 <= ra <= 360:
        raise ValueError("Right ascension must be in [-180, 180] or [0, 360] degrees")
    return ra - 360 if ra >= 180 else ra


class Source(BaseModel):
    """
    A catalog source, including its candidate review when present.

    `source_id` is the UUID shared by SOCat and LightcurveDB.
    For fixed sources, `ra` and `dec` give the ICRS position
    in degrees. Right ascension is normalized to [-180, 180) and declination
    lies in [-90, 90]. `flux_mjy` is the optional catalog flux density in mJy.
    `monitored` marks a target for monitoring and `pointing` marks a
    pointing calibrator. Both flags default to false. Each flux measurement
    stores its observed position independently of the source.
    """

    model_config = ConfigDict(extra="forbid")
    source_id: UUID = Field(default_factory=uuid7)
    name: str | None = "No Name"
    ra: float | None
    dec: float | None = Field(ge=-90, le=90)
    flux_mjy: float | None = None
    monitored: bool = False
    pointing: bool = False
    variable: bool = False
    extra: SourceMetadata | None = None
    properties: SourceProperties | None = None
    first_seen: datetime | None = None
    last_seen: datetime | None = None
    status: ReviewStatus | None = None
    version: int | None = Field(default=None, ge=1)
    reviewed_by: str | None = None
    reviewed_at: datetime | None = None
    review_metadata: dict[str, Any] | None = None

    @field_validator("ra")
    @classmethod
    def normalize_ra(cls, value: float | None) -> float | None:
        return signed_ra(value) if value is not None else None

    @model_validator(mode="after")
    def complete_review(self) -> Self:
        """Require enough information to read back an attached review."""
        if any(getattr(self, field) is not None for field in REVIEW_FIELDS):
            if None in (self.first_seen, self.last_seen, self.status, self.version):
                raise ValueError(
                    "A review requires first_seen, last_seen, status and version"
                )
        return self
