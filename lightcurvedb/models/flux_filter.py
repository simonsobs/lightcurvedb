"""Source flux filtering in the LightView measurement units (mJy)."""

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, Field, FiniteFloat, model_validator


class FluxStatistic(StrEnum):
    MEDIAN_30D = "median_30d"
    WEIGHTED_MEAN = "weighted_mean"
    LATEST = "latest"


class FluxFilter(BaseModel):
    flux_frequency: int | None = Field(
        default=None, gt=0, le=2_147_483_647, description="Frequency band in GHz."
    )
    flux_statistic: FluxStatistic = FluxStatistic.MEDIAN_30D
    min_flux_mjy: FiniteFloat | None = None
    max_flux_mjy: FiniteFloat | None = None

    @model_validator(mode="after")
    def validate_bounds(self) -> "FluxFilter":
        if self.flux_frequency is None and (
            self.min_flux_mjy is not None or self.max_flux_mjy is not None
        ):
            raise ValueError("Specify a frequency band for flux filtering")
        if self.min_flux_mjy is not None and self.max_flux_mjy is not None:
            if self.min_flux_mjy > self.max_flux_mjy:
                raise ValueError("The minimum flux cannot exceed the maximum")
        return self


class FluxSummary(BaseModel):
    median_mjy: float | None
    weighted_mean_mjy: float | None
    latest_flux_mjy: float
    window_end: datetime
    sample_count: int | None
    weighted_sample_count: int


FLUX_STATISTIC_COLUMNS = {
    FluxStatistic.MEDIAN_30D: "median_mjy",
    FluxStatistic.WEIGHTED_MEAN: "weighted_mean_mjy",
    FluxStatistic.LATEST: "latest_flux_mjy",
}
