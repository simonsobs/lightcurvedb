"""Source flux filtering in the LightView measurement units (mJy)."""

from datetime import datetime

from pydantic import AwareDatetime, BaseModel, Field, FiniteFloat, model_validator


class FluxFilter(BaseModel):
    flux_frequency: int | None = Field(
        default=None, gt=0, le=2_147_483_647, description="Frequency band in GHz."
    )
    min_flux_mjy: FiniteFloat | None = None
    max_flux_mjy: FiniteFloat | None = None
    flux_start: AwareDatetime | None = None
    flux_end: AwareDatetime | None = None

    @model_validator(mode="after")
    def validate_bounds(self) -> "FluxFilter":
        if self.flux_frequency is None and any(
            value is not None
            for value in (
                self.min_flux_mjy,
                self.max_flux_mjy,
                self.flux_start,
                self.flux_end,
            )
        ):
            raise ValueError("Specify a frequency band for flux filtering")
        if (self.flux_start is None) != (self.flux_end is None):
            raise ValueError("Specify both flux dates for a custom window")
        if self.flux_start is not None and self.flux_start >= self.flux_end:
            raise ValueError("The flux start must precede the end")
        if self.min_flux_mjy is not None and self.max_flux_mjy is not None:
            if self.min_flux_mjy > self.max_flux_mjy:
                raise ValueError("The minimum flux cannot exceed the maximum")
        return self


class FluxSummary(BaseModel):
    median_mjy: float
    window_end: datetime
    sample_count: int
