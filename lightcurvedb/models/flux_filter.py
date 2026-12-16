"""Source flux filtering in the LightView measurement units (mJy)."""

from datetime import datetime

from pydantic import AwareDatetime, BaseModel, Field, FiniteFloat, model_validator


class FluxFilter(BaseModel):
    flux_series: str | None = Field(default=None, pattern=r"^.+_[1-9][0-9]{0,9}$")
    min_flux_mjy: FiniteFloat | None = None
    max_flux_mjy: FiniteFloat | None = None
    flux_start: AwareDatetime | None = None
    flux_end: AwareDatetime | None = None

    @model_validator(mode="after")
    def validate_bounds(self) -> "FluxFilter":
        series = self.series
        if series is not None and series[1] > 2_147_483_647:
            raise ValueError("The frequency exceeds the supported integer range")
        if series is None and any(
            value is not None
            for value in (
                self.min_flux_mjy,
                self.max_flux_mjy,
                self.flux_start,
                self.flux_end,
            )
        ):
            raise ValueError("Specify an array and frequency for flux filtering")
        if (self.flux_start is None) != (self.flux_end is None):
            raise ValueError("Specify both flux dates for a custom window")
        if self.flux_start is not None and self.flux_start >= self.flux_end:
            raise ValueError("The flux start must precede the end")
        if self.min_flux_mjy is not None and self.max_flux_mjy is not None:
            if self.min_flux_mjy > self.max_flux_mjy:
                raise ValueError("The minimum flux cannot exceed the maximum")
        return self

    @property
    def series(self) -> tuple[str, int] | None:
        if self.flux_series is None:
            return None
        module, frequency = self.flux_series.rsplit("_", 1)
        return module, int(frequency)


class FluxSummary(BaseModel):
    median_mjy: float
    window_end: datetime
    sample_count: int
