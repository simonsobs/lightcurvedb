"""Fields shared by unbinned lightcurves."""

from uuid import UUID

from pydantic import BaseModel


class UnbinnedMeasurements(BaseModel):
    measurement_id: list[UUID] = []
    flags: list[int] = []
    flag_overrides: list[int] = []
