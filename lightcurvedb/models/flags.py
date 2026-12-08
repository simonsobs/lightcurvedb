"""Quality masks for individual measurements and cutouts."""

from pydantic import BaseModel, Field


class MeasurementFlags(BaseModel):
    flags: int = Field(default=0, description="Recorded quality flag bits.")
    flag_overrides: int = Field(
        default=0, description="Bits that suppress the corresponding quality flags."
    )

    @property
    def flagged(self) -> bool:
        """Whether at least one recorded flag has no matching override."""
        return bool(self.flags & ~self.flag_overrides)
