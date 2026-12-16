"""
Individual flux measurements.
"""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, StringConstraints, model_validator
from pydantic import Field as PydanticField

from .flags import MeasurementFlags

MapType = Literal["depth1_map", "coadd"]
NonEmptyName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class MapPhotometryKey(BaseModel):
    """The map and product that produced one measurement for a source."""

    map_id: UUID
    map_type: MapType
    mapcat_catalog: NonEmptyName
    photometry_product: NonEmptyName


class MeasurementMetadata(BaseModel, extra="allow"):
    """
    Additional metadata about flux measurements stored as a JSONB
    column.
    """

    flags: list[str] | None = PydanticField(default_factory=list)


class FluxMeasurementFields(BaseModel):
    """Measurement columns in their original export order, with flux and uncertainty in mJy."""

    measurement_id: UUID
    frequency: int
    module: str
    source_id: UUID
    time: datetime
    ra: float
    dec: float
    ra_uncertainty: float | None
    dec_uncertainty: float | None
    flux: float
    flux_err: float
    extra: MeasurementMetadata | None = None


class FluxMeasurement(MeasurementFlags, FluxMeasurementFields):
    @model_validator(mode="before")
    @classmethod
    def read_map_provenance_columns(cls, data):
        if isinstance(data, dict) and data.get("map_id") is not None:
            key = MapPhotometryKey.model_validate(data)
            data = {
                **data,
                "extra": {**(data.get("extra") or {}), **key.model_dump(mode="json")},
            }
        return data

    @property
    def map_photometry_key(self) -> MapPhotometryKey | None:
        if self.extra is None:
            return None
        extra = self.extra.model_dump()
        if all(extra.get(name) is not None for name in MapPhotometryKey.model_fields):
            return MapPhotometryKey.model_validate(extra)
        return None

    def model_dump_tuple(self) -> tuple:
        """
        Dump the model as a tuple of values, in the order of the fields.
        """
        return tuple(self.model_dump().values())

    def model_dump_sub_as_json(self) -> dict:
        """
        Dump the model as a dict, but with the `extra` field dumped as JSON.
        """
        d = self.model_dump()
        if d["extra"] is not None:
            d["extra"] = self.extra.model_dump_json()
        return d
