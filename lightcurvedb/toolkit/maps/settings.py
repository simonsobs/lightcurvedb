"""Map product locations and access to the configured LightcurveDB catalog."""

import os
from functools import cached_property
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

from lightcurvedb.client.sync import StorageClient
from lightcurvedb.config import Settings as DatabaseSettings


class Settings(BaseSettings):
    """Locations for the map catalog database and map products."""

    model_config = SettingsConfigDict(env_prefix="MAPCAT_")

    sqlite_path: Path | None = None
    depth_one_parent: Path = Path(os.environ.get("DEPTH_ONE_PARENT", "."))
    depth_one_coadd_parent: Path = Path(os.environ.get("DEPTH_ONE_COADD_PARENT", "."))
    atomic_parent: Path = Path(os.environ.get("ATOMIC_PARENT", "."))
    atomic_coadd_parent: Path = Path(os.environ.get("ATOMIC_COADD_PARENT", "."))

    @cached_property
    def client(self) -> StorageClient:
        """Use the configured LightcurveDB backend for this processing session."""
        database = (
            DatabaseSettings(backend_type="sqlite", sqlite_path=self.sqlite_path)
            if self.sqlite_path is not None
            else DatabaseSettings()
        )
        return StorageClient(database)

    @property
    def database_name(self) -> str:
        if self.sqlite_path is not None:
            return str(self.sqlite_path)
        database = DatabaseSettings()
        if database.backend_type == "sqlite":
            return str(database.sqlite_path)
        if database.backend_type == "parquet":
            return str(database.parquet_base_path)
        return database.postgres_db


settings = Settings()
