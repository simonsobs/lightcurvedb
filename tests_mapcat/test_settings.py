"""Map catalog settings for standalone processing."""

from lightcurvedb.models.mapcat import DepthOneMap
from mapcat.helper import Settings


def test_map_client_can_use_separate_sqlite_database(tmp_path, monkeypatch):
    monkeypatch.setenv("LIGHTCURVEDB_BACKEND_TYPE", "postgres")
    monkeypatch.setenv("LIGHTCURVEDB_POSTGRES_DB", "remote_observations")
    monkeypatch.delenv("MAPCAT_SQLITE_PATH", raising=False)
    assert Settings().database_name == "remote_observations"

    catalog_path = tmp_path / "mapcat.sqlite"
    monkeypatch.setenv("MAPCAT_SQLITE_PATH", str(catalog_path))
    settings = Settings()
    assert settings.database_name == str(catalog_path)
    with settings.client as catalog:
        assert catalog.call(catalog.backend.maps.find, DepthOneMap) == []
    assert catalog_path.is_file()
