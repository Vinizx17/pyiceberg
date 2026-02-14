import pytest

from iceberg_modules import configure_iceberg


def test_configure_iceberg_success(monkeypatch):
    monkeypatch.setenv("PYICEBERG_CATALOG__HIVE__S3_ENDPOINT", "http://minio:9000")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")

    config = configure_iceberg()

    assert config["type"] == "hive"
    assert config["s3.endpoint"] == "http://minio:9000"
    assert "warehouse" in config


def test_configure_iceberg_missing_env(monkeypatch):
    monkeypatch.delenv("PYICEBERG_CATALOG__HIVE__S3_ENDPOINT", raising=False)
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)

    with pytest.raises(KeyError):
        configure_iceberg()
