import pytest
from unittest.mock import patch

from iceberg_modules import setup_connections


@patch("iceberg_modules.s3_iceberg_connections.boto3.client")
@patch("iceberg_modules.s3_iceberg_connections.load_catalog")
def test_setup_connections_success(mock_load_catalog, mock_boto_client):
    config = {
        "s3.endpoint": "http://minio:9000",
        "s3.access-key-id": "key",
        "s3.secret-access-key": "secret",
    }

    s3_client, catalog = setup_connections(config)

    mock_boto_client.assert_called_once()
    mock_load_catalog.assert_called_once()


def test_setup_connections_missing_credentials():
    config = {
        "s3.endpoint": "http://minio:9000",
    }

    with pytest.raises(ValueError):
        setup_connections(config)
