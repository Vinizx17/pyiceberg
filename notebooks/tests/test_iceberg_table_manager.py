from unittest.mock import MagicMock, patch

from iceberg_modules import create_iceberg_schema, manage_table_lifecycle


def test_create_iceberg_schema():
    fields = [MagicMock()]

    with patch("iceberg_modules.iceberg_table_manager.Schema") as mock_schema:
        mock_schema.return_value = "mocked_schema"

        schema = create_iceberg_schema(fields)

        mock_schema.assert_called_once_with(*fields)
        assert schema == "mocked_schema"


def test_manage_table_lifecycle():
    catalog = MagicMock()

    table = MagicMock()
    table.location.return_value = "s3://bucket/db/table"

    catalog.create_table.return_value = table

    result = manage_table_lifecycle(
        catalog=catalog,
        db_name="db",
        table_name="table",
        bucket="bucket",
        schema=MagicMock(),
    )

    catalog.create_namespace.assert_called_once_with("db")
    catalog.drop_table.assert_called_once_with(("db", "table"))
    catalog.create_table.assert_called_once()

    assert result == table
