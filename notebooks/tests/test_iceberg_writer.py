import pandas as pd
from unittest.mock import MagicMock, patch

from iceberg_modules import write_dataframe_to_iceberg


def test_write_dataframe_success(tmp_path):
    df = pd.DataFrame({"a": [1]})

    table = MagicMock()
    table.location.return_value = str(tmp_path / "table")

    tx = MagicMock()
    table.transaction.return_value.__enter__.return_value = tx

    io = MagicMock()
    output = MagicMock()
    io.new_output.return_value = output
    output.create.return_value.__enter__.return_value = MagicMock()

    with patch(
        "iceberg_modules.iceberg_writer.load_file_io",
        return_value=io,
    ), patch(
        "iceberg_modules.iceberg_writer.pq.write_table"
    ) as mock_write:

        write_dataframe_to_iceberg(
            table=table,
            df_final=df,
            config={"any": "value"},
        )

        mock_write.assert_called_once()
        tx.add_files.assert_called_once()
