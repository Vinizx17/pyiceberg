from io import BytesIO
from unittest.mock import MagicMock

import pandas as pd
import pytest

from iceberg_modules import (
    read_raw_csv_from_s3,
    apply_data_cleaning_and_typing,
)


def test_read_raw_csv_success():
    s3_client = MagicMock()

    s3_client.list_objects_v2.return_value = {
        "Contents": [{"Key": "file.csv"}]
    }

    s3_client.get_object.return_value = {
        "Body": BytesIO(b"a;b\n1;2")
    }

    df = read_raw_csv_from_s3(
        s3_client,
        bucket="bucket",
        prefix="prefix",
    )

    assert isinstance(df, pd.DataFrame)
    assert len(df) == 1


def test_read_raw_csv_no_files():
    s3_client = MagicMock()
    s3_client.list_objects_v2.return_value = {}

    with pytest.raises(FileNotFoundError):
        read_raw_csv_from_s3(
            s3_client,
            bucket="bucket",
            prefix="prefix",
        )


def test_apply_data_cleaning_and_typing():
    df = pd.DataFrame({"a": [1]})

    def dummy_clean(df):
        df["b"] = 2
        return df

    result = apply_data_cleaning_and_typing(df, dummy_clean)

    assert "b" in result.columns
