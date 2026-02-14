import pandas as pd
import pytest

from iceberg_modules import clean_and_cast_pedido_data


def test_clean_and_cast_success():
    df = pd.DataFrame({
        "Product ID": ["P1"],
        "Total_Vendas": ["10,5"],
        "Desconto": ["1,0"],
        "Lucro": ["3,2"],
        "Quantidade": ["2"],
        "Data_Pedido": ["01-01-2024"],
    })

    result = clean_and_cast_pedido_data(df)

    assert result["Product_ID"].iloc[0] == "P1"
    assert result["Total_Vendas"].iloc[0] == 10.5
    assert result["Desconto"].iloc[0] == 1.0
    assert result["Lucro"].iloc[0] == 3.2
    assert result["Quantidade"].dtype == "int64"
    assert str(result["Data_Pedido"].dtype).startswith("datetime64")


def test_clean_and_cast_missing_column():
    df = pd.DataFrame({
        "Total_Vendas": ["10,5"],
    })

    with pytest.raises(KeyError):
        clean_and_cast_pedido_data(df)