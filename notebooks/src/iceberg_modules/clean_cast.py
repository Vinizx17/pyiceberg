import pandas as pd


def clean_and_cast_pedido_data(df: pd.DataFrame) -> pd.DataFrame:
    """Limpa, renomeia e converte colunas de um DataFrame para os tipos corretos.

    Args:
        df (pd.DataFrame): DataFrame de entrada com os dados brutos.

    Returns:
        pd.DataFrame: DataFrame processado com colunas renomeadas e tipos corrigidos.

    Raises:
        KeyError: Se alguma das colunas esperadas não existir no DataFrame.
        ValueError: Se houver erro na conversão de tipos ou na formatação de datas.
    """
    # Renomeia colunas
    df = df.rename(columns={"Product ID": "Product_ID"})

    # Converte colunas numéricas
    cols_numericas = ["Total_Vendas", "Desconto", "Lucro"]
    for col in cols_numericas:
        df[col] = (
            df[col]
            .astype(str)
            .str.replace(",", ".", regex=False)
            .astype(float)
        )

    # Converte Quantidade
    df["Quantidade"] = (
        df["Quantidade"]
        .astype(str)
        .str.replace(",", ".", regex=False)
        .astype(float)
        .astype("int64")
    )

    # Converte Data_Pedido
    df["Data_Pedido"] = (
        pd.to_datetime(df["Data_Pedido"], format="%d-%m-%Y")
        .astype("datetime64[us]")
    )

    return df
