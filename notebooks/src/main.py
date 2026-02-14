from pyiceberg.types import (
    StringType,
    LongType,
    DoubleType,
    TimestampType,
    NestedField,
)

from iceberg_modules import (
    configure_iceberg,
    setup_connections,
    create_iceberg_schema,
    manage_table_lifecycle,
    read_raw_csv_from_s3,
    apply_data_cleaning_and_typing,
    write_dataframe_to_iceberg,
    clean_and_cast_pedido_data,
)

if __name__ == "__main__":

    # 1. Constantes
    RAW_BUCKET = "raw"
    ICEBERG_BUCKET = "pyiceberg"

    CSV_PREFIX = "dataset.csv"
    DB_NAME = "sales"
    TABLE_NAME = "pedidos"

    # 2. Definição do Schema
    pedido_fields = [
        NestedField(1, "ID_Pedido", StringType(), required=False),
        NestedField(2, "Data_Pedido", TimestampType(), required=False),
        NestedField(3, "ID_Cliente", StringType(), required=False),
        NestedField(4, "Segmento", StringType(), required=False),
        NestedField(5, "Regiao", StringType(), required=False),
        NestedField(6, "Pais", StringType(), required=False),
        NestedField(7, "Product_ID", StringType(), required=False),
        NestedField(8, "Categoria", StringType(), required=False),
        NestedField(9, "SubCategoria", StringType(), required=False),
        NestedField(10, "Total_Vendas", DoubleType(), required=False),
        NestedField(11, "Quantidade", LongType(), required=False),
        NestedField(12, "Desconto", DoubleType(), required=False),
        NestedField(13, "Lucro", DoubleType(), required=False),
        NestedField(14, "Prioridade", StringType(), required=False),
    ]

    # 3. Setup de conexões
    catalog_properties = configure_iceberg()
    s3_client, catalog = setup_connections(catalog_properties)
    print("Conexões e ambiente configurados.")

    # 4. Criação / Gerenciamento da tabela
    iceberg_schema = create_iceberg_schema(pedido_fields)
    table = manage_table_lifecycle(
        catalog,
        DB_NAME,
        TABLE_NAME,
        ICEBERG_BUCKET,
        iceberg_schema,
    )

    # 5. Leitura e transformação
    df_raw = read_raw_csv_from_s3(
        s3_client,
        RAW_BUCKET,
        CSV_PREFIX,
    )

    df_final = apply_data_cleaning_and_typing(
        df_raw,
        clean_and_cast_pedido_data,
    )

    print(f"DataFrame processado. Linhas: {len(df_final)}")

    # 6. Escrita no Iceberg
    write_dataframe_to_iceberg(
        table,
        df_final,
        catalog_properties,
    )
