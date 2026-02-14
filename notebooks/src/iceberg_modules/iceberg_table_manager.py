from typing import Tuple, List

from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema


def create_iceberg_schema(fields: List[Tuple]) -> Schema:
    """Cria um objeto Schema do PyIceberg a partir de uma lista de campos (NestedField).

    Args:
        fields (List[Tuple]): Lista de objetos `NestedField` ou tuplas 
            no formato `(ID, Nome, Tipo, Required)`.

    Returns:
        Schema: Objeto `Schema` do PyIceberg criado a partir dos campos fornecidos.

    Raises:
        TypeError: Se algum item da lista não for um `NestedField` ou tupla válida.
    """
    return Schema(*fields)


def manage_table_lifecycle(
    catalog: load_catalog,
    db_name: str,
    table_name: str,
    bucket: str,
    schema: Schema,
) -> load_catalog:
    """Cria namespace, deleta tabela antiga (se existir) e cria nova tabela Iceberg.

    Args:
        catalog (load_catalog): Objeto Catalog do PyIceberg.
        db_name (str): Nome do namespace/database.
        table_name (str): Nome da tabela a ser criada.
        bucket (str): Nome do bucket S3 onde a tabela será armazenada.
        schema (Schema): Objeto `Schema` do PyIceberg a ser usado na criação.

    Returns:
        load_catalog: Objeto da tabela PyIceberg criada ou carregada.

    Raises:
        Exception: Se houver erro na criação do namespace ou da tabela.
    """
    table_identifier = (db_name, table_name)
    table_location = f"s3://{bucket}/{db_name}/{table_name}_table"

    # 1. Cria o Namespace
    try:
        catalog.create_namespace(db_name)
    except Exception:
        pass

    # 2. Deleta a tabela antiga (para garantir aplicação do novo schema)
    try:
        catalog.drop_table(table_identifier)
        print(f"Tabela {table_identifier} antiga deletada.")
    except Exception:
        pass

    # 3. Cria a tabela com o novo schema
    table = catalog.create_table(
        identifier=table_identifier,
        schema=schema,
        location=table_location,
    )
    print(f"Tabela criada com o novo schema em: {table.location}")

    return table
