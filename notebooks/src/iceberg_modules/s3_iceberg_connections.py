from typing import Dict, Tuple

import boto3
from pyiceberg.catalog import load_catalog


def setup_connections(config: Dict[str, str]) -> Tuple[boto3.client, load_catalog]:
    """Cria a conexão boto3 (S3 client) e inicializa o catálogo Iceberg/Hive.

    Args:
        config (Dict[str, str]): Dicionário de propriedades do catálogo, contendo:
            - "s3.endpoint": Endpoint do S3 (MinIO).
            - "s3.access-key-id": Access key do S3.
            - "s3.secret-access-key": Secret key do S3.
            - Qualquer outra propriedade necessária pelo PyIceberg Catalog.

    Returns:
        Tuple[boto3.client, load_catalog]: 
            - Cliente S3 do Boto3 configurado.
            - Objeto Catalog PyIceberg carregado com as propriedades fornecidas.

    Raises:
        ValueError: Se alguma das credenciais S3 essenciais estiver ausente.
        boto3.exceptions.Boto3Error: Se houver falha na conexão com o S3.
        pyiceberg.exceptions.CatalogError: Se houver falha ao carregar o catálogo.
    """
    s3_endpoint = config.get("s3.endpoint")
    s3_access_key = config.get("s3.access-key-id")
    s3_secret_key = config.get("s3.secret-access-key")

    if not all([s3_endpoint, s3_access_key, s3_secret_key]):
        raise ValueError("As credenciais S3 não podem estar ausentes.")

    s3_client = boto3.client(
        "s3",
        endpoint_url=s3_endpoint,
        aws_access_key_id=s3_access_key,
        aws_secret_access_key=s3_secret_key,
    )

    catalog = load_catalog("hive_minio", **config)

    return s3_client, catalog
