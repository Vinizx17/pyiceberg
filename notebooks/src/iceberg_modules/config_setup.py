import os
from typing import Dict


def configure_iceberg() -> Dict[str, str]:
    """Lê variáveis de ambiente e configura propriedades para conexões S3 (MinIO) e Hive Metastore.

    Esta função monta o dicionário de configuração que será usado pelo PyIceberg
    para se conectar ao Hive Metastore e ao bucket S3. Também define variáveis
    de ambiente necessárias para o boto3 e PyArrow.

    Args:
        None

    Returns:
        Dict[str, str]: Dicionário com propriedades do catálogo PyIceberg, incluindo:
            - uri: URI do Hive Metastore
            - warehouse: Caminho do warehouse no S3
            - type: Tipo de catálogo ("hive")
            - s3.endpoint: Endpoint do S3
            - s3.access-key-id: Access key do S3
            - s3.secret-access-key: Secret key do S3
            - s3.allow-unauthenticated / s3.allow-http: Flags para conexão sem autenticação/HTTP

    Raises:
        KeyError: Se variáveis de ambiente essenciais não estiverem definidas.
    """
    # Lê variáveis de ambiente
    s3_endpoint = os.getenv("PYICEBERG_CATALOG__HIVE__S3_ENDPOINT")
    s3_access_key = os.getenv("AWS_ACCESS_KEY_ID")
    s3_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
    bucket = "raw"
    hive_metastore_uri = "thrift://hive-metastore:9083"

    # Valida variáveis essenciais
    if not all([s3_endpoint, s3_access_key, s3_secret_key]):
        raise KeyError(
            "Variáveis de ambiente essenciais não definidas: "
            "PYICEBERG_CATALOG__HIVE__S3_ENDPOINT, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY"
        )

    # Define variáveis de ambiente necessárias para boto3/PyArrow
    os.environ["AWS_ENDPOINT_URL"] = s3_endpoint
    os.environ["AWS_ALLOW_HTTP"] = "true"
    os.environ["AWS_S3_ALLOW_UNSIGNERD"] = "true"

    catalog_properties = {
        "uri": hive_metastore_uri,
        "warehouse": f"s3://{bucket}/iceberg_warehouse",
        "type": "hive",
        "s3.endpoint": s3_endpoint,
        "s3.access-key-id": s3_access_key,
        "s3.secret-access-key": s3_secret_key,
        "s3.allow-unauthenticated": "true",
        "s3.allow-http": "true",
    }

    return catalog_properties
