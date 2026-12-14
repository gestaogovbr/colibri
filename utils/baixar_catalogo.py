import os

from botocore.exceptions import ClientError


def baixar_catalogo(cliente, bucket: str, chave: str, destino: str) -> bool:
    """Baixa o catálogo `s3://bucket/chave` para o arquivo local `destino`.

    Devolve False se o catálogo não existe no bucket (lake novo): nesse caso apaga o
    `destino`, para o DuckLake criar um catálogo vazio, e não reaproveitar um antigo.
    """
    try:
        os.makedirs(os.path.dirname(destino) or ".", exist_ok=True)
        cliente.download_file(bucket, chave, destino)
        print(f"[ducklake] Catálogo baixado de s3://{bucket}/{chave} para {destino}")
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey"):
            print(f"[ducklake] Catálogo não existe em s3://{bucket}/{chave}. Será criado.")
            if os.path.exists(destino):
                os.remove(destino)
            return False
        raise
