import os

from ingestion.ncm.extract import (
    executar_ingestao,
    subir_manifesto,
)
from utils.constantes import RAIZ_PROJETO, TARGET_PRODUCAO
from utils.lake_do_target import enviar_catalogo, preparar_pipeline, rodar_dbt

MODELOS_DBT = "stg_ncm int_ncm__versoes_codigos int_ncm__prefixos"


def main(target: str = TARGET_PRODUCAO):
    os.chdir(RAIZ_PROJETO)
    lake, catalogo_existia = preparar_pipeline(target)
    houve_mudanca = executar_ingestao(bucket=lake.bucket)

    if houve_mudanca:
        rodar_dbt(lake, MODELOS_DBT, catalogo_novo=not catalogo_existia)
    else:
        print("[dbt] Sem dados novos na extração, pulando dbt run.")

    subir_manifesto(bucket=lake.bucket)
    enviar_catalogo(lake)


if __name__ == "__main__":
    main()
