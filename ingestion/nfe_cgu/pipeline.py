import os

from ingestion.nfe_cgu.extract import (
    executar_ingestao,
    subir_manifesto,
)
from utils.constantes import RAIZ_PROJETO, TARGET_PADRAO
from utils.lake_do_target import enviar_catalogo, preparar_pipeline, rodar_dbt

MODELOS_DBT = "stg_nfe_cgu__itens stg_nfe_cgu__nf stg_nfe_cgu__eventos"


def main(target: str = TARGET_PADRAO):
    os.chdir(RAIZ_PROJETO)
    lake, catalogo_existia = preparar_pipeline(target)
    resultado = executar_ingestao(bucket=lake.bucket)

    if resultado.houve_mudanca:
        # Append sobre tabela com tipos antigos duplicaria os períodos e, sem o
        # on_schema_change='fail', converteria a chave de volta para DOUBLE (#98).
        rodar_dbt(
            lake,
            MODELOS_DBT,
            full_refresh=resultado.refazer_staging,
            catalogo_novo=not catalogo_existia,
        )
    else:
        print("[dbt] Sem dados novos na extração, pulando dbt run.")

    subir_manifesto(bucket=lake.bucket)
    enviar_catalogo(lake)


if __name__ == "__main__":
    main()
