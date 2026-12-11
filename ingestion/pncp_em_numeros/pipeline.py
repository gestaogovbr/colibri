import os

from ingestion.pncp_em_numeros.extract import (
    executar_ingestao,
    subir_manifesto,
)
from utils.constantes import RAIZ_PROJETO, TARGET_PRODUCAO
from utils.lake_do_target import enviar_catalogo, preparar_pipeline, rodar_dbt

MODELOS_DBT = "stg_pncp_em_numeros__agg_compra int_pncp_em_numeros__agg_compra"


def main(target: str = TARGET_PRODUCAO):
    os.chdir(RAIZ_PROJETO)
    lake, catalogo_existia = preparar_pipeline(target)
    houve_mudanca = executar_ingestao(bucket=lake.bucket)

    if houve_mudanca:
        rodar_dbt(lake, MODELOS_DBT, catalogo_novo=not catalogo_existia)
    else:
        print("[dbt] Sem dados novos na extração, pulando dbt run.")

    # Só sobe manifesto/catálogo se chegou até aqui: se o dbt quebrar, a exceção
    # interrompe a função antes disso, e o bucket fica intacto pra próxima tentativa.
    subir_manifesto(bucket=lake.bucket)
    enviar_catalogo(lake)


if __name__ == "__main__":
    main()
