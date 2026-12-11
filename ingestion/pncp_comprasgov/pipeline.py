import os

from ingestion.pncp_comprasgov.extract import (
    executar_ingestao,
    subir_manifesto,
)
from utils.constantes import RAIZ_PROJETO, TARGET_PRODUCAO
from utils.lake_do_target import enviar_catalogo, preparar_pipeline, rodar_dbt

MODELOS_DBT = (
    "stg_pncp_comprasgov__compras int_pncp_comprasgov__compras mrt_pncp_comprasgov_compras "
    "stg_pncp_comprasgov__itens int_pncp_comprasgov__itens mrt_pncp_comprasgov_itens "
    "stg_pncp_comprasgov__resultados int_pncp_comprasgov__resultados mrt_pncp_comprasgov_resultados"
)


def main(target: str = TARGET_PRODUCAO):
    os.chdir(RAIZ_PROJETO)
    lake, catalogo_existia = preparar_pipeline(target)
    houve_mudanca = executar_ingestao(bucket_nome=lake.bucket)

    if houve_mudanca:
        rodar_dbt(lake, MODELOS_DBT, catalogo_novo=not catalogo_existia)
    else:
        print("[dbt] Sem dados novos na extração, pulando dbt run.")

    # Só sobe manifesto/catálogo se chegou até aqui: se o dbt quebrar, a exceção
    # interrompe a função antes disso, e o bucket fica intacto pra próxima tentativa.
    subir_manifesto(bucket_nome=lake.bucket)
    enviar_catalogo(lake)


if __name__ == "__main__":
    main()
