import os

from utils.constantes import RAIZ_PROJETO, TARGET_PRODUCAO
from utils.lake_do_target import enviar_catalogo, preparar_pipeline, rodar_dbt

MODELOS_DBT = "stg_tradutor_catmat_ncm__mapeamento_ia mrt_tradutor_catmat_ncm__mapeamento_ia"


def main(target: str = TARGET_PRODUCAO):
    os.chdir(RAIZ_PROJETO)
    lake, catalogo_existia = preparar_pipeline(target)

    rodar_dbt(lake, MODELOS_DBT, catalogo_novo=not catalogo_existia)

    enviar_catalogo(lake)


if __name__ == "__main__":
    main()
