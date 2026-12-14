import os

from utils.constantes import RAIZ_PROJETO, TARGET_PADRAO
from utils.lake_do_target import enviar_catalogo, preparar_pipeline, rodar_dbt

MODELOS_DBT = (
    "stg_margem__resolucoes stg_margem__itens_resolucao int_margem__vigencia_prefixos "
    "int_margem__inicio_cobertura_ncm mrt_margem__ncms_cics mrt_margem__ncms_ciiapac"
)


def main(target: str = TARGET_PADRAO):
    """Sem extração: os modelos leem a planilha de resoluções direto do bucket colibri-arquivos"""
    os.chdir(RAIZ_PROJETO)
    lake, catalogo_existia = preparar_pipeline(target)

    rodar_dbt(lake, MODELOS_DBT, catalogo_novo=not catalogo_existia)

    enviar_catalogo(lake)


if __name__ == "__main__":
    main()
