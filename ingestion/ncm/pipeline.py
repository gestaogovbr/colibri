"""
Pipeline da NCM: baixa a NCM do Siscomex e grava no lake só o que mudou desde a carga
anterior (ver ingestion/ncm/extract.py).

Sem mudança, não roda o dbt nem envia nada ao bucket. Com mudança, o delta vai para
um arquivo temporário, que o stg_ncm__mudancas_codigos acrescenta ao lake e que é
apagado em seguida.
"""

import os
import tempfile
from pathlib import Path

import duckdb

from ingestion.ncm.extract import TABELA_ESTADO, baixar_ncm, gravar_delta, tem_estado
from utils.abrir_lake_local import PROFILE_PADRAO, abrir_conexao, carregar_config_target
from utils.constantes import DBT_DIR, RAIZ_PROJETO, TARGET_PADRAO
from utils.lake_do_target import LakeDoTarget, enviar_catalogo, preparar_pipeline, rodar_dbt

MODELOS_DBT = "stg_ncm__mudancas_codigos int_ncm__prefixos_versoes int_ncm__tradutor_prefixo_subitem"


def _conectar_ao_estado(lake: LakeDoTarget, catalogo_existia: bool) -> tuple[duckdb.DuckDBPyConnection, str | None]:
    """Conexão somente leitura com o lake do target e a tabela de estado (None se a carga for completa)"""
    if not catalogo_existia:  # lake novo, sem catálogo no bucket
        return duckdb.connect(), None
    config = carregar_config_target(str(DBT_DIR), PROFILE_PADRAO, lake.target, usar_ultimo=False)
    con = abrir_conexao(config)
    return con, (TABELA_ESTADO if tem_estado(con) else None)


def main(target: str = TARGET_PADRAO):
    os.chdir(RAIZ_PROJETO)
    ncm = baixar_ncm()

    lake, catalogo_existia = preparar_pipeline(target)

    with tempfile.TemporaryDirectory(prefix="colibri_ncm_") as pasta:
        arquivo_delta = Path(pasta) / "ncm_delta.parquet"
        con, estado = _conectar_ao_estado(lake, catalogo_existia)
        try:
            contagens = gravar_delta(con, ncm, arquivo_delta, estado=estado)
        finally:
            con.close()

        carga_completa = estado is None
        print(
            f"[ncm] {len(ncm)} códigos na API; "
            f"{contagens['incluidos_ou_alterados']} incluídos ou alterados, {contagens['excluidos']} excluídos"
            + (" (carga completa)" if carga_completa else "")
        )
        if not arquivo_delta.exists():
            print("[ncm] Sem mudanças na NCM: nada a gravar.")
            return

        rodar_dbt(
            lake,
            MODELOS_DBT,
            {"ncm_delta": str(arquivo_delta.resolve())},
            full_refresh=carga_completa,
            catalogo_novo=not catalogo_existia,
        )

    enviar_catalogo(lake)


if __name__ == "__main__":
    main()
