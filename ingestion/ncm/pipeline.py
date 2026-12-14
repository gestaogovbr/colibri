"""
Pipeline da NCM: baixa a NCM do Siscomex e grava no lake só o que mudou desde a carga
anterior (ver ingestion/ncm/extract.py).

Sem mudança, não roda o dbt nem envia nada ao bucket. Com mudança, o delta vai para
um arquivo temporário, que o stg_ncm__mudancas_codigos acrescenta ao lake e que é
apagado em seguida.
"""

import json
import os
import subprocess
import tempfile
from pathlib import Path

import duckdb

from ingestion.ncm.extract import TABELA_ESTADO, baixar_ncm, gravar_delta, tem_estado
from utils.abrir_lake_local import PROFILE_PADRAO, TARGET_PRODUCAO, abrir_conexao, carregar_config_target
from utils.baixar_catalogo import baixar_catalogo
from utils.carregar_segredo import carregar_segredo
from utils.constantes import (
    BUCKET_PRODUCAO,
    CATALOGO_LOCAL,
    DBT_DIR,
    NOME_SEGREDO_DESENVOLVEDOR,
    RAIZ_PROJETO,
)
from utils.criar_cliente import criar_cliente
from utils.salvar_arquivo_no_bucket import salvar_arquivo_no_bucket

MODELOS_DBT = "stg_ncm__mudancas_codigos int_ncm__prefixos_versoes int_ncm__tradutor_prefixo_subitem"


def _conectar_ao_estado() -> tuple[duckdb.DuckDBPyConnection, str | None]:
    """Conexão somente leitura com o lake e a tabela de estado (None se a carga for completa)"""
    if not os.path.exists(CATALOGO_LOCAL):  # lake novo, sem catálogo no bucket
        return duckdb.connect(), None
    con = abrir_conexao(carregar_config_target(str(DBT_DIR), PROFILE_PADRAO, TARGET_PRODUCAO))
    return con, (TABELA_ESTADO if tem_estado(con) else None)


def _rodar_dbt(arquivo_delta: Path, carga_completa: bool) -> None:
    comando = [
        "dbt",
        "run",
        "--select",
        MODELOS_DBT,
        "--vars",
        json.dumps({"ncm_delta": str(arquivo_delta.resolve())}),
        "--project-dir",
        str(DBT_DIR),
        "--profiles-dir",
        str(DBT_DIR),
        "--target",
        TARGET_PRODUCAO,
    ]
    if carga_completa:
        comando.append("--full-refresh")
    subprocess.run(comando, cwd=str(DBT_DIR), check=True)


def main(bucket: str | None = None):
    os.chdir(RAIZ_PROJETO)
    bucket = bucket or BUCKET_PRODUCAO
    ncm = baixar_ncm()

    cliente = criar_cliente(carregar_segredo(NOME_SEGREDO_DESENVOLVEDOR))
    baixar_catalogo(cliente, bucket, CATALOGO_LOCAL)

    with tempfile.TemporaryDirectory(prefix="colibri_ncm_") as pasta:
        arquivo_delta = Path(pasta) / "ncm_delta.parquet"
        con, estado = _conectar_ao_estado()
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

        _rodar_dbt(arquivo_delta, carga_completa)

    salvar_arquivo_no_bucket(CATALOGO_LOCAL, bucket, NOME_SEGREDO_DESENVOLVEDOR, CATALOGO_LOCAL)


if __name__ == "__main__":
    main()
