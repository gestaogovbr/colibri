import errno
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from ingestion.catmats.snapshot import CABECALHO_ESPERADO
from ingestion.catmats.validacao import validar_dados

_TIPOS_NUMERICOS = dict.fromkeys(("codigoGrupo", "codigoClasse", "codigoPdm", "codigoItem"), "INTEGER")
_TIPOS_TRATADOS = {
    **_TIPOS_NUMERICOS,
    "aplicaMargemPreferencia": "BOOLEAN",
    "dataHoraAtualizacao": "TIMESTAMP",
    "statusItem": "BOOLEAN",
}
_ESQUEMA_SNAPSHOT = tuple((nome, _TIPOS_TRATADOS.get(nome, "VARCHAR")) for nome in CABECALHO_ESPERADO)
_OPCIONAIS = ("codigoNcm", "aplicaMargemPreferencia")


def _projetar_dados(dados: duckdb.DuckDBPyRelation) -> duckdb.DuckDBPyRelation:
    """Projeta os 12 campos de negócio de uma relação já validada semanticamente."""
    expressoes = []
    for nome, tipo in _ESQUEMA_SNAPSHOT:
        valor = f"NULLIF({nome}, '')" if nome in _OPCIONAIS else nome
        expressoes.append(f"CAST({valor} AS {tipo}) AS {nome}" if tipo != "VARCHAR" else f"{valor} AS {nome}")
    return dados.project(", ".join(expressoes))


def _validar_parquet(conexao: duckdb.DuckDBPyConnection, caminho: Path, dados: duckdb.DuckDBPyRelation) -> int:
    arquivo = conexao.read_parquet(str(caminho), hive_partitioning=False)
    if arquivo.columns != dados.columns or arquivo.types != dados.types:
        raise ValueError("Parquet com esquema diferente da projeção CATMAT")

    (esperado,) = dados.aggregate("count(*)").fetchone()
    (gravado,) = arquivo.aggregate("count(*)").fetchone()
    if gravado != esperado:
        raise ValueError(f"Parquet com contagem divergente: projeção {esperado}, arquivo {gravado}")

    # except_ executa EXCEPT ALL no DuckDB e considera a multiplicidade das linhas.
    if (
        dados.except_(arquivo).limit(1).fetchone() is not None
        or arquivo.except_(dados).limit(1).fetchone() is not None
    ):
        raise ValueError("Parquet com conteúdo diferente da projeção CATMAT")
    return gravado


@contextmanager
def _destino_temporario(destino: Path) -> Iterator[Path]:
    if destino.exists() or destino.is_symlink():
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), destino)

    with TemporaryDirectory(prefix=".catmat-", dir=destino.parent) as temporario:
        arquivo = Path(temporario) / "dados.parquet"
        yield arquivo
        # Publica o arquivo já validado sem substituir um destino concorrente.
        destino.hardlink_to(arquivo)


def converter_para_parquet(origem: Path, destino: Path) -> tuple[int, dict[str, int]]:
    """Valida o CSV e publica um snapshot Parquet local com ZSTD.

    Retorna a quantidade de registros escritos e os alertas semânticos.
    A origem deve permanecer estável e o diretório do destino deve existir
    em um filesystem que suporte hard links. Um destino existente causa
    FileExistsError, mesmo se tiver sido criado durante a conversão.
    O hard link disponibiliza o nome final atomicamente, mas não garante
    a durabilidade do arquivo após uma falha abrupta de energia.
    """
    with _destino_temporario(destino) as arquivo:
        with duckdb.connect(":memory:", config={"temp_directory": str(arquivo.parent / "duckdb")}) as conexao:
            brutos, alertas = validar_dados(conexao, origem)
            dados = _projetar_dados(brutos)
            dados.write_parquet(str(arquivo), compression="zstd")
            quantidade = _validar_parquet(conexao, arquivo, dados)
    return quantidade, alertas
