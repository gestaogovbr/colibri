"""Geração local de deltas entre fotografias tipadas do CATMAT."""

import errno
from pathlib import Path

import duckdb

from ingestion.catmats.parquet import _ESQUEMA_SNAPSHOT, _destino_temporario, _validar_parquet


def _ler_snapshot(conexao: duckdb.DuckDBPyConnection, caminho: Path) -> duckdb.DuckDBPyRelation:
    if not caminho.is_file():
        raise FileNotFoundError(errno.ENOENT, "Fotografia CATMAT não encontrada ou não é arquivo", caminho)
    dados = conexao.read_parquet(str(caminho.absolute()), hive_partitioning=False)
    if tuple(zip(dados.columns, map(str, dados.types), strict=True)) != _ESQUEMA_SNAPSHOT:
        raise ValueError(f"Fotografia CATMAT com schema incompatível: {caminho}")

    total, nulos, invalidos, distintos = dados.aggregate("""
        count(*),
        count(*) FILTER (WHERE codigoItem IS NULL),
        count(*) FILTER (WHERE codigoItem <= 0),
        count(DISTINCT codigoItem)
    """).fetchone()
    if not total:
        raise ValueError(f"Fotografia CATMAT vazia: {caminho}")
    if nulos:
        raise ValueError(f"Fotografia CATMAT com {nulos} chaves nulas: {caminho}")
    if invalidos:
        raise ValueError(f"Fotografia CATMAT com {invalidos} chaves não positivas: {caminho}")
    if distintos != total:
        raise ValueError(f"Fotografia CATMAT com chaves duplicadas: {caminho}")
    return dados


def _comparar(
    conexao: duckdb.DuckDBPyConnection,
    anterior: duckdb.DuckDBPyRelation | None,
    atual: duckdb.DuckDBPyRelation,
) -> duckdb.DuckDBPyRelation:
    if anterior is None:
        return atual.project("*, 'INSERT' AS operacao")

    anterior.create_view("catmat_anterior")
    atual.create_view("catmat_atual")
    return conexao.sql("""
        SELECT n.*, 'INSERT' AS operacao
        FROM catmat_atual AS n
        ANTI JOIN catmat_anterior AS a USING (codigoItem)
        UNION ALL
        SELECT n.*, 'UPDATE' AS operacao
        FROM catmat_atual AS n
        INNER JOIN catmat_anterior AS a USING (codigoItem)
        WHERE n IS DISTINCT FROM a
        UNION ALL
        SELECT a.*, 'DELETE' AS operacao
        FROM catmat_anterior AS a
        ANTI JOIN catmat_atual AS n USING (codigoItem)
    """)


def gerar_delta(anterior: Path | None, atual: Path, destino: Path) -> dict[str, int]:
    """Gera um Parquet ZSTD local e conta INSERT, UPDATE e DELETE.

    As entradas devem ser fotografias completas do conversor CATMAT, estáveis
    durante a leitura. Só anterior=None indica primeira carga. Um delta vazio
    gera um arquivo com o esquema completo e as três contagens zeradas.
    O destino deve ser novo e o diretório deve suportar hard links.
    """
    with _destino_temporario(destino) as arquivo:
        spill = str(arquivo.parent / "duckdb")
        with duckdb.connect(":memory:", config={"temp_directory": spill}) as conexao:
            fotografia_atual = _ler_snapshot(conexao, atual)
            fotografia_anterior = None if anterior is None else _ler_snapshot(conexao, anterior)
            _comparar(conexao, fotografia_anterior, fotografia_atual).create("catmat_delta")
            dados = conexao.table("catmat_delta")
            contagens = dict.fromkeys(("INSERT", "UPDATE", "DELETE"), 0)
            contagens.update(dados.aggregate("operacao, count(*)", "operacao").fetchall())
            dados.write_parquet(str(arquivo), compression="zstd")
            _validar_parquet(conexao, arquivo, dados)
    return contagens
