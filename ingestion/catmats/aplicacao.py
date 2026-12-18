"""Aplicação explícita de um lote CATMAT em DuckLake local."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import duckdb

from ingestion.catmats.manifesto import Lote, Manifesto, ReferenciaAplicada
from ingestion.catmats.orquestracao import _verificar_delta
from ingestion.catmats.parquet import _ESQUEMA_SNAPSHOT
from utils.abrir_lake_local import ConfigTarget, carregar_config_target

_EVENTOS = "lake.main_staging.catmats_eventos"
_LOTES = "lake.main_staging.catmats_lotes"
_CONTROLE = "lake.main_staging.catmats_catalogo"


def _literal(caminho: str) -> str:
    return "'" + caminho.replace("'", "''") + "'"


@contextmanager
def abrir_catalogo_local(catalogo: Path, dados: Path) -> Iterator[duckdb.DuckDBPyConnection]:
    """Abre o catálogo local explícito com a extensão instalada e sem autoinstalação."""
    catalogo, dados = catalogo.resolve(), dados.resolve()
    if not dados.is_dir():
        raise ValueError(f"O diretório de dados local deve existir: {dados}")
    with duckdb.connect(config={"autoinstall_known_extensions": False, "autoload_known_extensions": False}) as conexao:
        conexao.execute("SET TimeZone = 'UTC'")
        conexao.execute("LOAD ducklake")
        conexao.execute(f"ATTACH {_literal(f'ducklake:{catalogo}')} AS lake (DATA_PATH {_literal(str(dados))})")
        opcoes = conexao.execute("FROM ducklake_options('lake')").fetchall()
        efetivo = next((linha[2] for linha in opcoes if linha[0] == "data_path"), None)
        if efetivo is None or Path(efetivo).resolve() != dados:
            raise ValueError(f"Data path DuckLake divergente do destino local: {efetivo}")
        yield conexao


@contextmanager
def _transacao(conexao: duckdb.DuckDBPyConnection) -> Iterator[None]:
    conexao.execute("BEGIN")
    try:
        yield
        conexao.commit()
    except BaseException as erro:
        try:
            conexao.rollback()
        except duckdb.Error as falha:
            erro.add_note(f"Falha no rollback DuckLake: {falha}")
        raise


def _identificar_catalogo(conexao: duckdb.DuckDBPyConnection, fonte: str, ambiente: str) -> str:
    with _transacao(conexao):
        conexao.execute("CREATE SCHEMA IF NOT EXISTS lake.main_staging")
        conexao.execute(f"""
            CREATE TABLE IF NOT EXISTS {_CONTROLE} (
                id VARCHAR NOT NULL, fonte VARCHAR NOT NULL, ambiente VARCHAR NOT NULL
            )
        """)
        linhas = conexao.execute(f"SELECT id, fonte, ambiente FROM {_CONTROLE}").fetchall()
        if linhas:
            if len(linhas) != 1 or linhas[0][1:] != (fonte, ambiente):
                raise ValueError("O catálogo CATMAT pertence a outra fonte ou ambiente")
            return linhas[0][0]

        colunas = ", ".join(f"{nome} {tipo}" for nome, tipo in _ESQUEMA_SNAPSHOT)
        conexao.execute(f"""
            CREATE TABLE {_EVENTOS} (
                {colunas}, operacao VARCHAR NOT NULL, lote_id VARCHAR NOT NULL, ordem_aplicacao BIGINT NOT NULL,
                fonte VARCHAR NOT NULL, ambiente VARCHAR NOT NULL, observacao_id VARCHAR NOT NULL,
                observado_em TIMESTAMPTZ NOT NULL, instante_vigencia TIMESTAMPTZ NOT NULL
            )
        """)
        conexao.execute(f"""
            CREATE TABLE {_LOTES} (
                lote_id VARCHAR NOT NULL, marcador VARCHAR NOT NULL, ordem_aplicacao BIGINT NOT NULL,
                fotografia_anterior VARCHAR, fotografia_candidata VARCHAR NOT NULL, sha256_delta VARCHAR NOT NULL,
                insercoes BIGINT NOT NULL, atualizacoes BIGINT NOT NULL, exclusoes BIGINT NOT NULL,
                instante_vigencia TIMESTAMPTZ NOT NULL
            )
        """)
        identidade = str(uuid4())
        conexao.execute(f"INSERT INTO {_CONTROLE} VALUES (?, ?, ?)", [identidade, fonte, ambiente])
        return identidade


def _assinatura(lote: Lote) -> tuple:
    assert lote.contagens is not None
    return (
        lote.geracao_base + 1,
        lote.fotografia_anterior,
        lote.fotografia_candidata,
        lote.sha256_delta,
        lote.contagens["INSERT"],
        lote.contagens["UPDATE"],
        lote.contagens["DELETE"],
    )


def _consultar_marcador(conexao: duckdb.DuckDBPyConnection, lote: Lote) -> str | None:
    linhas = conexao.execute(
        f"""
        SELECT marcador, ordem_aplicacao, fotografia_anterior, fotografia_candidata, sha256_delta,
               insercoes, atualizacoes, exclusoes
        FROM {_LOTES} WHERE lote_id = ?
    """,
        [lote.id],
    ).fetchall()
    if not linhas:
        return None
    if len(linhas) != 1 or linhas[0][1:] != _assinatura(lote):
        raise ValueError("Marcador DuckLake incompatível com o lote do manifesto")
    return linhas[0][0]


def _gravar_marcador(conexao: duckdb.DuckDBPyConnection, lote: Lote, vigencia: datetime) -> None:
    conexao.execute(
        f"INSERT INTO {_LOTES} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            lote.id,
            str(uuid4()),
            *_assinatura(lote),
            vigencia,
        ],
    )


def _conferir_base_catalogo(conexao: duckdb.DuckDBPyConnection, lote: Lote) -> tuple | None:
    anterior = conexao.execute(f"""
        SELECT ordem_aplicacao, fotografia_candidata, instante_vigencia FROM {_LOTES}
        ORDER BY ordem_aplicacao DESC LIMIT 1
    """).fetchone()
    base = (0, None) if anterior is None else anterior[:2]
    if base != (lote.geracao_base, lote.fotografia_anterior):
        raise ValueError("Geração ou fotografia-base do catálogo diverge do manifesto")
    return anterior


def _gravar_lote(conexao: duckdb.DuckDBPyConnection, lote: Lote, observacao_id: str, observado_em: datetime) -> None:
    assert lote.caminho_delta is not None
    # O hash, esquema e totais foram verificados antes da leitura desta mesma cópia local.
    conexao.read_parquet(str(lote.caminho_delta), hive_partitioning=False).create_view("delta_catmat")
    with _transacao(conexao):
        if _consultar_marcador(conexao, lote) is not None:
            return
        anterior = _conferir_base_catalogo(conexao, lote)
        total, unicos, invalidos = conexao.execute("""
            SELECT count(*), count(DISTINCT codigoItem), count(*) FILTER (WHERE codigoItem <= 0) FROM delta_catmat
        """).fetchone()
        if total != unicos or invalidos:
            raise ValueError("Delta CATMAT contém chaves nulas, repetidas ou inválidas")
        if anterior is None:
            vigencia = observado_em
        else:
            vigencia = max(observado_em, anterior[2] + timedelta(microseconds=1))
        conexao.execute(
            f"""
            INSERT INTO {_EVENTOS}
            SELECT *, ?, ?, ?, ?, ?, ?, ? FROM delta_catmat
        """,
            [lote.id, lote.geracao_base + 1, lote.fonte, lote.ambiente, observacao_id, observado_em, vigencia],
        )
        _gravar_marcador(conexao, lote, vigencia)


def aplicar_lote_local(
    manifesto: Path, catalogo: Path, dados: Path, *, lote_id: str, fonte: str, ambiente: str
) -> ReferenciaAplicada:
    """Aplica um lote liberado ou reconcilia seu marcador no mesmo DuckLake local."""
    with Manifesto(manifesto) as banco, TemporaryDirectory(prefix="catmat-aplicar-", dir=dados) as temporario:
        lote = banco.consultar_lote(lote_id)
        if (lote.fonte, lote.ambiente) != (fonte, ambiente):
            raise ValueError("Fonte ou ambiente do lote diverge do destino solicitado")
        if lote.estado not in ("pronto", "em_aplicacao", "aplicado"):
            raise ValueError(f"Lote {lote.id} não está liberado para aplicação: {lote.estado}")
        if lote.estado != "pronto" and lote.catalogo_id is None:
            raise ValueError("O lote está vinculado a uma aplicação de outro modo")

        with abrir_catalogo_local(catalogo, dados) as conexao:
            catalogo_id = _identificar_catalogo(conexao, fonte, ambiente)
            if lote.catalogo_id is not None and lote.catalogo_id != catalogo_id:
                raise ValueError("Efeito incerto: a aplicação foi iniciada em outro catálogo DuckLake")
            marcador = _consultar_marcador(conexao, lote)
            if marcador is not None and lote.estado == "pronto":
                raise ValueError("Marcador do catálogo já existe sem início registrado no manifesto")
            if marcador is None:
                if lote.estado == "aplicado":
                    raise ValueError("Efeito incerto: o marcador confirmado não está no catálogo")
                _conferir_base_catalogo(conexao, lote)
                _verificar_delta(lote, Path(temporario))
                observacao_id, observado_em = banco.observacao_do_lote(lote.id)
                banco.iniciar_aplicacao(lote.id, catalogo_id=catalogo_id)
                _gravar_lote(conexao, lote, observacao_id, observado_em)

        # Reabre o catálogo e consulta a prova persistida após o commit.
        with abrir_catalogo_local(catalogo, dados) as conexao:
            identidade = conexao.execute(f"SELECT id, fonte, ambiente FROM {_CONTROLE}").fetchall()
            if identidade != [(catalogo_id, fonte, ambiente)]:
                raise ValueError("Efeito incerto: a identidade do catálogo mudou após a aplicação")
            marcador = _consultar_marcador(conexao, lote)
            if marcador is None:
                raise ValueError("Efeito incerto: marcador ausente após a aplicação")
        return banco.confirmar_aplicacao_catalogo(lote.id, catalogo_id=catalogo_id, marcador=marcador)


def resolver_target_local(pasta_profiles: Path, target: str, *, profile: str = "colibri") -> ConfigTarget:
    """Valida o destino CATMAT local sem abrir o catálogo ou o manifesto."""
    destino = carregar_config_target(
        str(pasta_profiles), profile, target, usar_ultimo=False, exigir_catalogo=False, somente_local=True
    )
    if destino.alias != "lake":
        raise ValueError("O target local do CATMAT deve anexar o catálogo com alias 'lake'")
    if not Path(destino.data_path).is_dir():
        raise ValueError(f"O diretório de dados local do target deve existir: {destino.data_path}")
    return destino


def aplicar_lote_do_target_local(
    manifesto: Path,
    *,
    pasta_profiles: Path,
    target: str,
    lote_id: str,
    fonte: str,
    profile: str = "colibri",
) -> ReferenciaAplicada:
    """Aplica um lote liberado no catálogo local do target explícito."""
    destino = resolver_target_local(pasta_profiles, target, profile=profile)
    return aplicar_lote_local(
        manifesto,
        Path(destino.catalogo),
        Path(destino.data_path),
        lote_id=lote_id,
        fonte=fonte,
        ambiente=destino.target,
    )
