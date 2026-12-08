"""
Extração da NCM (Nomenclatura Comum do Mercosul) da API pública do Siscomex.

A API devolve sempre a NCM inteira. Este módulo a compara com o estado que está no
lake e devolve só o delta, um registro por código que mudou:

  - inclusão: código que não existia (ou tinha sido excluído) e agora existe;
  - alteração: código cuja descrição mudou;
  - exclusão: código que existia e deixou de vir na API (excluido = true).

O estado do lake é a última linha de cada código em stg_ncm__mudancas_codigos, que é o
próprio histórico de deltas: não há manifesto, hash nem arquivo de controle à parte.
A hierarquia (nível, capítulo, caminho) não é gravada: é derivada do código nos
modelos intermediate, para que a mudança na descrição de um capítulo não gere
uma alteração em cada um dos seus descendentes.

Uso: chamado por ingestion.ncm.pipeline.
"""

import logging
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path

import duckdb

import utils.carregar_json_da_url as cju
import utils.configurar_logging as log

log.setup_logging()
logger = logging.getLogger(__name__)

NCM_URL = "https://portalunico.siscomex.gov.br/classif/api/publico/nomenclatura/download/json"
TIMEOUT_API = 120  # segundos; a resposta tem alguns MB

# A NCM tem cerca de 15 mil códigos. Uma resposta bem menor que isso não é uma NCM
# nova, é uma resposta quebrada, e gravá-la como delta excluiria milhares de códigos.
MINIMO_CODIGOS = 10_000

TABELA_ESTADO = "lake.main_staging.stg_ncm__mudancas_codigos"


def baixar_ncm() -> list[tuple[str, str]]:
    """Baixa a NCM e devolve os pares (codigo, descricao), um por código"""
    dados = cju.carregar_json_da_url(NCM_URL, timeout=TIMEOUT_API)
    # Em manutenção, a API redireciona para um JSON de aviso, sem Nomenclaturas
    if not isinstance(dados, dict) or not isinstance(dados.get("Nomenclaturas"), list):
        raise ValueError(f"Resposta inesperada da API da NCM: {str(dados)[:300]}")
    return validar(achatar(dados["Nomenclaturas"]))


def achatar(nomenclaturas: Iterable[dict]) -> list[tuple[str, str]]:
    """Achata a lista da API (que pode trazer filhos em NomenclaturaFilha) em (codigo, descricao)"""
    codigos: dict[str, str] = {}

    def visitar(itens: Iterable[dict]) -> None:
        for item in itens:
            codigo = str(item["Codigo"]).strip()
            if codigo in codigos:
                logger.warning("Código NCM repetido na API, mantida a primeira ocorrência: %s", codigo)
            else:
                codigos[codigo] = str(item["Descricao"]).strip()
            visitar(item.get("NomenclaturaFilha") or [])

    visitar(nomenclaturas)
    return sorted(codigos.items())


def validar(ncm: list[tuple[str, str]]) -> list[tuple[str, str]]:
    if len(ncm) < MINIMO_CODIGOS:
        raise ValueError(f"A API devolveu {len(ncm)} códigos NCM; o mínimo esperado é {MINIMO_CODIGOS}.")
    return ncm


def tem_estado(con: duckdb.DuckDBPyConnection) -> bool:
    """stg_ncm__mudancas_codigos existe no lake, com a coluna excluido?

    Falso num lake novo e no lake que só tem a stg_ncm antiga (um snapshot inteiro por
    carga), que este modelo substituiu: nos dois casos a carga é completa."""
    catalogo, schema, tabela = TABELA_ESTADO.split(".")
    return bool(
        con.execute(
            """
            SELECT count(*) FROM duckdb_columns()
            WHERE database_name = ? AND schema_name = ? AND table_name = ? AND column_name = 'excluido'
            """,
            [catalogo, schema, tabela],
        ).fetchone()[0]
    )


SQL_DELTA = """
    WITH atual AS (
        SELECT codigo, descricao
        FROM {estado}
        QUALIFY row_number() OVER (PARTITION BY codigo ORDER BY extraido_em DESC) = 1
            AND NOT excluido
    )
    SELECT n.codigo, n.descricao, false AS excluido
    FROM ncm_api AS n
    LEFT JOIN atual AS a USING (codigo)
    WHERE a.descricao IS DISTINCT FROM n.descricao
    UNION ALL
    SELECT a.codigo, NULL AS descricao, true AS excluido
    FROM atual AS a
    ANTI JOIN ncm_api AS n USING (codigo)
"""


def gravar_delta(
    con: duckdb.DuckDBPyConnection,
    ncm: list[tuple[str, str]],
    destino: Path,
    estado: str | None = TABELA_ESTADO,
    extraido_em: datetime | None = None,
) -> dict[str, int]:
    """Grava em `destino` (parquet) o delta entre `ncm` e o `estado` e devolve as contagens.

    `estado` é uma tabela com codigo, descricao, excluido e extraido_em
    (como stg_ncm__mudancas_codigos).

    Com estado=None, compara com um estado vazio: todo código é uma inclusão.
    Não grava nada se não houver delta."""
    extraido_em = extraido_em or datetime.now(UTC)
    con.execute("CREATE OR REPLACE TEMP TABLE ncm_api (codigo VARCHAR PRIMARY KEY, descricao VARCHAR)")
    con.executemany("INSERT INTO ncm_api VALUES (?, ?)", ncm)
    if estado is None:
        con.execute(
            "CREATE OR REPLACE TEMP TABLE estado_vazio "
            "(codigo VARCHAR, descricao VARCHAR, excluido BOOLEAN, extraido_em TIMESTAMPTZ)"
        )
        estado = "estado_vazio"

    con.execute(
        f"CREATE OR REPLACE TEMP TABLE ncm_delta AS "
        f"SELECT *, ?::TIMESTAMPTZ AS extraido_em FROM ({SQL_DELTA.format(estado=estado)})",
        [extraido_em],
    )
    novos, excluidos = con.execute(
        "SELECT count(*) FILTER (NOT excluido), count(*) FILTER (excluido) FROM ncm_delta"
    ).fetchone()
    if novos or excluidos:
        con.execute(f"COPY ncm_delta TO '{str(destino).replace(chr(39), chr(39) * 2)}' (FORMAT parquet)")
    return {"incluidos_ou_alterados": novos, "excluidos": excluidos}
