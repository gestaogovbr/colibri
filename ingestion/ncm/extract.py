"""
Extração da NCM (Nomenclatura Comum do Mercosul) da API pública do Siscomex.

A API devolve sempre a NCM inteira. Este módulo a compara com o estado que está no
lake e devolve só o delta, um registro por código que mudou:

  - inclusão: código que não existia (ou tinha sido excluído) e agora existe;
  - alteração: código em que algum campo mudou (descrição, datas de vigência ou ato);
  - exclusão: código que existia e deixou de vir na API (excluido = true).

O estado do lake é a última linha de cada código em stg_ncm__mudancas_codigos, que é o
próprio histórico de deltas: não há manifesto, hash nem arquivo de controle à parte.
O código é gravado só com os algarismos (ex. 01012100), que é a chave em todo o lake;
o código com pontos, como vem da API (ex. 0101.21.00), fica em codigo_formatado, para
exibição. A hierarquia (nível, capítulo, caminho) não é gravada: é derivada do código nos
modelos intermediate, para que a mudança na descrição de um capítulo não gere
uma alteração em cada um dos seus descendentes.

Uso: chamado por ingestion.ncm.pipeline.
"""

import logging
import re
from collections.abc import Iterable
from datetime import UTC, date, datetime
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

# Campos de cada código, na ordem das tuplas devolvidas por achatar e das colunas do
# delta: chave no JSON da API, coluna no lake e tipo no DuckDB. O código, só com os
# algarismos, vem antes deles.
CAMPOS = [
    ("Codigo", "codigo_formatado", "VARCHAR"),
    ("Descricao", "descricao", "VARCHAR"),
    ("Data_Inicio", "data_inicio", "DATE"),
    ("Data_Fim", "data_fim", "DATE"),
    ("Tipo_Ato_Ini", "tipo_ato_inicio", "VARCHAR"),
    ("Numero_Ato_Ini", "numero_ato_inicio", "VARCHAR"),
    ("Ano_Ato_Ini", "ano_ato_inicio", "INTEGER"),
]
COLUNAS = [coluna for _, coluna, _ in CAMPOS]

Codigo = tuple[str, str, str, date, date, str, str, int]


def baixar_ncm() -> list[Codigo]:
    """Baixa a NCM e devolve um registro por código: o código seguido dos CAMPOS"""
    dados = cju.carregar_json_da_url(NCM_URL, timeout=TIMEOUT_API)
    # Em manutenção, a API redireciona para um JSON de aviso, sem Nomenclaturas
    if not isinstance(dados, dict) or not isinstance(dados.get("Nomenclaturas"), list):
        raise ValueError(f"Resposta inesperada da API da NCM: {str(dados)[:300]}")
    return validar(achatar(dados["Nomenclaturas"]))


def _data(valor) -> date:
    """Data da API, no formato DD/MM/AAAA"""
    return datetime.strptime(str(valor).strip(), "%d/%m/%Y").date()


CONVERSORES = {"VARCHAR": lambda valor: str(valor).strip(), "DATE": _data, "INTEGER": int}


def _converter(item: dict) -> Codigo:
    """Converte um item da API num registro: o código sem pontos seguido dos CAMPOS.

    Um campo ausente ou fora do formato levanta erro: uma resposta assim não é gravada."""
    try:
        campos = tuple(CONVERSORES[tipo](item[chave]) for chave, _, tipo in CAMPOS)
        codigo = campos[0].replace(".", "")
        if not re.fullmatch(r"[0-9]+", codigo):
            raise ValueError(f"código com caracteres além de algarismos e pontos: {campos[0]!r}")
        return (codigo, *campos)
    except (KeyError, TypeError, ValueError) as e:
        raise ValueError(f"Item da NCM fora do formato esperado ({e!r}): {str(item)[:300]}") from e


def achatar(nomenclaturas: Iterable[dict]) -> list[Codigo]:
    """Achata a lista da API (que pode trazer filhos em NomenclaturaFilha) em registros por código"""
    codigos: dict[str, Codigo] = {}

    def visitar(itens: Iterable[dict]) -> None:
        for item in itens:
            registro = _converter(item)
            if registro[0] in codigos:
                logger.warning("Código NCM repetido na API, mantida a primeira ocorrência: %s", registro[0])
            else:
                codigos[registro[0]] = registro
            visitar(item.get("NomenclaturaFilha") or [])

    visitar(nomenclaturas)
    return sorted(codigos.values())


def validar(ncm: list[Codigo]) -> list[Codigo]:
    if len(ncm) < MINIMO_CODIGOS:
        raise ValueError(f"A API devolveu {len(ncm)} códigos NCM; o mínimo esperado é {MINIMO_CODIGOS}.")
    return ncm


def tem_estado(con: duckdb.DuckDBPyConnection) -> bool:
    """stg_ncm__mudancas_codigos existe no lake, com todas as colunas atuais?

    Falso num lake novo, no lake que só tem a stg_ncm antiga (um snapshot inteiro por
    carga) e no lake cuja stg_ncm__mudancas_codigos é anterior às colunas de vigência e
    ato: em todos esses casos a carga é completa e substitui a tabela."""
    catalogo, schema, tabela = TABELA_ESTADO.split(".")
    necessarias = ["codigo", *COLUNAS, "excluido", "extraido_em"]
    encontradas = con.execute(
        """
        SELECT count(*) FROM duckdb_columns()
        WHERE database_name = ? AND schema_name = ? AND table_name = ? AND list_contains(?, column_name)
        """,
        [catalogo, schema, tabela, necessarias],
    ).fetchone()[0]
    return encontradas == len(necessarias)


# Inclusões e alterações: códigos da API cujo registro não é igual ao vigente no lake
# (EXCEPT compara todos os campos e trata nulos como iguais). Exclusões: códigos
# vigentes no lake que deixaram de vir na API, com os campos nulos.
SQL_DELTA = """
    WITH atual AS (
        SELECT codigo, {colunas}
        FROM {estado}
        QUALIFY row_number() OVER (PARTITION BY codigo ORDER BY extraido_em DESC) = 1
            AND NOT excluido
    )
    SELECT *, false AS excluido
    FROM (
        SELECT codigo, {colunas} FROM ncm_api
        EXCEPT
        SELECT codigo, {colunas} FROM atual
    )
    UNION ALL
    SELECT a.codigo, {nulos}, true AS excluido
    FROM atual AS a
    ANTI JOIN ncm_api AS n USING (codigo)
"""


def gravar_delta(
    con: duckdb.DuckDBPyConnection,
    ncm: list[Codigo],
    destino: Path,
    estado: str | None = TABELA_ESTADO,
    extraido_em: datetime | None = None,
) -> dict[str, int]:
    """Grava em `destino` (parquet) o delta entre `ncm` e o `estado` e devolve as contagens.

    `estado` é uma tabela com codigo, as COLUNAS, excluido e extraido_em
    (como stg_ncm__mudancas_codigos).

    Com estado=None, compara com um estado vazio: todo código é uma inclusão.
    Não grava nada se não houver delta."""
    extraido_em = extraido_em or datetime.now(UTC)
    definicoes = ", ".join(f"{coluna} {tipo}" for _, coluna, tipo in CAMPOS)
    con.execute(f"CREATE OR REPLACE TEMP TABLE ncm_api (codigo VARCHAR PRIMARY KEY, {definicoes})")
    con.executemany(f"INSERT INTO ncm_api VALUES ({', '.join(['?'] * (len(CAMPOS) + 1))})", ncm)
    if estado is None:
        con.execute(
            "CREATE OR REPLACE TEMP TABLE estado_vazio "
            f"(codigo VARCHAR, {definicoes}, excluido BOOLEAN, extraido_em TIMESTAMPTZ)"
        )
        estado = "estado_vazio"

    sql_delta = SQL_DELTA.format(
        estado=estado,
        colunas=", ".join(COLUNAS),
        nulos=", ".join(f"NULL::{tipo} AS {coluna}" for _, coluna, tipo in CAMPOS),
    )
    con.execute(
        f"CREATE OR REPLACE TEMP TABLE ncm_delta AS SELECT *, ?::TIMESTAMPTZ AS extraido_em FROM ({sql_delta})",
        [extraido_em],
    )
    novos, excluidos = con.execute(
        "SELECT count(*) FILTER (NOT excluido), count(*) FILTER (excluido) FROM ncm_delta"
    ).fetchone()
    if novos or excluidos:
        con.execute(f"COPY ncm_delta TO '{str(destino).replace(chr(39), chr(39) * 2)}' (FORMAT parquet)")
    return {"incluidos_ou_alterados": novos, "excluidos": excluidos}
