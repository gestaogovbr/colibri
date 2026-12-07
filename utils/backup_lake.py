"""Backup de tabelas do lake: cópias em um schema próprio do catálogo DuckLake.

Cada backup é uma tabela comum (`CREATE TABLE ... AS SELECT`), com os próprios
parquets, então sobrevive à expiração de snapshots e ao `colibri lake maintenance`.
Todas as tabelas de um mesmo backup são lidas da mesma versão (snapshot) do
catálogo e gravadas numa única transação: ou entram todas, ou nenhuma.

Views não têm dados próprios e são ignoradas.
"""

import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from utils.constantes import DBT_DIR

SCHEMA_BACKUP_PADRAO = "backups"
CATALOGO = "lake"

# Pipeline da CLI -> tag dbt dos seus modelos (config(tags=[...]) nos arquivos .sql)
TAGS_PIPELINES = {
    "ncm": "ncm",
    "pncp-comprasgov": "comprasgov",
    "catmats": "catmats",
    "nfe-cgu": "nfe_cgu",
    "margem-preferencia": "margem_preferencia",
    "tradutor-catmat-ncm": "tradutor_catmat_ncm",
}

_REGEX_TAGS = re.compile(r"tags\s*=\s*\[([^\]]*)\]")


@dataclass(frozen=True)
class ItemBackup:
    """Uma tabela a copiar: de onde vem e como o backup se chama."""

    tabela: str
    schema_origem: str
    destino: str


@dataclass(frozen=True)
class Plano:
    """O que um backup vai fazer, já resolvido contra o catálogo."""

    itens: list[ItemBackup]
    views: list[str]
    ausentes: list[str]
    conflitos: list[str]
    versao: int
    schema_backup: str


def sufixo_padrao(agora: datetime) -> str:
    """Sufixo de data dos backups, no formato AAAA_MM_DD."""
    return agora.strftime("%Y_%m_%d")


def nome_backup(tabela: str, sufixo: str) -> str:
    return f"{tabela}__{sufixo}"


def modelos_do_pipeline(pipeline: str, pasta_modelos: Path | None = None) -> list[str]:
    """Nomes dos modelos dbt marcados com a tag do pipeline, em ordem alfabética."""
    if pipeline not in TAGS_PIPELINES:
        raise KeyError(f"Pipeline desconhecido: {pipeline}")
    tag = TAGS_PIPELINES[pipeline]
    pasta = pasta_modelos or Path(DBT_DIR) / "modelos"

    modelos = []
    for arquivo in sorted(pasta.rglob("*.sql")):
        achado = _REGEX_TAGS.search(arquivo.read_text(encoding="utf-8"))
        if achado and tag in re.findall(r"""['"]([^'"]+)['"]""", achado.group(1)):
            modelos.append(arquivo.stem)
    return modelos


def versao_atual(con) -> int:
    """Último snapshot do catálogo."""
    return con.execute(f"SELECT max(snapshot_id) FROM ducklake_snapshots('{CATALOGO}')").fetchone()[0]


def _objetos(con, schema_backup: str) -> dict[str, tuple[str, str]]:
    """Tabelas e views do catálogo fora do schema de backup: nome -> (schema, tipo)."""
    linhas = con.execute(
        """
        SELECT table_name, table_schema, table_type
        FROM information_schema.tables
        WHERE table_catalog = ? AND table_schema != ?
        ORDER BY table_schema DESC
        """,
        [CATALOGO, schema_backup],
    ).fetchall()
    # Com o mesmo nome em mais de um schema, vale o primeiro na ordem acima (schema decrescente),
    # a mesma regra do `colibri lake drop-table`.
    objetos: dict[str, tuple[str, str]] = {}
    for nome, schema, tipo in linhas:
        objetos.setdefault(nome, (schema, tipo))
    return objetos


def planejar(con, tabelas: list[str], schema_backup: str, sufixo: str, versao: int | None = None) -> Plano:
    """Resolve as tabelas no catálogo e detecta ausências, views e backups já existentes."""
    objetos = _objetos(con, schema_backup)
    existentes = {
        nome
        for (nome,) in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_catalog = ? AND table_schema = ?",
            [CATALOGO, schema_backup],
        ).fetchall()
    }

    itens, views, ausentes, conflitos = [], [], [], []
    for tabela in dict.fromkeys(tabelas):  # sem repetidos, mantendo a ordem
        if tabela not in objetos:
            ausentes.append(tabela)
            continue
        schema, tipo = objetos[tabela]
        if tipo == "VIEW":
            views.append(tabela)
            continue
        destino = nome_backup(tabela, sufixo)
        if destino in existentes:
            conflitos.append(destino)
        itens.append(ItemBackup(tabela, schema, destino))

    return Plano(
        itens=itens,
        views=views,
        ausentes=ausentes,
        conflitos=conflitos,
        versao=versao if versao is not None else versao_atual(con),
        schema_backup=schema_backup,
    )


def executar(con, plano: Plano, substituir: bool = False) -> None:
    """Cria o schema de backup e copia cada tabela, tudo numa única transação."""
    criar = "CREATE OR REPLACE TABLE" if substituir else "CREATE TABLE"
    con.execute("BEGIN")
    try:
        con.execute(f'CREATE SCHEMA IF NOT EXISTS {CATALOGO}."{plano.schema_backup}"')
        for item in plano.itens:
            con.execute(
                f'{criar} {CATALOGO}."{plano.schema_backup}"."{item.destino}" AS '
                f'SELECT * FROM {CATALOGO}."{item.schema_origem}"."{item.tabela}" AT (VERSION => {plano.versao})'
            )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise


def contar_linhas(con, plano: Plano) -> dict[str, int]:
    """Linhas de cada backup criado, para conferência."""
    return {
        item.destino: con.execute(
            f'SELECT count(*) FROM {CATALOGO}."{plano.schema_backup}"."{item.destino}"'
        ).fetchone()[0]
        for item in plano.itens
    }
