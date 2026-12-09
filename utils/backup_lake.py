"""Backup de tabelas e views do lake: cópias em um schema próprio do catálogo DuckLake.

- Uma tabela vira uma tabela comum (`CREATE TABLE ... AS SELECT`), com os próprios
  parquets, então sobrevive à expiração de snapshots e ao `colibri lake maintenance`.
- Uma view vira uma view no schema de backup, com as tabelas das quais ela depende
  copiadas junto, e a definição reescrita para ler as cópias. Views que dependem de
  outras views são tratadas de forma recursiva.
- Alternativamente (`views_como_tabela`), uma view pedida vira uma tabela com o resultado
  atual da consulta, sem copiar as tabelas de que depende.

Todas as tabelas de um mesmo backup são lidas da mesma versão (snapshot) do catálogo e
gravadas numa única transação: ou entram todas, ou nenhuma. As views são recriadas com
a definição atual, mesmo quando se pede uma versão antiga das tabelas.
"""

import json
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
# CREATE VIEW schema.nome [(colunas)] AS <consulta>;  (forma normalizada por duckdb_views())
_REGEX_VIEW = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+\S+?\s*(?P<colunas>\([^)]*\))?\s*AS\s+(?P<corpo>.*?)\s*;?\s*$",
    re.IGNORECASE | re.DOTALL,
)


@dataclass(frozen=True)
class ItemBackup:
    """Uma tabela a copiar: de onde vem e como o backup se chama."""

    tabela: str
    schema_origem: str
    destino: str
    motivo: str = "pedida"
    de_view: bool = False  # a origem é uma view, gravada como tabela (resultado atual da consulta)


@dataclass(frozen=True)
class ViewBackup:
    """Uma view a recriar no schema de backup, lendo as cópias das tabelas."""

    view: str
    schema_origem: str
    destino: str
    colunas: str  # lista de colunas da view original, como "(a, b)", ou ""
    consulta: str  # consulta já reescrita para ler os backups
    motivo: str = "pedida"


@dataclass(frozen=True)
class Plano:
    """O que um backup vai fazer, já resolvido contra o catálogo."""

    itens: list[ItemBackup]
    views: list[ViewBackup]
    ausentes: list[str]
    externas: list[str]  # leituras fora do catálogo (arquivos, outros bancos), mantidas como estão
    conflitos: list[str]
    versao: int
    schema_backup: str


def sufixo_padrao(agora: datetime, versao: int) -> str:
    """Sufixo dos backups: a data e a versão do catálogo copiada, no formato AAAA_MM_DD_v<versão>."""
    return f"{agora.strftime('%Y_%m_%d')}_v{versao}"


_CAMADAS = ("stg_", "int_", "mrt_")


def ordem_camada(nome: str) -> tuple[int, str]:
    """Chave de ordenação para exibir stg, depois int, depois mrt (e o resto), cada grupo em ordem alfabética."""
    for posicao, prefixo in enumerate(_CAMADAS):
        if nome.startswith(prefixo):
            return posicao, nome
    return len(_CAMADAS), nome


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


def _objetos(con, schema_backup: str) -> tuple[dict[tuple[str, str], str], dict[str, str]]:
    """Tabelas e views do catálogo fora do schema de backup.

    Devolve (schema, nome) -> tipo e nome -> schema. Com o mesmo nome em mais de um
    schema, vale o primeiro na ordem de schema decrescente, a mesma regra do
    `colibri lake drop-table`.
    """
    linhas = con.execute(
        """
        SELECT table_name, table_schema, table_type
        FROM information_schema.tables
        WHERE table_catalog = ? AND table_schema != ?
        ORDER BY table_schema DESC
        """,
        [CATALOGO, schema_backup],
    ).fetchall()
    por_chave = {(schema, nome): tipo for nome, schema, tipo in linhas}
    por_nome: dict[str, str] = {}
    for nome, schema, _ in linhas:
        por_nome.setdefault(nome, schema)
    return por_chave, por_nome


def _definicao_view(con, schema: str, nome: str) -> tuple[str, str]:
    """(lista de colunas, consulta) da view, a partir do SQL normalizado pelo DuckDB."""
    linha = con.execute(
        "SELECT sql FROM duckdb_views() WHERE database_name = ? AND schema_name = ? AND view_name = ?",
        [CATALOGO, schema, nome],
    ).fetchone()
    achado = _REGEX_VIEW.match(linha[0]) if linha else None
    if not achado:
        raise ValueError(f"Não foi possível ler a definição da view {schema}.{nome}")
    return achado.group("colunas") or "", achado.group("corpo")


def _serializar(con, consulta: str) -> dict:
    arvore = json.loads(con.execute("SELECT json_serialize_sql(?)", [consulta]).fetchone()[0])
    if arvore.get("error"):
        raise ValueError(f"Não foi possível analisar a consulta da view: {arvore.get('error_message')}")
    return arvore


def _nos_de_tabela(arvore: dict) -> tuple[list[dict], list[dict]]:
    """Nós de tabela (sem as referências a CTEs) e de funções de tabela da consulta."""
    ctes: set[str] = set()
    tabelas: list[dict] = []
    funcoes: list[dict] = []

    def percorrer(no):
        if isinstance(no, dict):
            if "cte_map" in no:
                ctes.update(e["key"] for e in no["cte_map"].get("map", []))
            if no.get("type") == "BASE_TABLE":
                tabelas.append(no)
            elif no.get("type") == "TABLE_FUNCTION":
                funcoes.append(no)
            for valor in no.values():
                percorrer(valor)
        elif isinstance(no, list):
            for item in no:
                percorrer(item)

    percorrer(arvore)
    reais = [
        n for n in tabelas if not (n["catalog_name"] == "" and n["schema_name"] == "" and n["table_name"] in ctes)
    ]
    return reais, funcoes


def planejar(
    con,
    nomes: list[str],
    schema_backup: str,
    sufixo: str,
    versao: int | None = None,
    views_como_tabela: bool = False,
) -> Plano:
    """Resolve as tabelas e views pedidas, as dependências das views e os backups já existentes.

    Com `views_como_tabela`, as views pedidas viram tabelas com o resultado atual da consulta
    e suas dependências não são copiadas. Como uma view não tem versões, isso não combina com
    uma `versao` anterior à atual.
    """
    if views_como_tabela and versao is not None and versao != versao_atual(con):
        raise ValueError("Views gravadas como tabela refletem a versão atual do catálogo: não use --versao")
    por_chave, por_nome = _objetos(con, schema_backup)
    existentes = {
        nome
        for (nome,) in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_catalog = ? AND table_schema = ?",
            [CATALOGO, schema_backup],
        ).fetchall()
    }

    ausentes: list[str] = []
    externas: list[str] = []
    pedidas: set[tuple[str, str]] = set()
    usadas_por: dict[tuple[str, str], list[str]] = {}
    tabelas: list[tuple[str, str]] = []
    views: dict[
        tuple[str, str], tuple[str, str]
    ] = {}  # chave -> (colunas, consulta reescrita), em ordem de dependência
    visitados: set[tuple[str, str]] = set()
    materializadas: set[tuple[str, str]] = set()

    def visitar(schema: str, nome: str, por: str | None):
        chave = (schema, nome)
        if por:
            usadas_por.setdefault(chave, []).append(por)
        if chave in visitados:
            return
        visitados.add(chave)

        if por_chave[chave] != "VIEW":
            tabelas.append(chave)
            return
        if views_como_tabela:  # só as pedidas chegam aqui: nada é percorrido nas dependências
            tabelas.append(chave)
            materializadas.add(chave)
            return

        colunas, consulta = _definicao_view(con, schema, nome)
        arvore = _serializar(con, consulta)
        nos, funcoes = _nos_de_tabela(arvore)
        for _ in funcoes:
            externas.append(f"{schema}.{nome} lê de uma função de tabela (arquivo externo); a leitura é mantida")

        for no in nos:
            if no["catalog_name"] not in ("", CATALOGO):
                externas.append(
                    f"{schema}.{nome} lê de {no['catalog_name']}.{no['table_name']}, fora do lake; mantido"
                )
                continue
            dep_schema = no["schema_name"] or por_nome.get(no["table_name"])
            if (dep_schema, no["table_name"]) not in por_chave:
                raise ValueError(f"A view {schema}.{nome} depende de {no['table_name']}, que não está no catálogo")
            visitar(dep_schema, no["table_name"], f"{schema}.{nome}")
            if not no["alias"]:  # mantém válidas as colunas qualificadas pelo nome original
                no["alias"] = no["table_name"]
            no["catalog_name"] = CATALOGO
            no["schema_name"] = schema_backup
            no["table_name"] = nome_backup(no["table_name"], sufixo)

        reescrita = con.execute("SELECT json_deserialize_sql(?)", [json.dumps(arvore)]).fetchone()[0]
        views[chave] = (colunas, reescrita)

    for nome in dict.fromkeys(nomes):  # sem repetidos, mantendo a ordem
        if nome not in por_nome:
            ausentes.append(nome)
            continue
        pedidas.add((por_nome[nome], nome))
        visitar(por_nome[nome], nome, None)

    def motivo(chave):
        if chave in pedidas:
            return "pedida"
        return "dependência de " + ", ".join(dict.fromkeys(usadas_por[chave]))

    itens = [ItemBackup(t, s, nome_backup(t, sufixo), motivo((s, t)), (s, t) in materializadas) for s, t in tabelas]
    lista_views = [
        ViewBackup(v, s, nome_backup(v, sufixo), colunas, consulta, motivo((s, v)))
        for (s, v), (colunas, consulta) in views.items()
    ]

    destinos = [i.destino for i in itens] + [v.destino for v in lista_views]
    repetidos = {d for d in destinos if destinos.count(d) > 1}
    if repetidos:
        raise ValueError(
            f"Objetos de schemas diferentes teriam o mesmo nome de backup: {', '.join(sorted(repetidos))}"
        )

    return Plano(
        itens=itens,
        views=lista_views,
        ausentes=ausentes,
        externas=externas,
        conflitos=[d for d in destinos if d in existentes],
        versao=versao if versao is not None else versao_atual(con),
        schema_backup=schema_backup,
    )


def executar(con, plano: Plano, substituir: bool = False) -> None:
    """Cria o schema de backup, copia as tabelas e recria as views, tudo numa única transação."""
    criar_tabela = "CREATE OR REPLACE TABLE" if substituir else "CREATE TABLE"
    criar_view = "CREATE OR REPLACE VIEW" if substituir else "CREATE VIEW"
    con.execute("BEGIN")
    try:
        con.execute(f'CREATE SCHEMA IF NOT EXISTS {CATALOGO}."{plano.schema_backup}"')
        for item in plano.itens:
            versao = "" if item.de_view else f" AT (VERSION => {plano.versao})"  # view não tem versões
            con.execute(
                f'{criar_tabela} {CATALOGO}."{plano.schema_backup}"."{item.destino}" AS '
                f'SELECT * FROM {CATALOGO}."{item.schema_origem}"."{item.tabela}"{versao}'
            )
        for view in plano.views:  # já em ordem de dependência
            colunas = f" {view.colunas}" if view.colunas else ""
            con.execute(
                f'{criar_view} {CATALOGO}."{plano.schema_backup}"."{view.destino}"{colunas} AS {view.consulta}'
            )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise


def contar_linhas(con, plano: Plano) -> dict[str, int]:
    """Linhas de cada backup criado (tabelas e views), para conferência."""
    destinos = [i.destino for i in plano.itens] + [v.destino for v in plano.views]
    return {
        destino: con.execute(f'SELECT count(*) FROM {CATALOGO}."{plano.schema_backup}"."{destino}"').fetchone()[0]
        for destino in destinos
    }
