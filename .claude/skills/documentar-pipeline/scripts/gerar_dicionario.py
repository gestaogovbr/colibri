"""Gera o dicionário de dados de um pipeline a partir dos .yml do dbt, para incluir no livro.

Para cada modelo da fonte (os .sql em dbt/modelos/<camada>/<fonte>/), escreve a descrição
do modelo, os testes do modelo e uma tabela com cada coluna: nome, tipo (opcional),
descrição e testes. O resultado é um .qmd parcial, incluído no capítulo do pipeline com

    {{< include _<fonte>-dicionario.qmd >}}

Assim a página segue o YAML: quando uma coluna muda, basta gerar de novo.

Uso, da raiz do repositório:

    python <clone>/.claude/skills/documentar-pipeline/scripts/gerar_dicionario.py \
        --fonte ncm --saida docs/pipelines/_ncm-dicionario.qmd

Com --target, os tipos das colunas vêm do catálogo local desse target do
dbt/profiles.yml (somente leitura; o catálogo precisa estar atualizado e sem outro
processo segurando o arquivo, como o `colibri lake ui-local`):

    ... --target dev

Os modelos vêm do ref --ref-codigo (padrão: HEAD, o código da branch em que está o
capítulo). O profiles.yml lido é o do clone em que este script está; --pasta-codigo
aponta outro.
"""

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

import yaml

# raiz do clone em que este script está (scripts/ fica 4 níveis abaixo dela): tem utils/
# e o dbt/profiles.yml, que não é versionado e por isso falta num worktree
CLONE = str(Path(__file__).resolve().parents[4])

CAMADAS = ["staging", "intermediate", "marts"]
ESQUEMA = {
    "staging": "main_staging",
    "intermediate": "main_intermediate",
    "marts": "main_marts",
}


def git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def commit_do_codigo(ref: str) -> str:
    """SHA do último commit do ref que mexeu no código dos pipelines (dbt/ ou ingestion/), para o
    carimbo de versão do capítulo (docs/filtros/versao-capitulo.lua). Commits só de documentação
    não o mudam"""
    return git("log", "-1", "--format=%H", ref, "--", "dbt", "ingestion").strip()


def texto(valor) -> str:
    """Descrição do YAML numa linha só, pronta para uma célula de tabela"""
    return re.sub(r"\s+", " ", str(valor or "")).strip()


def prosa(valor) -> str:
    """Descrição do YAML como texto literal: sem isto o Pandoc troca -- por travessão
    e " por aspas curvas (que saem trocadas em casos como " > ")"""
    s = texto(valor)
    s = s.replace("\\", "\\\\").replace('"', '\\"').replace("--", "\\-\\-")
    return re.sub(r"([*<>\[\]])", r"\\\1", s)


def celula(s: str) -> str:
    # numa tabela pipe do Pandoc, | quebra a coluna, mesmo dentro de crases
    return s.replace("|", "\\|")


def codigo(s: str) -> str:
    s = texto(s)
    crases = "``" if "`" in s else "`"
    return f"{crases}{s}{crases}"


# ícone do Bootstrap Icons (que o Quarto já carrega) por família de tipo do DuckDB;
# a ordem importa: TIMESTAMP antes de TIME, INTERVAL antes de INT
ICONES_TIPO = [
    (("TIMESTAMP",), "bi-clock-history", "data e hora"),
    (("DATE",), "bi-calendar3", "data"),
    (("TIME",), "bi-clock", "hora"),
    (("INTERVAL",), "bi-hourglass-split", "intervalo"),
    (("BOOLEAN",), "bi-toggle-on", "booleano"),
    (("[]", "LIST", "ARRAY"), "bi-list-ul", "lista"),
    (("STRUCT", "MAP", "JSON"), "bi-braces", "estrutura"),
    (("DECIMAL", "NUMERIC", "DOUBLE", "FLOAT", "REAL"), "bi-percent", "número decimal"),
    (("INT",), "bi-123", "número inteiro"),
    (("VARCHAR", "TEXT", "STRING", "CHAR"), "bi-fonts", "texto"),
    (("BLOB", "BYTEA"), "bi-file-binary", "binário"),
    (("UUID",), "bi-fingerprint", "identificador"),
]


def icone_do_tipo(tipo: str) -> tuple[str, str] | None:
    """(classe do Bootstrap Icons, rótulo) da família do tipo, ou None se não houver"""
    t = tipo.upper()
    for chaves, icone, rotulo in ICONES_TIPO:
        if any(k in t for k in chaves):
            return icone, rotulo
    return None


def tipo_com_icone(tipo: str) -> str:
    """Nome do tipo em código, com um ícone da família à esquerda (o title explica o ícone)"""
    achado = icone_do_tipo(tipo)
    if achado:
        icone, rotulo = achado
        return f'<i class="bi {icone} tipo-icone" title="{rotulo}" aria-hidden="true"></i> {codigo(tipo)}'
    return codigo(tipo)


def descrever_teste(teste) -> str:
    """Um teste do YAML (texto ou dicionário) numa frase curta"""
    if isinstance(teste, str):
        return codigo(teste)
    nome, opcoes = next(iter(teste.items()))
    opcoes = opcoes or {}
    args = opcoes.get("arguments") or {k: v for k, v in opcoes.items() if k != "config"}
    config = opcoes.get("config") or {}
    curto = nome.split(".")[-1]
    if curto == "accepted_values":
        partes = f"{codigo(curto)}: " + ", ".join(codigo(str(v)) for v in args.get("values", []))
    elif curto == "expression_is_true":
        partes = codigo(args.get("expression", ""))
    elif curto == "unique_combination_of_columns":
        partes = "única por " + " + ".join(codigo(c) for c in args.get("combination_of_columns", []))
    elif curto == "relationships":
        partes = f"{codigo(curto)} com {codigo(str(args.get('to', '')))}.{codigo(str(args.get('field', '')))}"
    else:
        partes = codigo(curto)
    if config.get("where"):
        partes += f" (onde {codigo(config['where'])})"
    return partes


def modelos_da_fonte(ref: str, fonte: str) -> list[tuple[str, str]]:
    """(camada, modelo) de cada .sql em dbt/modelos/<camada>/<fonte>/, na ordem das camadas"""
    arquivos = git("ls-tree", "-r", "--name-only", ref, "--", "dbt/modelos").splitlines()
    achados = []
    for f in arquivos:
        partes = f.split("/")
        if len(partes) == 5 and partes[3] == fonte and f.endswith(".sql") and partes[2] in CAMADAS:
            achados.append((partes[2], partes[4][:-4]))
    return sorted(achados, key=lambda cm: (CAMADAS.index(cm[0]), cm[1]))


def definicoes(ref: str) -> dict[str, dict]:
    defs = {}
    for f in git("ls-tree", "-r", "--name-only", ref, "--", "dbt/modelos").splitlines():
        if f.endswith((".yml", ".yaml")):
            for m in (yaml.safe_load(git("show", f"{ref}:{f}")) or {}).get("models") or []:
                defs[m["name"]] = m
    return defs


def tipos_do_catalogo(target: str, pasta_codigo: str) -> dict[tuple[str, str], str]:
    sys.path.insert(0, pasta_codigo)
    from utils.abrir_lake_local import (
        PROFILE_PADRAO,
        abrir_conexao,
        carregar_config_target,
    )

    config = carregar_config_target(f"{pasta_codigo}/dbt", PROFILE_PADRAO, target, usar_ultimo=False)
    con = abrir_conexao(config, somente_leitura=True)
    try:
        linhas = con.execute(
            "SELECT table_name, column_name, data_type FROM duckdb_columns() WHERE database_name = 'lake'"
        ).fetchall()
    finally:
        con.close()
    return {(t, c): tipo for t, c, tipo in linhas}


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument(
        "--fonte",
        required=True,
        help="pasta da fonte em dbt/modelos/<camada>/, ex.: ncm, nfe_cgu",
    )
    p.add_argument("--ref-codigo", default="HEAD", help="ref do git com os modelos (padrão: HEAD)")
    p.add_argument("--saida", required=True, help="arquivo .qmd parcial a gravar")
    p.add_argument("--target", default=None, help="target do dbt de onde ler os tipos (opcional)")
    p.add_argument(
        "--pasta-codigo",
        default=CLONE,
        help="clone com utils/ e dbt/profiles.yml, para --target (padrão: o deste script)",
    )
    p.add_argument(
        "--nivel",
        type=int,
        default=3,
        help="nível do título de cada modelo (padrão: ###)",
    )
    a = p.parse_args()
    # caminhos do git e de --pasta-codigo relativos à raiz do repositório, de onde quer que se rode
    a.saida = os.path.abspath(a.saida)
    a.pasta_codigo = os.path.abspath(a.pasta_codigo)
    os.chdir(git("rev-parse", "--show-toplevel").strip())

    modelos = modelos_da_fonte(a.ref_codigo, a.fonte)
    if not modelos:
        print(
            f"Nenhum modelo em dbt/modelos/*/{a.fonte}/ no ref {a.ref_codigo}.",
            file=sys.stderr,
        )
        return 1
    defs = definicoes(a.ref_codigo)
    tipos = tipos_do_catalogo(a.target, a.pasta_codigo) if a.target else {}
    titulo = "#" * a.nivel
    # com HEAD, o dicionário fica na mesma branch que os .yml: citar o ref não diz nada
    origem = "" if a.ref_codigo == "HEAD" else f" em {a.ref_codigo}"

    saida = [
        (
            "<!-- Gerado por .claude/skills/documentar-pipeline/scripts/gerar_dicionario.py a partir dos .yml do dbt"
            f"{origem} (commit {commit_do_codigo(a.ref_codigo)}). "
            "Não edite à mão: mude o YAML e gere de novo. -->"
        ),
        "",
    ]
    for camada, nome in modelos:
        m = defs.get(nome, {})
        saida += [f"{titulo} `{nome}` {{#{nome} .unnumbered}}", ""]
        saida += [f"Camada {camada}, esquema `{ESQUEMA[camada]}`.", ""]
        if m.get("description"):
            saida += [prosa(m["description"]), ""]
        testes_modelo = m.get("data_tests") or m.get("tests") or []
        if testes_modelo:
            saida += ["Testes do modelo:", ""]
            saida += [f"- {descrever_teste(t)}" for t in testes_modelo]
            saida += [""]
        colunas = m.get("columns") or []
        if not colunas:
            saida += ["*Sem colunas documentadas no YAML.*", ""]
            continue
        com_tipo = any((nome, c["name"]) in tipos for c in colunas)
        cab = ["Coluna"] + (["Tipo"] if com_tipo else []) + ["Descrição", "Testes"]
        saida += ["| " + " | ".join(cab) + " |", "|" + "---|" * len(cab)]
        for c in colunas:
            testes = "; ".join(descrever_teste(t) for t in (c.get("data_tests") or c.get("tests") or []))
            linha = [codigo(c["name"])]
            if com_tipo:
                linha.append(tipo_com_icone(tipos[(nome, c["name"])]) if (nome, c["name"]) in tipos else "")
            linha += [prosa(c.get("description")) or "*sem descrição*", testes or "—"]
            saida.append("| " + " | ".join(celula(x) for x in linha) + " |")
        saida.append("")

    with open(a.saida, "w", encoding="utf-8") as f:
        f.write("\n".join(saida).rstrip("\n") + "\n")
    print(f"{len(modelos)} modelo(s) em {a.saida}" + (" (com tipos)" if tipos else " (sem tipos)"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
