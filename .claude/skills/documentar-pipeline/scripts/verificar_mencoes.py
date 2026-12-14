"""Confere se a documentação cita modelos e colunas de um pipeline que existem no código.

Lê os modelos dbt e as colunas declaradas nos .yml de um ref do git (o código que a
documentação descreve: a main, ou a branch do PR do pipeline) e procura, nos arquivos de
documentação, nomes de modelos da fonte e colunas citadas entre crases.

Uso, de dentro do repositório (o worktree do livro, por exemplo):

    python <clone>/.claude/skills/documentar-pipeline/scripts/verificar_mencoes.py \
        --fonte ncm --ref-codigo origin/main

    # para conferir contra um PR ainda não mesclado:
    python <clone>/.claude/skills/documentar-pipeline/scripts/verificar_mencoes.py \
        --fonte ncm --ref-codigo origin/refactor/ncm-delta

Por padrão, a documentação lida é a do disco (portal, README e livro). Para ler a de outro
ref, use --ref-docs (ex.: origin/docs-projeto-mvp).

Nomes citados de propósito, como as tabelas antigas num aviso de migração, ficam de fora
com um comentário no próprio arquivo de documentação:

    <!-- verificar_mencoes: ignorar stg_ncm int_ncm__prefixos -->

Saída: cada menção a modelo que não existe no ref e, para a página do pipeline, cada nome
entre crases com cara de coluna que não aparece em nenhum lugar do código do ref.
Termina com código 1 se encontrar algo, para servir de checagem.
"""

import argparse
import os
import re
import subprocess
import sys

import yaml

DOCS_PADRAO = ["site/index.html", "README.md", "docs"]
PADRAO_MODELO = re.compile(r"\b(?:stg|int|mrt)_[a-z0-9_]+\b")
PADRAO_CRASE = re.compile(r"`([a-z][a-z0-9_]*_[a-z0-9_]+)`")
PADRAO_IGNORAR = re.compile(r"<!--\s*verificar_mencoes:\s*ignorar\s+(.*?)-->", re.DOTALL)
# esquemas que o dbt cria no lake: não são modelos nem colunas
ESQUEMAS = {"main_staging", "main_intermediate", "main_marts"}


def git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def arquivos_do_ref(ref: str, caminhos: list[str]) -> list[str]:
    return [f for f in git("ls-tree", "-r", "--name-only", ref, "--", *caminhos).splitlines() if f]


def modelos_e_colunas(ref: str) -> tuple[set[str], dict[str, set[str]]]:
    arquivos = arquivos_do_ref(ref, ["dbt/modelos"])
    modelos = {f.rsplit("/", 1)[-1][:-4] for f in arquivos if f.endswith(".sql")}
    colunas: dict[str, set[str]] = {}
    for f in arquivos:
        if not f.endswith((".yml", ".yaml")):
            continue
        dados = yaml.safe_load(git("show", f"{ref}:{f}")) or {}
        for m in dados.get("models") or []:
            colunas.setdefault(m["name"], set()).update(c["name"] for c in m.get("columns") or [])
    return modelos, colunas


def textos_docs(ref_docs: str | None, caminhos: list[str]) -> dict[str, str]:
    textos = {}
    if ref_docs:
        for f in arquivos_do_ref(ref_docs, caminhos):
            if f.endswith((".qmd", ".md", ".html")):
                textos[f"{ref_docs}:{f}"] = git("show", f"{ref_docs}:{f}")
    else:
        for f in git("ls-files", "--cached", "--others", "--exclude-standard", "--", *caminhos).splitlines():
            if f.endswith((".qmd", ".md", ".html")):
                with open(f, encoding="utf-8") as arq:
                    textos[f] = arq.read()
    return textos


def existe_no_codigo(ref: str, nome: str) -> bool:
    r = subprocess.run(
        [
            "git",
            "grep",
            "-q",
            "-w",
            nome,
            ref,
            "--",
            "dbt",
            "ingestion",
            "utils",
            "cli.py",
        ],
        capture_output=True,
        check=False,
    )
    return r.returncode == 0


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--fonte", required=True, help="nome da fonte nos modelos, ex.: ncm, nfe_cgu")
    p.add_argument("--ref-codigo", default="origin/main", help="ref do git com o código descrito")
    p.add_argument(
        "--ref-docs",
        default=None,
        help="ref do git com a documentação (padrão: o disco)",
    )
    p.add_argument(
        "--pagina",
        default=None,
        help="página do pipeline (padrão: docs/pipelines/<fonte>.qmd)",
    )
    p.add_argument(
        "docs",
        nargs="*",
        default=DOCS_PADRAO,
        help="arquivos ou pastas de documentação",
    )
    a = p.parse_args()
    # os comandos do git usam caminhos relativos à raiz do repositório, de onde quer que se rode
    raiz = git("rev-parse", "--show-toplevel").strip()
    if a.docs != DOCS_PADRAO:
        a.docs = [os.path.relpath(os.path.abspath(d), raiz) for d in a.docs]
    if a.pagina:
        a.pagina = os.path.relpath(os.path.abspath(a.pagina), raiz)
    os.chdir(raiz)

    fonte = a.fonte.replace("-", "_")
    pagina = a.pagina or f"docs/pipelines/{fonte.replace('_', '-')}.qmd"
    modelos, colunas = modelos_e_colunas(a.ref_codigo)
    da_fonte = sorted(m for m in modelos if f"_{fonte}_" in f"_{m}_")
    print(f"Modelos de '{fonte}' em {a.ref_codigo}: {', '.join(da_fonte) or '(nenhum)'}\n")

    problemas = 0
    textos = textos_docs(a.ref_docs, a.docs)
    for arquivo, texto in sorted(textos.items()):
        ignorar = {n for grupo in PADRAO_IGNORAR.findall(texto) for n in grupo.split()}
        for n, linha in enumerate(texto.splitlines(), 1):
            for nome in sorted(set(PADRAO_MODELO.findall(linha))):
                if f"_{fonte}_" in f"_{nome}_" and nome not in modelos and nome not in ignorar:
                    print(f"modelo inexistente  {arquivo}:{n}  {nome}")
                    problemas += 1

    chave_pagina = next((k for k in textos if k.endswith(pagina)), None)
    if chave_pagina:
        ignorar = {n for grupo in PADRAO_IGNORAR.findall(textos[chave_pagina]) for n in grupo.split()}
        conhecidas = set().union(*colunas.values()) | modelos | ESQUEMAS | ignorar
        nomes = sorted(set(PADRAO_CRASE.findall(textos[chave_pagina])))
        for nome in nomes:
            if nome in conhecidas or existe_no_codigo(a.ref_codigo, nome):
                continue
            print(f"nome sem par no código  {chave_pagina}  `{nome}`")
            problemas += 1
    else:
        print(f"(página {pagina} não encontrada: só conferi os modelos)")

    print(f"\n{problemas} problema(s).")
    return 1 if problemas else 0


if __name__ == "__main__":
    sys.exit(main())
