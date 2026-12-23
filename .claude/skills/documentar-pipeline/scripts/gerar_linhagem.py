"""Gera o grafo de linhagem dos modelos dbt do Colibri para o livro.

Lê de um ref do git os .sql de dbt/modelos/ (os ref() de cada modelo, as leituras de
arquivos externos com read_csv/read_xlsx/read_parquet/read_json, inclusive dentro das
macros que o modelo chama, e o config de materialização), as descrições dos .yml e o
MODELOS_DBT de cada ingestion/<pipeline>/pipeline.py. Grava um .qmd parcial com um bloco
HTML: o grafo em SVG, desenhado e animado por JavaScript sem bibliotecas (funciona no livro
e numa prévia como artefato). Clicar num modelo destaca toda a sua linhagem e lista os
antecessores e sucessores, diretos e indiretos.

Uso, de dentro do repositório:

    python <clone>/.claude/skills/documentar-pipeline/scripts/gerar_linhagem.py \\
        --saida docs/pipelines/_linhagem.qmd

Com --target, os tipos das colunas vêm do catálogo local desse target (só leitura), como
no gerar_dicionario.py. Cada modelo ganha um link para a sua seção no dicionário de dados
do capítulo do pipeline que o roda (docs/pipelines/<pipeline>.qmd), quando ele existe.

O arquivo começa com _ para o Quarto não o renderizar como página: inclua-o num capítulo
com {{< include _linhagem.qmd >}}. Não edite à mão: gere de novo quando os modelos mudarem.
"""

import argparse
import json
import os
import re
import subprocess
import sys

import yaml

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from gerar_dicionario import CLONE, commit_do_codigo, icone_do_tipo, tipos_do_catalogo  # noqa: E402

CAMADAS = ["staging", "intermediate", "marts"]
ESQUEMA = {"staging": "main_staging", "intermediate": "main_intermediate", "marts": "main_marts"}
LEITURA = {
    "read_csv": "CSV",
    "read_csv_auto": "CSV",
    "read_xlsx": "planilha XLSX",
    "read_parquet": "Parquet",
    "read_json": "JSON",
    "read_json_auto": "JSON",
}
REF = re.compile(r"""ref\(\s*['"]([\w]+)['"]\s*\)""")
CHAMADA_MACRO = re.compile(r"\{\{-?\s*([a-z_][\w]*)\s*\(")
MATERIALIZACAO = re.compile(r"""materialized\s*=\s*['"](\w+)['"]""")
LEITURAS = re.compile(r"\b(" + "|".join(LEITURA) + r")\s*\(")

# geometria do desenho, em px
LARGURA_NO, ALTURA_NO, PASSO_COLUNA, PASSO_LINHA, MARGEM = 250, 38, 286, 48, 14


def git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def texto(valor) -> str:
    return re.sub(r"\s+", " ", str(valor or "")).strip()


def ler_modelos(ref: str) -> dict[str, dict]:
    arquivos = git("ls-tree", "-r", "--name-only", ref, "--", "dbt/modelos", "dbt/macros").splitlines()
    macros = {}
    for f in arquivos:
        if f.startswith("dbt/macros/") and f.endswith(".sql"):
            corpo = git("show", f"{ref}:{f}")
            for nome in re.findall(r"\{%-?\s*macro\s+(\w+)\s*\(", corpo):
                macros[nome] = corpo

    modelos = {}
    for f in arquivos:
        partes = f.split("/")
        if not (f.startswith("dbt/modelos/") and f.endswith(".sql") and len(partes) >= 5 and partes[2] in CAMADAS):
            continue
        sql = git("show", f"{ref}:{f}")
        corpo_com_macros = sql + "".join(macros.get(m, "") for m in set(CHAMADA_MACRO.findall(sql)))
        mat = MATERIALIZACAO.search(sql)
        modelos[partes[-1][:-4]] = {
            "camada": partes[2],
            "pasta": partes[3],
            "arquivo": f,
            "refs": sorted(set(REF.findall(sql))),
            "leituras": sorted({LEITURA[r] for r in LEITURAS.findall(corpo_com_macros)}),
            "materializacao": mat.group(1) if mat else ("table" if partes[2] == "staging" else "view"),
        }

    for f in arquivos:
        if f.startswith("dbt/modelos/") and f.endswith((".yml", ".yaml")):
            for m in (yaml.safe_load(git("show", f"{ref}:{f}")) or {}).get("models") or []:
                if m.get("name") in modelos:
                    modelos[m["name"]]["descricao"] = texto(m.get("description"))
                    modelos[m["name"]]["colunas"] = [
                        {"nome": c["name"], "descricao": texto(c.get("description"))}
                        for c in m.get("columns") or []
                        if c.get("name")
                    ]
    return modelos


def ler_pipelines(ref: str, modelos: dict) -> None:
    """Anota em cada modelo o pipeline (colibri pipeline run --apenas <nome>) que o roda"""
    for f in git("ls-tree", "-r", "--name-only", ref, "--", "ingestion").splitlines():
        partes = f.split("/")
        if len(partes) != 3 or partes[2] != "pipeline.py":
            continue
        corpo = git("show", f"{ref}:{f}")
        m = re.search(r"MODELOS_DBT\s*=\s*(\([^)]*\)|\"[^\"]*\"|'[^']*')", corpo, re.DOTALL)
        if not m:
            continue
        selecao = " ".join(re.findall(r"[\"']([^\"']*)[\"']", m.group(1)))
        for token in selecao.split():
            nome = token.strip("+").split(":")[-1]
            if nome in modelos:
                modelos[nome].setdefault("pipelines", []).append(partes[1].replace("_", "-"))


def anotar_colunas(modelos: dict, tipos: dict) -> None:
    """Tipo e ícone de cada coluna; sem colunas no YAML, usa as do catálogo"""
    for nome, m in modelos.items():
        if not m.get("colunas"):
            m["colunas"] = [{"nome": c, "descricao": ""} for (t, c) in tipos if t == nome]
        for c in m["colunas"]:
            c["tipo"] = tipos.get((nome, c["nome"]), "")
            achado = icone_do_tipo(c["tipo"]) if c["tipo"] else None
            c["icone"], c["rotulo"] = achado if achado else ("bi-question-circle", "tipo desconhecido")


def anotar_links(modelos: dict, base: str) -> None:
    """Link para a seção do modelo no dicionário do capítulo do pipeline que o roda, se houver"""
    for nome, m in modelos.items():
        for pipeline in m.get("pipelines") or []:
            dicionario = f"docs/pipelines/_{pipeline}-dicionario.qmd"
            if os.path.isfile(f"docs/pipelines/{pipeline}.qmd") and os.path.isfile(dicionario):
                with open(dicionario, encoding="utf-8") as f:
                    if f"{{#{nome} " in f.read():
                        m["link"] = f"{base}{pipeline}.html#{nome}"
                        m["capitulo"] = pipeline
                        break


def posicionar(modelos: dict) -> None:
    """Colunas pela profundidade no grafo; ordem dentro da coluna que reduz cruzamentos"""
    antes = {n: [r for r in m["refs"] if r in modelos] for n, m in modelos.items()}
    depois = {n: [] for n in modelos}
    for n, rs in antes.items():
        for r in rs:
            depois[r].append(n)

    prof: dict[str, int] = {}

    def profundidade(n: str, pilha=()) -> int:
        if n not in prof:
            if n in pilha:
                raise SystemExit(f"Ciclo de ref() envolvendo {n}")
            prof[n] = 1 + max((profundidade(r, (*pilha, n)) for r in antes[n]), default=-1)
        return prof[n]

    for n in modelos:
        profundidade(n)
    colunas = [sorted([n for n in modelos if prof[n] == c]) for c in range(max(prof.values()) + 1)]
    pos = {}

    def baricentro(n, vizinhos):
        ys = [pos[v] for v in vizinhos if v in pos]
        return sum(ys) / len(ys) if ys else None

    def ordenar(coluna, vizinhos):
        chave = []
        for i, n in enumerate(coluna):
            b = baricentro(n, vizinhos[n])
            chave.append((b if b is not None else pos.get(n, i), modelos[n]["pasta"], n))
        return [n for *_, n in sorted(chave)]

    # 1ª coluna agrupada pela pasta (o pipeline); depois, idas e voltas pelo baricentro
    colunas[0].sort(key=lambda n: (modelos[n]["pasta"], n))
    for _ in range(4):
        for c, col in enumerate(colunas):
            if c:
                colunas[c] = ordenar(col, antes)
            pos.update({n: i for i, n in enumerate(colunas[c])})
        for c in range(len(colunas) - 2, -1, -1):
            colunas[c] = ordenar(colunas[c], depois)
            pos.update({n: i for i, n in enumerate(colunas[c])})

    altura = max(len(c) for c in colunas)
    for c, col in enumerate(colunas):
        deslocamento = (altura - len(col)) * PASSO_LINHA / 2
        for i, n in enumerate(col):
            modelos[n]["x"] = MARGEM + c * PASSO_COLUNA
            modelos[n]["y"] = round(MARGEM + 22 + deslocamento + i * PASSO_LINHA)
    modelos["_dimensoes"] = {
        "largura": MARGEM * 2 + (len(colunas) - 1) * PASSO_COLUNA + LARGURA_NO,
        "altura": MARGEM * 2 + 22 + altura * PASSO_LINHA,
        "colunas": len(colunas),
    }


# bloco HTML (estilo, figura e JavaScript) com __DADOS__ e __REF__ a substituir
MODELO_HTML = os.path.join(os.path.dirname(os.path.abspath(__file__)), "linhagem_modelo.html")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--ref-codigo", default="HEAD", help="ref do git com os modelos (padrão: HEAD)")
    p.add_argument("--saida", required=True, help="arquivo .qmd parcial a gravar")
    p.add_argument("--target", default=None, help="target do dbt de onde ler os tipos das colunas (opcional)")
    p.add_argument(
        "--pasta-codigo",
        default=CLONE,
        help="clone com utils/ e dbt/profiles.yml, para --target (padrão: o deste script)",
    )
    p.add_argument(
        "--base-links",
        default="",
        help="prefixo dos links para os capítulos (padrão: relativo, de docs/pipelines/)",
    )
    a = p.parse_args()
    a.saida = os.path.abspath(a.saida)
    a.pasta_codigo = os.path.abspath(a.pasta_codigo)
    os.chdir(git("rev-parse", "--show-toplevel").strip())

    modelos = ler_modelos(a.ref_codigo)
    if not modelos:
        print(f"Nenhum modelo em dbt/modelos/ no ref {a.ref_codigo}.", file=sys.stderr)
        return 1
    ler_pipelines(a.ref_codigo, modelos)
    anotar_colunas(modelos, tipos_do_catalogo(a.target, a.pasta_codigo) if a.target else {})
    anotar_links(modelos, a.base_links)
    posicionar(modelos)
    dim = modelos.pop("_dimensoes")
    dados = {
        "modelos": modelos,
        "dim": dim,
        "esquema": ESQUEMA,
        "no": {"largura": LARGURA_NO, "altura": ALTURA_NO, "passo": PASSO_COLUNA},
    }
    json_dados = json.dumps(dados, ensure_ascii=False).replace("</", "<\\/")
    with open(a.saida, "w", encoding="utf-8") as f:
        with open(MODELO_HTML, encoding="utf-8") as m:
            ref = f"{a.ref_codigo} (commit {commit_do_codigo(a.ref_codigo)})"
            f.write(m.read().replace("__DADOS__", json_dados).replace("__REF__", ref))

    arestas = sum(len([r for r in m["refs"] if r in modelos]) for m in modelos.values())
    sem_pipeline = sorted(n for n, m in modelos.items() if not m.get("pipelines"))
    print(f"{len(modelos)} modelos, {arestas} referências, {dim['colunas']} colunas em {a.saida}")
    com_link = sum(1 for m in modelos.values() if m.get("link"))
    print(f"{com_link} modelo(s) com link para o dicionário de um capítulo")
    if sem_pipeline:
        print("Modelos que nenhum pipeline roda: " + ", ".join(sem_pipeline))
    return 0


if __name__ == "__main__":
    sys.exit(main())
