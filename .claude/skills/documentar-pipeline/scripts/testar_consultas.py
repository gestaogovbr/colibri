"""Roda, só para leitura, as consultas `colibri lake query "..."` de uma página de pipeline.

Extrai da página (.qmd) cada SQL entre aspas depois de `colibri lake query` e roda no
catálogo local de um target do dbt, só para leitura: nada é gravado nem enviado ao bucket.
Para cada consulta, mostra o número de linhas e as primeiras, para conferir se a saída
é legível (colunas que cabem no terminal, ordem que faz sentido, LIMIT presente).

Uso, de dentro do repositório (o worktree do livro, por exemplo):

    python <clone>/.claude/skills/documentar-pipeline/scripts/testar_consultas.py \
        docs/pipelines/ncm.qmd --target dev

Se outro processo segura o catálogo (ex.: `colibri lake ui-local` aberto), use --copiar:
a consulta roda numa cópia temporária do arquivo do catálogo, apagada no fim. As views
são definidas no catálogo: se o código mudou, rode antes `dbt run` dos modelos do
pipeline no target (só recria as views) para não testar definições velhas.

Termina com código 1 se alguma consulta falhar.
"""

import argparse
import dataclasses
import os
import re
import shutil
import sys
import tempfile
from pathlib import Path

# raiz do clone em que este script está (scripts/ fica 4 níveis abaixo dela): tem utils/
# e o dbt/profiles.yml, que um worktree do livro não tem
CLONE = str(Path(__file__).resolve().parents[4])

CONSULTA = re.compile(r'colibri lake query(?:\s+--?[\w-]+(?:[ =][^\s"]+)?)*\s+"(.*?)"', re.DOTALL)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("pagina", help="página .qmd com as consultas")
    p.add_argument("--target", required=True, help="target do dbt com o catálogo local")
    p.add_argument(
        "--pasta-codigo",
        default=CLONE,
        help="clone com utils/ e dbt/profiles.yml (padrão: o deste script)",
    )
    p.add_argument(
        "--copiar",
        action="store_true",
        help="roda numa cópia do catálogo (catálogo travado)",
    )
    p.add_argument("--linhas", type=int, default=5, help="quantas linhas mostrar de cada consulta")
    a = p.parse_args()

    with open(a.pagina, encoding="utf-8") as f:
        consultas = [c.strip().replace('\\"', '"') for c in CONSULTA.findall(f.read())]
    if not consultas:
        print(f"Nenhum colibri lake query em {a.pagina}.", file=sys.stderr)
        return 1

    pasta = os.path.abspath(a.pasta_codigo)
    sys.path.insert(0, pasta)
    from utils.abrir_lake_local import (
        PROFILE_PADRAO,
        abrir_conexao,
        carregar_config_target,
    )

    config = carregar_config_target(f"{pasta}/dbt", PROFILE_PADRAO, a.target, usar_ultimo=False)
    temporaria = None
    if a.copiar:
        temporaria = tempfile.mkdtemp(prefix="catalogo-")
        copia = os.path.join(temporaria, os.path.basename(config.catalogo))
        shutil.copy2(config.catalogo, copia)
        config = dataclasses.replace(config, catalogo=copia)

    falhas = 0
    try:
        con = abrir_conexao(config, somente_leitura=True)
        con.execute(f"USE {config.alias}")
        for i, sql in enumerate(consultas, 1):
            print(f"── consulta {i} " + "─" * 50)
            print(sql, "\n")
            try:
                rel = con.sql(sql)
                linhas = rel.fetchall()
                print(f"{len(linhas)} linha(s); colunas: {', '.join(rel.columns)}")
                if not re.search(r"\bLIMIT\b", sql, re.IGNORECASE) and len(linhas) > 50:
                    print("⚠ mais de 50 linhas e sem LIMIT: o leitor verá a saída truncada")
                for linha in linhas[: a.linhas]:
                    print("  ", linha)
            except Exception as e:  # noqa: BLE001 - mostra o erro e segue para a próxima
                falhas += 1
                print(f"ERRO: {e}")
            print()
        con.close()
    finally:
        if temporaria:
            shutil.rmtree(temporaria, ignore_errors=True)

    print(f"{len(consultas) - falhas} de {len(consultas)} consulta(s) rodaram.")
    return 1 if falhas else 0


if __name__ == "__main__":
    sys.exit(main())
