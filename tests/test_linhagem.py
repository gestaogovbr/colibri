"""Testes do gerar_linhagem.py, da skill documentar-pipeline: o grafo de linhagem do livro"""

import importlib.util
import json
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parents[1] / ".claude/skills/documentar-pipeline/scripts/gerar_linhagem.py"
spec = importlib.util.spec_from_file_location("gerar_linhagem", SCRIPT)
gl = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gl)

ARQUIVOS = {
    "dbt/macros/ler_planilha.sql": "{% macro ler_planilha(aba) %} SELECT * FROM read_xlsx('x') {% endmacro %}",
    "dbt/modelos/staging/fonte_a/stg_a.sql": "{{ config(materialized='incremental') }} {{ ler_planilha('aba') }}",
    "dbt/modelos/staging/fonte_a/stg_b.sql": "SELECT * FROM read_parquet('b.parquet')",
    "dbt/modelos/intermediate/fonte_a/int_a.sql": (
        "SELECT * FROM {{ ref('stg_a') }} JOIN {{ ref( \"stg_b\" ) }} USING (id) JOIN {{ ref('stg_a') }} USING (id)"
    ),
    "dbt/modelos/marts/fonte_a/mrt_a.sql": "SELECT * FROM {{ ref('int_a') }} JOIN {{ ref('stg_b') }} USING (id)",
    "dbt/modelos/marts/fonte_a/_a__models.yml": (
        "models:\n  - name: mrt_a\n    description: Resultado\n"
        "    columns:\n      - name: id\n        description: Chave\n"
    ),
    "ingestion/fonte_a/pipeline.py": 'MODELOS_DBT = (\n    "stg_a stg_b "\n    "+int_a"\n)\n',
    "ingestion/outra/pipeline.py": 'MODELOS_DBT = "mrt_a"\n',
}


@pytest.fixture
def repo(tmp_path, monkeypatch):
    """Repositório git com 4 modelos, uma macro e dois pipelines; os scripts leem do HEAD"""
    for caminho, conteudo in ARQUIVOS.items():
        arquivo = tmp_path / caminho
        arquivo.parent.mkdir(parents=True, exist_ok=True)
        arquivo.write_text(conteudo, encoding="utf-8")
    identidade = ["-c", "user.name=teste", "-c", "user.email=teste@example.com", "-c", "commit.gpgsign=false"]
    for args in (["init", "-q"], ["add", "."], [*identidade, "commit", "-q", "--no-verify", "-m", "teste"]):
        subprocess.run(["git", *args], cwd=tmp_path, check=True)
    monkeypatch.chdir(tmp_path)
    return tmp_path


@pytest.fixture
def modelos(repo):
    modelos = gl.ler_modelos("HEAD")
    gl.ler_pipelines("HEAD", modelos)
    return modelos


def test_le_refs_leituras_e_colunas(modelos):
    assert {n: m["refs"] for n, m in modelos.items()} == {
        "stg_a": [],
        "stg_b": [],
        "int_a": ["stg_a", "stg_b"],
        "mrt_a": ["int_a", "stg_b"],
    }
    # a leitura da planilha está dentro da macro que o modelo chama
    assert modelos["stg_a"]["leituras"] == ["planilha XLSX"]
    assert modelos["stg_b"]["leituras"] == ["Parquet"]
    assert modelos["stg_a"]["materializacao"] == "incremental"
    assert modelos["mrt_a"]["colunas"] == [{"nome": "id", "descricao": "Chave"}]


def test_le_o_pipeline_de_cada_modelo(modelos):
    assert {n: m.get("pipelines") for n, m in modelos.items()} == {
        "stg_a": ["fonte-a"],
        "stg_b": ["fonte-a"],
        "int_a": ["fonte-a"],
        "mrt_a": ["outra"],
    }


def test_modelo_fica_a_direita_dos_que_ele_le(modelos):
    gl.posicionar(modelos)
    modelos.pop("_dimensoes")
    for m in modelos.values():
        assert all(modelos[r]["x"] < m["x"] for r in m["refs"])
    posicoes = [(m["x"], m["y"]) for m in modelos.values()]
    assert len(set(posicoes)) == len(posicoes)


def test_ciclo_de_refs_da_erro(modelos):
    modelos["stg_a"]["refs"] = ["mrt_a"]
    with pytest.raises(SystemExit, match="Ciclo"):
        gl.posicionar(modelos)


def test_link_so_com_capitulo_e_ancora(repo, modelos):
    pasta = repo / "docs/pipelines"
    pasta.mkdir(parents=True)
    dicionario = pasta / "_fonte-a-dicionario.qmd"
    dicionario.write_text("### `stg_a` {#stg_a .unnumbered}\n### `stg_b` {.unnumbered}\n", encoding="utf-8")
    gl.anotar_links(modelos, "")
    assert not any("link" in m for m in modelos.values()), "sem o capítulo, não há link"

    (pasta / "fonte-a.qmd").write_text("# Pipeline\n", encoding="utf-8")
    gl.anotar_links(modelos, "")
    assert {n: m["link"] for n, m in modelos.items() if "link" in m} == {"stg_a": "fonte-a.html#stg_a"}


def test_mantem_os_tipos_de_quem_nao_esta_no_catalogo():
    anterior = {
        "stg_a": {"colunas": [{"nome": "id", "tipo": "VARCHAR"}, {"nome": "removida", "tipo": "DATE"}]},
        "stg_b": {"colunas": [{"nome": "id", "tipo": "INTEGER"}, {"nome": "nova", "tipo": ""}]},
    }
    # stg_a está no catálogo, que vale por inteiro; stg_b não está e fica com o tipo anterior
    assert gl.completar_tipos({("stg_a", "id"): "BIGINT"}, anterior) == {
        ("stg_a", "id"): "BIGINT",
        ("stg_b", "id"): "INTEGER",
    }


def _rodar(monkeypatch, *args):
    monkeypatch.setattr("sys.argv", ["gerar_linhagem.py", *args])
    return gl.main()


def test_conferir_avisa_quando_o_codigo_muda(repo, monkeypatch, capsys):
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    assert _rodar(monkeypatch, "--saida", "grafo.qmd") == 0
    capsys.readouterr()

    assert _rodar(monkeypatch, "--conferir", "grafo.qmd") == 0
    assert "de acordo com o código" in capsys.readouterr().out

    # grafo antigo: um modelo que saiu do código, um que falta e um ref() diferente
    grafo = repo / "grafo.qmd"
    dados = gl.ler_grafo(grafo.read_text(encoding="utf-8"))
    dados["stg_antigo"] = dados.pop("stg_b")
    dados["int_a"]["refs"] = ["stg_a"]
    grafo.write_text(f'<script id="lin-dados">{json.dumps({"modelos": dados})}</script>', encoding="utf-8")
    assert _rodar(monkeypatch, "--conferir", "grafo.qmd") == 0, "é aviso, não falha"
    saida = capsys.readouterr().out
    assert "stg_b: falta no grafo" in saida
    assert "stg_antigo: não existe mais no código" in saida
    assert "int_a: ref() no grafo: ['stg_a']; no código: ['stg_a', 'stg_b']" in saida
    assert "::warning file=grafo.qmd::" in saida
