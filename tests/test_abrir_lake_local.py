"""Testes da verificação de versão do DuckDB em utils.abrir_lake_local."""

import pytest

from utils.abrir_lake_local import _verificar_versao_duckdb


def _pyproject(tmp_path, dependencias: str) -> str:
    caminho = tmp_path / "pyproject.toml"
    caminho.write_text(f"[project]\nname = 'x'\ndependencies = [{dependencias}]\n", encoding="utf-8")
    return str(caminho)


def test_versao_compativel_nao_avisa(tmp_path):
    pyproject = _pyproject(tmp_path, '"click", "duckdb==1.4.5"')
    assert _verificar_versao_duckdb(pyproject, versao="1.4.5") is None


@pytest.mark.parametrize("versao", ["2.0.0", "1.5.2", "1.4.4"])
def test_versao_incompativel_avisa(tmp_path, versao):
    pyproject = _pyproject(tmp_path, '"click", "duckdb==1.4.5"')
    aviso = _verificar_versao_duckdb(pyproject, versao=versao)
    assert aviso is not None
    assert versao in aviso
    assert "==1.4.5" in aviso


def test_aceita_faixa_de_versoes(tmp_path):
    pyproject = _pyproject(tmp_path, '"duckdb>=1.4,<1.5"')
    assert _verificar_versao_duckdb(pyproject, versao="1.4.9") is None
    assert _verificar_versao_duckdb(pyproject, versao="1.5.0") is not None


def test_sem_duckdb_nas_dependencias_nao_avisa(tmp_path):
    pyproject = _pyproject(tmp_path, '"click"')
    assert _verificar_versao_duckdb(pyproject, versao="2.0.0") is None


def test_pyproject_ausente_nao_avisa(tmp_path):
    assert _verificar_versao_duckdb(str(tmp_path / "nao_existe.toml"), versao="2.0.0") is None
