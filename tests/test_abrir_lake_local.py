"""Testes de utils.abrir_lake_local."""

from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner

import utils.abrir_lake_local as local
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


def _abrir(monkeypatch, opcoes, entrada, target="teste", bucket="bucket-teste"):
    """Roda o comando com a conexão simulada. Devolve o resultado e os modos com que o catálogo foi aberto."""
    config = local.ConfigTarget(
        target=target,
        origem=local.ORIGEM_INFORMADO,
        catalogo="meta_teste.ducklake",
        alias="lake",
        data_path=f"s3://{bucket}/lake/",
        override_data_path=True,
        segredo={"endpoint": "exemplo.invalid"},
        varios_itens=False,
    )
    aberturas = []

    def abrir_conexao(_config, somente_leitura):
        aberturas.append(somente_leitura)
        return MagicMock()

    monkeypatch.setattr(local, "carregar_config_target", lambda *args: config)
    monkeypatch.setattr(local, "abrir_conexao", abrir_conexao)
    monkeypatch.setattr(local, "_salvar_ultimo_target", lambda *args: None)
    resultado = CliRunner().invoke(local.main, [target, *opcoes], input=f"{entrada}\n\n")
    return resultado, aberturas


@pytest.mark.parametrize(("opcoes", "somente_leitura"), [([], True), (["--escrita"], False)])
def test_escrita_desliga_somente_leitura(monkeypatch, opcoes, somente_leitura):
    resultado, aberturas = _abrir(monkeypatch, opcoes, "s")

    assert resultado.exit_code == 0, resultado.output
    assert aberturas == [somente_leitura]
    assert ("Modo de ESCRITA" in resultado.output) is not somente_leitura


# o segundo caso é um target com outro nome que grava no bucket de produção
PRODUCAO = [("prod", "colibri-prod"), ("outro", "colibri-prod"), ("prod", "bucket-teste")]


@pytest.mark.parametrize(("target", "bucket"), PRODUCAO)
@pytest.mark.parametrize("entrada", ["s", "sim", "prod", ""])
def test_escrita_em_producao_recusa_sem_o_nome(monkeypatch, target, bucket, entrada):
    resultado, aberturas = _abrir(monkeypatch, ["--escrita"], entrada, target, bucket)

    assert resultado.exit_code != 0
    assert aberturas == []


@pytest.mark.parametrize(("target", "bucket"), PRODUCAO)
def test_escrita_em_producao_aceita_o_nome_digitado(monkeypatch, target, bucket):
    resultado, aberturas = _abrir(monkeypatch, ["--escrita"], "colibri-prod", target, bucket)

    assert resultado.exit_code == 0, resultado.output
    assert aberturas == [False]


def test_leitura_em_producao_nao_exige_o_nome(monkeypatch):
    resultado, aberturas = _abrir(monkeypatch, [], "s", "prod", "colibri-prod")

    assert resultado.exit_code == 0, resultado.output
    assert aberturas == [True]
