"""Testes do backup de tabelas do lake (utils.backup_lake e os comandos `backup` da CLI).

Usam um catálogo DuckLake local, num diretório temporário: não dependem de bucket
nem de credenciais. São ignorados se a extensão `ducklake` não puder ser carregada.
"""

import duckdb
import pytest
from click.testing import CliRunner

import cli as cli_modulo
import utils.backup_lake as bk
import utils.ducklake as dl


@pytest.fixture
def lake(tmp_path):
    con = duckdb.connect()
    try:
        con.execute("INSTALL ducklake")
        con.execute("LOAD ducklake")
    except duckdb.Error:
        pytest.skip("extensão ducklake indisponível")
    con.execute(f"ATTACH 'ducklake:{tmp_path}/meta.ducklake' AS lake (DATA_PATH '{tmp_path}/dados/')")
    con.execute("CREATE SCHEMA lake.main_staging")
    con.execute("CREATE TABLE lake.main_staging.stg_margem__resolucoes AS SELECT * FROM range(3) t(id)")
    con.execute("CREATE TABLE lake.main_staging.stg_margem__eventos AS SELECT * FROM range(5) t(id)")
    con.execute("CREATE VIEW lake.main_staging.uma_view AS SELECT * FROM lake.main_staging.stg_margem__eventos")
    yield con
    con.close()


def _linhas(con, tabela: str) -> int:
    return con.execute(f"SELECT count(*) FROM {tabela}").fetchone()[0]


# --- utils.backup_lake -------------------------------------------------------


def test_nome_e_sufixo():
    from datetime import datetime

    assert bk.nome_backup("stg_ncm", "2026_12_06") == "stg_ncm__2026_12_06"
    assert bk.sufixo_padrao(datetime(2026, 12, 6, 15, 0)) == "2026_12_06"


def test_modelos_do_pipeline_usa_as_tags_dos_modelos():
    modelos = bk.modelos_do_pipeline("margem-preferencia")
    assert "stg_margem__resolucoes" in modelos
    assert "int_margem__ncm_prefixos" in modelos
    assert "stg_ncm" not in modelos


def test_modelos_do_pipeline_pasta_propria(tmp_path):
    (tmp_path / "a.sql").write_text("{{ config(tags=['staging', 'ncm']) }} select 1", encoding="utf-8")
    (tmp_path / "b.sql").write_text('{{ config(tags=["staging", "catmats"]) }} select 1', encoding="utf-8")
    (tmp_path / "c.sql").write_text("select 1", encoding="utf-8")
    assert bk.modelos_do_pipeline("ncm", tmp_path) == ["a"]


def test_pipeline_desconhecido():
    with pytest.raises(KeyError):
        bk.modelos_do_pipeline("inexistente")


def test_planejar_separa_tabelas_views_e_ausentes(lake):
    plano = bk.planejar(lake, ["stg_margem__resolucoes", "uma_view", "nao_existe"], "backups", "x")
    assert [i.tabela for i in plano.itens] == ["stg_margem__resolucoes"]
    assert plano.itens[0].schema_origem == "main_staging"
    assert plano.itens[0].destino == "stg_margem__resolucoes__x"
    assert plano.views == ["uma_view"]
    assert plano.ausentes == ["nao_existe"]
    assert plano.conflitos == []


def test_planejar_ignora_repetidas(lake):
    plano = bk.planejar(lake, ["stg_margem__eventos", "stg_margem__eventos"], "backups", "x")
    assert len(plano.itens) == 1


def test_executar_cria_schema_e_copia(lake):
    plano = bk.planejar(lake, ["stg_margem__resolucoes", "stg_margem__eventos"], "backups", "d1")
    bk.executar(lake, plano)
    assert _linhas(lake, "lake.backups.stg_margem__resolucoes__d1") == 3
    assert _linhas(lake, "lake.backups.stg_margem__eventos__d1") == 5
    assert bk.contar_linhas(lake, plano) == {"stg_margem__resolucoes__d1": 3, "stg_margem__eventos__d1": 5}


def test_executar_copia_a_versao_planejada(lake):
    plano = bk.planejar(lake, ["stg_margem__resolucoes"], "backups", "d1")
    lake.execute("INSERT INTO lake.main_staging.stg_margem__resolucoes VALUES (99)")  # depois do plano
    bk.executar(lake, plano)
    assert _linhas(lake, "lake.backups.stg_margem__resolucoes__d1") == 3
    assert _linhas(lake, "lake.main_staging.stg_margem__resolucoes") == 4


def test_versao_explicita_copia_o_passado(lake):
    antes = bk.versao_atual(lake)
    lake.execute("INSERT INTO lake.main_staging.stg_margem__resolucoes VALUES (99)")
    plano = bk.planejar(lake, ["stg_margem__resolucoes"], "backups", "d1", versao=antes)
    bk.executar(lake, plano)
    assert _linhas(lake, "lake.backups.stg_margem__resolucoes__d1") == 3


def test_conflito_e_substituir(lake):
    bk.executar(lake, bk.planejar(lake, ["stg_margem__resolucoes"], "backups", "d1"))
    lake.execute("INSERT INTO lake.main_staging.stg_margem__resolucoes VALUES (99)")

    plano = bk.planejar(lake, ["stg_margem__resolucoes"], "backups", "d1")
    assert plano.conflitos == ["stg_margem__resolucoes__d1"]
    with pytest.raises(duckdb.Error):
        bk.executar(lake, plano)

    bk.executar(lake, plano, substituir=True)
    assert _linhas(lake, "lake.backups.stg_margem__resolucoes__d1") == 4


def test_falha_no_meio_nao_deixa_nada(lake):
    ok = bk.ItemBackup("stg_margem__resolucoes", "main_staging", "stg_margem__resolucoes__d1")
    quebrado = bk.ItemBackup("nao_existe", "main_staging", "nao_existe__d1")
    plano = bk.Plano([ok, quebrado], [], [], [], bk.versao_atual(lake), "backups")
    with pytest.raises(duckdb.Error):
        bk.executar(lake, plano)
    existentes = lake.execute(
        "SELECT table_schema FROM information_schema.tables WHERE table_catalog = 'lake'"
    ).fetchall()
    assert ("backups",) not in existentes


# --- comandos da CLI -----------------------------------------------------------


@pytest.fixture
def cli_com_lake(lake, monkeypatch):
    """Faz a CLI usar o catálogo local e registra as chamadas a `fechar` (o envio ao bucket)."""
    fechadas = []
    monkeypatch.setattr(cli_modulo, "_conectar_lake", lambda bucket, segredo: lake)
    monkeypatch.setattr(dl, "fechar", lambda con, caminho_meta, segredo: fechadas.append(caminho_meta))
    # a CLI fecha a conexão ao cancelar; o teste continua precisando dela depois
    monkeypatch.setattr(lake.__class__, "close", lambda self: None, raising=False)
    return fechadas


def test_cli_lake_backup_dry_run_nao_altera(lake, cli_com_lake):
    r = CliRunner().invoke(cli_modulo.cli, ["lake", "backup", "stg_margem__resolucoes", "--dry-run"])
    assert r.exit_code == 0, r.output
    assert "nada foi alterado" in r.output
    assert "backups" not in [
        s for (s,) in lake.execute("SELECT schema_name FROM information_schema.schemata").fetchall()
    ]
    assert cli_com_lake == []


def test_cli_lake_backup_cria_e_envia_o_catalogo(lake, cli_com_lake):
    r = CliRunner().invoke(
        cli_modulo.cli, ["lake", "backup", "stg_margem__resolucoes", "stg_margem__eventos", "--sufixo", "t1", "--sim"]
    )
    assert r.exit_code == 0, r.output
    assert _linhas(lake, "lake.backups.stg_margem__resolucoes__t1") == 3
    assert _linhas(lake, "lake.backups.stg_margem__eventos__t1") == 5
    assert cli_com_lake == ["s3://colibri-prod/meta.ducklake"]


def test_cli_lake_backup_pede_confirmacao(lake, cli_com_lake):
    r = CliRunner().invoke(
        cli_modulo.cli, ["lake", "backup", "stg_margem__resolucoes", "--sufixo", "t1"], input="nao\n"
    )
    assert "Operação cancelada" in r.output
    assert cli_com_lake == []
    assert "backups" not in [
        s for (s,) in lake.execute("SELECT schema_name FROM information_schema.schemata").fetchall()
    ]


def test_cli_lake_backup_exige_segredo_de_escrita(cli_com_lake):
    r = CliRunner().invoke(
        cli_modulo.cli,
        ["lake", "backup", "stg_margem__resolucoes", "--segredo", "colibri-token-visualizador", "--sim"],
    )
    assert "acesso de escrita" in r.output
    assert cli_com_lake == []


def test_cli_lake_backup_recusa_backup_existente(lake, cli_com_lake):
    args = ["lake", "backup", "stg_margem__resolucoes", "--sufixo", "t1", "--sim"]
    assert CliRunner().invoke(cli_modulo.cli, args).exit_code == 0
    r = CliRunner().invoke(cli_modulo.cli, args)
    assert "Já existem backups" in r.output
    assert len(cli_com_lake) == 1  # só o primeiro enviou o catálogo
    assert "--substituir" in r.output


def test_cli_pipeline_backup_so_um_pipeline(lake, cli_com_lake):
    r = CliRunner().invoke(
        cli_modulo.cli, ["pipeline", "backup", "--apenas", "margem-preferencia", "--sufixo", "t1", "--sim"]
    )
    assert r.exit_code == 0, r.output
    # só as tabelas do pipeline que existem no catálogo de teste; as demais são avisadas como ausentes
    assert _linhas(lake, "lake.backups.stg_margem__resolucoes__t1") == 3
    assert _linhas(lake, "lake.backups.stg_margem__eventos__t1") == 5
    assert "Não está no catálogo" in r.output


def test_cli_pipeline_backup_exige_um_pipeline(cli_com_lake):
    """Não existe backup de todos os pipelines de uma vez: o pipeline é obrigatório."""
    r = CliRunner().invoke(cli_modulo.cli, ["pipeline", "backup", "--sim"])
    assert r.exit_code != 0
    assert "--apenas" in r.output
    assert cli_com_lake == []


def test_cli_ajuda_dos_dois_comandos():
    for args in (["lake", "backup", "--help"], ["pipeline", "backup", "--help"]):
        r = CliRunner().invoke(cli_modulo.cli, args)
        assert r.exit_code == 0
        assert "--sufixo" in r.output and "--dry-run" in r.output
