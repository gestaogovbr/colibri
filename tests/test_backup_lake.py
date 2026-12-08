"""Testes do backup de tabelas do lake (utils.backup_lake e os comandos `backup` da CLI).

Usam um catálogo DuckLake local, num diretório temporário: não dependem de bucket
nem de credenciais. São ignorados se a extensão `ducklake` não puder ser carregada.
"""

import re
from datetime import datetime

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
    con.execute("CREATE TABLE lake.main_staging.stg_margem__itens_resolucao AS SELECT * FROM range(5) t(id)")
    con.execute(
        "CREATE VIEW lake.main_staging.uma_view AS SELECT * FROM lake.main_staging.stg_margem__itens_resolucao"
    )
    con.execute("CREATE SCHEMA lake.main_marts")
    con.execute(
        """
        CREATE VIEW lake.main_marts.mrt_juncao AS
        WITH r AS (SELECT * FROM lake.main_staging.stg_margem__resolucoes)
        SELECT r.id, e.id AS id_evento
        FROM r JOIN lake.main_staging.stg_margem__itens_resolucao AS e USING (id)
        """
    )
    con.execute(
        "CREATE VIEW lake.main_marts.mrt_sobre_view (a, b) AS SELECT id, id_evento FROM lake.main_marts.mrt_juncao"
    )
    con.execute(
        "CREATE VIEW lake.main_marts.mrt_qualificada AS "
        "SELECT stg_margem__itens_resolucao.id FROM lake.main_staging.stg_margem__itens_resolucao"
    )
    yield con
    con.close()


def _linhas(con, tabela: str) -> int:
    return con.execute(f"SELECT count(*) FROM {tabela}").fetchone()[0]


# --- utils.backup_lake -------------------------------------------------------


def test_nome_e_sufixo():
    assert bk.nome_backup("stg_ncm", "2026_12_06") == "stg_ncm__2026_12_06"
    assert bk.sufixo_padrao(datetime(2026, 12, 6, 15, 0), 219) == "2026_12_06_v219"


def test_ordem_camada_mostra_stg_int_mrt():
    nomes = ["mrt_b", "outro", "int_z", "stg_b", "mrt_a", "stg_a", "int_a"]
    assert sorted(nomes, key=bk.ordem_camada) == ["stg_a", "stg_b", "int_a", "int_z", "mrt_a", "mrt_b", "outro"]


def test_cli_lista_stg_antes_de_int_e_mrt(lake, cli_com_lake):
    lake.execute("CREATE TABLE lake.main_staging.stg_a AS SELECT 1 AS id")
    lake.execute("CREATE VIEW lake.main_marts.int_b AS SELECT * FROM lake.main_staging.stg_a")
    lake.execute("CREATE VIEW lake.main_marts.mrt_c AS SELECT * FROM lake.main_marts.int_b")
    r = CliRunner().invoke(cli_modulo.cli, ["lake", "backup", "mrt_c", "--bucket", "b", "--dry-run"])
    assert r.exit_code == 0, r.output
    primeira_coluna = [linha.split("│")[1].strip() for linha in r.output.splitlines() if linha.startswith("│")]
    primeiras = [c for c in primeira_coluna if c and c != "Objeto"]
    assert primeiras == ["stg_a", "int_b", "mrt_c"]


def test_modelos_do_pipeline_usa_as_tags_dos_modelos():
    modelos = bk.modelos_do_pipeline("margem-preferencia")
    assert "stg_margem__resolucoes" in modelos
    assert "int_margem__vigencia_prefixos" in modelos
    assert "stg_ncm" not in modelos


def test_modelos_do_pipeline_pasta_propria(tmp_path):
    (tmp_path / "a.sql").write_text("{{ config(tags=['staging', 'ncm']) }} select 1", encoding="utf-8")
    (tmp_path / "b.sql").write_text('{{ config(tags=["staging", "catmats"]) }} select 1', encoding="utf-8")
    (tmp_path / "c.sql").write_text("select 1", encoding="utf-8")
    assert bk.modelos_do_pipeline("ncm", tmp_path) == ["a"]


def test_pipeline_desconhecido():
    with pytest.raises(KeyError):
        bk.modelos_do_pipeline("inexistente")


def test_planejar_separa_tabelas_ausentes_e_traz_as_dependencias_da_view(lake):
    plano = bk.planejar(lake, ["stg_margem__resolucoes", "uma_view", "nao_existe"], "backups", "x")
    assert {i.tabela for i in plano.itens} == {"stg_margem__resolucoes", "stg_margem__itens_resolucao"}
    resolucoes = next(i for i in plano.itens if i.tabela == "stg_margem__resolucoes")
    assert resolucoes.schema_origem == "main_staging"
    assert resolucoes.destino == "stg_margem__resolucoes__x"
    assert resolucoes.motivo == "pedida"
    eventos = next(i for i in plano.itens if i.tabela == "stg_margem__itens_resolucao")
    assert eventos.motivo == "dependência de main_staging.uma_view"
    assert [v.view for v in plano.views] == ["uma_view"]
    assert plano.ausentes == ["nao_existe"]
    assert plano.conflitos == []
    assert plano.externas == []


def test_planejar_ignora_repetidas(lake):
    plano = bk.planejar(lake, ["stg_margem__itens_resolucao", "stg_margem__itens_resolucao"], "backups", "x")
    assert len(plano.itens) == 1


def test_executar_cria_schema_e_copia(lake):
    plano = bk.planejar(lake, ["stg_margem__resolucoes", "stg_margem__itens_resolucao"], "backups", "d1")
    bk.executar(lake, plano)
    assert _linhas(lake, "lake.backups.stg_margem__resolucoes__d1") == 3
    assert _linhas(lake, "lake.backups.stg_margem__itens_resolucao__d1") == 5
    assert bk.contar_linhas(lake, plano) == {"stg_margem__resolucoes__d1": 3, "stg_margem__itens_resolucao__d1": 5}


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
    plano = bk.Plano([ok, quebrado], [], [], [], [], bk.versao_atual(lake), "backups")
    with pytest.raises(duckdb.Error):
        bk.executar(lake, plano)
    existentes = lake.execute(
        "SELECT table_schema FROM information_schema.tables WHERE table_catalog = 'lake'"
    ).fetchall()
    assert ("backups",) not in existentes


# --- views ---------------------------------------------------------------------


def _backup(lake, nomes, sufixo="v1"):
    plano = bk.planejar(lake, nomes, "backups", sufixo)
    bk.executar(lake, plano)
    return plano


def test_view_vira_view_e_leva_as_tabelas_de_que_depende(lake):
    plano = _backup(lake, ["uma_view"])
    tipos = dict(
        lake.execute(
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_catalog = 'lake' AND table_schema = 'backups'"
        ).fetchall()
    )
    assert tipos == {"stg_margem__itens_resolucao__v1": "BASE TABLE", "uma_view__v1": "VIEW"}
    assert _linhas(lake, "lake.backups.uma_view__v1") == 5
    assert bk.contar_linhas(lake, plano) == {"stg_margem__itens_resolucao__v1": 5, "uma_view__v1": 5}


def test_view_com_cte_e_join_le_as_copias(lake):
    _backup(lake, ["mrt_juncao"])
    original = lake.execute("SELECT * FROM lake.main_marts.mrt_juncao ORDER BY id").fetchall()
    assert original
    assert lake.execute("SELECT * FROM lake.backups.mrt_juncao__v1 ORDER BY id").fetchall() == original
    # a view de backup não depende mais das tabelas originais
    lake.execute("DELETE FROM lake.main_staging.stg_margem__itens_resolucao")
    lake.execute("DELETE FROM lake.main_staging.stg_margem__resolucoes")
    assert lake.execute("SELECT * FROM lake.backups.mrt_juncao__v1 ORDER BY id").fetchall() == original


def test_view_sobre_view_recria_toda_a_cadeia_e_as_colunas(lake):
    plano = _backup(lake, ["mrt_sobre_view"])
    assert [v.view for v in plano.views] == ["mrt_juncao", "mrt_sobre_view"]  # dependência antes de quem depende
    assert {i.tabela for i in plano.itens} == {"stg_margem__resolucoes", "stg_margem__itens_resolucao"}
    cols = [c[0] for c in lake.execute("SELECT * FROM lake.backups.mrt_sobre_view__v1").description]
    assert cols == ["a", "b"]
    assert _linhas(lake, "lake.backups.mrt_sobre_view__v1") == _linhas(lake, "lake.main_marts.mrt_sobre_view")
    assert {v.view: v.motivo for v in plano.views} == {
        "mrt_juncao": "dependência de main_marts.mrt_sobre_view",
        "mrt_sobre_view": "pedida",
    }


def test_view_com_coluna_qualificada_pelo_nome_da_tabela(lake):
    _backup(lake, ["mrt_qualificada"])
    assert _linhas(lake, "lake.backups.mrt_qualificada__v1") == 5


def test_pedir_a_tabela_e_a_view_nao_duplica(lake):
    plano = _backup(lake, ["stg_margem__itens_resolucao", "uma_view"])
    assert [i.tabela for i in plano.itens] == ["stg_margem__itens_resolucao"]
    assert plano.itens[0].motivo == "pedida"


def test_view_que_le_arquivo_externo_avisa_e_mantem_a_leitura(lake, tmp_path):
    csv = tmp_path / "x.csv"
    csv.write_text("id\n1\n2\n", encoding="utf-8")
    lake.execute(f"CREATE VIEW lake.main_marts.mrt_externa AS SELECT * FROM read_csv('{csv}')")
    plano = _backup(lake, ["mrt_externa"])
    assert plano.itens == []
    assert plano.externas
    assert _linhas(lake, "lake.backups.mrt_externa__v1") == 2


def test_view_com_dependencia_ausente_e_erro(lake):
    lake.execute("CREATE TABLE lake.main_staging.temporaria AS SELECT 1 AS id")
    lake.execute("CREATE VIEW lake.main_marts.mrt_quebrada AS SELECT * FROM lake.main_staging.temporaria")
    lake.execute("DROP TABLE lake.main_staging.temporaria")
    with pytest.raises(Exception, match="temporaria"):
        bk.planejar(lake, ["mrt_quebrada"], "backups", "v1")


def test_conflito_inclui_views(lake):
    _backup(lake, ["uma_view"])
    plano = bk.planejar(lake, ["uma_view"], "backups", "v1")
    assert set(plano.conflitos) == {"uma_view__v1", "stg_margem__itens_resolucao__v1"}
    bk.executar(lake, plano, substituir=True)
    assert _linhas(lake, "lake.backups.uma_view__v1") == 5


def test_view_como_tabela_nao_copia_as_dependencias(lake):
    plano = bk.planejar(lake, ["mrt_juncao"], "backups", "v1", views_como_tabela=True)
    assert plano.views == []
    assert [(i.tabela, i.de_view) for i in plano.itens] == [("mrt_juncao", True)]
    bk.executar(lake, plano)
    tipos = dict(
        lake.execute(
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_catalog = 'lake' AND table_schema = 'backups'"
        ).fetchall()
    )
    assert tipos == {"mrt_juncao__v1": "BASE TABLE"}
    assert (
        lake.execute("SELECT * FROM lake.backups.mrt_juncao__v1 ORDER BY id").fetchall()
        == lake.execute("SELECT * FROM lake.main_marts.mrt_juncao ORDER BY id").fetchall()
    )


def test_view_como_tabela_recusa_versao_antiga(lake):
    antiga = bk.versao_atual(lake) - 1
    with pytest.raises(ValueError, match="--versao"):
        bk.planejar(lake, ["uma_view"], "backups", "v1", antiga, views_como_tabela=True)


# --- comandos da CLI -----------------------------------------------------------


@pytest.fixture
def cli_com_lake(lake, monkeypatch, tmp_path):
    """Faz a CLI usar o catálogo local e registra as chamadas a `fechar` (o envio ao bucket)."""
    fechadas = []
    (tmp_path / "cwd").mkdir()
    monkeypatch.chdir(tmp_path / "cwd")  # sem meta.ducklake: a CLI não pede confirmação de sobrescrita
    monkeypatch.setattr(cli_modulo, "_conectar_lake", lambda bucket, segredo: lake)
    monkeypatch.setattr(dl, "fechar", lambda con, caminho_meta, segredo: fechadas.append(caminho_meta))
    # a CLI fecha a conexão ao cancelar; o teste continua precisando dela depois
    monkeypatch.setattr(lake.__class__, "close", lambda self: None, raising=False)
    return fechadas


def test_cli_lake_backup_dry_run_nao_altera(lake, cli_com_lake):
    r = CliRunner().invoke(cli_modulo.cli, ["lake", "backup", "stg_margem__resolucoes", "--bucket", "b", "--dry-run"])
    assert r.exit_code == 0, r.output
    assert "nada foi alterado" in r.output
    assert "backups" not in [
        s for (s,) in lake.execute("SELECT schema_name FROM information_schema.schemata").fetchall()
    ]
    assert cli_com_lake == []


def test_cli_lake_backup_cria_e_envia_o_catalogo(lake, cli_com_lake):
    r = CliRunner().invoke(
        cli_modulo.cli,
        [
            "lake",
            "backup",
            "stg_margem__resolucoes",
            "stg_margem__itens_resolucao",
            "--bucket",
            "meu-bucket",
            "--sufixo",
            "t1",
            "--sim",
        ],
    )
    assert r.exit_code == 0, r.output
    assert _linhas(lake, "lake.backups.stg_margem__resolucoes__t1") == 3
    assert _linhas(lake, "lake.backups.stg_margem__itens_resolucao__t1") == 5
    assert cli_com_lake == ["s3://meu-bucket/meta.ducklake"]


def test_cli_lake_backup_pede_confirmacao(lake, cli_com_lake):
    r = CliRunner().invoke(
        cli_modulo.cli, ["lake", "backup", "stg_margem__resolucoes", "--bucket", "b", "--sufixo", "t1"], input="nao\n"
    )
    assert "Operação cancelada" in r.output
    assert cli_com_lake == []
    assert "backups" not in [
        s for (s,) in lake.execute("SELECT schema_name FROM information_schema.schemata").fetchall()
    ]


def test_cli_lake_backup_exige_segredo_de_escrita(cli_com_lake):
    r = CliRunner().invoke(
        cli_modulo.cli,
        [
            "lake",
            "backup",
            "stg_margem__resolucoes",
            "--bucket",
            "b",
            "--segredo",
            "colibri-token-visualizador",
            "--sim",
        ],
    )
    assert "acesso de escrita" in r.output
    assert cli_com_lake == []


def test_cli_lake_backup_recusa_backup_existente(lake, cli_com_lake):
    args = ["lake", "backup", "stg_margem__resolucoes", "--bucket", "b", "--sufixo", "t1", "--sim"]
    assert CliRunner().invoke(cli_modulo.cli, args).exit_code == 0
    r = CliRunner().invoke(cli_modulo.cli, args)
    assert "Já existem backups" in r.output
    assert len(cli_com_lake) == 1  # só o primeiro enviou o catálogo
    assert "--substituir" in r.output


def test_cli_pipeline_backup_so_um_pipeline(lake, cli_com_lake):
    r = CliRunner().invoke(
        cli_modulo.cli,
        ["pipeline", "backup", "margem-preferencia", "--bucket", "b", "--sufixo", "t1", "--sim"],
    )
    assert r.exit_code == 0, r.output
    # só as tabelas do pipeline que existem no catálogo de teste; as demais são avisadas como ausentes
    assert _linhas(lake, "lake.backups.stg_margem__resolucoes__t1") == 3
    assert _linhas(lake, "lake.backups.stg_margem__itens_resolucao__t1") == 5
    assert "Não está no catálogo" in r.output


def test_cli_pipeline_backup_exige_um_pipeline(cli_com_lake):
    """Não existe backup de todos os pipelines de uma vez: o pipeline é obrigatório."""
    r = CliRunner().invoke(cli_modulo.cli, ["pipeline", "backup", "--bucket", "b", "--sim"])
    assert r.exit_code != 0
    assert "Missing argument" in r.output
    assert cli_com_lake == []


def test_cli_exige_o_bucket_nos_dois_comandos(cli_com_lake):
    """O comando sempre escreve: o bucket nunca é assumido."""
    for args in (["lake", "backup", "stg_margem__resolucoes"], ["pipeline", "backup", "ncm"]):
        r = CliRunner().invoke(cli_modulo.cli, [*args, "--sim"])
        assert r.exit_code != 0
        assert "--bucket" in r.output
    assert cli_com_lake == []


def test_cli_backup_de_view_mostra_tipo_e_motivo(lake, cli_com_lake):
    r = CliRunner().invoke(cli_modulo.cli, ["lake", "backup", "uma_view", "--bucket", "b", "--dry-run"])
    assert r.exit_code == 0, r.output
    assert "view" in r.output and "dependência de" in r.output
    assert "1 view(s)" in " ".join(r.output.split())


def test_cli_backup_de_view_avisa_das_dependencias_e_oferece_tabela(lake, cli_com_lake):
    r = CliRunner().invoke(cli_modulo.cli, ["lake", "backup", "mrt_juncao", "--bucket", "b", "--dry-run"])
    assert "todas as tabelas de que ela depende" in r.output
    assert "2 tabela(s) além das pedidas" in " ".join(r.output.split())
    assert "--views-como-tabela" in r.output


def test_cli_pergunta_se_grava_a_view_como_tabela(lake, cli_com_lake):
    args = ["lake", "backup", "mrt_juncao", "--bucket", "b", "--sufixo", "t1"]
    r = CliRunner().invoke(cli_modulo.cli, args, input="s\nsim\n")
    assert r.exit_code == 0, r.output
    assert "view → tabela" in r.output
    tipos = dict(
        lake.execute(
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_catalog = 'lake' AND table_schema = 'backups'"
        ).fetchall()
    )
    assert tipos == {"mrt_juncao__t1": "BASE TABLE"}


def test_cli_flag_views_como_tabela_nao_avisa(lake, cli_com_lake):
    versao = bk.versao_atual(lake)  # o próprio backup cria um snapshot novo
    args = ["lake", "backup", "mrt_juncao", "--bucket", "b", "--views-como-tabela", "--sim"]
    r = CliRunner().invoke(cli_modulo.cli, args)
    assert r.exit_code == 0, r.output
    assert "todas as tabelas de que ela depende" not in r.output
    sufixo = bk.sufixo_padrao(datetime.now(cli_modulo.FUSO), versao)
    assert _linhas(lake, f"lake.backups.mrt_juncao__{sufixo}") > 0
    assert re.search(r"__\d{4}_\d{2}_\d{2}_v\d+", r.output)


@pytest.fixture
def target_local(tmp_path, monkeypatch):
    """Um target do dbt com catálogo local (dados em disco) e um profiles.yml de mentira."""
    import utils.abrir_lake_local as local

    con = duckdb.connect()
    try:
        con.execute("INSTALL ducklake")
        con.execute("LOAD ducklake")
        con.execute("INSTALL httpfs")
        con.execute("LOAD httpfs")
    except duckdb.Error:
        pytest.skip("extensões indisponíveis")
    pasta = tmp_path / "dbt"
    pasta.mkdir()
    con.execute(f"ATTACH 'ducklake:{tmp_path}/meta.ducklake' AS lake (DATA_PATH '{tmp_path}/dados/')")
    con.execute("CREATE SCHEMA lake.main_staging")
    con.execute("CREATE TABLE lake.main_staging.stg_margem__resolucoes AS SELECT * FROM range(3) t(id)")
    con.close()
    (pasta / "profiles.yml").write_text(
        f"""
colibri:
  target: teste
  outputs:
    teste:
      attach:
        - path: "ducklake:../meta.ducklake"
          alias: lake
          options: {{data_path: "{tmp_path}/dados/", override_data_path: true}}
      secrets:
        - {{type: s3, key_id: x, secret: y, endpoint: localhost:1}}
    remoto:
      attach:
        - path: "ducklake:s3://algum-bucket/meta.ducklake"
          alias: lake
          options: {{data_path: "s3://algum-bucket/lake/"}}
      secrets:
        - {{type: s3, key_id: x, secret: y, endpoint: localhost:1}}
""",
        encoding="utf-8",
    )
    monkeypatch.setattr(local, "PASTA_PROFILES", str(pasta))

    def sem_bucket(*args, **kwargs):
        raise AssertionError("não deve falar com o bucket")

    monkeypatch.setattr(cli_modulo, "_conectar_lake", sem_bucket)
    monkeypatch.setattr(dl, "fechar", sem_bucket)
    return tmp_path


def test_cli_target_faz_backup_no_catalogo_local_sem_bucket(target_local):
    args = ["lake", "backup", "stg_margem__resolucoes", "--target", "teste", "--sufixo", "t1", "--sim"]
    r = CliRunner().invoke(cli_modulo.cli, args)
    assert r.exit_code == 0, r.output
    assert "nada foi enviado ao bucket" in " ".join(r.output.split())

    con = duckdb.connect()
    con.execute("LOAD ducklake")
    con.execute(f"ATTACH 'ducklake:{target_local}/meta.ducklake' AS lake (DATA_PATH '{target_local}/dados/')")
    assert _linhas(con, "lake.backups.stg_margem__resolucoes__t1") == 3
    con.close()


def test_cli_exige_bucket_ou_target_e_nao_os_dois(cli_com_lake):
    base = ["lake", "backup", "stg_margem__resolucoes", "--sim"]
    for extra in ([], ["--bucket", "b", "--target", "teste"]):
        r = CliRunner().invoke(cli_modulo.cli, [*base, *extra])
        assert r.exit_code != 0
        assert "--bucket" in r.output and "--target" in r.output
    assert cli_com_lake == []


def test_cli_target_recusa_catalogo_remoto(target_local):
    r = CliRunner().invoke(cli_modulo.cli, ["lake", "backup", "x", "--target", "remoto", "--sim"])
    assert r.exit_code != 0
    assert "remoto" in r.output


def test_cli_bucket_avisa_e_pergunta_antes_de_sobrescrever_o_catalogo_local(lake, cli_com_lake, tmp_path):
    (tmp_path / "cwd" / "meta.ducklake").write_text("meu catálogo local")
    args = ["lake", "backup", "stg_margem__resolucoes", "--bucket", "b", "--dry-run"]

    r = CliRunner().invoke(cli_modulo.cli, args, input="n\n")
    assert "Já existe um catálogo local" in r.output
    assert "Operação cancelada" in r.output
    assert "nada foi alterado" not in r.output  # nem chegou a baixar o catálogo

    r = CliRunner().invoke(cli_modulo.cli, args, input="s\n")
    assert r.exit_code == 0, r.output
    assert "nada foi alterado" in r.output


def test_cli_bucket_sim_avisa_mas_nao_pergunta(lake, cli_com_lake, tmp_path):
    (tmp_path / "cwd" / "meta.ducklake").write_text("meu catálogo local")
    r = CliRunner().invoke(cli_modulo.cli, ["lake", "backup", "stg_margem__resolucoes", "--bucket", "b", "--sim"])
    assert r.exit_code == 0, r.output
    assert "Já existe um catálogo local" in r.output
    assert "Sobrescrever" not in r.output


def test_cli_sem_catalogo_local_nao_pergunta(lake, cli_com_lake):
    r = CliRunner().invoke(cli_modulo.cli, ["lake", "backup", "stg_margem__resolucoes", "--bucket", "b", "--dry-run"])
    assert r.exit_code == 0, r.output
    assert "Já existe um catálogo local" not in r.output


def test_cli_ajuda_dos_dois_comandos():
    for args in (["lake", "backup", "--help"], ["pipeline", "backup", "--help"]):
        r = CliRunner().invoke(cli_modulo.cli, args)
        assert r.exit_code == 0
        assert "--sufixo" in r.output and "--dry-run" in r.output
