"""O catálogo local e o bucket de cada comando saem de um target do dbt/profiles.yml (#152, #136).

Sem rede: o profiles.yml é escrito em tmp_path, e o S3 é um cliente falso que guarda os
objetos num dicionário e registra cada download e envio.
"""

import json
import os
import textwrap

import click
import pytest
from botocore.exceptions import ClientError
from click.testing import CliRunner

import cli
import utils.abrir_lake_local as local
import utils.lake_do_target as ldt
from utils.baixar_catalogo import baixar_catalogo

PROFILES = """
colibri:
  target: dev
  outputs:
    dev: &default
      type: duckdb
      path: ../dados/lakehouse_dev.duckdb
      secrets:
        - {type: s3, key_id: K, secret: S, endpoint: exemplo.invalid}
      attach:
        - path: ducklake:../meta_dev.ducklake
          alias: lake
          options: {data_path: "s3://colibri-dev/lake/", override_data_path: true}
    prod:
      <<: *default
      attach:
        - path: ducklake:../meta.ducklake
          alias: lake
          options: {data_path: "s3://colibri-prod/lake/"}
    bruno:
      <<: *default
      attach:
        - path: ducklake:../meta_bruno.ducklake
          alias: lake
          options: {data_path: "s3://colibri-dev-bruno/lake/", override_data_path: true}
    sem_override:
      <<: *default
      attach:
        - path: ducklake:../meta_x.ducklake
          alias: lake
          options: {data_path: "s3://colibri-dev-x/lake/"}
    remoto:
      <<: *default
      attach:
        - path: ducklake:s3://colibri-dev/meta.ducklake
          alias: lake
          options: {data_path: "s3://colibri-dev/lake/", override_data_path: true}
    sem_s3:
      <<: *default
      attach:
        - path: ducklake:../meta_local.ducklake
          alias: lake
          options: {data_path: "../dados/lake/", override_data_path: true}
"""


class S3Falso:
    """Objetos em {bucket: {chave: conteúdo}}; registra downloads e envios como (bucket, chave, arquivo local)."""

    def __init__(self, buckets: dict):
        self.buckets = buckets
        self.downloads: list[tuple[str, str, str]] = []
        self.envios: list[tuple[str, str, str]] = []

    def download_file(self, bucket, chave, destino):
        if chave not in self.buckets.get(bucket, {}):
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        self.downloads.append((bucket, chave, os.path.abspath(destino)))
        with open(destino, "w") as f:
            f.write(self.buckets[bucket][chave])


@pytest.fixture
def raiz(tmp_path, monkeypatch):
    """Repositório falso: <raiz>/dbt/profiles.yml, com os catálogos em <raiz>/meta*.ducklake."""
    (tmp_path / "dbt").mkdir()
    (tmp_path / "dbt" / "profiles.yml").write_text(textwrap.dedent(PROFILES))
    monkeypatch.setattr(local, "PASTA_PROFILES", str(tmp_path / "dbt"))
    # o último target usado (do `lake ui-local`) não pode influenciar estes comandos
    ultimo = tmp_path / "ultimo_target"
    ultimo.write_text(json.dumps({"colibri": "bruno"}))
    monkeypatch.setattr(local, "ARQUIVO_ULTIMO_TARGET", str(ultimo))
    return tmp_path


# --- resolver_lake ---------------------------------------------------------------


def test_bucket_vem_do_data_path_e_catalogo_do_attach(raiz):
    lake = ldt.resolver_lake("bruno")
    assert lake.target == "bruno"
    assert lake.bucket == "colibri-dev-bruno"
    assert lake.catalogo == str(raiz / "meta_bruno.ducklake")  # ainda não existe: tudo bem
    assert lake.caminho_meta == "s3://colibri-dev-bruno/meta.ducklake"


def test_sem_target_usa_o_padrao_do_profile_e_nao_o_ultimo_usado(raiz):
    assert ldt.resolver_lake().target == "dev"


def test_prod_dispensa_override_data_path(raiz):
    lake = ldt.resolver_lake("prod")
    assert (lake.bucket, lake.catalogo) == ("colibri-prod", str(raiz / "meta.ducklake"))


@pytest.mark.parametrize(
    ("target", "trecho"),
    [("sem_override", "override_data_path"), ("remoto", "remoto"), ("sem_s3", "s3://"), ("nao_existe", "nao_existe")],
)
def test_recusa_target_incoerente(raiz, target, trecho):
    with pytest.raises(click.ClickException, match=trecho):
        ldt.resolver_lake(target)


# --- baixar_catalogo ---------------------------------------------------------------


def test_baixar_catalogo_grava_no_destino_e_nao_na_pasta_atual(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "meta.ducklake").write_text("do prod")
    destino = tmp_path / "sub" / "meta_bruno.ducklake"

    assert baixar_catalogo(S3Falso({"b": {"meta.ducklake": "remoto"}}), "b", "meta.ducklake", str(destino))

    assert destino.read_text() == "remoto"
    assert (tmp_path / "meta.ducklake").read_text() == "do prod"


def test_catalogo_inexistente_no_bucket_apaga_so_o_destino(tmp_path):
    (tmp_path / "meta.ducklake").write_text("do prod")
    destino = tmp_path / "meta_bruno.ducklake"
    destino.write_text("velho")

    assert not baixar_catalogo(S3Falso({"b": {}}), "b", "meta.ducklake", str(destino))

    assert not destino.exists()
    assert (tmp_path / "meta.ducklake").read_text() == "do prod"


# --- dbt ---------------------------------------------------------------------------


def _vars(comando: list[str]) -> dict:
    return json.loads(comando[comando.index("--vars") + 1])


def test_dbt_roda_no_target_com_o_bucket_dele(raiz):
    comando = ldt.comando_dbt_run(ldt.resolver_lake("bruno"), "stg_x", {"outra": 1})
    assert comando[comando.index("--target") + 1] == "bruno"
    assert _vars(comando) == {"bucket_lake": "colibri-dev-bruno", "outra": 1}
    assert "--full-refresh" not in comando


def test_catalogo_novo_libera_a_checagem_de_catalogo_vazio(raiz):
    comando = ldt.comando_dbt_run(ldt.resolver_lake("bruno"), "stg_x", catalogo_novo=True)
    assert _vars(comando)[ldt.VAR_PERMITIR_CATALOGO_VAZIO] is True


# --- pipelines -----------------------------------------------------------------------


@pytest.fixture
def s3_pipeline(raiz, monkeypatch):
    """Pipelines com S3 e dbt falsos. Devolve o S3 e a lista de comandos do dbt."""
    s3 = S3Falso({"colibri-dev-bruno": {"meta.ducklake": "catálogo herdado da produção"}, "colibri-prod": {}})
    comandos = []

    def enviar(caminho, bucket, segredo, chave):
        s3.envios.append((bucket, chave, os.path.abspath(caminho)))

    monkeypatch.chdir(raiz)  # o pipeline faz chdir; o monkeypatch volta à pasta original no fim
    monkeypatch.setattr(ldt, "carregar_segredo", lambda nome: {})
    monkeypatch.setattr(ldt, "criar_cliente", lambda config: s3)
    monkeypatch.setattr(ldt, "salvar_arquivo_no_bucket", enviar)
    monkeypatch.setattr(ldt.subprocess, "run", lambda comando, **kw: comandos.append(comando))
    return s3, comandos


def test_pipeline_baixa_roda_e_envia_o_catalogo_do_target(raiz, s3_pipeline):
    import ingestion.margem_preferencia.pipeline as margem

    s3, comandos = s3_pipeline
    margem.main(target="bruno")

    catalogo = str(raiz / "meta_bruno.ducklake")
    assert s3.downloads == [("colibri-dev-bruno", "meta.ducklake", catalogo)]
    assert open(catalogo).read() == "catálogo herdado da produção"
    assert [c[c.index("--target") + 1] for c in comandos] == ["bruno"]
    assert ldt.VAR_PERMITIR_CATALOGO_VAZIO not in _vars(comandos[0])
    assert s3.envios == [("colibri-dev-bruno", "meta.ducklake", catalogo)]
    assert not (raiz / "meta.ducklake").exists()  # o catálogo do prod não é tocado


def test_pipeline_em_bucket_sem_catalogo_permite_comecar_do_zero(raiz, s3_pipeline):
    import ingestion.tradutor_catmat_ncm.pipeline as tradutor

    s3, comandos = s3_pipeline
    s3.buckets["colibri-dev-bruno"] = {}
    tradutor.main(target="bruno")

    assert _vars(comandos[0])[ldt.VAR_PERMITIR_CATALOGO_VAZIO] is True


def test_pipeline_run_repassa_o_target_a_todos_os_pipelines(raiz, monkeypatch):
    import importlib

    nomes = ["ncm", "pncp_comprasgov", "catmats", "nfe_cgu", "margem_preferencia", "tradutor_catmat_ncm"]
    chamadas = []
    for nome in nomes:
        modulo = importlib.import_module(f"ingestion.{nome}.pipeline")
        monkeypatch.setattr(modulo, "main", lambda target, nome=nome: chamadas.append((nome, target)))

    r = CliRunner().invoke(cli.cli, ["pipeline", "run", "--target", "bruno"])

    assert r.exit_code == 0, r.output
    assert chamadas == [(nome, "bruno") for nome in nomes]
    assert "colibri-dev-bruno" in r.output


def test_pipeline_run_padrao_e_prod(raiz, monkeypatch):
    import ingestion.ncm.pipeline as ncm

    chamadas = []
    monkeypatch.setattr(ncm, "main", lambda target: chamadas.append(target))
    r = CliRunner().invoke(cli.cli, ["pipeline", "run", "--apenas", "ncm"])
    assert r.exit_code == 0, r.output
    assert chamadas == ["prod"]


def test_pipeline_run_recusa_target_incoerente_antes_de_rodar(raiz, monkeypatch):
    import ingestion.ncm.pipeline as ncm

    monkeypatch.setattr(ncm, "main", lambda target: pytest.fail("não deveria rodar"))
    r = CliRunner().invoke(cli.cli, ["pipeline", "run", "--apenas", "ncm", "--target", "sem_override"])
    assert r.exit_code != 0
    assert "override_data_path" in r.output


def test_pipeline_run_explica_que_bucket_foi_removido(raiz):
    r = CliRunner().invoke(cli.cli, ["pipeline", "run", "--bucket", "colibri-dev"])
    assert r.exit_code != 0
    assert "--target" in r.output


# --- sincronizar -----------------------------------------------------------------------


def test_sincronizar_baixa_o_catalogo_para_o_arquivo_do_target(raiz, monkeypatch):
    s3 = S3Falso({"colibri-dev-bruno": {"meta.ducklake": "catálogo do bruno", "catmats_manifesto.csv": "m"}})
    monkeypatch.setattr(cli, "_cliente", lambda segredo: s3)
    monkeypatch.setattr(cli, "PASTA_MANIFESTOS", str(raiz / "dados" / "manifestos"))
    (raiz / "meta.ducklake").write_text("do prod")

    r = CliRunner().invoke(cli.cli, ["sincronizar", "--target", "bruno"])

    assert r.exit_code == 0, r.output
    assert (raiz / "meta_bruno.ducklake").read_text() == "catálogo do bruno"
    assert (raiz / "dados" / "manifestos" / "catmats_manifesto.csv").read_text() == "m"
    assert (raiz / "meta.ducklake").read_text() == "do prod"


def test_sincronizar_sem_target_prepara_o_dev(raiz, monkeypatch):
    s3 = S3Falso({"colibri-dev": {"meta.ducklake": "catálogo do dev"}})
    monkeypatch.setattr(cli, "_cliente", lambda segredo: s3)
    monkeypatch.setattr(cli, "PASTA_MANIFESTOS", str(raiz / "dados" / "manifestos"))

    r = CliRunner().invoke(cli.cli, ["sincronizar"])

    assert r.exit_code == 0, r.output
    assert (raiz / "meta_dev.ducklake").read_text() == "catálogo do dev"


# --- comandos lake --bucket --------------------------------------------------------------


@pytest.mark.parametrize("comando", [["lake", "tables"], ["lake", "query", "select 1"]])
def test_lake_bucket_usa_copia_temporaria(raiz, monkeypatch, comando):
    import utils.ducklake as dl

    destinos = []

    class Conexao:
        def execute(self, *args):
            raise RuntimeError("fim do teste")

        def close(self):
            pass

    def conectar(caminho_meta, data_path, segredo, catalogo_local):
        destinos.append(catalogo_local)
        return Conexao()

    monkeypatch.chdir(raiz)
    monkeypatch.setattr(dl, "conectar", conectar)
    CliRunner().invoke(cli.cli, [*comando, "--bucket", "colibri-dev"])

    (destino,) = destinos
    assert os.path.dirname(os.path.abspath(destino)) != str(raiz)
    assert sorted(p.name for p in raiz.iterdir()) == ["dbt", "ultimo_target"]  # nada novo na raiz


# --- bucket clone --target ------------------------------------------------------------------


class S3Clone(S3Falso):
    """O mínimo do S3 para um clone de um bucket com só o catálogo."""

    def list_buckets(self):
        return {"Buckets": [{"Name": nome} for nome in self.buckets]}

    def get_paginator(self, _nome):
        buckets = self.buckets

        class Paginador:
            def paginate(self, Bucket, Prefix):
                yield {
                    "Contents": [
                        {"Key": k, "Size": len(v), "ETag": f'"{abs(hash(v)):x}"'}
                        for k, v in buckets[Bucket].items()
                        if k.startswith(Prefix)
                    ]
                }

        return Paginador()

    def copy_object(self, Bucket, Key, CopySource, **extra):
        self.buckets[Bucket][Key] = self.buckets[CopySource["Bucket"]][Key]

    def put_object(self, Bucket, Key, Body, ContentType):
        pass


def _clonar(raiz, monkeypatch, s3, *args):
    monkeypatch.setattr(cli, "_cliente", lambda segredo, max_conexoes=10: s3)
    return CliRunner().invoke(cli.cli, ["bucket", "clone", "colibri-prod", *args, "--yes"])


def test_clone_com_target_baixa_o_catalogo_para_o_arquivo_do_target(raiz, monkeypatch):
    s3 = S3Clone({"colibri-prod": {"meta.ducklake": "catálogo da produção"}, "colibri-dev-bruno": {}})

    r = _clonar(raiz, monkeypatch, s3, "--target", "bruno")

    assert r.exit_code == 0, r.output
    assert s3.buckets["colibri-dev-bruno"]["meta.ducklake"] == "catálogo da produção"  # no bucket: meta.ducklake
    assert (raiz / "meta_bruno.ducklake").read_text() == "catálogo da produção"  # na máquina: o do target
    assert not (raiz / "meta.ducklake.baixando").exists()


def test_clone_com_target_e_destino_diferente_recusa(raiz, monkeypatch):
    s3 = S3Clone({"colibri-prod": {"meta.ducklake": "x"}, "colibri-dev": {}})
    r = _clonar(raiz, monkeypatch, s3, "colibri-dev", "--target", "bruno")
    assert r.exit_code != 0
    assert "colibri-dev-bruno" in r.output
    assert s3.buckets["colibri-dev"] == {}


def test_clone_sem_catalogo_no_destino_mantem_o_catalogo_local(raiz, monkeypatch):
    s3 = S3Clone({"colibri-prod": {"lake/a.parquet": "dados"}, "colibri-dev-bruno": {}})
    (raiz / "meta_bruno.ducklake").write_text("meu catálogo")

    r = _clonar(raiz, monkeypatch, s3, "--target", "bruno")

    assert r.exit_code == 0, r.output
    assert (raiz / "meta_bruno.ducklake").read_text() == "meu catálogo"
