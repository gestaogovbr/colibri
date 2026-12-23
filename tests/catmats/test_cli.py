import json
from datetime import UTC, datetime
from hashlib import sha256
from textwrap import dedent

import duckdb
import pytest
from click.testing import CliRunner

from cli import cli
from ingestion.catmats import aplicacao, orquestracao
from ingestion.catmats.captura import ResultadoCaptura
from ingestion.catmats.manifesto import Manifesto, ReferenciaAplicada
from ingestion.catmats.snapshot import CABECALHO_ESPERADO


@pytest.fixture
def preparar_cli(tmp_path):
    profiles = tmp_path / "profiles"
    profiles.mkdir()
    (tmp_path / "lake").mkdir()
    (profiles / "profiles.yml").write_text(
        dedent("""
        colibri:
          target: local
          outputs:
            local:
              attach:
                - path: ducklake:../catmat.ducklake
                  alias: lake
                  options: {data_path: ../lake}
            remoto:
              attach:
                - path: ducklake:../catmat.ducklake
                  options: {data_path: "s3://fixture-local/lake/"}
        """),
        encoding="utf-8",
    )
    artefatos = tmp_path / "persistente" / "artefatos"
    manifesto = artefatos.parent / "manifesto.duckdb"

    def invocar(target):
        return CliRunner().invoke(
            cli,
            [
                "pipeline",
                "catmat-preparar",
                "--target",
                target,
                "--profiles-dir",
                str(profiles),
                "--artefatos",
                str(artefatos),
                "--manifesto",
                str(manifesto),
                "--execucao",
                "coleta-a",
            ],
        )

    return invocar, artefatos, manifesto


@pytest.fixture
def capturas_catmat(monkeypatch):
    csv = (";".join(CABECALHO_ESPERADO) + "\n1;Grupo;10;Classe;101;PDM;1;Um;0012;;2026-12-15 10:00:00;True\n").encode()
    capturas = []

    def capturar(destino, *, referencia=None):
        capturas.append(destino)
        destino.write_bytes(csv)
        return ResultadoCaptura(
            "recebido", destino, sha256(csv).hexdigest(), len(csv), None, None, datetime(2026, 12, 18, tzinfo=UTC)
        )

    monkeypatch.setattr(orquestracao, "baixar_snapshot", capturar)

    return capturas


def test_cli_prepara_e_retoma_lote_sem_liberar_completude(preparar_cli, capturas_catmat, tmp_path):
    invocar, artefatos, manifesto = preparar_cli

    primeira = invocar("local")
    assert primeira.exit_code == 0, primeira.output
    retomada = invocar("local")
    assert retomada.exit_code == 0, retomada.output

    resultado = json.loads(primeira.output)
    assert json.loads(retomada.output) == resultado
    assert len(capturas_catmat) == 1
    assert resultado["target"] == "local"
    assert resultado["situacao"] == "preparado"
    assert resultado["contagens"] == {"INSERT": 1, "UPDATE": 0, "DELETE": 0}
    assert resultado["diagnostico_completude"]["registros_atuais"] == 1
    assert resultado["diagnostico_completude"]["registros_anteriores"] is None
    assert (artefatos / "deltas").is_dir()
    assert not (tmp_path / "catmat.ducklake").exists()
    with Manifesto(manifesto) as banco:
        lote = banco.consultar_lote(resultado["lote_id"])
        assert lote.estado == "preparado"
        assert banco.referencia_aplicada("catmat-cnbs", "local") == ReferenciaAplicada()

    tentativa = CliRunner().invoke(
        cli,
        [
            "pipeline",
            "catmat-aplicar",
            "--target",
            "local",
            "--profiles-dir",
            str(tmp_path / "profiles"),
            "--manifesto",
            str(manifesto),
            "--lote-id",
            resultado["lote_id"],
        ],
    )
    assert tentativa.exit_code != 0
    assert "não está liberado para aplicação" in tentativa.output
    assert not (tmp_path / "catmat.ducklake").exists()


@pytest.mark.parametrize(
    ("target", "mensagem"), [("ausente", "não encontrado"), ("remoto", "catálogo e data_path locais")]
)
def test_cli_recusa_target_antes_da_preparacao(preparar_cli, monkeypatch, target, mensagem):
    invocar, artefatos, manifesto = preparar_cli
    monkeypatch.setattr(
        orquestracao,
        "preparar_execucao",
        lambda *args, **kwargs: pytest.fail("preparação chamada com target inválido"),
    )

    resultado = invocar(target)

    assert resultado.exit_code != 0
    assert mensagem in resultado.output
    assert not artefatos.parent.exists()
    assert not manifesto.exists()


def test_cli_aplica_lote_liberado_sem_duplicar_eventos(preparar_cli, capturas_catmat, tmp_path):
    invocar, _, manifesto = preparar_cli

    # Preparar o lote
    preparado = invocar("local")
    assert preparado.exit_code == 0, preparado.output
    lote_id = json.loads(preparado.output)["lote_id"]

    # Liberar a completude pela CLI
    liberado = CliRunner().invoke(
        cli,
        [
            "pipeline",
            "catmat-liberar",
            "--manifesto",
            str(manifesto),
            "--lote-id",
            lote_id,
            "--responsavel",
            "fixture local",
            "--justificativa",
            "dados sintéticos controlados",
        ],
    )

    assert liberado.exit_code == 0, liberado.output
    assert json.loads(liberado.output)["estado"] == "pronto"

    with Manifesto(manifesto) as banco:
        lote = banco.consultar_lote(lote_id)
        assert lote.estado == "pronto"

    argumentos = [
        "pipeline",
        "catmat-aplicar",
        "--target",
        "local",
        "--profiles-dir",
        str(tmp_path / "profiles"),
        "--manifesto",
        str(manifesto),
        "--lote-id",
        lote_id,
    ]

    catalogo = tmp_path / "catmat.ducklake"
    dados = tmp_path / "lake"

    # Aplicar e reaplicar o mesmo lote
    for _ in range(2):
        aplicada = CliRunner().invoke(cli, argumentos)
        assert aplicada.exit_code == 0, aplicada.output

        resultado = json.loads(aplicada.output)
        assert resultado["target"] == "local"
        assert resultado["lote_id"] == lote_id
        assert resultado["geracao"] == 1
        assert resultado["fotografia_id"] == lote.fotografia_candidata

        assert catalogo.is_file()

        # Verificar os eventos efetivamente persistidos
        with aplicacao.abrir_catalogo_local(catalogo, dados) as con:
            contagens = con.execute("""
                SELECT
                    (SELECT count(*) FROM lake.main_staging.catmats_eventos),
                    (SELECT count(*) FROM lake.main_staging.catmats_lotes)
            """).fetchone()

        assert contagens == (1, 1)

    # Conferir o estado final do manifesto
    with Manifesto(manifesto) as banco:
        assert banco.consultar_lote(lote_id).estado == "aplicado"
        assert banco.referencia_aplicada("catmat-cnbs", "local") == ReferenciaAplicada(1, lote.fotografia_candidata)

    assert len(capturas_catmat) == 1


def test_cli_libera_lote_preparado(
    preparar_cli,
    capturas_catmat,
    tmp_path,
):
    invocar, _, manifesto = preparar_cli

    preparado = invocar("local")
    assert preparado.exit_code == 0, preparado.output

    lote_id = json.loads(preparado.output)["lote_id"]

    resultado = CliRunner().invoke(
        cli,
        [
            "pipeline",
            "catmat-liberar",
            "--manifesto",
            str(manifesto),
            "--lote-id",
            lote_id,
            "--responsavel",
            "fixture local",
            "--justificativa",
            "Dados sintéticos controlados",
        ],
    )

    assert resultado.exit_code == 0, resultado.output

    resposta = json.loads(resultado.output)

    assert resposta["lote_id"] == lote_id
    assert resposta["estado"] == "pronto"

    assert resposta["responsavel"] == "fixture local"
    assert resposta["justificativa"] == "Dados sintéticos controlados"

    with Manifesto(manifesto) as banco:
        lote = banco.consultar_lote(lote_id)

        assert lote.estado == "pronto"

        assert (
            banco.referencia_aplicada(
                "catmat-cnbs",
                "local",
            )
            == ReferenciaAplicada()
        )

    assert not (tmp_path / "catmat.ducklake").exists()
    assert len(capturas_catmat) == 1


@pytest.mark.parametrize(
    ("responsavel", "justificativa", "mensagem"),
    [
        ("", "Dados controlados", "responsável não vazio"),
        ("   ", "Dados controlados", "responsável não vazio"),
        ("fixture local", "", "justificativa não vazia"),
        ("fixture local", "   ", "justificativa não vazia"),
    ],
)
def test_cli_recusa_liberacao_sem_identificacao(
    preparar_cli,
    capturas_catmat,
    responsavel,
    justificativa,
    mensagem,
):
    invocar, _, manifesto = preparar_cli

    preparado = invocar("local")
    assert preparado.exit_code == 0, preparado.output

    lote_id = json.loads(preparado.output)["lote_id"]

    resultado = CliRunner().invoke(
        cli,
        [
            "pipeline",
            "catmat-liberar",
            "--manifesto",
            str(manifesto),
            "--lote-id",
            lote_id,
            "--responsavel",
            responsavel,
            "--justificativa",
            justificativa,
        ],
    )

    assert resultado.exit_code != 0
    assert mensagem in resultado.output

    with Manifesto(manifesto) as banco:
        lote = banco.consultar_lote(lote_id)

        assert lote.estado == "preparado"


# --- Revisão ---


def _liberar(manifesto, lote_id, responsavel="fixture local", justificativa="dados controlados"):
    return CliRunner().invoke(
        cli,
        [
            "pipeline",
            "catmat-liberar",
            "--manifesto",
            str(manifesto),
            "--lote-id",
            lote_id,
            "--responsavel",
            responsavel,
            "--justificativa",
            justificativa,
        ],
    )


def test_cli_liberacao_persiste_auditoria_e_repeticao_nao_duplica(preparar_cli, capturas_catmat):
    invocar, _, manifesto = preparar_cli
    lote_id = json.loads(invocar("local").output)["lote_id"]

    assert _liberar(manifesto, lote_id, "Ana", "conferido com a fonte").exit_code == 0
    repetida = _liberar(manifesto, lote_id, "Outro", "outra")

    assert repetida.exit_code == 1
    assert "no estado pronto" in repetida.output
    with Manifesto(manifesto) as banco:
        decisoes = [e for e in banco.consultar_eventos(lote_id) if e.acao == "pronto"]
    assert [(e.responsavel, e.detalhe) for e in decisoes] == [("Ana", "conferido com a fonte")]


def test_cli_liberacao_desfaz_estado_se_o_evento_falhar(preparar_cli, capturas_catmat, monkeypatch):
    invocar, _, manifesto = preparar_cli
    lote_id = json.loads(invocar("local").output)["lote_id"]

    def falhar(*args, **kwargs):
        raise OSError("falha na auditoria")

    monkeypatch.setattr(Manifesto, "_gravar_evento", falhar)
    resultado = _liberar(manifesto, lote_id)

    assert resultado.exit_code == 1
    with Manifesto(manifesto) as banco:
        assert banco.consultar_lote(lote_id).estado == "preparado"


@pytest.mark.parametrize("lote_id", ["", "  ", "inexistente"])
def test_cli_liberacao_recusa_lote_invalido(preparar_cli, capturas_catmat, lote_id):
    invocar, _, manifesto = preparar_cli
    assert invocar("local").exit_code == 0

    resultado = _liberar(manifesto, lote_id)

    assert resultado.exit_code != 0
    assert isinstance(resultado.exception, SystemExit)


def test_cli_liberacao_com_arquivo_que_nao_e_duckdb(tmp_path):
    manifesto = tmp_path / "manifesto.duckdb"

    conteudo = b"isto nao e um banco" * 1000
    manifesto.write_bytes(conteudo)

    resultado = _liberar(manifesto, "qualquer")

    assert resultado.exit_code != 0
    assert isinstance(resultado.exception, SystemExit)
    assert "Error:" in resultado.output

    assert manifesto.read_bytes() == conteudo


# @pytest.mark.xfail(strict=True, reason='R4: gzip truncado vira só "Aborted!", sem diagnóstico')
# def test_cli_preparar_com_download_gzip_truncado(preparar_cli, monkeypatch):
#    invocar, _, _ = preparar_cli
#
#    def truncado(*args, **kwargs):
#        raise EOFError("Compressed file ended before the end-of-stream marker was reached")
#    monkeypatch.setattr(orquestracao, "baixar_snapshot", truncado)
#
#    resultado = invocar("local")
#
#    assert resultado.exit_code == 1
#    assert "Aborted" not in resultado.output, resultado.output


def test_cli_liberacao_nao_inicializa_banco_vazio(tmp_path):
    caminho = tmp_path / "vazio.duckdb"
    duckdb.connect(str(caminho)).close()

    resultado = _liberar(caminho, "qualquer")

    assert resultado.exit_code != 0
    assert "Manifesto CATMAT não inicializado" in resultado.output

    with duckdb.connect(str(caminho), read_only=True) as con:
        assert con.execute("SHOW TABLES").fetchall() == []
