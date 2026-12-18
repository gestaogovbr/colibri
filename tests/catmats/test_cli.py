import json
from datetime import UTC, datetime
from hashlib import sha256
from textwrap import dedent

import pytest
from click.testing import CliRunner

from cli import cli
from ingestion.catmats import orquestracao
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


def test_cli_prepara_e_retoma_lote_sem_liberar_completude(preparar_cli, monkeypatch, tmp_path):
    invocar, artefatos, manifesto = preparar_cli
    csv = (";".join(CABECALHO_ESPERADO) + "\n1;Grupo;10;Classe;101;PDM;1;Um;0012;;2026-12-15 10:00:00;True\n").encode()
    capturas = []

    def capturar(destino, *, referencia=None):
        capturas.append(destino)
        destino.write_bytes(csv)
        return ResultadoCaptura(
            "recebido", destino, sha256(csv).hexdigest(), len(csv), None, None, datetime(2026, 12, 18, tzinfo=UTC)
        )

    monkeypatch.setattr(orquestracao, "baixar_snapshot", capturar)
    primeira = invocar("local")
    assert primeira.exit_code == 0, primeira.output
    retomada = invocar("local")
    assert retomada.exit_code == 0, retomada.output

    resultado = json.loads(primeira.output)
    assert json.loads(retomada.output) == resultado
    assert len(capturas) == 1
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
