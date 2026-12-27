from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from textwrap import dedent

import click
import pytest

from ingestion.catmats import aplicacao, orquestracao
from ingestion.catmats.captura import ResultadoCaptura
from ingestion.catmats.manifesto import Manifesto, ReferenciaAplicada
from ingestion.catmats.snapshot import CABECALHO_ESPERADO

FONTE = "catmat-cnbs"
AMBIENTE = "teste-local"


@dataclass(frozen=True)
class Cenario:
    raiz: Path

    @property
    def manifesto(self):
        return self.raiz / "manifesto.duckdb"

    @property
    def catalogo(self):
        return self.raiz / "catmat.ducklake"

    @property
    def dados(self):
        return self.raiz / "lago"

    def aplicar(self, lote):
        return aplicacao.aplicar_lote_local(
            self.manifesto, self.catalogo, self.dados, lote_id=lote.id, fonte=FONTE, ambiente=AMBIENTE
        )

    def liberar(self, lote):
        with Manifesto(self.manifesto) as banco:
            banco.liberar_completude(lote.id, responsavel="fixture local", justificativa="dados controlados")


@pytest.fixture
def cenario(tmp_path, monkeypatch):
    c = Cenario(tmp_path)
    c.dados.mkdir()
    capturas = []

    def baixar(destino, *, referencia=None):
        linhas = capturas.pop(0)
        conteudo = (
            "\n".join(
                [
                    ";".join(CABECALHO_ESPERADO),
                    *(
                        f"1;Grupo;10;Classe;101;PDM;{i};{nome};0012;;2026-12-15 10:00:00;{ativo}"
                        for i, nome, ativo in linhas
                    ),
                ]
            ).encode()
            + b"\n"
        )
        destino.write_bytes(conteudo)
        return ResultadoCaptura(
            "recebido",
            destino,
            sha256(conteudo).hexdigest(),
            len(conteudo),
            None,
            None,
            datetime(2026, 12, 16, 8, tzinfo=UTC),
        )

    monkeypatch.setattr(orquestracao, "baixar_snapshot", baixar)

    def preparar(nome, *itens, conversao="1", liberar=True):
        capturas.append(itens)
        preparado = orquestracao.preparar_execucao(
            c.raiz / "artefatos",
            c.manifesto,
            fonte=FONTE,
            ambiente=AMBIENTE,
            execucao=nome,
            versao_conversao=conversao,
            versao_comparador="1",
        )
        if liberar:
            c.liberar(preparado.lote)
        return preparado

    return c, preparar


def _contar(c):
    with aplicacao.abrir_catalogo_local(c.catalogo, c.dados) as con:
        return con.execute("""
            SELECT (SELECT count(*) FROM lake.main_staging.catmats_eventos),
                   (SELECT count(*) FROM lake.main_staging.catmats_lotes)
        """).fetchone()


def test_aplicacao_primeira_carga_e_repeticao(cenario):
    c, preparar = cenario
    primeira = preparar("a", (1, "Um", True), (2, "Dois", True))

    aplicada = c.aplicar(primeira.lote)

    assert aplicada == ReferenciaAplicada(1, primeira.fotografia.id)
    assert c.aplicar(primeira.lote) == aplicada
    assert _contar(c) == (2, 1)
    with Manifesto(c.manifesto) as banco:
        lote = banco.consultar_lote(primeira.lote.id)
        assert lote.catalogo_id and lote.marcador_catalogo
        assert lote.evidencia_sintetica is None
        with pytest.raises(ValueError, match="Evidência conflitante"):
            banco.confirmar_aplicacao(lote.id, evidencia_sintetica="fixture")


@pytest.mark.parametrize("ponto", ["antes", "depois"])
def test_aplicacao_recupera_interrupcao_sem_duplicar(cenario, monkeypatch, ponto):
    c, preparar = cenario
    lote = preparar("a", (1, "Um", True)).lote
    with monkeypatch.context() as m:

        def falhar(*args, **kwargs):
            raise RuntimeError("interrupção injetada")

        if ponto == "antes":
            m.setattr(aplicacao, "_gravar_marcador", falhar)
        else:
            m.setattr(Manifesto, "confirmar_aplicacao_catalogo", falhar)
        with pytest.raises(RuntimeError, match="interrupção injetada"):
            c.aplicar(lote)
    assert _contar(c) == ((0, 0) if ponto == "antes" else (1, 1))
    with Manifesto(c.manifesto) as banco:
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == ReferenciaAplicada()
        assert banco.consultar_lote(lote.id).estado == "em_aplicacao"
    assert c.aplicar(lote).geracao == 1
    assert _contar(c) == (1, 1)


def test_aplicacao_lote_vazio_e_rejeicoes(cenario):
    c, preparar = cenario
    a = preparar("a", (1, "Um", True))
    c.aplicar(a.lote)
    vazio = preparar("vazio", (1, "Um", True), conversao="2")
    assert sum(vazio.lote.contagens.values()) == 0
    obsoleto = preparar("outro", (2, "Dois", True), liberar=False)
    bloqueado = preparar("bloqueado", (3, "Três", True), liberar=False)
    with Manifesto(c.manifesto) as banco:
        banco.bloquear_completude(bloqueado.lote.id, responsavel="fixture", justificativa="bloqueio controlado")
    with pytest.raises(ValueError, match="bloqueado"):
        c.aplicar(bloqueado.lote)
    assert c.aplicar(vazio.lote).geracao == 2
    with pytest.raises(ValueError, match="obsoleto"):
        c.aplicar(obsoleto.lote)
    assert _contar(c) == (1, 2)


def test_aplicacao_recusa_artefato_corrompido_e_catalogo_errado(cenario, monkeypatch):
    c, preparar = cenario
    lote = preparar("a", (1, "Um", True)).lote
    bytes_ = lote.caminho_delta.read_bytes()
    lote.caminho_delta.write_bytes(b"invalido")
    with pytest.raises(ValueError, match="SHA-256 divergente"):
        c.aplicar(lote)
    lote.caminho_delta.write_bytes(bytes_)
    with monkeypatch.context() as m:

        def falhar(*args, **kwargs):
            raise RuntimeError("commit sem confirmar")

        m.setattr(Manifesto, "confirmar_aplicacao_catalogo", falhar)
        with pytest.raises(RuntimeError, match="commit sem confirmar"):
            c.aplicar(lote)
    outro_dados = c.raiz / "outros-dados"
    outro_dados.mkdir()
    with pytest.raises(ValueError, match="outro catálogo"):
        aplicacao.aplicar_lote_local(
            c.manifesto, c.raiz / "outro.ducklake", outro_dados, lote_id=lote.id, fonte=FONTE, ambiente=AMBIENTE
        )
    assert c.aplicar(lote).geracao == 1


def test_aplicacao_historico_sql_reconstrucao_exclusao_e_reaparecimento(cenario):
    c, preparar = cenario
    c.aplicar(preparar("a", (1, "Um", True), (2, "Dois", True)).lote)
    c.aplicar(preparar("b", (1, "Alterado", False), (3, "Três", True)).lote)
    c.aplicar(preparar("c", (1, "Alterado", False), (2, "Retornou", True), (3, "Três", True)).lote)
    project = Path(__file__).resolve().parents[2] / "dbt/modelos"
    sql = (project / "intermediate/catmats/int_catmats__versoes_itens.sql").read_text()
    sql = sql[sql.index("WITH intervalos") :].replace(
        "{{ ref('stg_catmats__mudancas_itens') }}", "lake.main_staging.catmats_eventos"
    )
    with aplicacao.abrir_catalogo_local(c.catalogo, c.dados) as con:
        con.sql(sql).create_view("historico")
        vigentes = con.execute("""
            SELECT codigoItem, descricaoItem, statusItem FROM historico WHERE vigente ORDER BY codigoItem
        """).fetchall()
        assert vigentes == [(1, "Alterado", False), (2, "Retornou", True), (3, "Três", True)]
        antes, depois = con.execute(
            "SELECT valido_de, valido_ate FROM historico WHERE codigoItem = 2 ORDER BY ordem_aplicacao"
        ).fetchall()
        assert antes[1] < depois[0] and depois[1] is None
        assert con.execute("SELECT count(*) FROM historico WHERE valido_ate <= valido_de").fetchone() == (0,)
        assert con.execute("SELECT count(DISTINCT observado_em), count(*) FROM historico").fetchone() == (1, 5)


def test_aplicacao_base_errada_preserva_lote_liberado(cenario):
    c, preparar = cenario
    c.aplicar(preparar("inicial", (1, "Um", True)).lote)
    lote = preparar("segundo", (1, "Outro", True)).lote
    outros_dados = c.raiz / "outros-dados"
    outros_dados.mkdir()

    with pytest.raises(ValueError, match="base do catálogo diverge"):
        aplicacao.aplicar_lote_local(
            c.manifesto, c.raiz / "vazio.ducklake", outros_dados, lote_id=lote.id, fonte=FONTE, ambiente=AMBIENTE
        )

    with Manifesto(c.manifesto) as banco:
        assert banco.consultar_lote(lote.id).estado == "pronto"
    assert c.aplicar(lote).geracao == 2


def test_aplicacao_migra_manifesto_v2_com_evidencia_sintetica(cenario):
    c, preparar = cenario
    lote = preparar("inicial", (1, "Um", True)).lote
    with Manifesto(c.manifesto) as banco:
        banco.iniciar_aplicacao(lote.id)
        ref = banco.confirmar_aplicacao(lote.id, evidencia_sintetica="fixture-v2")
        banco._conexao.execute("""
            CREATE TABLE anterior AS SELECT * EXCLUDE (catalogo_id, marcador_catalogo) FROM lotes;
            DROP TABLE lotes;
            ALTER TABLE anterior RENAME TO lotes;
            UPDATE manifesto_meta SET versao = 2;
        """)
    with Manifesto(c.manifesto) as banco:
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == ref
        convertido = banco.consultar_lote(lote.id)
        assert convertido.evidencia_sintetica == "fixture-v2"
        assert convertido.catalogo_id is convertido.marcador_catalogo is None
    with pytest.raises(ValueError, match="outro modo"):
        c.aplicar(lote)


@pytest.fixture
def pasta_profiles_local(tmp_path):
    pasta = tmp_path / "profiles"
    pasta.mkdir()
    (pasta / "profiles.yml").write_text(
        dedent("""
        colibri:
          target: teste-local
          outputs:
            teste-local:
              attach:
                - path: ducklake:../catmat.ducklake
                  alias: lake
                  options: {data_path: ../lago}
            remoto:
              attach:
                - path: ducklake:../catmat.ducklake
                  alias: lake
                  options: {data_path: 's3://exemplo-invalido/lake/'}
        """),
        encoding="utf-8",
    )
    return pasta


def test_aplicacao_resolve_target_local_sem_segredos(cenario, pasta_profiles_local):
    c, preparar = cenario
    primeira = preparar("a", (1, "Um", True))

    referencia = aplicacao.aplicar_lote_do_target_local(
        c.manifesto, pasta_profiles=pasta_profiles_local, target=AMBIENTE, lote_id=primeira.lote.id, fonte=FONTE
    )

    assert referencia == ReferenciaAplicada(1, primeira.fotografia.id)
    assert c.catalogo.is_file()
    assert _contar(c) == (1, 1)


@pytest.mark.parametrize("target", ["", "desconhecido", "remoto"])
def test_aplicacao_recusa_target_invalido_antes_de_tocar_o_manifesto(tmp_path, pasta_profiles_local, target):
    manifesto = tmp_path / "manifesto.duckdb"
    with pytest.raises(click.ClickException, match="target|Target"):
        aplicacao.aplicar_lote_do_target_local(
            manifesto, pasta_profiles=pasta_profiles_local, target=target, lote_id="inexistente", fonte=FONTE
        )
    assert not manifesto.exists()
    assert not (tmp_path / "catmat.ducklake").exists()
