from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path

import duckdb
import pytest

from ingestion.catmats import manifesto
from ingestion.catmats.captura import ResultadoCaptura

FONTE = "catmat-oficial"
AMBIENTE = "teste-local"


def test_esquema_reabre_banco_sem_recriar(tmp_path):
    caminho = tmp_path / "manifesto.duckdb"
    with manifesto.Manifesto(caminho) as banco:
        assert banco._conexao.table("manifesto_meta").fetchall() == [(True, manifesto.VERSAO_ESQUEMA)]
        banco._conexao.execute("INSERT INTO conteudos VALUES (?, 10, 'a.csv')", ["a" * 64])

    with manifesto.Manifesto(caminho) as banco:
        assert banco._conexao.table("conteudos").fetchall() == [("a" * 64, 10, "a.csv")]
        assert banco._conexao.table("manifesto_meta").count("*").fetchone() == (1,)


@pytest.mark.parametrize("origem", ["outro_banco", "versao_incompativel"])
def test_esquema_rejeita_banco_incompativel(tmp_path, origem):
    caminho = tmp_path / "manifesto.duckdb"
    if origem == "versao_incompativel":
        with manifesto.Manifesto(caminho) as banco:
            banco._conexao.execute("UPDATE manifesto_meta SET versao = 99")
    else:
        with duckdb.connect(str(caminho)) as conexao:
            conexao.execute("CREATE TABLE outro (id INTEGER)")

    with pytest.raises(ValueError, match="incompatível"):
        with manifesto.Manifesto(caminho):
            pytest.fail("Banco incompatível foi aberto")


def test_esquema_restricoes_e_rollback(tmp_path):
    with manifesto.Manifesto(tmp_path / "manifesto.duckdb") as banco:
        with pytest.raises(duckdb.ConstraintException), banco._transacao():
            banco._conexao.execute("INSERT INTO conteudos VALUES (?, 1, 'a.csv')", ["a" * 64])
            banco._conexao.execute("INSERT INTO conteudos VALUES ('invalido', 1, 'b.csv')")
        assert banco._conexao.table("conteudos").fetchall() == []

        with pytest.raises(duckdb.ConstraintException):
            banco._conexao.execute(
                "INSERT INTO observacoes VALUES ('o1', 'fonte', now(), 'recebido', NULL, NULL, ?, 'a.csv')",
                ["a" * 64],
            )


@pytest.fixture
def banco(tmp_path):
    with manifesto.Manifesto(tmp_path / "manifesto.duckdb") as banco:
        yield banco


def _captura(corpo=b"fotografia A", *, caminho="captura.csv", etag='"1"', status="recebido"):
    return ResultadoCaptura(
        status,
        Path(caminho),
        sha256(corpo).hexdigest(),
        len(corpo),
        etag,
        "data HTTP",
        datetime(2026, 12, 15, 10, 0, tzinfo=UTC),
    )


def test_observacao_deduplica_conteudo_e_preserva_metadados_de_cada_http(banco):
    primeiro = _captura()
    segundo = replace(
        primeiro,
        caminho=Path("captura-2.csv"),
        etag='"2"',
        last_modified="outra data",
        observado_em=primeiro.observado_em + timedelta(minutes=1),
    )
    reutilizacao = replace(segundo, status="nao_modificado", observado_em=segundo.observado_em + timedelta(minutes=1))

    for nome, captura in (("o1", primeiro), ("o2", segundo), ("o3", reutilizacao), ("o2", segundo)):
        assert banco.registrar_observacao(nome, FONTE, captura) == nome

    assert banco._conexao.table("conteudos").fetchall() == [(primeiro.sha256, primeiro.bytes, "captura.csv")]
    assert banco._conexao.execute(
        "SELECT id, status, etag, last_modified, caminho FROM observacoes ORDER BY id"
    ).fetchall() == [
        ("o1", "recebido", '"1"', "data HTTP", "captura.csv"),
        ("o2", "recebido", '"2"', "outra data", "captura-2.csv"),
        ("o3", "nao_modificado", '"2"', "outra data", "captura-2.csv"),
    ]


@pytest.mark.parametrize("conflito", ["etag", "caminho", "conteudo", "bytes", "fonte"])
def test_observacao_rejeita_conflitos_sem_vazar_conteudo(banco, conflito):
    captura = _captura()
    banco.registrar_observacao("o1", FONTE, captura)
    nova = {
        "etag": replace(captura, etag='"outra"'),
        "caminho": replace(captura, caminho=Path("outra.csv")),
        "conteudo": _captura(b"conteudo novo"),
        "bytes": replace(captura, bytes=captura.bytes + 1),
        "fonte": captura,
    }[conflito]
    with pytest.raises(ValueError, match="conflitante"):
        banco.registrar_observacao("o1", "outra fonte" if conflito == "fonte" else FONTE, nova)
    assert banco._conexao.table("conteudos").count("*").fetchone() == (1,)
    assert banco._conexao.table("observacoes").count("*").fetchone() == (1,)


def test_observacao_304_exige_conteudo_previo_e_data_utc(banco):
    captura = _captura(status="nao_modificado")
    with pytest.raises(ValueError, match="304 exige"):
        banco.registrar_observacao("o1", FONTE, captura)
    with pytest.raises(ValueError, match="fuso"):
        banco.registrar_observacao("o2", FONTE, replace(captura, observado_em=datetime(2026, 12, 15)))
    bruto = replace(
        captura, status="recebido", observado_em=datetime(2026, 12, 15, 7, tzinfo=timezone(timedelta(hours=-3)))
    )
    banco.registrar_observacao("o3", FONTE, bruto)
    assert banco._conexao.table("observacoes").project("observado_em").fetchone() == (captura.observado_em,)


def _registrar(banco, nome, *, versao="1", registros=3, fonte=FONTE):
    captura = _captura(nome.encode(), caminho=f"{nome}.csv")
    banco.registrar_observacao(f"observacao-{fonte}-{nome}", fonte, captura)
    foto = banco.registrar_fotografia(
        captura.sha256,
        versao,
        Path(f"{nome}-{versao}.parquet"),
        sha256(f"parquet {nome} {versao}".encode()).hexdigest(),
        registros,
        {"prefixos": 1, "nomes": 0},
    )
    return foto


def test_fotografia_tem_identidade_propria_e_aceita_nova_versao(banco):
    primeira = _registrar(banco, "A")
    assert primeira == _registrar(banco, "A")
    nova = _registrar(banco, "A", versao="2")

    assert nova.id != primeira.id
    assert nova.conteudo_sha256 == primeira.conteudo_sha256
    assert nova.sha256 != primeira.sha256
    assert banco.consultar_fotografia(nova.id) == nova
    assert banco._conexao.table("referencias").count("*").fetchone() == (0,)


@pytest.mark.parametrize("conflito", ["caminho", "sha256", "registros", "alertas"])
def test_fotografia_recusa_metadados_conflitantes(banco, conflito):
    foto = _registrar(banco, "A")
    dados = {"caminho": foto.caminho, "sha256": foto.sha256, "registros": foto.registros, "alertas": foto.alertas}
    dados[conflito] = {"caminho": Path("outro.parquet"), "sha256": "b" * 64, "registros": 8, "alertas": {"x": 1}}[
        conflito
    ]
    with pytest.raises(ValueError, match="Fotografia conflitante"):
        banco.registrar_fotografia(foto.conteudo_sha256, foto.versao_conversao, **dados)
    assert banco.consultar_fotografia(foto.id) == foto


def test_fotografia_exige_conteudo_existente_e_contagens_validas(banco):
    with pytest.raises(ValueError, match="não cadastrado"):
        banco.registrar_fotografia("a" * 64, "1", Path("a.parquet"), "b" * 64, 1, {})
    foto = _registrar(banco, "A")
    with pytest.raises(ValueError, match="não negativos"):
        banco.registrar_fotografia(foto.conteudo_sha256, "2", Path("a.parquet"), "b" * 64, 1, {"x": -1})
    with pytest.raises(ValueError, match="deve ter registros"):
        banco.registrar_fotografia(foto.conteudo_sha256, "2", Path("a.parquet"), "b" * 64, 0, {})


def _preparar(banco, fotografia, *, fonte=FONTE, ambiente=AMBIENTE, versao="1"):
    base = banco.referencia_aplicada(fonte, ambiente)
    return banco.preparar_lote(fonte, ambiente, base, fotografia.id, versao)


def _delta(banco, lote, *, ins=0, upd=0, exc=0, caminho=None):
    return banco.registrar_delta(
        lote.id,
        caminho or Path(f"{lote.id}.parquet"),
        "d" * 64,
        {"INSERT": ins, "UPDATE": upd, "DELETE": exc},
    )


def test_lote_primeira_carga_idempotente_e_sem_aplicacao(banco):
    foto = _registrar(banco, "A")
    lote = _preparar(banco, foto)
    assert lote == _preparar(banco, foto)
    assert (lote.geracao_base, lote.fotografia_anterior, lote.estado) == (0, None, "preparado")
    delta = _delta(banco, lote, ins=3)
    assert delta == _delta(banco, lote, ins=3)
    assert delta.contagens == {"INSERT": 3, "UPDATE": 0, "DELETE": 0}
    assert banco.referencia_aplicada(FONTE, AMBIENTE) == manifesto.ReferenciaAplicada()
    assert banco._conexao.table("lotes").count("*").fetchone() == (1,)
    with pytest.raises(ValueError, match="Delta conflitante"):
        _delta(banco, lote, ins=3, caminho=Path("outro.parquet"))


@pytest.mark.parametrize("problema", ["geracao", "outra_fonte", "candidata", "estado_base"])
def test_lote_rejeita_intencao_incompativel(banco, problema):
    foto = _registrar(banco, "A")
    base = {
        "geracao": manifesto.ReferenciaAplicada(1, foto.id),
        "estado_base": manifesto.ReferenciaAplicada(0, foto.id),
    }.get(problema, manifesto.ReferenciaAplicada())
    with pytest.raises(
        ValueError,
        match={
            "geracao": "diverge",
            "outra_fonte": "observação",
            "candidata": "desconhecida",
            "estado_base": "incompatível",
        }[problema],
    ):
        banco.preparar_lote(
            "outra" if problema == "outra_fonte" else FONTE,
            AMBIENTE,
            base,
            "desconhecida" if problema == "candidata" else foto.id,
            "1",
        )
    assert banco._conexao.table("lotes").count("*").fetchone() == (0,)


def test_lote_rejeita_contagens_incoerentes_sem_registrar_delta(banco):
    lote = _preparar(banco, _registrar(banco, "A"))
    with pytest.raises(ValueError, match="não correspondem"):
        _delta(banco, lote, ins=2)
    with pytest.raises(ValueError, match="não negativos"):
        _delta(banco, lote, ins=4, exc=-1)
    with pytest.raises(ValueError, match="deve informar"):
        banco.registrar_delta(lote.id, Path("delta.parquet"), "e" * 64, {"INSERT": 3})
    assert banco.consultar_lote(lote.id) == lote


def _liberar(banco, lote):
    return banco.liberar_completude(lote.id, responsavel="revisor sintético", justificativa="teste de completude")


def _aplicar(banco, lote, evidencia):
    _liberar(banco, lote)
    banco.iniciar_aplicacao(lote.id)
    return banco.confirmar_aplicacao(lote.id, evidencia_sintetica=evidencia)


def test_confirmacao_valida_repeticao_conflito_e_evidencia_reutilizada(banco):
    foto_a = _registrar(banco, "A")
    primeiro = _delta(banco, _preparar(banco, foto_a), ins=3)
    referencia_a = _aplicar(banco, primeiro, "sintetico-1")
    assert referencia_a == manifesto.ReferenciaAplicada(1, foto_a.id)
    assert banco.consultar_lote(primeiro.id).estado == "aplicado"
    assert banco.confirmar_aplicacao(primeiro.id, evidencia_sintetica="sintetico-1") == referencia_a
    with pytest.raises(ValueError, match="Evidência conflitante"):
        banco.confirmar_aplicacao(primeiro.id, evidencia_sintetica="outra")

    foto_b = _registrar(banco, "B")
    segundo = _delta(banco, _preparar(banco, foto_b), upd=1)
    _liberar(banco, segundo)
    iniciado = banco.iniciar_aplicacao(segundo.id)
    assert banco.iniciar_aplicacao(segundo.id) == iniciado
    with pytest.raises(ValueError, match="já usada"):
        banco.confirmar_aplicacao(segundo.id, evidencia_sintetica="sintetico-1")
    referencia_b = banco.confirmar_aplicacao(segundo.id, evidencia_sintetica="sintetico-2")
    assert referencia_b == manifesto.ReferenciaAplicada(2, foto_b.id)
    assert banco.confirmar_aplicacao(primeiro.id, evidencia_sintetica="sintetico-1") == referencia_a
    assert banco.referencia_aplicada(FONTE, AMBIENTE) == referencia_b
    assert banco._conexao.execute("SELECT count(*) FROM eventos_lote WHERE acao = 'aplicado'").fetchone() == (2,)


def test_confirmacao_exige_liberacao_e_decisao_explicita(banco):
    lote = _preparar(banco, _registrar(banco, "A"))
    with pytest.raises(ValueError, match="sem delta"):
        _liberar(banco, lote)
    lote = _delta(banco, lote, ins=3)
    with pytest.raises(ValueError, match="preparado"):
        banco.iniciar_aplicacao(lote.id)
    bloqueado = banco.bloquear_completude(lote.id, responsavel="analista", justificativa="falta documento da fonte")
    with pytest.raises(ValueError, match="bloqueado"):
        banco.confirmar_aplicacao(bloqueado.id, evidencia_sintetica="invalida")
    with pytest.raises(ValueError, match="justificativa"):
        banco.liberar_completude(bloqueado.id, responsavel="analista", justificativa=" ")
    pronto = _liberar(banco, bloqueado)
    assert pronto.estado == "pronto"
    with pytest.raises(ValueError, match="pronto"):
        banco.confirmar_aplicacao(pronto.id, evidencia_sintetica="invalida")
    banco.iniciar_aplicacao(pronto.id)
    with pytest.raises(ValueError, match="evidencia_sintetica"):
        banco.confirmar_aplicacao(pronto.id, evidencia_sintetica="")
    assert banco.referencia_aplicada(FONTE, AMBIENTE) == manifesto.ReferenciaAplicada()
    assert banco._conexao.execute("""
        SELECT acao, responsavel, detalhe FROM eventos_lote
        WHERE acao IN ('bloqueado', 'pronto') ORDER BY ordem
    """).fetchall() == [
        ("bloqueado", "analista", "falta documento da fonte"),
        ("pronto", "revisor sintético", "teste de completude"),
    ]


def test_confirmacao_lote_vazio_avanca_geracao_e_obsoleta_concorrente(banco):
    foto_a = _registrar(banco, "A")
    foto_b = _registrar(banco, "B")
    foto_c = _registrar(banco, "C")
    _aplicar(banco, _delta(banco, _preparar(banco, foto_a), ins=3), "a")
    concorrente = _liberar(banco, _delta(banco, _preparar(banco, foto_c), upd=1))
    vazio = _delta(banco, _preparar(banco, foto_b))
    vencedor = _liberar(banco, vazio)
    banco.iniciar_aplicacao(vencedor.id)
    with pytest.raises(ValueError, match="outro lote"):
        banco.iniciar_aplicacao(concorrente.id)
    referencia_b = banco.confirmar_aplicacao(vencedor.id, evidencia_sintetica="lote vazio conferido")
    assert referencia_b == manifesto.ReferenciaAplicada(2, foto_b.id)
    assert banco.consultar_lote(concorrente.id).estado == "obsoleto"
    with pytest.raises(ValueError, match="obsoleto"):
        banco.confirmar_aplicacao(concorrente.id, evidencia_sintetica="c")
    assert banco.referencia_aplicada(FONTE, AMBIENTE) == referencia_b
    obsoleto = banco.preparar_lote(FONTE, AMBIENTE, manifesto.ReferenciaAplicada(1, foto_a.id), foto_c.id, "1")
    assert obsoleto.id == concorrente.id
    assert obsoleto.estado == "obsoleto"


@pytest.mark.parametrize("ponto", ["antes_referencia", "depois_referencia"])
def test_recuperacao_rollback_atomico_da_confirmacao_e_reabertura(tmp_path, monkeypatch, ponto):
    caminho = tmp_path / "manifesto.duckdb"
    with manifesto.Manifesto(caminho) as banco:
        foto_a = _registrar(banco, "A")
        foto_b = _registrar(banco, "B")
        aplicada = _aplicar(banco, _delta(banco, _preparar(banco, foto_a), ins=3), "aplicacao-a")
        lote = _liberar(banco, _delta(banco, _preparar(banco, foto_b), upd=1))
        banco.iniciar_aplicacao(lote.id)

        def falhar_gravacao(*args, **kwargs):
            assert banco.consultar_lote(lote.id).estado == "aplicado"
            assert banco.referencia_aplicada(FONTE, AMBIENTE) == aplicada
            raise RuntimeError("interrupção antes da referência")

        def falhar_evento(*args, **kwargs):
            assert banco.consultar_lote(lote.id).estado == "aplicado"
            assert banco.referencia_aplicada(FONTE, AMBIENTE).geracao == 2
            raise RuntimeError("interrupção depois da referência")

        with monkeypatch.context() as falha:
            if ponto == "antes_referencia":
                falha.setattr(banco, "_gravar_referencia", falhar_gravacao)
            else:
                falha.setattr(banco, "_gravar_evento", falhar_evento)
            with pytest.raises(RuntimeError, match="interrupção"):
                banco.confirmar_aplicacao(lote.id, evidencia_sintetica="aplicacao-b")

        assert banco.referencia_aplicada(FONTE, AMBIENTE) == aplicada
        assert banco.consultar_lote(lote.id).estado == "em_aplicacao"
        banco.registrar_falha(lote.id, "transação local interrompida")
        assert banco.consultar_eventos(lote.id)[-1].acao == "falha"

    with manifesto.Manifesto(caminho) as reaberto:
        assert reaberto.listar_pendentes(FONTE, AMBIENTE) == [lote.id]
        assert _preparar(reaberto, foto_b).id == lote.id
        assert reaberto.iniciar_aplicacao(lote.id).estado == "em_aplicacao"
        confirmada = reaberto.confirmar_aplicacao(lote.id, evidencia_sintetica="aplicacao-b")
        assert confirmada == manifesto.ReferenciaAplicada(2, foto_b.id)
        assert reaberto.listar_pendentes(FONTE, AMBIENTE) == []
        assert [e.acao for e in reaberto.consultar_eventos(lote.id)] == [
            "preparado",
            "delta_registrado",
            "pronto",
            "em_aplicacao",
            "falha",
            "aplicado",
        ]


def test_recuperacao_isola_ambientes_e_fontes(banco):
    foto = _registrar(banco, "A")
    outra = _registrar(banco, "A", fonte="outro catalogo")
    primeiro = _delta(banco, _preparar(banco, foto), ins=3)
    segundo = _delta(banco, _preparar(banco, foto, ambiente="homolog-local"), ins=3)
    terceiro = _delta(banco, _preparar(banco, outra, fonte="outro catalogo"), ins=3)
    assert len({primeiro.id, segundo.id, terceiro.id}) == 3
    assert banco.listar_pendentes(FONTE, AMBIENTE) == [primeiro.id]
    assert banco.listar_pendentes(FONTE, "homolog-local") == [segundo.id]
    assert banco.listar_pendentes("outro catalogo", AMBIENTE) == [terceiro.id]
    assert banco.referencia_aplicada(FONTE, AMBIENTE) == manifesto.ReferenciaAplicada()
    _aplicar(banco, primeiro, "mesma evidência em alvos distintos")
    assert banco.referencia_aplicada(FONTE, "homolog-local") == manifesto.ReferenciaAplicada()
    assert banco.referencia_aplicada("outro catalogo", AMBIENTE) == manifesto.ReferenciaAplicada()
    _aplicar(banco, segundo, "mesma evidência em alvos distintos")
    assert banco.referencia_aplicada(FONTE, "homolog-local").geracao == 1


def test_recuperacao_integracao_captura_conversao_delta_e_retorno_a(tmp_path, monkeypatch):
    from io import BytesIO

    import requests
    from urllib3.response import HTTPResponse

    from ingestion.catmats import captura
    from ingestion.catmats.delta import gerar_delta
    from ingestion.catmats.parquet import converter_para_parquet
    from ingestion.catmats.snapshot import CABECALHO_ESPERADO

    def csv(*descricoes):
        linhas = [";".join(CABECALHO_ESPERADO)]
        for item, descricao in enumerate(descricoes, 1):
            linhas.append(f"1;Grupo;10;Classe;101;PDM;{item};{descricao};0012;;2026-12-15 10:00:00;True")
        return ("\n".join(linhas) + "\n").encode()

    conteudo_a = csv("Descrição original")
    conteudo_b = csv("Descrição nova", "Inserido")
    respostas = iter([(conteudo_a, '"a1"'), (conteudo_b, '"b1"'), (conteudo_a, '"a2"')])

    def get_sintetico(url, **kwargs):
        assert url == captura.URL_CATMAT and kwargs["stream"]
        corpo, etag = next(respostas)
        resposta = requests.Response()
        resposta.url = url
        resposta.status_code = 200
        resposta.headers["ETag"] = etag
        resposta.raw = HTTPResponse(body=BytesIO(corpo), preload_content=False)
        return resposta

    monkeypatch.setattr(captura.requests, "get", get_sintetico)

    def aceitar(banco, ocorrencia):
        recebida = captura.baixar_snapshot(tmp_path / f"{ocorrencia}.csv")
        banco.registrar_observacao(ocorrencia, FONTE, recebida)
        foto = banco.encontrar_fotografia(recebida.sha256, "conversao-1")
        if foto is not None:
            assert sha256(foto.caminho.read_bytes()).hexdigest() == foto.sha256
            return foto
        parquet = tmp_path / f"{ocorrencia}.parquet"
        total, alertas = converter_para_parquet(recebida.caminho, parquet)
        return banco.registrar_fotografia(
            recebida.sha256,
            "conversao-1",
            parquet,
            sha256(parquet.read_bytes()).hexdigest(),
            total,
            alertas,
        )

    def calcular(banco, anterior, nova, nome):
        lote = _preparar(banco, nova)
        arquivo = tmp_path / f"delta-{nome}.parquet"
        contagens = gerar_delta(anterior.caminho if anterior else None, nova.caminho, arquivo)
        return banco.registrar_delta(lote.id, arquivo, sha256(arquivo.read_bytes()).hexdigest(), contagens)

    caminho = tmp_path / "manifesto.duckdb"
    with pytest.raises(RuntimeError, match="aplicador sintético interrompido"):
        with manifesto.Manifesto(caminho) as banco:
            a = aceitar(banco, "A1")
            assert banco.referencia_aplicada(FONTE, AMBIENTE) == manifesto.ReferenciaAplicada()
            a_inicial = calcular(banco, None, a, "A1")
            assert a_inicial.contagens == {"INSERT": 1, "UPDATE": 0, "DELETE": 0}
            _aplicar(banco, a_inicial, "prova-A1")
            b = aceitar(banco, "B")
            assert banco.referencia_aplicada(FONTE, AMBIENTE).fotografia_id == a.id
            ab = calcular(banco, a, b, "AB")
            assert ab.contagens == {"INSERT": 1, "UPDATE": 1, "DELETE": 0}
            _liberar(banco, ab)
            banco.iniciar_aplicacao(ab.id)
            banco.registrar_falha(ab.id, "aplicador interrompido antes da confirmação")
            raise RuntimeError("aplicador sintético interrompido")

    with manifesto.Manifesto(caminho) as banco:
        assert banco.listar_pendentes(FONTE, AMBIENTE) == [ab.id]
        assert banco.consultar_observacao("B")[1].sha256 == b.conteudo_sha256
        assert _preparar(banco, b).id == ab.id
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == manifesto.ReferenciaAplicada(1, a.id)
        banco.confirmar_aplicacao(ab.id, evidencia_sintetica="prova-B")
        a_reobservada = aceitar(banco, "A2")
        assert a_reobservada == a
        ba = calcular(banco, b, a, "BA")
        assert ba.contagens == {"INSERT": 0, "UPDATE": 1, "DELETE": 1}
        assert _aplicar(banco, ba, "prova-A2") == manifesto.ReferenciaAplicada(3, a.id)
        assert banco.consultar_observacao("A1")[1].etag != banco.consultar_observacao("A2")[1].etag
        assert len({a_inicial.id, ab.id, ba.id}) == 3
        assert [
            banco._conexao.table(tabela).count("*").fetchone()[0]
            for tabela in ("conteudos", "observacoes", "fotografias", "lotes")
        ] == [2, 3, 2, 3]
        assert banco.listar_pendentes(FONTE, AMBIENTE) == []


def test_confirmacao_confere_a_geracao_na_escrita_da_referencia(banco, monkeypatch):
    foto_a = _registrar(banco, "A")
    foto_b = _registrar(banco, "B")
    aplicada = _aplicar(banco, _delta(banco, _preparar(banco, foto_a), ins=3), "a")
    lote = _liberar(banco, _delta(banco, _preparar(banco, foto_b), upd=1))
    banco.iniciar_aplicacao(lote.id)
    gravar = banco._gravar_referencia

    def avancar_antes_da_escrita(em_aplicacao, confirmada):
        banco._conexao.execute(
            "UPDATE referencias SET geracao = geracao + 1 WHERE fonte = ? AND ambiente = ?", [FONTE, AMBIENTE]
        )
        gravar(em_aplicacao, confirmada)

    monkeypatch.setattr(banco, "_gravar_referencia", avancar_antes_da_escrita)
    with pytest.raises(ValueError, match="A referência aplicada mudou"):
        banco.confirmar_aplicacao(lote.id, evidencia_sintetica="b")

    assert banco.referencia_aplicada(FONTE, AMBIENTE) == aplicada
    assert banco.consultar_lote(lote.id).estado == "em_aplicacao"
