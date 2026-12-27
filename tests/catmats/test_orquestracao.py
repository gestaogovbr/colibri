from io import BytesIO
from pathlib import Path

import duckdb
import pytest
import requests
from urllib3.response import HTTPResponse

from ingestion.catmats import captura, orquestracao
from ingestion.catmats.manifesto import VERSAO_ESQUEMA, Manifesto, ReferenciaAplicada
from ingestion.catmats.snapshot import CABECALHO_ESPERADO

FONTE = "catmat-oficial"
AMBIENTE = "teste-local"


def test_artefatos_usam_identidade_estavel_e_versao(tmp_path):
    caminhos = orquestracao._Artefatos(tmp_path)
    caminhos.inicializar()
    caminhos.inicializar()

    assert caminhos.csv("a" * 64) == tmp_path / "csv" / ("a" * 64 + ".csv")
    assert caminhos.fotografia("a" * 64, "1") != caminhos.fotografia("a" * 64, "2")
    assert caminhos.fotografia("a" * 64, "../2").parent == tmp_path / "fotografias"
    assert caminhos.delta("lote-1") == tmp_path / "deltas" / "lote-1.parquet"
    assert {p.name for p in tmp_path.iterdir()} == {"csv", "fotografias", "deltas", "temporarios", "falhas"}


def test_artefatos_manifesto_v1_migra_com_dados_preservados(tmp_path):
    arquivo = tmp_path / "manifesto.duckdb"
    with Manifesto(arquivo) as banco:
        banco._conexao.execute("DROP TABLE preparacoes")
        banco._conexao.execute("UPDATE manifesto_meta SET versao = 1")
        banco._conexao.execute("INSERT INTO conteudos VALUES (?, 3, 'a.csv')", ["a" * 64])

    with Manifesto(arquivo) as banco:
        assert banco._conexao.table("manifesto_meta").fetchall() == [(True, VERSAO_ESQUEMA)]
        assert banco._conexao.table("conteudos").fetchall() == [("a" * 64, 3, "a.csv")]
        assert banco.buscar_preparacao("ausente", AMBIENTE) is None


def _csv(*itens):
    linhas = [";".join(CABECALHO_ESPERADO)]
    for item, descricao in itens:
        linhas.append(f"1;Grupo;10;Classe;101;PDM;{item};{descricao};0012;;2026-12-15 10:00:00;True")
    return ("\n".join(linhas) + "\n").encode()


@pytest.fixture
def http(monkeypatch):
    fila, chamadas = [], []

    def get(url, **kwargs):
        assert url == captura.URL_CATMAT and kwargs["stream"]
        chamadas.append(kwargs["headers"])
        status, corpo, etag = fila.pop(0)
        resposta = requests.Response()
        resposta.url = url
        resposta.status_code = status
        if etag is not None:
            resposta.headers["ETag"] = etag
        resposta.raw = HTTPResponse(body=BytesIO(corpo), preload_content=False)
        return resposta

    monkeypatch.setattr(captura.requests, "get", get)
    return fila, chamadas


@pytest.fixture
def execucao(tmp_path):
    diretorio = tmp_path / "artefatos"
    manifesto = tmp_path / "manifesto.duckdb"

    def rodar(nome, ambiente=AMBIENTE, *, fonte=FONTE, conversao="1", comparador="1"):
        return orquestracao.preparar_execucao(
            diretorio,
            manifesto,
            fonte=fonte,
            ambiente=ambiente,
            execucao=nome,
            versao_conversao=conversao,
            versao_comparador=comparador,
        )

    return rodar, diretorio, manifesto


def _quantidades(banco):
    return {
        t: banco._conexao.table(t).count("*").fetchone()[0]
        for t in ("conteudos", "observacoes", "fotografias", "lotes", "preparacoes")
    }


def test_primeira_execucao_registra_a_fotografia_e_prepara_sem_aplicar(http, execucao):
    fila, chamadas = http
    fila.append((200, _csv((1, "Um"), (2, "Dois")), '"a"'))
    rodar, raiz, caminho = execucao

    resultado = rodar("a1")

    assert resultado.situacao == "preparado"
    assert resultado.observacao.caminho.read_bytes() == _csv((1, "Um"), (2, "Dois"))
    assert resultado.fotografia.registros == 2
    assert resultado.lote.contagens == {"INSERT": 2, "UPDATE": 0, "DELETE": 0}
    assert not list((raiz / "temporarios").iterdir())
    assert len(chamadas) == 1
    with Manifesto(caminho) as banco:
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == ReferenciaAplicada()
        assert banco.buscar_preparacao(resultado.observacao_id, AMBIENTE).lote_id == resultado.lote.id
    assert rodar("a1") == resultado
    assert len(chamadas) == 1


def _aplicar_sintetico(caminho, lote, evidencia):
    with Manifesto(caminho) as banco:
        banco.liberar_completude(lote.id, responsavel="teste sintético", justificativa="fixture controlada")
        banco.iniciar_aplicacao(lote.id)
        return banco.confirmar_aplicacao(lote.id, evidencia_sintetica=evidencia)


def test_incremental_reaproveita_304_e_200_igual_sem_avancar_geracao(http, execucao):
    fila, chamadas = http
    conteudo = _csv((1, "Um"))
    fila.extend([(200, conteudo, '"a1"'), (304, b"", None), (200, conteudo, '"a2"')])
    rodar, raiz, caminho = execucao
    primeira = rodar("a1")
    aplicada = _aplicar_sintetico(caminho, primeira.lote, "a1")

    segunda = rodar("a2")
    terceira = rodar("a3")

    assert chamadas[1]["If-None-Match"] == chamadas[2]["If-None-Match"] == '"a1"'
    assert segunda.observacao.status == "nao_modificado"
    assert terceira.observacao.etag == '"a2"'
    assert segunda.situacao == terceira.situacao == "sem_mudancas"
    assert segunda.lote is terceira.lote is None
    assert primeira.fotografia == segunda.fotografia == terceira.fotografia
    assert len(list((raiz / "csv").iterdir())) == len(list((raiz / "fotografias").iterdir())) == 1
    with Manifesto(caminho) as banco:
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == aplicada
        assert _quantidades(banco) == dict(conteudos=1, observacoes=3, fotografias=1, lotes=1, preparacoes=3)


def test_incremental_usa_csv_pendente_para_http_e_base_aplicada_para_delta(http, execucao):
    fila, chamadas = http
    fila.extend([(200, _csv((1, "A")), '"a"'), (200, _csv((1, "B"), (2, "B")), '"b"'), (200, _csv((1, "C")), '"c"')])
    rodar, _, caminho = execucao
    a = rodar("a")
    ref = _aplicar_sintetico(caminho, a.lote, "a")
    b = rodar("b")
    c = rodar("c")
    assert chamadas[-1]["If-None-Match"] == '"b"'
    assert c.lote.fotografia_anterior == a.fotografia.id
    assert c.lote.contagens == {"INSERT": 0, "UPDATE": 1, "DELETE": 0}
    assert b.lote.id != c.lote.id
    with Manifesto(caminho) as banco:
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == ref


def test_incremental_csv_diferente_equivalente_prepara_delta_vazio(http, execucao):
    fila, chamadas = http
    dados = _csv((1, "Um"))
    fila.extend([(200, dados, '"a"'), (200, dados.replace(b"\n", b"\r\n"), '"b"')])
    rodar, _, caminho = execucao
    a = rodar("a")
    ref = _aplicar_sintetico(caminho, a.lote, "a")
    b = rodar("b")
    assert chamadas[-1]["If-None-Match"] == '"a"'
    assert b.fotografia.id != a.fotografia.id
    assert b.lote.contagens == {"INSERT": 0, "UPDATE": 0, "DELETE": 0}
    assert b.lote.estado == "preparado"
    with Manifesto(caminho) as banco:
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == ref


def test_incremental_fonte_isolada_e_fallback_para_observacao_integra(http, execucao):
    fila, chamadas = http
    fila.extend(
        [
            (200, _csv((1, "A")), '"a"'),
            (200, _csv((1, "B")), '"b"'),
            (200, _csv((1, "Outra")), '"outra"'),
            (304, b"", None),
        ]
    )
    rodar, _, _ = execucao
    a = rodar("a")
    b = rodar("b")
    rodar("outra", fonte="fonte-distinta")
    b.observacao.caminho.write_bytes(b"NAO E O CSV")
    retomada = rodar("a-304")
    assert "If-None-Match" not in chamadas[2]
    assert chamadas[3]["If-None-Match"] == '"a"'
    assert retomada.lote.id == a.lote.id


@pytest.mark.parametrize(
    ("falha", "pasta"),
    [("registrar_observacao", "csv"), ("registrar_fotografia", "fotografias"), ("registrar_delta", "deltas")],
)
def test_recuperacao_revalida_orfao_apos_falha_entre_arquivo_e_registro(http, execucao, monkeypatch, falha, pasta):
    fila, chamadas = http
    conteudo = _csv((1, "Um"))
    fila.extend([(200, conteudo, '"a"')] * (2 if pasta == "csv" else 1))
    rodar, raiz, caminho = execucao

    def falhar(*args, **kwargs):
        raise RuntimeError("falha injetada após publicação local")

    with monkeypatch.context() as m:
        m.setattr(Manifesto, falha, falhar)
        with pytest.raises(RuntimeError, match="falha injetada"):
            rodar("a")

    (orfao,) = (raiz / pasta).iterdir()
    inode = orfao.stat().st_ino
    antes = orfao.read_bytes()
    retomada = rodar("a")
    assert orfao.stat().st_ino == inode
    assert orfao.read_bytes() == antes
    assert len(chamadas) == (2 if pasta == "csv" else 1)
    assert retomada.lote.estado == "preparado"
    assert len(list((raiz / "falhas").glob("*.jsonl"))) == 1
    with Manifesto(caminho) as banco:
        assert _quantidades(banco) == dict(conteudos=1, observacoes=1, fotografias=1, lotes=1, preparacoes=1)


def test_recuperacao_orfao_de_delta_errado_e_preservado(http, execucao, monkeypatch):
    fila, _ = http
    fila.append((200, _csv((1, "Um")), '"a"'))
    rodar, raiz, _ = execucao
    with monkeypatch.context() as m:

        def falhar(*args, **kwargs):
            raise RuntimeError("interrompido")

        m.setattr(Manifesto, "registrar_delta", falhar)
        with pytest.raises(RuntimeError, match="interrompido"):
            rodar("a")
    (caminho,) = (raiz / "deltas").iterdir()
    caminho.unlink()
    with duckdb.connect(":memory:") as conexao:
        conexao.sql("SELECT 1 AS coluna_errada").write_parquet(str(caminho))
    antes = caminho.read_bytes()
    with pytest.raises(ValueError, match="esquema diferente"):
        rodar("a")
    assert caminho.read_bytes() == antes


@pytest.mark.parametrize("artefato", ["fotografia", "delta"])
def test_recuperacao_regenera_artefato_ausente_com_o_mesmo_hash(http, execucao, artefato):
    fila, chamadas = http
    fila.append((200, _csv((1, "Um")), '"a"'))
    rodar, _, _ = execucao
    primeira = rodar("a")
    caminho = primeira.fotografia.caminho if artefato == "fotografia" else primeira.lote.caminho_delta
    bytes_originais = caminho.read_bytes()
    caminho.unlink()

    assert rodar("a") == primeira
    assert caminho.read_bytes() == bytes_originais
    assert len(chamadas) == 1


def test_recuperacao_erro_de_permissao_no_delta_interrompe_sem_sobrescrever(http, execucao, monkeypatch):
    fila, _ = http
    fila.append((200, _csv((1, "Um")), '"a"'))
    rodar, _, caminho_manifesto = execucao
    primeira = rodar("a")
    caminho = primeira.lote.caminho_delta
    abrir = Path.open
    antes = caminho.read_bytes()

    def leitura(self, *args, **kwargs):
        if self == caminho:
            raise PermissionError("acesso ao delta negado")
        return abrir(self, *args, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(Path, "open", leitura)
        with pytest.raises(PermissionError, match="acesso ao delta negado"):
            rodar("a")

    assert caminho.read_bytes() == antes
    with Manifesto(caminho_manifesto) as banco:
        assert banco.consultar_eventos(primeira.lote.id)[-1].acao == "falha"


def test_recuperacao_detecta_pagina_corrompida_com_rodape_integro(http, execucao, tmp_path):
    fila, _ = http
    fila.append((200, _csv((1, "Um"), (2, "Dois")), '"a"'))
    rodar, _, _ = execucao
    primeira = rodar("a")
    original = primeira.fotografia.caminho
    with duckdb.connect(":memory:") as conexao:
        deslocamento = conexao.execute(
            """
            SELECT data_page_offset FROM parquet_metadata(?) WHERE path_in_schema = 'descricaoItem'
        """,
            [str(original)],
        ).fetchone()[0]
    corrompida = tmp_path / "corrompida.parquet"
    dados = bytearray(original.read_bytes())
    dados[deslocamento : deslocamento + 8] = b"\xff" * 8
    corrompida.write_bytes(dados)
    with duckdb.connect(":memory:") as conexao:
        assert "descricaoItem" in conexao.read_parquet(str(corrompida)).columns
        with pytest.raises(duckdb.Error):
            conexao.read_parquet(str(corrompida)).fetchall()
    destino = tmp_path / "nao-publicado.parquet"
    with pytest.raises(duckdb.Error):
        orquestracao.gerar_delta(original, corrompida, destino)
    assert not destino.exists()
    original.write_bytes(dados)
    with pytest.raises(ValueError, match="SHA-256 divergente"):
        rodar("a")


def test_completude_diagnostico_e_decisao_explicita_preservam_estado(http, execucao):
    fila, _ = http
    fila.extend([(200, _csv((1, "A"), (2, "B"), (3, "C")), '"a"'), (200, _csv((1, "A")), '"c"')])
    rodar, _, caminho = execucao
    a = rodar("a")
    ref = _aplicar_sintetico(caminho, a.lote, "a")
    c = rodar("pequena")
    assert c.situacao == "preparado"
    assert c.diagnostico.registros_anteriores == 3
    assert c.diagnostico.registros_atuais == 1
    assert c.diagnostico.diferenca_registros == -2
    assert c.diagnostico.variacao_percentual == pytest.approx(-200 / 3)
    assert c.diagnostico.contagens == {"INSERT": 0, "UPDATE": 0, "DELETE": 2}
    assert c.diagnostico.alertas == c.fotografia.alertas
    with Manifesto(caminho) as banco:
        banco.bloquear_completude(
            c.lote.id, responsavel="revisor sintético", justificativa="queda controlada de volume"
        )
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == ref
    assert rodar("pequena").situacao == "bloqueado"
    with Manifesto(caminho) as banco:
        banco.liberar_completude(c.lote.id, responsavel="revisor sintético", justificativa="decisão de teste")
    assert rodar("pequena").situacao == "pronto"


def test_completude_lote_em_aplicacao_impede_outra_execucao_no_mesmo_escopo(http, execucao):
    fila, chamadas = http
    fila.extend([(200, _csv((1, "A")), '"a"'), (200, _csv((1, "A")), '"a"')])
    rodar, _, caminho = execucao
    atual = rodar("primeira")
    with Manifesto(caminho) as banco:
        banco.liberar_completude(atual.lote.id, responsavel="fixture", justificativa="decisão de teste")
        banco.iniciar_aplicacao(atual.lote.id)

    bloqueio = rodar("outra")
    assert bloqueio.situacao == "reconciliacao_necessaria"
    assert bloqueio.lote.id == atual.lote.id
    assert bloqueio.observacao is None
    assert len(chamadas) == 1
    homolog = rodar("outra", ambiente="homolog-local")
    assert homolog.lote.id != atual.lote.id
    assert homolog.lote.ambiente == "homolog-local"
    with Manifesto(caminho) as banco:
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == ReferenciaAplicada()
        assert banco.referencia_aplicada(FONTE, "homolog-local") == ReferenciaAplicada()


def test_aceitacao_semanal_retomada_reconstrucao_e_completude(http, execucao, monkeypatch):
    fila, chamadas = http
    bytes_a = _csv((1, "Um"), (2, "Dois"), (3, "Três"))
    bytes_b = _csv((1, "Um alterado"), (3, "Três"), (4, "Quatro"))
    fila.extend(
        [
            (200, bytes_a, '"a1"'),
            (304, b"", None),
            (200, bytes_a, '"a2"'),
            (200, bytes_b, '"b"'),
            (200, _csv((3, "Três")), '"c"'),
            (200, bytes_a, '"a3"'),
        ]
    )
    rodar, raiz, manifesto = execucao
    estado, lotes_aplicados = {}, set()

    def aplicar(resultado, evidencia):
        lote = resultado.lote
        assert lote.id not in lotes_aplicados
        with duckdb.connect(":memory:") as conexao:
            linhas = conexao.read_parquet(str(lote.caminho_delta)).fetchall()
            fotografia = conexao.read_parquet(str(resultado.fotografia.caminho))
            assert len({linha[6] for linha in linhas}) == len(linhas)
            for *campos, op in linhas:
                chave = campos[6]
                if op == "DELETE":
                    assert estado.pop(chave) == tuple(campos)
                elif op == "INSERT":
                    assert chave not in estado
                    estado[chave] = tuple(campos)
                else:
                    assert op == "UPDATE" and estado[chave] != tuple(campos)
                    estado[chave] = tuple(campos)
            esperado = dict((linha[6], linha) for linha in fotografia.fetchall())
            assert estado == esperado
        lotes_aplicados.add(lote.id)
        return _aplicar_sintetico(manifesto, lote, evidencia)

    a = rodar("semana-1")
    ref_a = aplicar(a, "aplicacao-a")
    assert rodar("semana-2").observacao.status == "nao_modificado"
    assert rodar("semana-3").situacao == "sem_mudancas"

    def falhar(*args, **kwargs):
        raise RuntimeError("interrupção entre delta e manifesto")

    with monkeypatch.context() as m:
        m.setattr(Manifesto, "registrar_delta", falhar)
        with pytest.raises(RuntimeError, match="interrupção"):
            rodar("semana-4")
    with Manifesto(manifesto) as banco:
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == ref_a
        (pendente,) = banco.listar_pendentes(FONTE, AMBIENTE)
        assert banco.consultar_lote(pendente).caminho_delta is None
    orfao = raiz / "deltas" / f"{pendente}.parquet"
    antes = (orfao.stat().st_ino, orfao.read_bytes())
    b = rodar("semana-4")
    assert b.lote.id == pendente
    assert (orfao.stat().st_ino, orfao.read_bytes()) == antes
    assert b.lote.contagens == {"INSERT": 1, "UPDATE": 1, "DELETE": 1}
    assert b.lote.fotografia_anterior == a.fotografia.id
    ref_b = aplicar(b, "aplicacao-b")
    assert rodar("semana-4").situacao == "aplicado"

    c = rodar("semana-5")
    assert c.diagnostico.diferenca_registros == -2
    with Manifesto(manifesto) as banco:
        banco.bloquear_completude(c.lote.id, responsavel="fixture", justificativa="redução sintética")
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == ref_b
    assert rodar("semana-5").situacao == "bloqueado"
    retorno = rodar("semana-6")
    assert retorno.fotografia == a.fotografia
    assert retorno.lote.fotografia_anterior == b.fotografia.id
    assert retorno.lote.id != a.lote.id
    assert retorno.lote.contagens == {"INSERT": 1, "UPDATE": 1, "DELETE": 1}

    arquivos = {
        p: (p.stat().st_ino, p.read_bytes())
        for sub in ("csv", "fotografias", "deltas")
        for p in (raiz / sub).iterdir()
    }
    final = aplicar(retorno, "aplicacao-retorno-a")
    assert rodar("semana-2").situacao == "sem_mudancas"
    assert rodar("semana-5").situacao == "obsoleto"
    assert {p: (p.stat().st_ino, p.read_bytes()) for p in arquivos} == arquivos
    assert len(chamadas) == 6
    assert final == ReferenciaAplicada(3, a.fotografia.id)
    assert len(lotes_aplicados) == 3
    with Manifesto(manifesto) as banco:
        assert banco.referencia_aplicada(FONTE, AMBIENTE) == final
        assert _quantidades(banco) == dict(conteudos=3, observacoes=6, fotografias=3, lotes=4, preparacoes=6)
        assert banco.listar_pendentes(FONTE, AMBIENTE) == []


def test_recuperacao_recusa_regeneracao_com_hash_fisico_diferente(http, execucao, tmp_path, monkeypatch):
    fila, _ = http
    fila.append((200, _csv((1, "Um")), '"a"'))
    rodar, _, caminho_manifesto = execucao
    primeira = rodar("a")
    destino = primeira.lote.caminho_delta
    guardado = tmp_path / "original.parquet"
    destino.rename(guardado)
    chamada = []

    def regravar(anterior, atual, saida):
        with duckdb.connect(":memory:") as conexao:
            conexao.read_parquet(str(guardado)).write_parquet(str(saida), compression="uncompressed")
        chamada.append(saida.read_bytes())
        return primeira.lote.contagens

    monkeypatch.setattr(orquestracao, "gerar_delta", regravar)
    with pytest.raises(ValueError, match="não reproduziu o SHA-256 registrado"):
        rodar("a")

    assert chamada[0] != guardado.read_bytes()
    assert not destino.exists()
    with Manifesto(caminho_manifesto) as banco:
        assert banco.consultar_lote(primeira.lote.id) == primeira.lote
