import gzip
from datetime import UTC, datetime
from hashlib import sha256
from io import BytesIO
from pathlib import Path

import duckdb
import pytest
import requests
from urllib3.response import HTTPResponse

from ingestion.catmats import captura
from ingestion.catmats.parquet import converter_para_parquet
from ingestion.catmats.snapshot import CABECALHO_ESPERADO


class RespostaTeste(requests.Response):
    def __init__(self, status, *, corpo=b"", headers=None):
        super().__init__()
        self.url = captura.URL_CATMAT
        self.status_code = status
        self.headers.update(headers or {})
        self.raw = HTTPResponse(
            body=BytesIO(corpo), headers=self.headers, preload_content=False, decode_content=False, status=status
        )
        self.fechada = False

    def close(self):
        self.fechada = True
        super().close()


@pytest.fixture
def simular_get(monkeypatch):
    chamadas = []

    def instalar(*resultados):
        respostas = iter(resultados)

        def get(url, **kwargs):
            chamadas.append((url, kwargs))
            resposta = next(respostas)
            if isinstance(resposta, Exception):
                raise resposta
            if callable(resposta):
                return resposta()
            return resposta

        monkeypatch.setattr(captura.requests, "get", get)
        return chamadas

    return instalar


def test_requisicao_get_stream_e_timeouts_explicitos(simular_get):
    resposta = RespostaTeste(200, headers={"ETag": '"1"', "Last-Modified": "Tue, 15 Dec 2026 00:00:00 GMT"})
    chamadas = simular_get(resposta)
    with captura._requisitar() as recebida:
        captura._verificar_status(recebida)
        assert captura._metadados(recebida) == ('"1"', "Tue, 15 Dec 2026 00:00:00 GMT")

    assert chamadas == [
        (captura.URL_CATMAT, {"stream": True, "timeout": (15, 120), "headers": {"Accept-Encoding": "identity"}})
    ]
    assert resposta.fechada


@pytest.mark.parametrize("status", [200, 304])
def test_requisicao_aceita_sem_metadados(status):
    resposta = RespostaTeste(status)
    captura._verificar_status(resposta)
    assert captura._metadados(resposta) == (None, None)


@pytest.mark.parametrize("status", [203, 204, 206, 302, 404, 429, 500, 503])
def test_requisicao_rejeita_status_que_nao_entrega_fotografia(status):
    resposta = RespostaTeste(status)
    with pytest.raises(requests.HTTPError) as erro:
        captura._verificar_status(resposta)
    assert erro.value.response is resposta


@pytest.mark.parametrize("codificacao", ["identity", "gzip"])
@pytest.mark.parametrize("informar_tamanho", [False, True])
def test_streaming_confere_bytes_e_hash_da_representacao_decodificada(
    tmp_path, monkeypatch, codificacao, informar_tamanho
):
    bloco_csv = ("coluna;ação\n" * 21).encode()
    corpo = gzip.compress(bloco_csv) if codificacao == "gzip" else bloco_csv
    headers = {"Content-Encoding": codificacao}
    if informar_tamanho:
        headers["Content-Length"] = str(len(corpo))
    arquivo = tmp_path / "temporario"
    monkeypatch.setattr(captura, "_BLOCO", 9)
    with RespostaTeste(200, corpo=corpo, headers=headers) as resposta:
        assert captura._transferir(resposta, arquivo) == (sha256(bloco_csv).hexdigest(), len(bloco_csv))
    assert arquivo.read_bytes() == bloco_csv


@pytest.mark.parametrize("corpo", [b"", b" \n\t\r"])
def test_streaming_rejeita_resposta_sem_conteudo(tmp_path, corpo):
    with RespostaTeste(200, corpo=corpo) as resposta, pytest.raises(ValueError, match="sem conteúdo"):
        captura._transferir(resposta, tmp_path / "temporario")


@pytest.mark.parametrize(
    ("headers", "diagnostico"),
    [
        ({"Content-Length": "x"}, "Content-Length inválido"),
        ({"Content-Length": "-3"}, "Content-Length inválido"),
        ({"Content-Length": "2"}, "comprimento"),
        ({"Content-Encoding": "br"}, "Content-Encoding"),
        ({"Transfer-Encoding": "chunked", "Content-Length": "3"}, "ambíguo"),
    ],
)
def test_streaming_rejeita_metadados_incompativeis(tmp_path, monkeypatch, headers, diagnostico):
    with RespostaTeste(200, corpo=b"abc", headers=headers) as resposta:
        if headers.get("Content-Length") == "2":
            # Exercita a checagem explícita, que também protege clientes que não fiscalizam o comprimento.
            monkeypatch.setattr(resposta, "iter_content", lambda **kwargs: iter([b"abc"]))
        with pytest.raises(ValueError, match=diagnostico):
            captura._transferir(resposta, tmp_path / "temporario")


def test_streaming_rejeita_transporte_menor_que_content_length(tmp_path):
    with (
        RespostaTeste(200, corpo=b"abc", headers={"Content-Length": "5"}) as resposta,
        pytest.raises(requests.exceptions.ChunkedEncodingError),
    ):
        captura._transferir(resposta, tmp_path / "temporario")


def test_streaming_rejeita_gzip_sem_trailer_mesmo_com_comprimento_correto(tmp_path):
    corpo = gzip.compress(b"coluna;valor\n1;2\n")[:-5]
    headers = {"Content-Encoding": "gzip", "Content-Length": str(len(corpo))}
    with RespostaTeste(200, corpo=corpo, headers=headers) as resposta, pytest.raises(EOFError):
        captura._transferir(resposta, tmp_path / "temporario")


def _referencia(tmp_path, *, etag='"original"'):
    arquivo = tmp_path / "referencia.csv"
    corpo = b"fotografia anterior\n"
    arquivo.write_bytes(corpo)
    return captura.ReferenciaHTTP(arquivo, sha256(corpo).hexdigest(), etag, "data anterior")


@pytest.mark.parametrize("resposta_etag", [None, '"original"'])
def test_condicional_304_reutiliza_referencia_verificada(tmp_path, simular_get, resposta_etag):
    referencia = _referencia(tmp_path)
    destino = tmp_path / "nao-gravar.csv"
    instante = datetime.now(UTC)
    headers = {"ETag": resposta_etag} if resposta_etag else {}
    resposta = RespostaTeste(304, headers=headers)
    chamadas = simular_get(resposta)

    resultado = captura.baixar_snapshot(destino, referencia=referencia)

    assert resultado == captura.ResultadoCaptura(
        "nao_modificado",
        referencia.caminho,
        referencia.sha256,
        len(referencia.caminho.read_bytes()),
        referencia.etag,
        referencia.last_modified,
        resultado.observado_em,
    )
    assert instante <= resultado.observado_em <= datetime.now(UTC)
    assert chamadas[0][1]["headers"]["If-None-Match"] == referencia.etag
    assert len(chamadas) == 1
    assert resposta.fechada
    assert not destino.exists()


@pytest.mark.parametrize("motivo", ["ausente", "alterada", "sem_etag", "sem_referencia"])
def test_condicional_sem_referencia_utilizavel_faz_get_incondicional(tmp_path, simular_get, motivo):
    referencia = _referencia(tmp_path, etag=None if motivo == "sem_etag" else '"original"')
    if motivo == "ausente":
        referencia.caminho.unlink()
    elif motivo == "alterada":
        referencia.caminho.write_bytes(b"corrupcao")
    elif motivo == "sem_referencia":
        referencia = None
    resposta = RespostaTeste(200, corpo=b"nova\n")
    chamadas = simular_get(resposta)
    destino = tmp_path / "novo.csv"

    resultado = captura.baixar_snapshot(destino, referencia=referencia)

    assert resultado.status == "recebido"
    assert resultado.caminho == destino
    assert resultado.sha256 == sha256(b"nova\n").hexdigest()
    assert resultado.bytes == 5
    assert resultado.etag is resultado.last_modified is None
    assert chamadas[0][1]["headers"] == {"Accept-Encoding": "identity"}
    assert resposta.fechada


@pytest.mark.parametrize("motivo", ["perde_integridade", "etag_contraditorio"])
def test_condicional_recupera_304_com_get_incondicional(tmp_path, simular_get, motivo):
    referencia = _referencia(tmp_path)
    primeira = RespostaTeste(304, headers={"ETag": '"outro"'} if motivo == "etag_contraditorio" else {})
    segunda = RespostaTeste(200, corpo=b"novo conteudo")

    def obter_304():
        if motivo == "perde_integridade":
            referencia.caminho.write_bytes(b"arquivo modificado durante o GET")
        return primeira

    chamadas = simular_get(obter_304, segunda)

    resultado = captura.baixar_snapshot(tmp_path / "novo.csv", referencia=referencia)

    assert resultado.status == "recebido"
    assert [args["headers"].get("If-None-Match") for _, args in chamadas] == [referencia.etag, None]
    assert primeira.fechada and segunda.fechada


def test_condicional_rejeita_304_em_get_incondicional(tmp_path, simular_get):
    resposta = RespostaTeste(304)
    chamadas = simular_get(resposta)
    destino = tmp_path / "novo.csv"

    with pytest.raises(requests.HTTPError, match="304 em GET incondicional"):
        captura.baixar_snapshot(destino)

    assert len(chamadas) == 1
    assert resposta.fechada
    assert not destino.exists()


@pytest.mark.parametrize(("etag", "mesmo_conteudo"), [('"outro"', True), ('"original"', False), ('"original"', True)])
def test_condicional_http_200_sempre_calcula_hash_do_csv(tmp_path, simular_get, etag, mesmo_conteudo):
    referencia = _referencia(tmp_path)
    corpo = referencia.caminho.read_bytes() if mesmo_conteudo else b"novo conteudo"
    resposta = RespostaTeste(200, corpo=corpo, headers={"ETag": etag, "Last-Modified": "nova data"})
    simular_get(resposta)

    resultado = captura.baixar_snapshot(tmp_path / "novo.csv", referencia=referencia)

    assert resultado.status == "recebido"
    assert resultado.sha256 == sha256(corpo).hexdigest()
    assert (resultado.sha256 == referencia.sha256) is mesmo_conteudo
    assert resultado.etag == etag
    assert resultado.last_modified == "nova data"


@pytest.mark.parametrize("status", [206, 404, 429, 500, 503])
def test_falhas_http_fecham_resposta_sem_retry_ou_publicacao(tmp_path, simular_get, status):
    resposta = RespostaTeste(status)
    chamadas = simular_get(resposta)

    with pytest.raises(requests.HTTPError):
        captura.baixar_snapshot(tmp_path / "invalido.csv")

    assert resposta.fechada
    assert len(chamadas) == 1
    assert not list(tmp_path.iterdir())


def test_falhas_content_range_impede_publicacao_mesmo_com_http_200(tmp_path, simular_get):
    resposta = RespostaTeste(200, corpo=b"abc", headers={"Content-Range": "bytes 0-2/6"})
    simular_get(resposta)

    with pytest.raises(requests.HTTPError, match="Content-Range"):
        captura.baixar_snapshot(tmp_path / "parcial.csv")

    assert resposta.fechada
    assert not list(tmp_path.iterdir())


def test_falhas_timeout_de_conexao(tmp_path, simular_get):
    chamadas = simular_get(requests.ConnectTimeout("timeout de conexão"))

    with pytest.raises(requests.ConnectTimeout):
        captura.baixar_snapshot(tmp_path / "invalido.csv")

    assert len(chamadas) == 1
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "erro", [requests.ReadTimeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError]
)
def test_falhas_leitura_interrompida_limpa_temporario(tmp_path, simular_get, monkeypatch, erro):
    resposta = RespostaTeste(200)
    simular_get(resposta)

    def ler(*, chunk_size):
        yield b"primeiro bloco"
        assert chunk_size > 0
        raise erro("leitura interrompida")

    monkeypatch.setattr(resposta, "iter_content", ler)
    with pytest.raises(erro, match="leitura interrompida"):
        captura.baixar_snapshot(tmp_path / "invalido.csv")

    assert resposta.fechada
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("etapa", ["escrita", "publicacao", "concorrencia", "preexistente"])
def test_falhas_de_arquivo_limpa_temporario_e_preserva_destino(tmp_path, simular_get, monkeypatch, etapa):
    resposta = RespostaTeste(200, corpo=b"um bloco")
    simular_get(resposta)
    destino = tmp_path / "saida.csv"

    if etapa == "escrita":
        abrir = Path.open

        def falhar_escrita(self, mode="r", *args, **kwargs):
            if mode == "wb":
                with abrir(self, mode, *args, **kwargs) as arquivo:
                    arquivo.write(b"parcial")
                raise OSError("falha de escrita")
            return abrir(self, mode, *args, **kwargs)

        monkeypatch.setattr(Path, "open", falhar_escrita)
    elif etapa == "preexistente":
        destino.write_bytes(b"existente")
    else:
        link = Path.hardlink_to

        def publicar(self, target):
            if etapa == "publicacao":
                raise PermissionError("sem permissão de publicar")
            self.write_bytes(b"existente")
            link(self, target)

        monkeypatch.setattr(Path, "hardlink_to", publicar)

    excecao = {
        "escrita": OSError,
        "publicacao": PermissionError,
        "concorrencia": FileExistsError,
        "preexistente": FileExistsError,
    }[etapa]
    with pytest.raises(excecao):
        captura.baixar_snapshot(destino)

    assert resposta.fechada
    if etapa in ("preexistente", "concorrencia"):
        assert destino.read_bytes() == b"existente"
        assert set(tmp_path.iterdir()) == {destino}
    else:
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("corpo,comprimento", [(b"abc", "5"), (b"", "0"), (b" \n", "2")])
def test_falhas_corpo_truncado_ou_vazio_nao_publica(tmp_path, simular_get, corpo, comprimento):
    resposta = RespostaTeste(200, corpo=corpo, headers={"Content-Length": comprimento})
    simular_get(resposta)

    with pytest.raises((ValueError, requests.exceptions.ChunkedEncodingError)):
        captura.baixar_snapshot(tmp_path / "parcial.csv")

    assert resposta.fechada
    assert not list(tmp_path.iterdir())


def _csv_sintetico(*, invalido=None):
    if invalido == "estrutura":
        return b"coluna;errada\n1;2\n"
    status = "true" if invalido == "semantica" else "True"
    cabecalho = ";".join(CABECALHO_ESPERADO)
    linha = f'01;Grupo;0100;Classe;10;PDM;0019;"Descrição ; azul";0012;;2026-12-15 10:00:00.123456;{status}'
    return f"{cabecalho}\n{linha}\n".encode()


def test_integracao_http_gzip_csv_validado_parquet_tipado(tmp_path, simular_get):
    csv_bytes = _csv_sintetico()
    compactado = gzip.compress(csv_bytes)
    resposta = RespostaTeste(
        200,
        corpo=compactado,
        headers={
            "Content-Encoding": "gzip",
            "Content-Length": str(len(compactado)),
        },
    )
    simular_get(resposta)

    recebido = captura.baixar_snapshot(tmp_path / "recebido.csv")
    assert recebido.sha256 == sha256(csv_bytes).hexdigest()
    destino = tmp_path / "aceito.parquet"
    total, alertas = converter_para_parquet(recebido.caminho, destino)

    assert total == 1
    assert all(valor == 0 for valor in alertas.values())
    with duckdb.connect(":memory:") as conexao:
        dados = conexao.read_parquet(str(destino))
        assert dados.columns == list(CABECALHO_ESPERADO)
        assert dados.project(
            "codigoItem, descricaoItem, codigoNcm, aplicaMargemPreferencia, statusItem"
        ).fetchall() == [(19, "Descrição ; azul", "0012", None, True)]
    assert resposta.fechada


@pytest.mark.parametrize(("invalido", "diagnostico"), [("estrutura", "cabeçalho"), ("semantica", "booleano inválido")])
def test_integracao_transporte_integro_csv_rejeitado_sem_parquet(tmp_path, simular_get, invalido, diagnostico):
    csv_bytes = _csv_sintetico(invalido=invalido)
    simular_get(RespostaTeste(200, corpo=csv_bytes, headers={"Content-Length": str(len(csv_bytes))}))
    destino = tmp_path / "nao-aceito.parquet"

    recebido = captura.baixar_snapshot(tmp_path / "recebido.csv")

    assert recebido.status == "recebido"
    assert recebido.sha256 == sha256(csv_bytes).hexdigest()
    with pytest.raises(ValueError, match=diagnostico):
        converter_para_parquet(recebido.caminho, destino)
    assert not destino.exists()
    assert recebido.caminho.read_bytes() == csv_bytes


@pytest.mark.parametrize("etag", ["*", '"outra", "original"', "sem-aspas"])
def test_referencia_em_metadata_invalida_nao_envia_condicao(tmp_path, simular_get, etag):
    referencia = _referencia(tmp_path, etag=etag)
    chamadas = simular_get(RespostaTeste(200, corpo=b"nova\n"))

    captura.baixar_snapshot(tmp_path / "nova.csv", referencia=referencia)

    assert "If-None-Match" not in chamadas[0][1]["headers"]


def test_referencia_em_metadata_vazia_nao_e_reutilizavel(tmp_path, simular_get):
    arquivo = tmp_path / "vazio.csv"
    arquivo.touch()
    referencia = captura.ReferenciaHTTP(arquivo, sha256(b"").hexdigest(), '"vazio"')
    chamadas = simular_get(RespostaTeste(200, corpo=b"nova\n"))

    captura.baixar_snapshot(tmp_path / "nova.csv", referencia=referencia)

    assert "If-None-Match" not in chamadas[0][1]["headers"]


def test_referencia_em_metadata_aceita_etag_fraco_singular(tmp_path, simular_get):
    referencia = _referencia(tmp_path, etag='W/"original"')
    chamadas = simular_get(RespostaTeste(304))

    reutilizado = captura.baixar_snapshot(tmp_path / "nova.csv", referencia=referencia)

    assert reutilizado.status == "nao_modificado"
    assert chamadas[0][1]["headers"]["If-None-Match"] == referencia.etag
