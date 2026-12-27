"""Captura HTTP local da fotografia oficial do CATMAT."""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from gzip import GzipFile
from hashlib import file_digest, sha256
from os import fstat
from pathlib import Path
from re import compile
from typing import Literal

import requests

from ingestion.catmats.parquet import _destino_temporario

URL_CATMAT = "https://repositorio.dados.gov.br/seges/comprasgov/catalogo_cnbs/catmat.csv"
_TIMEOUT = (15, 120)
_ETAG_SINGULAR = compile(r'(?:W/)?"[\x21\x23-\x7e\x80-\xff]*"')


def _requisitar(etag: str | None = None) -> requests.Response:
    headers = {"Accept-Encoding": "identity"}
    if etag:
        headers["If-None-Match"] = etag
    return requests.get(URL_CATMAT, headers=headers, stream=True, timeout=_TIMEOUT)


def _verificar_status(resposta: requests.Response) -> None:
    resposta.raise_for_status()
    if resposta.status_code not in (200, 304):
        raise requests.HTTPError(f"HTTP {resposta.status_code} não fornece uma fotografia CATMAT", response=resposta)
    if resposta.status_code == 200 and resposta.headers.get("Content-Range") is not None:
        raise requests.HTTPError("Resposta parcial com Content-Range na captura CATMAT", response=resposta)


def _metadados(resposta: requests.Response) -> tuple[str | None, str | None]:
    return resposta.headers.get("ETag") or None, resposta.headers.get("Last-Modified") or None


_BLOCO = 1024 * 1024


def _comprimento(resposta: requests.Response) -> int | None:
    cabecalho = resposta.headers.get("Content-Length")
    if cabecalho is None:
        return None
    if resposta.headers.get("Transfer-Encoding"):
        raise ValueError("Comprimento de transporte ambíguo: Transfer-Encoding e Content-Length")
    valor = cabecalho.strip()
    if not valor.isascii() or not valor.isdecimal():
        raise ValueError("Content-Length inválido na resposta CATMAT")
    return int(valor)


def _gravar_blocos(blocos: Iterable[bytes], arquivo: Path) -> tuple[str, int]:
    digest = sha256()
    total = 0
    tem_conteudo = False
    with arquivo.open("wb") as saida:
        for bloco in blocos:
            saida.write(bloco)
            digest.update(bloco)
            total += len(bloco)
            tem_conteudo = tem_conteudo or bool(bloco.strip())
    if not tem_conteudo:
        raise ValueError("Resposta CATMAT sem conteúdo utilizável")
    return digest.hexdigest(), total


def _transferir(resposta: requests.Response, arquivo: Path) -> tuple[str, int]:
    comprimento = _comprimento(resposta)
    codificacao = resposta.headers.get("Content-Encoding", "identity").strip().lower()
    if codificacao in ("", "identity"):
        digest, total = _gravar_blocos(resposta.iter_content(chunk_size=_BLOCO), arquivo)
        transportado = total
    elif codificacao == "gzip":
        # O gzip valida o trailer, e raw.tell() mede os bytes compactados.
        with GzipFile(fileobj=resposta.raw) as corpo:
            digest, total = _gravar_blocos(iter(partial(corpo.read, _BLOCO), b""), arquivo)
        transportado = resposta.raw.tell()
    else:
        raise ValueError(f"Content-Encoding não suportado na resposta CATMAT: {codificacao}")
    if comprimento is not None and transportado != comprimento:
        raise ValueError(f"Resposta CATMAT com comprimento divergente: esperados {comprimento}, lidos {transportado}")
    return digest, total


@dataclass(frozen=True)
class ReferenciaHTTP:
    caminho: Path
    sha256: str
    etag: str | None = None
    last_modified: str | None = None


@dataclass(frozen=True)
class ResultadoCaptura:
    status: Literal["recebido", "nao_modificado"]
    caminho: Path
    sha256: str
    bytes: int
    etag: str | None
    last_modified: str | None
    observado_em: datetime


def _tamanho_referencia(referencia: ReferenciaHTTP) -> int | None:
    try:
        if not referencia.caminho.is_file():
            return None
        with referencia.caminho.open("rb") as arquivo:
            antes = fstat(arquivo.fileno())
            if antes.st_size == 0:
                return None
            digest = file_digest(arquivo, "sha256").hexdigest()
            depois = referencia.caminho.stat()
    except OSError:
        return None
    if digest != referencia.sha256 or (antes.st_dev, antes.st_ino, antes.st_size, antes.st_mtime_ns) != (
        depois.st_dev,
        depois.st_ino,
        depois.st_size,
        depois.st_mtime_ns,
    ):
        return None
    return antes.st_size


def _receber(resposta: requests.Response, destino: Path) -> ResultadoCaptura:
    etag, last_modified = _metadados(resposta)
    with _destino_temporario(destino) as arquivo:
        digest, total = _transferir(resposta, arquivo)
    return ResultadoCaptura("recebido", destino, digest, total, etag, last_modified, datetime.now(UTC))


def baixar_snapshot(destino: Path, *, referencia: ReferenciaHTTP | None = None) -> ResultadoCaptura:
    """Captura o CSV oficial, validando o transporte e calculando seu SHA-256.

    Uma referência íntegra da mesma fonte permite um GET condicional. Um 304
    devolve a referência reconferida ou exige novo GET incondicional. O
    chamador mantém os arquivos estáveis durante a captura e o uso. O destino
    de um HTTP 200 deve ser novo, em um diretório que aceite hard links.
    O recebimento não equivale à aceitação estrutural ou semântica do CSV.
    """
    etag = None
    if (
        referencia
        and referencia.etag
        and _ETAG_SINGULAR.fullmatch(referencia.etag)
        and _tamanho_referencia(referencia) is not None
    ):
        etag = referencia.etag

    for solicitado in (etag, None) if etag else (None,):
        with _requisitar(solicitado) as resposta:
            _verificar_status(resposta)
            if resposta.status_code == 200:
                return _receber(resposta, destino)
            if solicitado is None:
                raise requests.HTTPError("HTTP 304 em GET incondicional do CATMAT", response=resposta)

            assert referencia is not None
            recebido, last_modified = _metadados(resposta)
            tamanho = _tamanho_referencia(referencia)
            if tamanho is not None and (recebido is None or recebido == solicitado):
                return ResultadoCaptura(
                    "nao_modificado",
                    referencia.caminho,
                    referencia.sha256,
                    tamanho,
                    recebido or solicitado,
                    last_modified or referencia.last_modified,
                    datetime.now(UTC),
                )
    raise AssertionError("GET incondicional não executado")
