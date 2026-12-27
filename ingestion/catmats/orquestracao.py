"""Prepara lotes CATMAT com artefatos e manifesto locais."""

import json
import stat
from dataclasses import dataclass, replace
from hashlib import file_digest, sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from ingestion.catmats.captura import ReferenciaHTTP, ResultadoCaptura, baixar_snapshot
from ingestion.catmats.delta import _ler_snapshot, gerar_delta
from ingestion.catmats.manifesto import FotografiaAceita, Lote, Manifesto
from ingestion.catmats.parquet import _ESQUEMA_SNAPSHOT, _validar_parquet, converter_para_parquet
from ingestion.catmats.snapshot import validar_csv


def _identidade(*partes: str) -> str:
    return sha256(json.dumps(partes, ensure_ascii=False).encode()).hexdigest()


@dataclass(frozen=True)
class _Artefatos:
    raiz: Path

    def inicializar(self) -> None:
        for nome in ("csv", "fotografias", "deltas", "temporarios", "falhas"):
            (self.raiz / nome).mkdir(parents=True, exist_ok=True)

    def csv(self, digest: str) -> Path:
        return self.raiz / "csv" / f"{digest}.csv"

    def fotografia(self, digest: str, versao: str) -> Path:
        return self.raiz / "fotografias" / f"{digest}-{_identidade(versao)}.parquet"

    def delta(self, lote_id: str) -> Path:
        return self.raiz / "deltas" / f"{lote_id}.parquet"


def _sha256(caminho: Path, *, tamanho: int | None = None) -> str:
    dados = caminho.lstat()
    if not stat.S_ISREG(dados.st_mode):
        raise ValueError(f"O artefato CATMAT deve ser um arquivo regular: {caminho}")
    if tamanho is not None and dados.st_size != tamanho:
        raise ValueError(f"Tamanho divergente do artefato CATMAT: {caminho}")
    with caminho.open("rb") as arquivo:
        return file_digest(arquivo, "sha256").hexdigest()


def _verificar(caminho: Path, digest: str, *, tamanho: int | None = None) -> None:
    if _sha256(caminho, tamanho=tamanho) != digest:
        raise ValueError(f"SHA-256 divergente do artefato CATMAT: {caminho}")


@dataclass(frozen=True)
class DiagnosticoCompletude:
    registros_anteriores: int | None
    registros_atuais: int
    diferenca_registros: int | None
    variacao_percentual: float | None
    contagens: dict[str, int] | None
    alertas: dict[str, int]


def _diagnosticar(foto: FotografiaAceita, anterior: int | None, lote: Lote | None) -> DiagnosticoCompletude:
    diferenca = None if anterior is None else foto.registros - anterior
    variacao = None if diferenca is None or not anterior else 100 * diferenca / anterior
    contagens = lote.contagens if lote else {"INSERT": 0, "UPDATE": 0, "DELETE": 0}
    return DiagnosticoCompletude(anterior, foto.registros, diferenca, variacao, contagens, foto.alertas)


@dataclass(frozen=True)
class ResultadoPreparacao:
    situacao: str
    observacao_id: str | None = None
    observacao: ResultadoCaptura | None = None
    fotografia: FotografiaAceita | None = None
    lote: Lote | None = None
    diagnostico: DiagnosticoCompletude | None = None


def _publicar(origem: Path, destino: Path, digest: str, *, tamanho: int | None = None) -> None:
    _verificar(origem, digest, tamanho=tamanho)
    try:
        destino.hardlink_to(origem)
    except FileExistsError:
        _verificar(destino, digest, tamanho=tamanho)


def _referencia_http(banco: Manifesto, fonte: str) -> ReferenciaHTTP | None:
    for observacao in banco.observacoes_http(fonte):
        try:
            _verificar(observacao.caminho, observacao.sha256, tamanho=observacao.bytes)
            validar_csv(observacao.caminho)
        except (ValueError, OSError):
            continue
        return ReferenciaHTTP(observacao.caminho, observacao.sha256, observacao.etag, observacao.last_modified)
    return None


def _observar(
    banco: Manifesto, arquivos: _Artefatos, fonte: str, observacao_id: str, temporario: Path
) -> ResultadoCaptura:
    anterior = banco.encontrar_observacao(observacao_id)
    if anterior is not None:
        fonte_anterior, resultado = anterior
        if fonte_anterior != fonte:
            raise ValueError("A observação registrada pertence a outra fonte")
        _verificar(resultado.caminho, resultado.sha256, tamanho=resultado.bytes)
        return resultado

    referencia = _referencia_http(banco, fonte)
    resultado = baixar_snapshot(temporario / "recebido.csv", referencia=referencia)
    destino = arquivos.csv(resultado.sha256)
    _publicar(resultado.caminho, destino, resultado.sha256, tamanho=resultado.bytes)
    resultado = replace(resultado, caminho=destino)
    banco.registrar_observacao(observacao_id, fonte, resultado)
    return resultado


def _verificar_fotografia(fotografia: FotografiaAceita, temporario: Path) -> None:
    _verificar(fotografia.caminho, fotografia.sha256)
    with duckdb.connect(":memory:", config={"temp_directory": str(temporario / "duckdb")}) as conexao:
        dados = _ler_snapshot(conexao, fotografia.caminho)
        if dados.aggregate("count(*)").fetchone() != (fotografia.registros,):
            raise ValueError(f"Contagem divergente da fotografia CATMAT: {fotografia.caminho}")


def _publicar_parquet(novo: Path, destino: Path, *, sha_registrado: str | None = None) -> str:
    digest = _sha256(novo)
    if sha_registrado is not None:
        if digest != sha_registrado:
            raise ValueError(f"A regeneração não reproduziu o SHA-256 registrado: {destino}")
        _publicar(novo, destino, sha_registrado)
        return sha_registrado

    try:
        destino.hardlink_to(novo)
    except FileExistsError:
        digest = _sha256(destino)
        with duckdb.connect(":memory:", config={"temp_directory": str(novo.parent / "duckdb")}) as conexao:
            esperado = conexao.read_parquet(str(novo), hive_partitioning=False)
            _validar_parquet(conexao, destino, esperado)
    return digest


def _fotografia(
    banco: Manifesto, arquivos: _Artefatos, observacao: ResultadoCaptura, versao: str, temporario: Path
) -> FotografiaAceita:
    aceita = banco.encontrar_fotografia(observacao.sha256, versao)
    if aceita is not None and (aceita.caminho.exists() or aceita.caminho.is_symlink()):
        _verificar_fotografia(aceita, temporario)
        return aceita

    destino = aceita.caminho if aceita is not None else arquivos.fotografia(observacao.sha256, versao)
    novo = temporario / "fotografia.parquet"
    total, alertas = converter_para_parquet(observacao.caminho, novo)
    if aceita is not None and (aceita.registros, aceita.alertas) != (total, alertas):
        raise ValueError(f"A regeneração divergiu dos metadados da fotografia: {destino}")
    digest = _publicar_parquet(novo, destino, sha_registrado=aceita.sha256 if aceita else None)
    return banco.registrar_fotografia(observacao.sha256, versao, destino, digest, total, alertas)


def _verificar_delta(lote: Lote, temporario: Path) -> None:
    assert lote.caminho_delta is not None and lote.sha256_delta is not None and lote.contagens is not None
    _verificar(lote.caminho_delta, lote.sha256_delta)
    with duckdb.connect(":memory:", config={"temp_directory": str(temporario / "duckdb")}) as conexao:
        dados = conexao.read_parquet(str(lote.caminho_delta), hive_partitioning=False)
        schema = tuple(zip(dados.columns, map(str, dados.types), strict=True))
        if schema != (*_ESQUEMA_SNAPSHOT, ("operacao", "VARCHAR")):
            raise ValueError(f"Schema divergente do delta CATMAT: {lote.caminho_delta}")
        lidas = dict(dados.aggregate("operacao, count(*)", "operacao").fetchall())
        esperadas = {operacao: total for operacao, total in lote.contagens.items() if total}
        if lidas != esperadas:
            raise ValueError(f"Contagens divergentes do delta CATMAT: {lote.caminho_delta}")


def _preparar_delta(
    banco: Manifesto, arquivos: _Artefatos, lote: Lote, atual: FotografiaAceita, temporario: Path
) -> Lote:
    registrado = lote.caminho_delta
    if registrado is not None and (registrado.exists() or registrado.is_symlink()):
        _verificar_delta(lote, temporario)
        return lote

    anterior = None
    if lote.fotografia_anterior is not None:
        fotografia_anterior = banco.consultar_fotografia(lote.fotografia_anterior)
        _verificar_fotografia(fotografia_anterior, temporario)
        anterior = fotografia_anterior.caminho
    destino = registrado if registrado is not None else arquivos.delta(lote.id)
    novo = temporario / "delta.parquet"
    contagens = gerar_delta(anterior, atual.caminho, novo)
    if registrado is not None and lote.contagens != contagens:
        raise ValueError(f"A regeneração divergiu das contagens registradas: {destino}")
    digest = _publicar_parquet(novo, destino, sha_registrado=lote.sha256_delta)
    return banco.registrar_delta(lote.id, destino, digest, contagens)


def _registrar_falha(
    banco: Manifesto, arquivos: _Artefatos, observacao_id: str, lote: Lote | None, erro: Exception
) -> None:
    mensagem = f"{type(erro).__name__}: {erro}"
    try:
        with (arquivos.raiz / "falhas" / f"{observacao_id}.jsonl").open("a", encoding="utf-8") as registro:
            registro.write(
                json.dumps({"erro": mensagem, "lote_id": lote.id if lote else None}, ensure_ascii=False) + "\n"
            )
    except OSError as falha:
        erro.add_note(f"Falha ao registrar diagnóstico local: {falha}")
    if lote is not None and lote.estado not in ("aplicado", "obsoleto"):
        try:
            banco.registrar_falha(lote.id, mensagem)
        except Exception as falha:
            erro.add_note(f"Falha ao registrar evento no manifesto: {falha}")


def preparar_execucao(
    diretorio: Path,
    caminho_manifesto: Path,
    *,
    fonte: str,
    ambiente: str,
    execucao: str,
    versao_conversao: str,
    versao_comparador: str,
) -> ResultadoPreparacao:
    """Captura ou retoma uma execução local e registra sua intenção de aplicação."""
    for valor in (fonte, ambiente, execucao, versao_conversao, versao_comparador):
        if not valor.strip():
            raise ValueError("Fonte, ambiente, execução e versões devem ser informados")
    arquivos = _Artefatos(diretorio.resolve())
    arquivos.inicializar()
    observacao_id = _identidade(fonte, ambiente, execucao)

    with Manifesto(caminho_manifesto) as banco, TemporaryDirectory(dir=arquivos.raiz / "temporarios") as temp:
        for pendente_id in banco.listar_pendentes(fonte, ambiente):
            pendente = banco.consultar_lote(pendente_id)
            if pendente.estado == "em_aplicacao":
                return ResultadoPreparacao("reconciliacao_necessaria", lote=pendente)

        lote = None
        try:
            decisao = banco.buscar_preparacao(observacao_id, ambiente)
            if decisao is not None:
                if decisao.lote_id is not None:
                    lote = banco.consultar_lote(decisao.lote_id)
                foto_anterior = banco.consultar_fotografia(decisao.fotografia_id)
                if (foto_anterior.versao_conversao, decisao.versao_comparador) != (
                    versao_conversao,
                    versao_comparador,
                ):
                    raise ValueError("A execução retomada exige as versões originalmente registradas")
            temporario = Path(temp)
            observacao = _observar(banco, arquivos, fonte, observacao_id, temporario)
            foto = _fotografia(banco, arquivos, observacao, versao_conversao, temporario)
            if decisao is None:
                decisao = banco.preparar_observacao(observacao_id, ambiente, foto.id, versao_comparador)
            if decisao.lote_id is None:
                return ResultadoPreparacao(
                    "sem_mudancas",
                    observacao_id,
                    observacao,
                    foto,
                    diagnostico=_diagnosticar(foto, foto.registros, None),
                )
            if lote is None:
                lote = banco.consultar_lote(decisao.lote_id)
            if lote.estado not in ("aplicado", "obsoleto"):
                lote = _preparar_delta(banco, arquivos, lote, foto, temporario)
            anterior = (
                banco.consultar_fotografia(lote.fotografia_anterior).registros
                if lote.fotografia_anterior is not None
                else None
            )
            return ResultadoPreparacao(
                lote.estado, observacao_id, observacao, foto, lote, _diagnosticar(foto, anterior, lote)
            )
        except Exception as erro:
            _registrar_falha(banco, arquivos, observacao_id, lote, erro)
            raise
