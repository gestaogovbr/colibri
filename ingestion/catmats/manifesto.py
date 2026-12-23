"""Manifesto DuckDB local do CATMAT, com referência de aplicação confirmada."""

import json
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Self
from uuid import uuid4

import duckdb

from ingestion.catmats.captura import ResultadoCaptura

VERSAO_ESQUEMA = 3
_ESQUEMA_LOTES = """
CREATE TABLE lotes (
    id VARCHAR PRIMARY KEY,
    fonte VARCHAR NOT NULL,
    ambiente VARCHAR NOT NULL,
    geracao_base BIGINT NOT NULL CHECK (geracao_base >= 0),
    fotografia_anterior VARCHAR REFERENCES fotografias(id),
    fotografia_candidata VARCHAR NOT NULL REFERENCES fotografias(id),
    versao_comparador VARCHAR NOT NULL,
    estado VARCHAR NOT NULL CHECK (
        estado IN ('preparado', 'bloqueado', 'pronto', 'em_aplicacao', 'aplicado', 'obsoleto')
    ),
    caminho_delta VARCHAR,
    sha256_delta VARCHAR CHECK (regexp_full_match(sha256_delta, '[0-9a-f]{64}')),
    insercoes BIGINT CHECK (insercoes >= 0),
    atualizacoes BIGINT CHECK (atualizacoes >= 0),
    exclusoes BIGINT CHECK (exclusoes >= 0),
    evidencia_sintetica VARCHAR,
    catalogo_id VARCHAR,
    marcador_catalogo VARCHAR,
    UNIQUE (fonte, ambiente, geracao_base, fotografia_candidata, versao_comparador),
    UNIQUE (fonte, ambiente, evidencia_sintetica),
    CHECK ((geracao_base = 0) = (fotografia_anterior IS NULL)),
    UNIQUE (catalogo_id, marcador_catalogo),
    CHECK ((estado = 'aplicado') = (evidencia_sintetica IS NOT NULL OR marcador_catalogo IS NOT NULL)),
    CHECK (evidencia_sintetica IS NULL OR catalogo_id IS NULL),
    CHECK (marcador_catalogo IS NULL OR catalogo_id IS NOT NULL),
    CHECK (
        (caminho_delta IS NULL AND sha256_delta IS NULL AND insercoes IS NULL
            AND atualizacoes IS NULL AND exclusoes IS NULL)
        OR (caminho_delta IS NOT NULL AND sha256_delta IS NOT NULL AND insercoes IS NOT NULL
            AND atualizacoes IS NOT NULL AND exclusoes IS NOT NULL)
    )
);
"""
_ESQUEMA = """
CREATE TABLE manifesto_meta (
    unica BOOLEAN PRIMARY KEY CHECK (unica),
    versao INTEGER NOT NULL
);
CREATE TABLE conteudos (
    sha256 VARCHAR PRIMARY KEY CHECK (regexp_full_match(sha256, '[0-9a-f]{64}')),
    bytes BIGINT NOT NULL CHECK (bytes > 0),
    caminho VARCHAR NOT NULL CHECK (length(caminho) > 0)
);
CREATE TABLE observacoes (
    id VARCHAR PRIMARY KEY,
    fonte VARCHAR NOT NULL,
    observado_em TIMESTAMPTZ NOT NULL,
    status VARCHAR NOT NULL CHECK (status IN ('recebido', 'nao_modificado')),
    etag VARCHAR,
    last_modified VARCHAR,
    conteudo_sha256 VARCHAR NOT NULL REFERENCES conteudos(sha256),
    caminho VARCHAR NOT NULL
);
CREATE TABLE fotografias (
    id VARCHAR PRIMARY KEY,
    conteudo_sha256 VARCHAR NOT NULL REFERENCES conteudos(sha256),
    versao_conversao VARCHAR NOT NULL,
    caminho VARCHAR NOT NULL,
    sha256 VARCHAR NOT NULL CHECK (regexp_full_match(sha256, '[0-9a-f]{64}')),
    registros BIGINT NOT NULL CHECK (registros > 0),
    alertas JSON NOT NULL,
    UNIQUE (conteudo_sha256, versao_conversao)
);
CREATE TABLE referencias (
    fonte VARCHAR NOT NULL,
    ambiente VARCHAR NOT NULL,
    geracao BIGINT NOT NULL CHECK (geracao > 0),
    fotografia_id VARCHAR NOT NULL REFERENCES fotografias(id),
    PRIMARY KEY (fonte, ambiente)
);
CREATE SEQUENCE seq_eventos_lote START 1;
CREATE TABLE eventos_lote (
    ordem BIGINT PRIMARY KEY DEFAULT nextval('seq_eventos_lote'),
    lote_id VARCHAR NOT NULL,
    acao VARCHAR NOT NULL,
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
    responsavel VARCHAR,
    detalhe VARCHAR
);
"""
_ESQUEMA_PREPARACOES = """
CREATE TABLE preparacoes (
    observacao_id VARCHAR NOT NULL REFERENCES observacoes(id),
    ambiente VARCHAR NOT NULL,
    fotografia_id VARCHAR NOT NULL REFERENCES fotografias(id),
    versao_comparador VARCHAR NOT NULL,
    geracao_base BIGINT NOT NULL CHECK (geracao_base >= 0),
    lote_id VARCHAR,
    PRIMARY KEY (observacao_id, ambiente)
);
"""

_TABELAS = {
    "preparacoes",
    "manifesto_meta",
    "conteudos",
    "observacoes",
    "fotografias",
    "lotes",
    "referencias",
    "eventos_lote",
}


@dataclass(frozen=True)
class ReferenciaAplicada:
    geracao: int = 0
    fotografia_id: str | None = None


@dataclass(frozen=True)
class FotografiaAceita:
    id: str
    conteudo_sha256: str
    versao_conversao: str
    caminho: Path
    sha256: str
    registros: int
    alertas: dict[str, int]


@dataclass(frozen=True)
class Lote:
    id: str
    fonte: str
    ambiente: str
    geracao_base: int
    fotografia_anterior: str | None
    fotografia_candidata: str
    versao_comparador: str
    estado: str
    caminho_delta: Path | None
    sha256_delta: str | None
    contagens: dict[str, int] | None
    evidencia_sintetica: str | None
    catalogo_id: str | None = None
    marcador_catalogo: str | None = None


@dataclass(frozen=True)
class EventoLote:
    acao: str
    registrado_em: datetime
    responsavel: str | None
    detalhe: str | None


@dataclass(frozen=True)
class PreparacaoObservada:
    fotografia_id: str
    versao_comparador: str
    geracao_base: int
    lote_id: str | None


class Manifesto:
    """Banco dedicado ao manifesto CATMAT. Use uma instância por vez como escritor."""

    def __init__(
        self,
        caminho: Path,
        *,
        permitir_criacao: bool = True,
    ) -> None:
        if not permitir_criacao and not caminho.is_file():
            raise ValueError(f"Manifesto CATMAT não encontrado: {caminho}")

        self._conexao = duckdb.connect(str(caminho.absolute()))

        try:
            self._conexao.execute("SET TimeZone = 'UTC'")
            self._inicializar(permitir_criacao=permitir_criacao)
        except BaseException:
            self._conexao.close()
            raise

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self._conexao.close()

    @contextmanager
    def _transacao(self) -> Iterator[None]:
        self._conexao.execute("BEGIN TRANSACTION")
        try:
            yield
            self._conexao.commit()
        except BaseException as erro:
            try:
                self._conexao.rollback()
            except duckdb.Error as falha:
                erro.add_note(f"Falha no rollback do manifesto CATMAT: {falha}")
            raise

    def _inicializar(
        self,
        *,
        permitir_criacao: bool = True,
    ) -> None:
        with self._transacao():
            objetos = self._conexao.execute("""
                SELECT table_name FROM information_schema.tables
                WHERE table_schema = 'main' AND table_catalog = current_database()
            """).fetchall()

            tabelas = {nome for (nome,) in objetos}

            if not tabelas:
                if not permitir_criacao:
                    raise ValueError("Manifesto CATMAT não inicializado")

                self._conexao.execute(_ESQUEMA)
                self._conexao.execute(_ESQUEMA_LOTES)
                self._conexao.execute(_ESQUEMA_PREPARACOES)
                self._conexao.execute(
                    "INSERT INTO manifesto_meta VALUES (true, ?)",
                    [VERSAO_ESQUEMA],
                )

            elif tabelas in (_TABELAS, _TABELAS - {"preparacoes"}):
                versao = self._conexao.execute("SELECT versao FROM manifesto_meta").fetchone()

                if versao == (1,) and "preparacoes" not in tabelas:
                    self._conexao.execute(_ESQUEMA_PREPARACOES)
                    self._migrar_lotes()

                elif versao == (2,) and tabelas == _TABELAS:
                    self._migrar_lotes()

                elif versao != (VERSAO_ESQUEMA,) or tabelas != _TABELAS:
                    raise ValueError(f"Versão de esquema do manifesto incompatível: {versao}")

            else:
                raise ValueError("Estrutura do banco DuckDB incompatível com o manifesto CATMAT")

    def _migrar_lotes(self) -> None:
        self._conexao.execute(_ESQUEMA_LOTES.replace("CREATE TABLE lotes", "CREATE TABLE lotes_v3", 1))
        self._conexao.execute("INSERT INTO lotes_v3 BY NAME SELECT * FROM lotes")
        self._conexao.execute("DROP TABLE lotes")
        self._conexao.execute("ALTER TABLE lotes_v3 RENAME TO lotes")
        self._conexao.execute("UPDATE manifesto_meta SET versao = ?", [VERSAO_ESQUEMA])

    @staticmethod
    def _texto(valor: str, campo: str) -> None:
        if not isinstance(valor, str) or not valor.strip():
            raise ValueError(f"{campo} deve ser um texto preenchido")

    def registrar_observacao(self, id_observacao: str, fonte: str, captura: ResultadoCaptura) -> str:
        """Registra uma ocorrência HTTP sem aceitar ou aplicar uma fotografia."""
        self._texto(id_observacao, "id_observacao")
        self._texto(fonte, "fonte")
        if captura.status not in ("recebido", "nao_modificado"):
            raise ValueError("Status HTTP incompatível com uma observação CATMAT")
        if captura.observado_em.utcoffset() is None:
            raise ValueError("observado_em deve indicar um fuso horário")
        if type(captura.bytes) is not int or captura.bytes <= 0:
            raise ValueError("O conteúdo deve ter tamanho positivo")
        dados = (
            fonte,
            captura.observado_em.astimezone(UTC),
            captura.status,
            captura.etag,
            captura.last_modified,
            captura.sha256,
            str(captura.caminho),
        )
        with self._transacao():
            existente = self._conexao.execute(
                """
                SELECT fonte, observado_em, status, etag, last_modified, conteudo_sha256, caminho
                FROM observacoes WHERE id = ?
            """,
                [id_observacao],
            ).fetchone()
            if existente is not None and existente != dados:
                raise ValueError(f"Observação conflitante: {id_observacao}")

            conteudo = self._conexao.execute(
                "SELECT bytes FROM conteudos WHERE sha256 = ?", [captura.sha256]
            ).fetchone()
            if conteudo is None:
                if captura.status == "nao_modificado":
                    raise ValueError("Uma observação 304 exige conteúdo já cadastrado")
                self._conexao.execute(
                    "INSERT INTO conteudos VALUES (?, ?, ?)", [captura.sha256, captura.bytes, str(captura.caminho)]
                )
            elif conteudo != (captura.bytes,):
                raise ValueError("Tamanho conflitante para o SHA-256 do conteúdo")
            if existente is None:
                self._conexao.execute(
                    "INSERT INTO observacoes VALUES (?, ?, ?, ?, ?, ?, ?, ?)", [id_observacao, *dados]
                )
        return id_observacao

    @staticmethod
    def _validar_contagens(contagens: dict[str, int]) -> None:
        if any(
            not isinstance(chave, str) or not chave.strip() or type(n) is not int or n < 0
            for chave, n in contagens.items()
        ):
            raise ValueError("As contagens devem ter nomes preenchidos e valores inteiros não negativos")

    def consultar_fotografia(self, fotografia_id: str) -> FotografiaAceita:
        linha = self._conexao.execute(
            """
            SELECT id, conteudo_sha256, versao_conversao, caminho, sha256, registros, alertas
            FROM fotografias WHERE id = ?
        """,
            [fotografia_id],
        ).fetchone()
        if linha is None:
            raise ValueError(f"Fotografia desconhecida: {fotografia_id}")
        return FotografiaAceita(*linha[:3], Path(linha[3]), linha[4], linha[5], json.loads(linha[6]))

    def registrar_fotografia(
        self,
        conteudo_sha256: str,
        versao_conversao: str,
        caminho: Path,
        sha256: str,
        registros: int,
        alertas: dict[str, int],
    ) -> FotografiaAceita:
        """Registra o resultado da validação e conversão informado pelo chamador."""
        self._texto(versao_conversao, "versao_conversao")
        self._validar_contagens(alertas)
        if type(registros) is not int or registros < 1:
            raise ValueError("A fotografia aceita deve ter registros")
        with self._transacao():
            existente = self._conexao.execute(
                """
                SELECT id FROM fotografias WHERE conteudo_sha256 = ? AND versao_conversao = ?
            """,
                [conteudo_sha256, versao_conversao],
            ).fetchone()
            fotografia_id = existente[0] if existente is not None else str(uuid4())
            aceita = FotografiaAceita(
                fotografia_id, conteudo_sha256, versao_conversao, caminho, sha256, registros, alertas
            )
            if existente is not None:
                if self.consultar_fotografia(fotografia_id) != aceita:
                    raise ValueError("Fotografia conflitante para o mesmo conteúdo e versão de conversão")
            else:
                if (
                    self._conexao.execute("SELECT 1 FROM conteudos WHERE sha256 = ?", [conteudo_sha256]).fetchone()
                    is None
                ):
                    raise ValueError("Conteúdo da fotografia ainda não cadastrado")
                self._conexao.execute(
                    "INSERT INTO fotografias VALUES (?, ?, ?, ?, ?, ?, ?)",
                    [
                        fotografia_id,
                        conteudo_sha256,
                        versao_conversao,
                        str(caminho),
                        sha256,
                        registros,
                        json.dumps(alertas, sort_keys=True),
                    ],
                )
        return aceita

    def referencia_aplicada(self, fonte: str, ambiente: str) -> ReferenciaAplicada:
        self._texto(fonte, "fonte")
        self._texto(ambiente, "ambiente")
        linha = self._conexao.execute(
            "SELECT geracao, fotografia_id FROM referencias WHERE fonte = ? AND ambiente = ?", [fonte, ambiente]
        ).fetchone()
        return ReferenciaAplicada(*linha) if linha is not None else ReferenciaAplicada()

    def consultar_lote(self, lote_id: str) -> Lote:
        linha = self._conexao.execute(
            """
            SELECT id, fonte, ambiente, geracao_base, fotografia_anterior, fotografia_candidata, versao_comparador,
                   estado, caminho_delta, sha256_delta, insercoes, atualizacoes, exclusoes, evidencia_sintetica,
                   catalogo_id, marcador_catalogo
            FROM lotes WHERE id = ?
        """,
            [lote_id],
        ).fetchone()
        if linha is None:
            raise ValueError(f"Lote desconhecido: {lote_id}")
        caminho = Path(linha[8]) if linha[8] is not None else None
        contagens = None if caminho is None else dict(zip(("INSERT", "UPDATE", "DELETE"), linha[10:13], strict=True))
        return Lote(*linha[:8], caminho, linha[9], contagens, *linha[13:])

    def _gravar_evento(
        self, lote_id: str, acao: str, *, responsavel: str | None = None, detalhe: str | None = None
    ) -> None:
        self._conexao.execute(
            "INSERT INTO eventos_lote (lote_id, acao, responsavel, detalhe) VALUES (?, ?, ?, ?)",
            [lote_id, acao, responsavel, detalhe],
        )

    def _exigir_base(self, fonte: str, ambiente: str, base: ReferenciaAplicada) -> None:
        if self.referencia_aplicada(fonte, ambiente) != base:
            raise ValueError("A geração ou fotografia-base diverge da referência aplicada")

    def preparar_lote(
        self,
        fonte: str,
        ambiente: str,
        base: ReferenciaAplicada,
        fotografia_candidata: str,
        versao_comparador: str,
    ) -> Lote:
        """Registra uma intenção associada à geração efetivamente comparada pelo chamador."""
        with self._transacao():
            return self._preparar_lote(fonte, ambiente, base, fotografia_candidata, versao_comparador)

    def _preparar_lote(
        self,
        fonte: str,
        ambiente: str,
        base: ReferenciaAplicada,
        fotografia_candidata: str,
        versao_comparador: str,
    ) -> Lote:
        self._texto(fonte, "fonte")
        self._texto(ambiente, "ambiente")
        self._texto(versao_comparador, "versao_comparador")
        if type(base.geracao) is not int or base.geracao < 0 or (base.geracao == 0) != (base.fotografia_id is None):
            raise ValueError("Geração-base incompatível com a fotografia anterior informada")
        chave = [fonte, ambiente, base.geracao, fotografia_candidata, versao_comparador]
        existente = self._conexao.execute(
            """
            SELECT id FROM lotes WHERE fonte = ? AND ambiente = ? AND geracao_base = ?
            AND fotografia_candidata = ? AND versao_comparador = ?
        """,
            chave,
        ).fetchone()
        if existente is not None:
            lote = self.consultar_lote(existente[0])
            if lote.fotografia_anterior != base.fotografia_id:
                raise ValueError("Fotografia-base conflitante com a intenção já registrada")
            return lote

        self._exigir_base(fonte, ambiente, base)
        candidata = self.consultar_fotografia(fotografia_candidata)
        if (
            self._conexao.execute(
                "SELECT 1 FROM observacoes WHERE fonte = ? AND conteudo_sha256 = ? LIMIT 1",
                [fonte, candidata.conteudo_sha256],
            ).fetchone()
            is None
        ):
            raise ValueError("A fotografia candidata não tem observação registrada para a fonte")
        lote_id = str(uuid4())
        self._conexao.execute(
            """
            INSERT INTO lotes (
                id, fonte, ambiente, geracao_base, fotografia_candidata,
                versao_comparador, fotografia_anterior, estado
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 'preparado')
        """,
            [lote_id, *chave, base.fotografia_id],
        )
        self._gravar_evento(lote_id, "preparado")
        return self.consultar_lote(lote_id)

    def registrar_delta(self, lote_id: str, caminho: Path, sha256: str, contagens: dict[str, int]) -> Lote:
        """Vincula o artefato de delta, inclusive vazio, sem liberar sua aplicação."""
        if set(contagens) != {"INSERT", "UPDATE", "DELETE"}:
            raise ValueError("O delta deve informar INSERT, UPDATE e DELETE")
        self._validar_contagens(contagens)
        insercoes, atualizacoes, exclusoes = (contagens[chave] for chave in ("INSERT", "UPDATE", "DELETE"))
        with self._transacao():
            lote = self.consultar_lote(lote_id)
            if lote.caminho_delta is not None:
                if (lote.caminho_delta, lote.sha256_delta, lote.contagens) != (caminho, sha256, contagens):
                    raise ValueError("Delta conflitante com o artefato já registrado")
                return lote
            if lote.estado not in ("preparado", "bloqueado"):
                raise ValueError(f"Não é possível registrar delta no estado {lote.estado}")
            base = ReferenciaAplicada(lote.geracao_base, lote.fotografia_anterior)
            self._exigir_base(lote.fonte, lote.ambiente, base)
            anterior = (
                0
                if lote.fotografia_anterior is None
                else self.consultar_fotografia(lote.fotografia_anterior).registros
            )
            atual = self.consultar_fotografia(lote.fotografia_candidata).registros
            if anterior + insercoes - exclusoes != atual or exclusoes + atualizacoes > anterior:
                raise ValueError("As contagens do delta não correspondem às fotografias comparadas")
            self._conexao.execute(
                """
                UPDATE lotes SET caminho_delta = ?, sha256_delta = ?, insercoes = ?, atualizacoes = ?, exclusoes = ?
                WHERE id = ?
            """,
                [str(caminho), sha256, insercoes, atualizacoes, exclusoes, lote_id],
            )
            self._gravar_evento(lote_id, "delta_registrado")
            return self.consultar_lote(lote_id)

    def _exigir_lote_atual(self, lote: Lote) -> None:
        self._exigir_base(lote.fonte, lote.ambiente, ReferenciaAplicada(lote.geracao_base, lote.fotografia_anterior))

    def _mudar_estado(
        self, lote_id: str, estado: str, *, responsavel: str | None = None, detalhe: str | None = None
    ) -> Lote:
        self._conexao.execute("UPDATE lotes SET estado = ? WHERE id = ?", [estado, lote_id])
        self._gravar_evento(lote_id, estado, responsavel=responsavel, detalhe=detalhe)
        return self.consultar_lote(lote_id)

    def bloquear_completude(self, lote_id: str, *, responsavel: str, justificativa: str) -> Lote:
        """Bloqueia o lote e registra a decisão de completude."""
        self._texto(responsavel, "responsavel")
        self._texto(justificativa, "justificativa")
        with self._transacao():
            lote = self.consultar_lote(lote_id)
            if lote.estado not in ("preparado", "pronto"):
                raise ValueError(f"Não é possível bloquear completude no estado {lote.estado}")
            self._exigir_lote_atual(lote)
            return self._mudar_estado(lote.id, "bloqueado", responsavel=responsavel, detalhe=justificativa)

    def liberar_completude(self, lote_id: str, *, responsavel: str, justificativa: str) -> Lote:
        """Autoriza aplicar um delta existente mediante decisão explícita e auditável."""
        self._texto(responsavel, "responsavel")
        self._texto(justificativa, "justificativa")
        with self._transacao():
            lote = self.consultar_lote(lote_id)
            if lote.estado not in ("preparado", "bloqueado") or lote.caminho_delta is None:
                raise ValueError(f"Não é possível liberar o lote no estado {lote.estado} ou sem delta registrado")
            self._exigir_lote_atual(lote)
            return self._mudar_estado(lote.id, "pronto", responsavel=responsavel, detalhe=justificativa)

    def iniciar_aplicacao(self, lote_id: str, *, catalogo_id: str | None = None) -> Lote:
        """Marca o início local ou devolve o mesmo lote já marcado."""
        with self._transacao():
            lote = self.consultar_lote(lote_id)
            if lote.estado not in ("pronto", "em_aplicacao"):
                raise ValueError(f"Não é possível iniciar aplicação no estado {lote.estado}")
            self._exigir_lote_atual(lote)
            if lote.estado == "em_aplicacao":
                if lote.catalogo_id != catalogo_id:
                    raise ValueError("A aplicação iniciada está vinculada a outro catálogo ou modo")
                return lote
            if (
                self._conexao.execute(
                    """
                SELECT 1 FROM lotes WHERE fonte = ? AND ambiente = ? AND estado = 'em_aplicacao' LIMIT 1
            """,
                    [lote.fonte, lote.ambiente],
                ).fetchone()
                is not None
            ):
                raise ValueError("Há outro lote em aplicação para esta fonte e ambiente")
            if catalogo_id is not None:
                self._texto(catalogo_id, "catalogo_id")
                self._conexao.execute("UPDATE lotes SET catalogo_id = ? WHERE id = ?", [catalogo_id, lote_id])
            return self._mudar_estado(lote.id, "em_aplicacao")

    def confirmar_aplicacao(self, lote_id: str, *, evidencia_sintetica: str) -> ReferenciaAplicada:
        """Confirma a evidência de um aplicador sintético."""
        self._texto(evidencia_sintetica, "evidencia_sintetica")
        return self._confirmar(lote_id, evidencia_sintetica, None, None)

    def confirmar_aplicacao_catalogo(self, lote_id: str, *, catalogo_id: str, marcador: str) -> ReferenciaAplicada:
        """Registra um marcador durável já consultado e validado pelo aplicador local."""
        self._texto(catalogo_id, "catalogo_id")
        self._texto(marcador, "marcador")
        return self._confirmar(lote_id, None, catalogo_id, marcador)

    def _confirmar(
        self, lote_id: str, sintetica: str | None, catalogo_id: str | None, marcador: str | None
    ) -> ReferenciaAplicada:
        with self._transacao():
            lote = self.consultar_lote(lote_id)
            confirmada = ReferenciaAplicada(lote.geracao_base + 1, lote.fotografia_candidata)
            if lote.estado == "aplicado":
                if (lote.evidencia_sintetica, lote.catalogo_id, lote.marcador_catalogo) != (
                    sintetica,
                    catalogo_id,
                    marcador,
                ):
                    raise ValueError("Evidência conflitante com a confirmação anterior")
                return confirmada
            if lote.estado != "em_aplicacao":
                raise ValueError(f"Não é possível confirmar o lote no estado {lote.estado}")
            if lote.catalogo_id != catalogo_id:
                raise ValueError("A evidência não corresponde ao catálogo ou modo de aplicação iniciado")
            self._exigir_lote_atual(lote)
            if (
                sintetica is not None
                and self._conexao.execute(
                    "SELECT 1 FROM lotes WHERE fonte = ? AND ambiente = ? AND evidencia_sintetica = ?",
                    [lote.fonte, lote.ambiente, sintetica],
                ).fetchone()
                is not None
            ):
                raise ValueError("Evidência sintética já usada em outro lote deste ambiente")
            self._conexao.execute(
                """
                UPDATE lotes SET estado = 'aplicado', evidencia_sintetica = ?, marcador_catalogo = ? WHERE id = ?
            """,
                [sintetica, marcador, lote_id],
            )
            self._gravar_referencia(lote, confirmada)
            self._gravar_evento(lote.id, "aplicado", detalhe=sintetica or marcador)
            obsoletos = self._conexao.execute(
                """
                UPDATE lotes SET estado = 'obsoleto' WHERE fonte = ? AND ambiente = ? AND geracao_base < ?
                AND estado IN ('preparado', 'bloqueado', 'pronto') RETURNING id
            """,
                [lote.fonte, lote.ambiente, confirmada.geracao],
            ).fetchall()
            for (obsoleto,) in obsoletos:
                self._gravar_evento(obsoleto, "obsoleto", detalhe=f"Referência avançada pelo lote {lote.id}")
            return confirmada

    def _gravar_referencia(self, lote: Lote, referencia: ReferenciaAplicada) -> None:
        chave = [lote.fonte, lote.ambiente]
        if lote.geracao_base == 0:
            self._conexao.execute(
                "INSERT INTO referencias VALUES (?, ?, ?, ?)",
                [
                    *chave,
                    referencia.geracao,
                    referencia.fotografia_id,
                ],
            )
        else:
            gravada = self._conexao.execute(
                """
                UPDATE referencias SET geracao = ?, fotografia_id = ?
                WHERE fonte = ? AND ambiente = ? AND geracao = ? AND fotografia_id = ?
                RETURNING geracao
            """,
                [
                    referencia.geracao,
                    referencia.fotografia_id,
                    *chave,
                    lote.geracao_base,
                    lote.fotografia_anterior,
                ],
            ).fetchone()
            if gravada is None:
                raise ValueError("A referência aplicada mudou antes da confirmação")

    def registrar_falha(self, lote_id: str, detalhe: str) -> None:
        """Registra uma tentativa recuperável sem mudar o estado do lote."""
        self._texto(detalhe, "detalhe")
        with self._transacao():
            lote = self.consultar_lote(lote_id)
            if lote.estado in ("aplicado", "obsoleto"):
                raise ValueError(f"Não é possível registrar falha no estado {lote.estado}")
            self._gravar_evento(lote.id, "falha", detalhe=detalhe)

    def consultar_eventos(self, lote_id: str) -> list[EventoLote]:
        self.consultar_lote(lote_id)
        linhas = self._conexao.execute(
            """
            SELECT acao, registrado_em, responsavel, detalhe FROM eventos_lote WHERE lote_id = ? ORDER BY ordem
        """,
            [lote_id],
        ).fetchall()
        return [EventoLote(*linha) for linha in linhas]

    def listar_pendentes(self, fonte: str, ambiente: str) -> list[str]:
        """Lista IDs de lotes retomáveis no escopo informado."""
        self._texto(fonte, "fonte")
        self._texto(ambiente, "ambiente")
        linhas = self._conexao.execute(
            """
            SELECT id FROM lotes
            WHERE fonte = ? AND ambiente = ? AND estado IN ('preparado', 'bloqueado', 'pronto', 'em_aplicacao')
            ORDER BY geracao_base, id
        """,
            [fonte, ambiente],
        ).fetchall()
        return [lote_id for (lote_id,) in linhas]

    def consultar_observacao(self, id_observacao: str) -> tuple[str, ResultadoCaptura]:
        """Retorna fonte e metadados HTTP da ocorrência persistida."""
        resultado = self.encontrar_observacao(id_observacao)
        if resultado is None:
            raise ValueError(f"Observação desconhecida: {id_observacao}")
        return resultado

    def encontrar_observacao(self, id_observacao: str) -> tuple[str, ResultadoCaptura] | None:
        linha = self._conexao.execute(
            """
            SELECT o.fonte, o.status, o.caminho, o.conteudo_sha256, c.bytes, o.etag, o.last_modified, o.observado_em
            FROM observacoes AS o JOIN conteudos AS c ON c.sha256 = o.conteudo_sha256 WHERE o.id = ?
        """,
            [id_observacao],
        ).fetchone()
        return None if linha is None else self._observacao(linha)

    @staticmethod
    def _observacao(linha: tuple) -> tuple[str, ResultadoCaptura]:
        fonte, estado, caminho, digest, tamanho, etag, last_modified, observado = linha
        return fonte, ResultadoCaptura(estado, Path(caminho), digest, tamanho, etag, last_modified, observado)

    def observacoes_http(self, fonte: str) -> list[ResultadoCaptura]:
        linhas = self._conexao.execute(
            """
            SELECT o.fonte, o.status, o.caminho, o.conteudo_sha256, c.bytes, o.etag, o.last_modified, o.observado_em
            FROM observacoes AS o JOIN conteudos AS c ON c.sha256 = o.conteudo_sha256
            WHERE o.fonte = ? AND o.etag IS NOT NULL ORDER BY o.observado_em DESC, o.id DESC
        """,
            [fonte],
        ).fetchall()
        return [self._observacao(linha)[1] for linha in linhas]

    def encontrar_fotografia(self, conteudo_sha256: str, versao_conversao: str) -> FotografiaAceita | None:
        """Localiza a fotografia aceita sem assumir que seu arquivo ainda está íntegro."""
        linha = self._conexao.execute(
            "SELECT id FROM fotografias WHERE conteudo_sha256 = ? AND versao_conversao = ?",
            [conteudo_sha256, versao_conversao],
        ).fetchone()
        return self.consultar_fotografia(linha[0]) if linha is not None else None

    def buscar_preparacao(self, observacao_id: str, ambiente: str) -> PreparacaoObservada | None:
        linha = self._conexao.execute(
            """
            SELECT fotografia_id, versao_comparador, geracao_base, lote_id
            FROM preparacoes WHERE observacao_id = ? AND ambiente = ?
        """,
            [observacao_id, ambiente],
        ).fetchone()
        return None if linha is None else PreparacaoObservada(*linha)

    def preparar_observacao(
        self, observacao_id: str, ambiente: str, fotografia_id: str, versao_comparador: str
    ) -> PreparacaoObservada:
        """Vincula a ocorrência a um lote ou à decisão de manter a referência aplicada."""
        self._texto(ambiente, "ambiente")
        self._texto(versao_comparador, "versao_comparador")
        with self._transacao():
            fonte, captura = self.consultar_observacao(observacao_id)
            foto = self.consultar_fotografia(fotografia_id)
            if captura.sha256 != foto.conteudo_sha256:
                raise ValueError("A fotografia diverge do conteúdo da observação")
            existente = self.buscar_preparacao(observacao_id, ambiente)
            if existente is not None:
                if (existente.fotografia_id, existente.versao_comparador) != (fotografia_id, versao_comparador):
                    raise ValueError("Preparação conflitante para a mesma observação e ambiente")
                return existente
            base = self.referencia_aplicada(fonte, ambiente)
            lote_id = None
            if base.fotografia_id != fotografia_id:
                lote_id = self._preparar_lote(fonte, ambiente, base, fotografia_id, versao_comparador).id
            self._conexao.execute(
                "INSERT INTO preparacoes VALUES (?, ?, ?, ?, ?, ?)",
                [
                    observacao_id,
                    ambiente,
                    fotografia_id,
                    versao_comparador,
                    base.geracao,
                    lote_id,
                ],
            )
            return PreparacaoObservada(fotografia_id, versao_comparador, base.geracao, lote_id)

    def observacao_do_lote(self, lote_id: str) -> tuple[str, datetime]:
        """Identifica a primeira observação registrada que motivou a preparação."""
        linha = self._conexao.execute(
            """
            SELECT o.id, o.observado_em FROM preparacoes AS p
            JOIN observacoes AS o ON o.id = p.observacao_id
            WHERE p.lote_id = ? ORDER BY o.observado_em, o.id LIMIT 1
        """,
            [lote_id],
        ).fetchone()
        if linha is None:
            raise ValueError("Lote sem observação de origem registrada")
        return linha
