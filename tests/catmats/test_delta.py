import hashlib
from pathlib import Path

import duckdb
import pytest

from ingestion.catmats import delta

ESQUEMA = (
    ("codigoGrupo", "INTEGER"),
    ("nomeGrupo", "VARCHAR"),
    ("codigoClasse", "INTEGER"),
    ("nomeClasse", "VARCHAR"),
    ("codigoPdm", "INTEGER"),
    ("nomePdm", "VARCHAR"),
    ("codigoItem", "INTEGER"),
    ("descricaoItem", "VARCHAR"),
    ("codigoNcm", "VARCHAR"),
    ("aplicaMargemPreferencia", "BOOLEAN"),
    ("dataHoraAtualizacao", "TIMESTAMP"),
    ("statusItem", "BOOLEAN"),
)
CONTAGENS_VAZIAS = {"INSERT": 0, "UPDATE": 0, "DELETE": 0}


@pytest.fixture
def conexao():
    with duckdb.connect(":memory:") as conexao:
        yield conexao


def _linha(item, **atributos):
    base = (1, "Grupo", 10, "Classe", 101, "PDM", item, "Texto", "001234", True, "2026-12-01 12:00:00.123456", True)
    return dict(zip((nome for nome, _ in ESQUEMA), base, strict=True)) | atributos


@pytest.fixture
def fotografia(conexao, tmp_path):
    def criar(nome, linhas, *, esquema=ESQUEMA):
        definicoes = ", ".join(f"{coluna} {tipo}" for coluna, tipo in esquema)
        conexao.execute(f"CREATE OR REPLACE TEMP TABLE fonte ({definicoes})")
        if linhas:
            marcadores = ", ".join("?" for _ in esquema)
            conexao.executemany(
                f"INSERT INTO fonte VALUES ({marcadores})",
                [[linha.get(coluna) for coluna, _ in esquema] for linha in linhas],
            )
        caminho = tmp_path / nome
        conexao.table("fonte").write_parquet(str(caminho))
        return caminho

    return criar


def test_entrada_aceita_schema_tipado(conexao, fotografia):
    dados = delta._ler_snapshot(conexao, fotografia("fonte.parquet", [_linha(19)]))
    assert tuple(zip(dados.columns, map(str, dados.types), strict=True)) == ESQUEMA
    assert dados.project("codigoItem, codigoNcm").fetchall() == [(19, "001234")]


@pytest.mark.parametrize(
    "esquema",
    [
        ESQUEMA[:-1],
        ESQUEMA + (("_registro", "BIGINT"),),
        ESQUEMA[::-1],
        (("grupo", "INTEGER"), *ESQUEMA[1:]),
        (*ESQUEMA[:8], ("codigoNcm", "INTEGER"), *ESQUEMA[9:]),
    ],
)
def test_entrada_rejeita_schema_incompativel(conexao, fotografia, esquema):
    caminho = fotografia("incompatível.parquet", [], esquema=esquema)
    with pytest.raises(ValueError, match="schema"):
        delta._ler_snapshot(conexao, caminho)


@pytest.mark.parametrize(
    ("itens", "mensagem"),
    [([19, 19], "duplicad"), ([None], "nul"), ([0], "positiv"), ([-1], "positiv"), ([], "vazi")],
)
def test_entrada_rejeita_chaves_invalidas_ou_fotografia_vazia(conexao, fotografia, itens, mensagem):
    caminho = fotografia("inválida.parquet", [_linha(item) for item in itens])
    with pytest.raises(ValueError, match=mensagem):
        delta._ler_snapshot(conexao, caminho)


def test_entrada_rejeita_baseline_ausente(conexao, tmp_path):
    with pytest.raises(FileNotFoundError):
        delta._ler_snapshot(conexao, tmp_path / "ausente.parquet")


def test_entrada_rejeita_parquet_corrompido(conexao, tmp_path):
    caminho = tmp_path / "corrompido.parquet"
    caminho.write_bytes(b"PAR1")
    with pytest.raises(duckdb.Error):
        delta._ler_snapshot(conexao, caminho)


@pytest.mark.parametrize(
    ("anteriores", "atuais", "esperados"),
    [
        (None, [_linha(1), _linha(2)], {1: "INSERT", 2: "INSERT"}),
        ([_linha(1)], [_linha(1)], {}),
        ([_linha(1)], [_linha(1), _linha(2)], {2: "INSERT"}),
        ([_linha(1)], [_linha(1, descricaoItem=" Ação ")], {1: "UPDATE"}),
        ([_linha(1), _linha(2)], [_linha(1)], {2: "DELETE"}),
        ([_linha(1), _linha(2)], [_linha(1, nomeGrupo="Outro"), _linha(3)], {1: "UPDATE", 2: "DELETE", 3: "INSERT"}),
        ([_linha(1), _linha(2)], [_linha(2), _linha(1)], {}),
        ([_linha(2)], [_linha(1), _linha(2)], {1: "INSERT"}),
    ],
)
def test_comparacao_classifica_operacoes_e_preserva_linha(conexao, fotografia, anteriores, atuais, esperados):
    anterior = None if anteriores is None else delta._ler_snapshot(conexao, fotografia("anterior.parquet", anteriores))
    atual = delta._ler_snapshot(conexao, fotografia("atual.parquet", atuais))
    dados = delta._comparar(conexao, anterior, atual)

    assert dict(dados.project("codigoItem, operacao").fetchall()) == esperados
    for item, operacao in esperados.items():
        fonte = anterior if operacao == "DELETE" else atual
        assert dados.filter(f"codigoItem = {item}").fetchone() == (
            *fonte.filter(f"codigoItem = {item}").fetchone(),
            operacao,
        )


@pytest.mark.parametrize(
    ("campo", "antes", "depois", "operacao"),
    [
        ("codigoGrupo", 1, 2, "UPDATE"),
        ("nomeGrupo", "Grupo", " Grupo", "UPDATE"),
        ("codigoClasse", 10, 11, "UPDATE"),
        ("nomeClasse", "Classe", "Outra", "UPDATE"),
        ("codigoPdm", 101, 102, "UPDATE"),
        ("nomePdm", "PDM", "Outro", "UPDATE"),
        ("descricaoItem", "Ação", "Ação\n", "UPDATE"),
        ("codigoNcm", "0012", "0001", "UPDATE"),
        ("codigoNcm", None, "0012", "UPDATE"),
        ("codigoNcm", "0012", None, "UPDATE"),
        ("codigoNcm", None, None, None),
        ("aplicaMargemPreferencia", True, False, "UPDATE"),
        ("aplicaMargemPreferencia", None, False, "UPDATE"),
        ("aplicaMargemPreferencia", False, None, "UPDATE"),
        ("aplicaMargemPreferencia", None, None, None),
        ("dataHoraAtualizacao", "2026-12-01 12:00:00.123456", "2026-12-01 12:00:00.123457", "UPDATE"),
        ("statusItem", True, False, "UPDATE"),
        ("statusItem", False, True, "UPDATE"),
    ],
)
def test_comparacao_inclui_todos_atributos_e_compara_nulos(conexao, fotografia, campo, antes, depois, operacao):
    anterior = delta._ler_snapshot(conexao, fotografia("anterior.parquet", [_linha(1, **{campo: antes})]))
    atual = delta._ler_snapshot(conexao, fotografia("atual.parquet", [_linha(1, **{campo: depois})]))
    dados = delta._comparar(conexao, anterior, atual)

    assert dados.project("operacao").fetchall() == ([(operacao,)] if operacao else [])


@pytest.mark.parametrize("vazio", [False, True])
def test_saida_schema_zstd_contagens_e_preservacao(conexao, fotografia, tmp_path, vazio):
    anterior = fotografia("anterior.parquet", [_linha(1), _linha(2)])
    atuais = [_linha(2), _linha(1)] if vazio else [_linha(2, descricaoItem="Nova"), _linha(3)]
    atual = fotografia("atual [local]'.parquet", atuais)
    caminho = tmp_path / "delta.parquet"
    hashes = {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in (anterior, atual)}

    contagens = delta.gerar_delta(anterior, atual, caminho)

    dados = conexao.read_parquet(str(caminho))
    assert tuple(zip(dados.columns, map(str, dados.types), strict=True)) == (*ESQUEMA, ("operacao", "VARCHAR"))
    assert contagens == (CONTAGENS_VAZIAS if vazio else dict.fromkeys(CONTAGENS_VAZIAS, 1))
    assert dados.aggregate("count(*)").fetchone() == (0 if vazio else 3,)
    if not vazio:
        assert conexao.execute("SELECT DISTINCT compression FROM parquet_metadata(?)", [str(caminho)]).fetchall() == [
            ("ZSTD",)
        ]
    assert {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in hashes} == hashes
    assert set(tmp_path.iterdir()) == {anterior, atual, caminho}


@pytest.mark.parametrize("lado", ["anterior", "atual"])
@pytest.mark.parametrize("defeito", ["chave", "vazio", "ausente", "corrompido"])
def test_saida_rejeita_entrada_invalida_sem_publicar(fotografia, tmp_path, lado, defeito):
    valido = fotografia("valido.parquet", [_linha(1)])
    invalido = tmp_path / "invalido.parquet"
    erro, diagnostico = ValueError, "vazi"
    if defeito == "chave":
        fotografia(invalido.name, [_linha(None)])
        diagnostico = "nul"
    elif defeito == "vazio":
        fotografia(invalido.name, [])
    elif defeito == "ausente":
        erro, diagnostico = FileNotFoundError, "não encontrada"
    else:
        invalido.write_bytes(b"PAR1")
        erro, diagnostico = duckdb.Error, "Parquet"
    anterior, atual = (invalido, valido) if lado == "anterior" else (valido, invalido)
    antes = set(tmp_path.iterdir())

    with pytest.raises(erro, match=diagnostico):
        delta.gerar_delta(anterior, atual, tmp_path / "delta.parquet")

    assert set(tmp_path.iterdir()) == antes


def test_saida_primeira_execucao_preserva_fotografia_e_recusa_destino_existente(fotografia, tmp_path):
    atual = fotografia("atual.parquet", [_linha(1)])
    original = atual.read_bytes()

    with pytest.raises(FileExistsError):
        delta.gerar_delta(None, atual, atual)

    assert atual.read_bytes() == original
    assert set(tmp_path.iterdir()) == {atual}
    assert delta.gerar_delta(None, atual, tmp_path / "delta.parquet") == (CONTAGENS_VAZIAS | {"INSERT": 1})


@pytest.mark.parametrize("etapa", ["escrita", "validacao", "concorrencia"])
def test_saida_falhas_nao_publicam_parquet_parcial(fotografia, tmp_path, monkeypatch, etapa):
    atual = fotografia("atual.parquet", [_linha(1)])
    destino = tmp_path / "delta.parquet"
    antes = atual.read_bytes()
    escrever = duckdb.DuckDBPyRelation.write_parquet

    def escrita(dados, caminho, **kwargs):
        assert Path(caminho).parent.parent == tmp_path
        assert not destino.exists()
        if etapa == "escrita":
            Path(caminho).write_bytes(b"PAR1")
            raise OSError("interrompido")
        if etapa == "validacao":
            dados = dados.project("* EXCLUDE (operacao)")
        escrever(dados, caminho, **kwargs)
        if etapa == "concorrencia":
            destino.write_bytes(b"lote concorrente")

    monkeypatch.setattr(duckdb.DuckDBPyRelation, "write_parquet", escrita)
    erro, mensagem = {
        "escrita": (OSError, "interrompido"),
        "validacao": (ValueError, "esquema"),
        "concorrencia": (FileExistsError, "exists"),
    }[etapa]
    with pytest.raises(erro, match=mensagem):
        delta.gerar_delta(None, atual, destino)

    assert atual.read_bytes() == antes
    if etapa == "concorrencia":
        assert destino.read_bytes() == b"lote concorrente"
        assert set(tmp_path.iterdir()) == {atual, destino}
    else:
        assert set(tmp_path.iterdir()) == {atual}


@pytest.mark.parametrize("primeira_carga", [False, True])
def test_reconstrucao_independente_recupera_fotografia(conexao, fotografia, tmp_path, primeira_carga):
    anteriores = [_linha(1), _linha(2), _linha(3, codigoNcm=None), _linha(5)]
    atuais = [_linha(3, codigoNcm=None), _linha(4, codigoNcm="0012"), _linha(1, statusItem=False)]
    anterior = None if primeira_carga else fotografia("anterior.parquet", anteriores)
    atual = fotografia("atual.parquet", atuais)
    destino = tmp_path / "delta.parquet"

    contagens = delta.gerar_delta(anterior, atual, destino)

    estado = {}
    indice = [nome for nome, _ in ESQUEMA].index("codigoItem")
    if anterior is not None:
        estado = {linha[indice]: linha for linha in conexao.read_parquet(str(anterior)).fetchall()}
    eventos = conexao.read_parquet(str(destino))
    assert tuple(zip(eventos.columns[:-1], map(str, eventos.types[:-1]), strict=True)) == ESQUEMA
    aplicados = CONTAGENS_VAZIAS.copy()
    chaves_processadas = set()
    for *campos, operacao in eventos.fetchall():
        item = campos[indice]
        assert item not in chaves_processadas
        chaves_processadas.add(item)
        aplicados[operacao] += 1
        if operacao == "DELETE":
            assert estado.pop(item) == tuple(campos)
        elif operacao == "INSERT":
            assert item not in estado
            estado[item] = tuple(campos)
        else:
            assert estado[item] != tuple(campos)
            estado[item] = tuple(campos)

    esperado = conexao.read_parquet(str(atual)).fetchall()
    assert len(estado) == len(esperado)
    assert sorted(estado.values()) == sorted(esperado)
    assert aplicados == contagens
    assert contagens == (
        CONTAGENS_VAZIAS | {"INSERT": 3} if primeira_carga else {"INSERT": 1, "UPDATE": 1, "DELETE": 2}
    )


def test_reconstrucao_reaparecimento_gera_insert_apos_delete(conexao, fotografia, tmp_path):
    primeira = fotografia("primeira.parquet", [_linha(1), _linha(2)])
    segunda = fotografia("segunda.parquet", [_linha(2)])
    terceira = fotografia("terceira.parquet", [_linha(1, descricaoItem="Reapareceu"), _linha(2)])
    remocao = tmp_path / "remocao.parquet"
    reaparecimento = tmp_path / "reaparecimento.parquet"

    assert delta.gerar_delta(primeira, segunda, remocao) == CONTAGENS_VAZIAS | {"DELETE": 1}
    assert delta.gerar_delta(segunda, terceira, reaparecimento) == CONTAGENS_VAZIAS | {"INSERT": 1}
    dados = conexao.read_parquet(str(reaparecimento))
    assert dados.project("codigoItem, descricaoItem, operacao").fetchall() == [(1, "Reapareceu", "INSERT")]
