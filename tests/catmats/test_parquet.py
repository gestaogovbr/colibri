import csv
from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from ingestion.catmats import parquet
from ingestion.catmats.validacao import validar_dados

COLUNAS = (
    "codigoGrupo",
    "nomeGrupo",
    "codigoClasse",
    "nomeClasse",
    "codigoPdm",
    "nomePdm",
    "codigoItem",
    "descricaoItem",
    "codigoNcm",
    "aplicaMargemPreferencia",
    "dataHoraAtualizacao",
    "statusItem",
)
TIPOS = (
    "INTEGER",
    "VARCHAR",
    "INTEGER",
    "VARCHAR",
    "INTEGER",
    "VARCHAR",
    "INTEGER",
    "VARCHAR",
    "VARCHAR",
    "BOOLEAN",
    "TIMESTAMP",
    "BOOLEAN",
)
BRUTOS = (
    (
        "001",
        " Grupo Único ",
        "0010",
        "Classe",
        "003",
        "PdM",
        "00019",
        ' Peça; "azul"\nsegunda linha ',
        "0045",
        "",
        "2024-02-29 09:23:45.123456000",
        "True",
    ),
    (
        "001",
        " Grupo Único ",
        "0010",
        "Classe",
        "003",
        "PdM",
        "00020",
        "Com café\t",
        "",
        "False",
        "2026-12-03 18:05:42.1",
        "False",
    ),
    (
        "001",
        " Grupo Único ",
        "0010",
        "Classe",
        "003",
        "PdM",
        "00021",
        " Faixa ",
        "00",
        "True",
        "2026-12-03 18:05:42",
        "True",
    ),
)
TIPADOS = [
    (
        1,
        " Grupo Único ",
        10,
        "Classe",
        3,
        "PdM",
        19,
        ' Peça; "azul"\nsegunda linha ',
        "0045",
        None,
        datetime(2024, 2, 29, 9, 23, 45, 123456),
        True,
    ),
    (
        1,
        " Grupo Único ",
        10,
        "Classe",
        3,
        "PdM",
        20,
        "Com café\t",
        None,
        False,
        datetime(2026, 12, 3, 18, 5, 42, 100000),
        False,
    ),
    (
        1,
        " Grupo Único ",
        10,
        "Classe",
        3,
        "PdM",
        21,
        " Faixa ",
        "00",
        True,
        datetime(2026, 12, 3, 18, 5, 42),
        True,
    ),
]


@pytest.fixture
def origem(tmp_path: Path) -> Path:
    origem = tmp_path / "catmat.csv"
    with origem.open("w", encoding="utf-8-sig", newline="") as arquivo:
        escritor = csv.writer(arquivo, delimiter=";")
        escritor.writerow(COLUNAS)
        escritor.writerows(BRUTOS)
    return origem


def test_projecao_preserva_schema_ordenado_e_converte_valores(origem: Path) -> None:
    with duckdb.connect(":memory:") as conexao:
        brutos, _ = validar_dados(conexao, origem)

        dados = parquet._projetar_dados(brutos)

        assert tuple(dados.columns) == COLUNAS
        assert tuple(map(str, dados.types)) == TIPOS
        assert dados.order("codigoItem").fetchall() == TIPADOS
        assert brutos.order("_registro").fetchall() == [
            (ordinal, *linha) for ordinal, linha in enumerate(BRUTOS, start=1)
        ]
        assert all(str(tipo) == "VARCHAR" for tipo in brutos.types[1:])


def test_projecao_respeita_relacao_filtrada(origem: Path) -> None:
    with duckdb.connect(":memory:") as conexao:
        brutos, _ = validar_dados(conexao, origem)

        dados = parquet._projetar_dados(brutos.filter("_registro = 2"))

        assert dados.fetchall() == TIPADOS[1:2]


def test_conversao_reabre_parquet_zstd_com_tipos_contagem_e_valores(origem: Path, tmp_path: Path) -> None:
    pasta = tmp_path / "destino [CATMAT]'"
    pasta.mkdir()
    destino = pasta / "snapshot.parquet"
    original = origem.read_bytes()

    total, alertas = parquet.converter_para_parquet(origem, destino)

    assert total == 3
    assert set(alertas.values()) == {0}
    with duckdb.connect(":memory:") as conexao:
        dados = conexao.read_parquet(str(destino))
        assert tuple(dados.columns) == COLUNAS
        assert tuple(map(str, dados.types)) == TIPOS
        assert dados.order("codigoItem").fetchall() == TIPADOS
        codecs = conexao.execute("SELECT DISTINCT compression FROM parquet_metadata(?)", [str(destino)])
        assert codecs.fetchall() == [("ZSTD",)]
    assert set(pasta.iterdir()) == {destino}
    assert origem.read_bytes() == original


@pytest.mark.parametrize(
    ("conteudo", "diagnostico"),
    [
        (b"header;invalido\n1;2\n", "cabeçalho incompatível"),
        (None, "booleano inválido em statusItem"),
    ],
)
def test_conversao_rejeita_csv_invalido_antes_de_escrever(
    origem: Path, tmp_path: Path, monkeypatch, conteudo: bytes | None, diagnostico: str
) -> None:
    origem.write_bytes(conteudo if conteudo is not None else origem.read_bytes().replace(b";True\r\n", b";yes\r\n"))
    antes = set(tmp_path.iterdir())

    def escrita_indevida(*args, **kwargs):
        pytest.fail("tentou escrever antes de validar o CSV")

    monkeypatch.setattr(duckdb.DuckDBPyRelation, "write_parquet", escrita_indevida)

    with pytest.raises(ValueError, match=diagnostico):
        parquet.converter_para_parquet(origem, tmp_path / "snapshot.parquet")

    assert set(tmp_path.iterdir()) == antes


@pytest.mark.parametrize("symlink", [False, True])
def test_conversao_preserva_destino_ja_existente(origem: Path, tmp_path: Path, symlink: bool) -> None:
    destino = tmp_path / "snapshot.parquet"
    if symlink:
        destino.symlink_to("alvo-ausente")
    else:
        destino.write_bytes(b"arquivo existente")
    antes = set(tmp_path.iterdir())

    with pytest.raises(FileExistsError):
        parquet.converter_para_parquet(origem, destino)

    assert set(tmp_path.iterdir()) == antes
    if symlink:
        assert destino.readlink() == Path("alvo-ausente")
    else:
        assert destino.read_bytes() == b"arquivo existente"


def test_conversao_remove_arquivo_parcial_se_escrita_falhar(origem: Path, tmp_path: Path, monkeypatch) -> None:
    destino = tmp_path / "snapshot.parquet"
    antes = set(tmp_path.iterdir())

    def falhar_apos_escrever(dados, arquivo, **kwargs):
        temporario = Path(arquivo)
        assert temporario.parent.parent == tmp_path
        assert not destino.exists()
        temporario.write_bytes(b"PAR1 parcial")
        raise OSError("escrita interrompida")

    monkeypatch.setattr(duckdb.DuckDBPyRelation, "write_parquet", falhar_apos_escrever)

    with pytest.raises(OSError, match="escrita interrompida"):
        parquet.converter_para_parquet(origem, destino)

    assert set(tmp_path.iterdir()) == antes


@pytest.mark.parametrize(
    ("alteracao", "diagnostico"),
    [
        ("schema", "esquema"),
        ("contagem", "contagem"),
        ("valor", "conteúdo"),
        ("duplicado", "conteúdo"),
        ("corrompido", "too small|magic bytes"),
    ],
)
def test_conversao_rejeita_parquet_inconsistente_antes_de_publicar(
    origem: Path, tmp_path: Path, monkeypatch, alteracao: str, diagnostico: str
) -> None:
    destino = tmp_path / "snapshot.parquet"
    antes = set(tmp_path.iterdir())
    escrever_parquet = duckdb.DuckDBPyRelation.write_parquet

    def escrever_parquet_inconsistente(dados, arquivo, **kwargs):
        if alteracao == "corrompido":
            Path(arquivo).write_bytes(b"PAR1")
            return
        if alteracao == "schema":
            dados = dados.project("* EXCLUDE (codigoNcm)")
        elif alteracao == "contagem":
            dados = dados.limit(1)
        elif alteracao == "duplicado":
            dados = dados.filter("codigoItem <> 21").union(dados.filter("codigoItem = 20"))
        else:
            dados = dados.project("* REPLACE ('ERRADO' AS descricaoItem)")
        escrever_parquet(dados, arquivo, **kwargs)

    monkeypatch.setattr(duckdb.DuckDBPyRelation, "write_parquet", escrever_parquet_inconsistente)

    with pytest.raises((ValueError, duckdb.InvalidInputException), match=diagnostico):
        parquet.converter_para_parquet(origem, destino)

    assert set(tmp_path.iterdir()) == antes


def test_conversao_preserva_destino_criado_durante_a_escrita(origem: Path, tmp_path: Path, monkeypatch) -> None:
    destino = tmp_path / "snapshot.parquet"
    escrever_parquet = duckdb.DuckDBPyRelation.write_parquet

    def escrever_com_destino_concorrente(dados, arquivo, **kwargs):
        escrever_parquet(dados, arquivo, **kwargs)
        with destino.open("xb") as concorrente:
            concorrente.write(b"snapshot concorrente")

    monkeypatch.setattr(duckdb.DuckDBPyRelation, "write_parquet", escrever_com_destino_concorrente)

    with pytest.raises(FileExistsError):
        parquet.converter_para_parquet(origem, destino)

    assert destino.read_bytes() == b"snapshot concorrente"
    assert set(tmp_path.iterdir()) == {origem, destino}


def test_validar_parquet_detecta_multiplicidades_que_cancelam_no_xor(tmp_path: Path) -> None:
    arquivo = tmp_path / "multiplicidades.parquet"
    with duckdb.connect(":memory:") as conexao:
        dados = conexao.sql("""
            SELECT * FROM (VALUES (19, 'A'), (19, 'A'), (20, 'B'), (20, 'B'), (20, 'B'), (20, 'B'))
            AS itens(codigoItem, descricaoItem)
        """)
        alterados = conexao.sql("""
            SELECT * FROM (VALUES (19, 'A'), (19, 'A'), (19, 'A'), (19, 'A'), (20, 'B'), (20, 'B'))
            AS itens(codigoItem, descricaoItem)
        """)
        metricas = "count(*), bit_xor(hash(codigoItem, descricaoItem))"
        assert dados.aggregate(metricas).fetchone() == alterados.aggregate(metricas).fetchone() == (6, 0)
        alterados.write_parquet(str(arquivo), compression="zstd")

        with pytest.raises(ValueError, match="conteúdo"):
            parquet._validar_parquet(conexao, arquivo, dados)


def test_conversao_aceita_parquet_com_ordem_fisica_diferente(origem: Path, tmp_path: Path, monkeypatch) -> None:
    destino = tmp_path / "snapshot.parquet"
    escrever_parquet = duckdb.DuckDBPyRelation.write_parquet

    def escrever_em_outra_ordem(dados, arquivo, **kwargs):
        escrever_parquet(dados.order("codigoItem DESC"), arquivo, **kwargs)

    monkeypatch.setattr(duckdb.DuckDBPyRelation, "write_parquet", escrever_em_outra_ordem)

    total, _ = parquet.converter_para_parquet(origem, destino)

    assert total == 3
    with duckdb.connect(":memory:") as conexao:
        assert conexao.read_parquet(str(destino)).fetchall() == list(reversed(TIPADOS))
    assert set(tmp_path.iterdir()) == {origem, destino}
