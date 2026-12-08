from datetime import UTC, datetime

import duckdb
import pytest

import ingestion.ncm.extract as ex

T1 = datetime(2026, 1, 1, tzinfo=UTC)
T2 = datetime(2026, 2, 1, tzinfo=UTC)
T3 = datetime(2026, 3, 1, tzinfo=UTC)

NCM = [("01", "Animais vivos"), ("01.01", "Cavalos"), ("0101.21.00", "Reprodutores")]


@pytest.fixture
def con():
    con = duckdb.connect()
    con.execute("CREATE TABLE stg (codigo VARCHAR, descricao VARCHAR, excluido BOOLEAN, extraido_em TIMESTAMPTZ)")
    yield con
    con.close()


def _carregar(con, ncm, destino, quando):
    """Grava o delta contra stg e o acrescenta a stg, como o pipeline e o dbt fazem"""
    contagens = ex.gravar_delta(con, ncm, destino, estado="stg", extraido_em=quando)
    if destino.exists():
        con.execute(f"INSERT INTO stg SELECT * FROM read_parquet('{destino}')")
        destino.unlink()
    return contagens


def _delta(con, quando):
    return sorted(
        con.execute("SELECT codigo, descricao, excluido FROM stg WHERE extraido_em = ?", [quando]).fetchall()
    )


def test_primeira_carga_inclui_tudo(con, tmp_path):
    contagens = _carregar(con, NCM, tmp_path / "d.parquet", T1)
    assert contagens == {"incluidos_ou_alterados": 3, "excluidos": 0}
    assert _delta(con, T1) == [(c, d, False) for c, d in NCM]


def test_estado_vazio_sem_tabela_inclui_tudo(con, tmp_path):
    destino = tmp_path / "d.parquet"
    assert ex.gravar_delta(con, NCM, destino, estado=None)["incluidos_ou_alterados"] == 3
    assert destino.exists()


def test_sem_mudanca_nao_grava_arquivo(con, tmp_path):
    destino = tmp_path / "d.parquet"
    _carregar(con, NCM, destino, T1)
    assert ex.gravar_delta(con, NCM, destino, estado="stg", extraido_em=T2) == {
        "incluidos_ou_alterados": 0,
        "excluidos": 0,
    }
    assert not destino.exists()


def test_grava_so_o_que_mudou(con, tmp_path):
    destino = tmp_path / "d.parquet"
    _carregar(con, NCM, destino, T1)
    nova = [("01", "Animais vivos"), ("01.01", "Cavalos, asininos e muares"), ("0101.29.00", "Outros")]
    assert _carregar(con, nova, destino, T2) == {"incluidos_ou_alterados": 2, "excluidos": 1}
    assert _delta(con, T2) == [
        ("01.01", "Cavalos, asininos e muares", False),
        ("0101.21.00", None, True),
        ("0101.29.00", "Outros", False),
    ]


def test_excluido_nao_e_excluido_de_novo_e_volta_como_inclusao(con, tmp_path):
    destino = tmp_path / "d.parquet"
    _carregar(con, NCM, destino, T1)
    sem_subitem = NCM[:2]
    _carregar(con, sem_subitem, destino, T2)
    assert _carregar(con, sem_subitem, destino, T3) == {"incluidos_ou_alterados": 0, "excluidos": 0}
    assert _carregar(con, NCM, destino, datetime(2026, 4, 1, tzinfo=UTC))["incluidos_ou_alterados"] == 1


def test_achatar_percorre_filhos_e_ignora_repetidos():
    api = [
        {
            "Codigo": "01",
            "Descricao": "Animais vivos",
            "NomenclaturaFilha": [{"Codigo": "01.01", "Descricao": " Cavalos "}],
        },
        {"Codigo": "01.01", "Descricao": "Repetido"},
    ]
    assert ex.achatar(api) == [("01", "Animais vivos"), ("01.01", "Cavalos")]


def test_resposta_curta_e_recusada():
    with pytest.raises(ValueError, match="mínimo"):
        ex.validar(NCM)


def test_resposta_de_manutencao_e_recusada(monkeypatch):
    monkeypatch.setattr(ex.cju, "carregar_json_da_url", lambda *a, **k: {"mensagem": "parada programada"})
    with pytest.raises(ValueError, match="Resposta inesperada"):
        ex.baixar_ncm()
