from datetime import UTC, date, datetime

import duckdb
import pytest

import ingestion.ncm.extract as ex

T1 = datetime(2026, 1, 1, tzinfo=UTC)
T2 = datetime(2026, 2, 1, tzinfo=UTC)
T3 = datetime(2026, 3, 1, tzinfo=UTC)

INICIO = date(2022, 4, 1)
SEM_FIM = date(9999, 12, 31)


def _codigo(formatado, descricao, inicio=INICIO, numero="272", ano=2021):
    """Registro como achatar devolve: código sem pontos, código formatado, descrição, datas e ato"""
    return (formatado.replace(".", ""), formatado, descricao, inicio, SEM_FIM, "Res Gecex", numero, ano)


NCM = [_codigo("01", "Animais vivos"), _codigo("01.01", "Cavalos"), _codigo("0101.21.00", "Reprodutores")]


@pytest.fixture
def con():
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE stg (codigo VARCHAR, codigo_formatado VARCHAR, descricao VARCHAR, "
        "data_inicio DATE, data_fim DATE, "
        "tipo_ato_inicio VARCHAR, numero_ato_inicio VARCHAR, ano_ato_inicio INTEGER, "
        "excluido BOOLEAN, extraido_em TIMESTAMPTZ)"
    )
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
    assert _delta(con, T1) == [(c[0], c[2], False) for c in NCM]


def test_primeira_carga_grava_todos_os_campos(con, tmp_path):
    _carregar(con, NCM, tmp_path / "d.parquet", T1)
    assert con.execute("SELECT * EXCLUDE (excluido, extraido_em) FROM stg ORDER BY codigo").fetchall() == NCM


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
    nova = [
        _codigo("01", "Animais vivos"),
        _codigo("01.01", "Cavalos, asininos e muares"),
        _codigo("0101.29.00", "Outros"),
    ]
    assert _carregar(con, nova, destino, T2) == {"incluidos_ou_alterados": 2, "excluidos": 1}
    assert _delta(con, T2) == [
        ("0101", "Cavalos, asininos e muares", False),
        ("01012100", None, True),
        ("01012900", "Outros", False),
    ]


def test_mudanca_so_na_vigencia_ou_no_ato_e_alteracao(con, tmp_path):
    destino = tmp_path / "d.parquet"
    _carregar(con, NCM, destino, T1)
    nova = [
        _codigo("01", "Animais vivos"),
        _codigo("01.01", "Cavalos", inicio=date(2026, 2, 1)),
        _codigo("0101.21.00", "Reprodutores", numero="812", ano=2025),
    ]
    assert _carregar(con, nova, destino, T2) == {"incluidos_ou_alterados": 2, "excluidos": 0}
    assert con.execute(
        "SELECT codigo, data_inicio, numero_ato_inicio, ano_ato_inicio FROM stg WHERE extraido_em = ? ORDER BY 1",
        [T2],
    ).fetchall() == [("0101", date(2026, 2, 1), "272", 2021), ("01012100", INICIO, "812", 2025)]


def test_exclusao_grava_os_campos_nulos(con, tmp_path):
    destino = tmp_path / "d.parquet"
    _carregar(con, NCM, destino, T1)
    _carregar(con, NCM[:2], destino, T2)
    assert con.execute("SELECT * EXCLUDE (extraido_em) FROM stg WHERE excluido").fetchall() == [
        ("01012100", None, None, None, None, None, None, None, True)
    ]


def test_excluido_nao_e_excluido_de_novo_e_volta_como_inclusao(con, tmp_path):
    destino = tmp_path / "d.parquet"
    _carregar(con, NCM, destino, T1)
    sem_subitem = NCM[:2]
    _carregar(con, sem_subitem, destino, T2)
    assert _carregar(con, sem_subitem, destino, T3) == {"incluidos_ou_alterados": 0, "excluidos": 0}
    assert _carregar(con, NCM, destino, datetime(2026, 4, 1, tzinfo=UTC))["incluidos_ou_alterados"] == 1


def test_tem_estado_exige_todas_as_colunas():
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS lake")
    con.execute("CREATE SCHEMA lake.main_staging")
    assert not ex.tem_estado(con)
    # Formato anterior às colunas de vigência e ato: a carga é completa
    con.execute(
        "CREATE TABLE lake.main_staging.stg_ncm__mudancas_codigos "
        "(codigo VARCHAR, descricao VARCHAR, excluido BOOLEAN, extraido_em TIMESTAMPTZ)"
    )
    assert not ex.tem_estado(con)
    for _, coluna, tipo in ex.CAMPOS:
        if coluna == "descricao":
            continue
        con.execute(f"ALTER TABLE lake.main_staging.stg_ncm__mudancas_codigos ADD COLUMN {coluna} {tipo}")
    assert ex.tem_estado(con)


def _item(codigo, descricao, **outros):
    item = {
        "Codigo": codigo,
        "Descricao": descricao,
        "Data_Inicio": "01/04/2022",
        "Data_Fim": "31/12/9999",
        "Tipo_Ato_Ini": "Res Gecex",
        "Numero_Ato_Ini": "272",
        "Ano_Ato_Ini": "2021",
    }
    return item | outros


def test_achatar_percorre_filhos_e_ignora_repetidos():
    api = [
        _item("01", "Animais vivos", NomenclaturaFilha=[_item("01.01", " Cavalos ")]),
        _item("01.01", "Repetido"),
    ]
    assert ex.achatar(api) == [_codigo("01", "Animais vivos"), _codigo("01.01", "Cavalos")]


def test_achatar_converte_datas_e_ano():
    [registro] = ex.achatar([_item("01", "Animais vivos", Data_Inicio="01/02/2026", Ano_Ato_Ini="2025")])
    assert registro[3:] == (date(2026, 2, 1), SEM_FIM, "Res Gecex", "272", 2025)


def test_achatar_separa_codigo_sem_pontos_e_formatado():
    [registro] = ex.achatar([_item("0101.21.00", "Reprodutores")])
    assert registro[:2] == ("01012100", "0101.21.00")


@pytest.mark.parametrize(
    "outros",
    [
        {"Data_Inicio": "2026-02-01"},
        {"Ano_Ato_Ini": "dois mil"},
        {"Data_Fim": None},
        {"Codigo": "01-01"},
        {"Codigo": "01²"},
    ],
)
def test_campo_fora_do_formato_e_recusado(outros):
    with pytest.raises(ValueError, match="fora do formato"):
        ex.achatar([_item("01", "Animais vivos", **outros)])


def test_campo_ausente_e_recusado():
    item = _item("01", "Animais vivos")
    del item["Data_Inicio"]
    with pytest.raises(ValueError, match="fora do formato"):
        ex.achatar([item])


def test_resposta_curta_e_recusada():
    with pytest.raises(ValueError, match="mínimo"):
        ex.validar(NCM)


def test_resposta_de_manutencao_e_recusada(monkeypatch):
    monkeypatch.setattr(ex.cju, "carregar_json_da_url", lambda *a, **k: {"mensagem": "parada programada"})
    with pytest.raises(ValueError, match="Resposta inesperada"):
        ex.baixar_ncm()
