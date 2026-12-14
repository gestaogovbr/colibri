import csv
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

from ingestion.catmats import validacao
from ingestion.catmats.snapshot import validar_csv

CABECALHO = (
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
# A última linha não tem quebra final. O espaço antes de "azul" é parte do campo.
CSV = (
    ";".join(CABECALHO)
    + "\n"
    + (
        '07; Mobiliário ;0710;Escritório;00313;Cadeira;0019; "azul";00123456;False;2026-12-03 18:05:42;True\n'
        '07;Mobiliário;0710;Escritório;00313;Cadeira;0020;"Peça; ""verde""\n'
        'segunda linha";"";;2026-12-03 18:05:42;True\n'
        '07;Mobiliário;0710;Escritório;00313;Cadeira;0021; Peça "azul" ;;;;'
    )
)
REGISTROS = [
    (
        "07",
        " Mobiliário ",
        "0710",
        "Escritório",
        "00313",
        "Cadeira",
        "0019",
        ' "azul"',
        "00123456",
        "False",
        "2026-12-03 18:05:42",
        "True",
    ),
    (
        "07",
        "Mobiliário",
        "0710",
        "Escritório",
        "00313",
        "Cadeira",
        "0020",
        'Peça; "verde"\nsegunda linha',
        "",
        "",
        "2026-12-03 18:05:42",
        "True",
    ),
    ("07", "Mobiliário", "0710", "Escritório", "00313", "Cadeira", "0021", ' Peça "azul" ', "", "", "", ""),
]


@pytest.fixture
def conexao():
    with duckdb.connect(":memory:") as conexao:
        yield conexao


@pytest.fixture
def caminho(tmp_path: Path) -> Path:
    caminho = tmp_path / "catmat.csv"
    caminho.write_bytes(CSV.encode("utf-8"))
    return caminho


def _objetos(conexao) -> set[tuple[str, str, str]]:
    return set(conexao.sql("SELECT table_catalog, table_schema, table_name FROM information_schema.tables").fetchall())


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
def test_materializa_valores_e_ordinal(conexao, caminho: Path, encoding: str) -> None:
    original = CSV.encode(encoding)
    caminho.write_bytes(original)
    dados = validacao.carregar_dados_brutos(conexao, caminho)

    assert isinstance(dados, duckdb.DuckDBPyRelation)
    assert dict(zip(dados.columns, map(str, dados.types), strict=True)) == {
        **dict.fromkeys(CABECALHO, "VARCHAR"),
        "_registro": "BIGINT",
    }
    colunas = ", ".join(CABECALHO)
    assert dados.order("_registro").project(f"_registro, {colunas}").fetchall() == [
        (ordinal, *campos) for ordinal, campos in enumerate(REGISTROS, start=1)
    ]
    with caminho.open(encoding="utf-8-sig", newline="") as arquivo:
        leitor = csv.reader(arquivo, delimiter=";", strict=True)
        assert tuple(next(leitor)) == CABECALHO
        assert dados.order("_registro").project(colunas).fetchall() == [tuple(campos) for campos in leitor]
    assert caminho.read_bytes() == original
    assert conexao.sql("SELECT temporary FROM duckdb_tables() WHERE table_name = 'catmat_bruto'").fetchall() == [
        (True,)
    ]
    assert {nome for _, _, nome in _objetos(conexao)} == {"catmat_bruto"}


@pytest.mark.parametrize("conteudo", ["cabeçalho;inválido\n1;2", ";".join(CABECALHO) + "\n1;2"])
def test_rejeita_estrutura_antes_de_disponibilizar_dados(conexao, caminho: Path, conteudo: str) -> None:
    caminho.write_text(conteudo, encoding="utf-8")

    with pytest.raises(ValueError, match="cabeçalho|campos"):
        validacao.carregar_dados_brutos(conexao, caminho)

    assert _objetos(conexao) == set()


def test_rejeita_contagem_divergente(conexao, caminho: Path, monkeypatch) -> None:
    def contar_registros(arquivo: Path) -> int:
        return validar_csv(arquivo) + 1

    monkeypatch.setattr(validacao, "validar_csv", contar_registros, raising=False)

    with pytest.raises(ValueError, match="contagem"):
        validacao.carregar_dados_brutos(conexao, caminho)

    assert _objetos(conexao) == set()


def test_transfere_em_lotes_arrow_sem_perder_ordinais(conexao, caminho: Path, monkeypatch) -> None:
    lotes = []
    registrar = duckdb.DuckDBPyConnection.register

    def registrar_lote(self, nome, lote):
        lotes.append((len(lote), lote.schema))
        return registrar(self, nome, lote)

    monkeypatch.setattr(validacao, "_TAMANHO_LOTE", 2, raising=False)
    monkeypatch.setattr(duckdb.DuckDBPyConnection, "register", registrar_lote)
    dados = validacao.carregar_dados_brutos(conexao, caminho)

    assert dados.order("_registro").project("_registro").fetchall() == [(1,), (2,), (3,)]
    assert [quantidade for quantidade, _ in lotes] == [2, 1]
    schema = {"_registro": pa.int64(), **dict.fromkeys(CABECALHO, pa.string())}
    assert all({campo.name: campo.type for campo in lote_schema} == schema for _, lote_schema in lotes)
    assert {nome for _, _, nome in _objetos(conexao)} == {"catmat_bruto"}


def test_falha_no_segundo_lote_remove_carga_parcial_e_registros_arrow(conexao, caminho: Path, monkeypatch) -> None:
    conexao.execute("CREATE TEMP TABLE auditoria AS SELECT 42 AS valor")
    antes = _objetos(conexao)
    executar = duckdb.DuckDBPyConnection.execute
    insercoes = 0

    def executar_com_falha(self, sql, *args, **kwargs):
        nonlocal insercoes
        if sql.lstrip().upper().startswith("INSERT INTO"):
            insercoes += 1
            if insercoes == 2:
                raise RuntimeError("falha simulada no segundo lote")
        return executar(self, sql, *args, **kwargs)

    monkeypatch.setattr(validacao, "_TAMANHO_LOTE", 2, raising=False)
    monkeypatch.setattr(duckdb.DuckDBPyConnection, "execute", executar_com_falha)

    with pytest.raises(RuntimeError, match="falha simulada no segundo lote"):
        validacao.carregar_dados_brutos(conexao, caminho)

    assert insercoes == 2
    assert _objetos(conexao) == antes
    assert conexao.sql("SELECT valor FROM auditoria").fetchall() == [(42,)]


@pytest.mark.parametrize("tipo", ["TEMP TABLE", "TABLE", "VIEW"])
def test_recusa_colisao_e_preserva_objeto_preexistente(conexao, caminho: Path, tipo: str) -> None:
    conexao.execute(f"CREATE {tipo} catmat_bruto AS SELECT 42 AS valor")
    antes = _objetos(conexao)

    with pytest.raises(ValueError, match="catmat_bruto"):
        validacao.carregar_dados_brutos(conexao, caminho)

    assert _objetos(conexao) == antes
    assert conexao.sql("SELECT valor FROM catmat_bruto").fetchall() == [(42,)]


def test_preserva_transacao_ativa_do_chamador(conexao, caminho: Path) -> None:
    conexao.execute("CREATE TABLE auditoria (valor INTEGER)")
    conexao.execute("BEGIN")
    conexao.execute("INSERT INTO auditoria VALUES (42)")
    transacao = conexao.sql("SELECT current_transaction_id()").fetchone()

    with pytest.raises(ValueError, match="transação ativa"):
        validacao.carregar_dados_brutos(conexao, caminho)

    assert conexao.sql("SELECT current_transaction_id()").fetchone() == transacao
    conexao.commit()
    assert conexao.sql("SELECT valor FROM auditoria").fetchall() == [(42,)]
    assert {nome for _, _, nome in _objetos(conexao)} == {"auditoria"}


@pytest.mark.parametrize("nome", ["CaTmAt_BrUtO", "_CATMAT_LOTE_00000000000000000000000000000000"])
def test_preserva_objeto_arrow_em_colisao_sem_distincao_de_caixa(
    conexao, caminho: Path, monkeypatch, nome: str
) -> None:
    from uuid import UUID

    monkeypatch.setattr(validacao, "uuid4", lambda: UUID(int=0))
    conexao.register(nome, pa.table({"valor": [42]}))
    antes = _objetos(conexao)

    with pytest.raises(ValueError, match=nome):
        validacao.carregar_dados_brutos(conexao, caminho)

    assert _objetos(conexao) == antes
    assert conexao.table(nome).fetchall() == [(42,)]


@pytest.mark.parametrize("criar_registro", [False, True], ids=["antes-do-registro", "apos-o-registro"])
def test_preserva_erro_de_registro_arrow_e_permite_nova_carga(
    conexao, caminho: Path, monkeypatch, criar_registro: bool
) -> None:
    registrar = duckdb.DuckDBPyConnection.register
    erro_original = RuntimeError("falha simulada no registro Arrow")

    def registrar_com_falha(self, nome, lote):
        if criar_registro:
            registrar(self, nome, lote)
        raise erro_original

    with monkeypatch.context() as contexto:
        contexto.setattr(duckdb.DuckDBPyConnection, "register", registrar_com_falha)
        with pytest.raises(RuntimeError) as erro:
            validacao.carregar_dados_brutos(conexao, caminho)

    assert erro.value is erro_original
    assert _objetos(conexao) == set()
    dados = validacao.carregar_dados_brutos(conexao, caminho)
    assert dados.order("_registro").project("codigoItem").fetchall() == [("0019",), ("0020",), ("0021",)]
    assert {nome for _, _, nome in _objetos(conexao)} == {"catmat_bruto"}


def test_preserva_primeira_fotografia_ao_recusar_segunda_carga(conexao, caminho: Path) -> None:
    primeira = validacao.carregar_dados_brutos(conexao, caminho)
    esperados = primeira.order("_registro").fetchall()
    caminho.write_text(CSV.replace("0019", "9999"), encoding="utf-8")

    with pytest.raises(ValueError, match="catmat_bruto"):
        validacao.carregar_dados_brutos(conexao, caminho)

    assert primeira.order("_registro").fetchall() == esperados
    assert {nome for _, _, nome in _objetos(conexao)} == {"catmat_bruto"}


@pytest.fixture
def carregar_relacao_identificadores(conexao, tmp_path: Path):
    base = {
        "codigoGrupo": "71",
        "nomeGrupo": "Mobiliário",
        "codigoClasse": "7110",
        "nomeClasse": "Escritório",
        "codigoPdm": "313",
        "nomePdm": "Cadeira",
        "descricaoItem": "Cadeira de escritório",
        "codigoNcm": "94013900",
        "aplicaMargemPreferencia": "False",
        "dataHoraAtualizacao": "2026-12-03 18:05:42",
        "statusItem": "True",
    }

    def carregar(*registros: dict[str, str]) -> duckdb.DuckDBPyRelation:
        caminho = tmp_path / "identificadores.csv"
        with caminho.open("w", encoding="utf-8", newline="") as arquivo:
            escritor = csv.DictWriter(arquivo, fieldnames=CABECALHO, delimiter=";")
            escritor.writeheader()
            for ordinal, registro in enumerate(registros, start=19):
                escritor.writerow({**base, "codigoItem": str(ordinal), **registro})
        return validacao.carregar_dados_brutos(conexao, caminho)

    return carregar


def test_identificadores_validos_preservam_relacao_e_conexao(conexao, carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores(
        {},
        {"codigoItem": "1"},
        {"codigoItem": "2147483647"},
        {"codigoGrupo": "071", "codigoClasse": "07110", "codigoPdm": "00313", "codigoItem": "0019"},
    )
    valores = dados.order("_registro").fetchall()
    schema = dados.columns, dados.types
    objetos = _objetos(conexao)

    assert validacao._validar_identificadores(dados) is None

    assert dados.order("_registro").fetchall() == valores
    assert (dados.columns, dados.types) == schema
    assert _objetos(conexao) == objetos
    assert conexao.sql("SELECT 42").fetchone() == (42,)


@pytest.mark.parametrize(
    "valor",
    [
        "",
        "   ",
        " 19",
        "19 ",
        "19A",
        "+19",
        "-19",
        "0",
        "000",
        "19.0",
        "1e1",
        "1_9",
        "١٩",
        "2147483648",
        "0" * 1000 + "2147483648",
        "9" * 1000,
        "\t19",
        "19\n",
        "1٢",
    ],
    ids=[
        "vazio",
        "espacos",
        "espaco-inicial",
        "espaco-final",
        "alfanumerico",
        "sinal-positivo",
        "negativo",
        "zero",
        "zeros",
        "decimal",
        "cientifico",
        "underscore",
        "nao-ascii",
        "overflow",
        "regressao-overflow-com-zeros",
        "regressao-mil-digitos",
        "regressao-tabulacao",
        "regressao-quebra-de-linha",
        "regressao-digitos-mistos",
    ],
)
def test_identificadores_rejeitam_valores_invalidos(conexao, carregar_relacao_identificadores, valor: str) -> None:
    dados = carregar_relacao_identificadores({"codigoItem": valor})
    valores = dados.order("_registro").fetchall()
    schema = dados.columns, dados.types
    objetos = _objetos(conexao)

    with pytest.raises(ValueError, match="identificador.*codigoItem"):
        validacao._validar_identificadores(dados)

    assert dados.order("_registro").fetchall() == valores
    assert (dados.columns, dados.types) == schema
    assert _objetos(conexao) == objetos
    assert conexao.sql("SELECT 42").fetchone() == (42,)


@pytest.mark.parametrize("campo", ["codigoGrupo", "codigoClasse", "codigoPdm", "codigoItem"])
def test_identificadores_validam_todos_os_campos(carregar_relacao_identificadores, campo: str) -> None:
    dados = carregar_relacao_identificadores({campo: "X"})

    with pytest.raises(ValueError, match=campo):
        validacao._validar_identificadores(dados)


def test_identificadores_rejeitam_null_sql(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores({}).project("* REPLACE (NULL::VARCHAR AS codigoItem)")

    with pytest.raises(ValueError, match="codigoItem"):
        validacao._validar_identificadores(dados)


def test_identificadores_reportam_contagem_e_primeiro_ordinal(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores({}, {}, {"codigoPdm": "-1"}, {"codigoPdm": "0"}).order("_registro DESC")

    with pytest.raises(ValueError, match="codigoPdm") as erro:
        validacao._validar_identificadores(dados)

    mensagem = str(erro.value)
    assert "2 registros inválidos" in mensagem
    assert "primeiro _registro: 3" in mensagem


def test_identificadores_reportam_primeira_coluna_na_ordem_do_contrato(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores(
        {"codigoItem": "-1"}, {"codigoClasse": "X", "codigoPdm": "0"}, {"codigoGrupo": "+"}
    )

    with pytest.raises(ValueError, match="codigoGrupo") as erro:
        validacao._validar_identificadores(dados)

    assert all(campo not in str(erro.value) for campo in ("codigoClasse", "codigoPdm", "codigoItem"))
    assert "primeiro _registro: 3" in str(erro.value)


@pytest.mark.parametrize("sufixo", ["19", "2147483647"], ids=["valor-comum", "limite-integer"])
def test_identificadores_regressao_aceita_mil_zeros_a_esquerda(carregar_relacao_identificadores, sufixo: str) -> None:
    codigo = "0" * 1000 + sufixo
    dados = carregar_relacao_identificadores({"codigoItem": codigo})

    assert validacao._validar_identificadores(dados) is None
    assert dados.project("codigoItem").fetchone() == (codigo,)


def test_identificadores_regressao_propaga_binder_exception(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores({}).project("* EXCLUDE (codigoItem)")

    with pytest.raises(duckdb.BinderException, match="codigoItem"):
        validacao._validar_identificadores(dados)


@pytest.mark.parametrize(
    "texto",
    [
        "Cadeira simples",
        '  Peça; "azul"  ',
        "\t\u00a0Descrição\nsegunda linha\u2003\u202f",
        "\u200b",
        "\ufeff",
        "\u001c",
        "\u001d",
        "\u001e",
        "\u001f",
        " \t\u200b\u3000",
        "\u2003\t" * 30000 + "Descrição válida" + " " * 30000,
    ],
    ids=[
        "texto-comum",
        "acentos-aspas-delimitador-e-espacos",
        "whitespace-unicode-e-multilinha",
        "regressao-fora-do-conjunto-u200b",
        "regressao-fora-do-conjunto-ufeff",
        "regressao-fora-do-conjunto-u001c",
        "regressao-fora-do-conjunto-u001d",
        "regressao-fora-do-conjunto-u001e",
        "regressao-fora-do-conjunto-u001f",
        "regressao-whitespace-e-caractere-fora-do-conjunto",
        "regressao-descricao-longa-com-texto",
    ],
)
def test_textos_obrigatorios_aceitam_texto_e_preservam_relacao(
    conexao, carregar_relacao_identificadores, texto: str
) -> None:
    dados = carregar_relacao_identificadores({"descricaoItem": texto})
    valores = dados.order("_registro").fetchall()
    schema = dados.columns, dados.types
    objetos = _objetos(conexao)

    assert dados.project("descricaoItem").fetchone() == (texto,)
    assert validacao._validar_textos_obrigatorios(dados) is None

    assert dados.order("_registro").fetchall() == valores
    assert (dados.columns, dados.types) == schema
    assert _objetos(conexao) == objetos
    assert conexao.sql("SELECT 42").fetchone() == (42,)


@pytest.mark.parametrize(
    "texto",
    [
        "",
        " ",
        "\t",
        "\n",
        "\r",
        "\v",
        "\f",
        "\u0085",
        "\u00a0",
        "\u2003",
        "\u202f",
        "\u2028",
        "\u2029",
        "\u3000",
        " \t\u2003\n",
        "\u1680",
        "\u2000",
        "\u2001",
        "\u2002",
        "\u2004",
        "\u2005",
        "\u2006",
        "\u2007",
        "\u2008",
        "\u2009",
        "\u200a",
        "\u205f",
        "\u2003\t" * 45000,
    ],
    ids=[
        "vazio",
        "espaco-ascii",
        "tabulacao",
        "lf",
        "cr",
        "tabulacao-vertical",
        "form-feed",
        "nel",
        "nbsp",
        "em-space",
        "narrow-nbsp",
        "separador-linha",
        "separador-paragrafo",
        "espaco-ideografico",
        "mistura",
        "regressao-whitespace-u1680",
        "regressao-whitespace-u2000",
        "regressao-whitespace-u2001",
        "regressao-whitespace-u2002",
        "regressao-whitespace-u2004",
        "regressao-whitespace-u2005",
        "regressao-whitespace-u2006",
        "regressao-whitespace-u2007",
        "regressao-whitespace-u2008",
        "regressao-whitespace-u2009",
        "regressao-whitespace-u200a",
        "regressao-whitespace-u205f",
        "regressao-descricao-longa-sem-texto",
    ],
)
def test_textos_obrigatorios_rejeitam_vazio_e_preservam_relacao(
    conexao, carregar_relacao_identificadores, texto: str
) -> None:
    dados = carregar_relacao_identificadores({"descricaoItem": texto})
    valores = dados.order("_registro").fetchall()
    schema = dados.columns, dados.types
    objetos = _objetos(conexao)

    with pytest.raises(ValueError, match="texto obrigatório inválido em descricaoItem"):
        validacao._validar_textos_obrigatorios(dados)

    assert dados.order("_registro").fetchall() == valores
    assert (dados.columns, dados.types) == schema
    assert _objetos(conexao) == objetos
    assert conexao.sql("SELECT 42").fetchone() == (42,)


@pytest.mark.parametrize("campo", ["nomeGrupo", "nomeClasse", "nomePdm", "descricaoItem"])
def test_textos_obrigatorios_validam_os_quatro_campos(carregar_relacao_identificadores, campo: str) -> None:
    dados = carregar_relacao_identificadores({campo: ""})

    with pytest.raises(ValueError, match=f"texto obrigatório inválido em {campo}"):
        validacao._validar_textos_obrigatorios(dados)


def test_textos_obrigatorios_rejeitam_null_sql(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores({}).project("* REPLACE (NULL::VARCHAR AS descricaoItem)")

    with pytest.raises(ValueError, match="texto obrigatório inválido em descricaoItem"):
        validacao._validar_textos_obrigatorios(dados)


def test_textos_obrigatorios_reportam_contagem_e_menor_ordinal(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores({}, {}, {"descricaoItem": ""}, {"descricaoItem": "\t"}).order(
        "_registro DESC"
    )

    with pytest.raises(ValueError, match="texto obrigatório inválido em descricaoItem") as erro:
        validacao._validar_textos_obrigatorios(dados)

    assert "2 registros inválidos" in str(erro.value)
    assert "primeiro _registro: 3" in str(erro.value)


def test_textos_obrigatorios_priorizam_a_primeira_coluna_invalida(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores(
        {"descricaoItem": ""}, {"nomePdm": "\u2003", "nomeClasse": "\t"}, {"nomeGrupo": " "}
    )

    with pytest.raises(ValueError, match="texto obrigatório inválido em nomeGrupo") as erro:
        validacao._validar_textos_obrigatorios(dados)

    assert all(campo not in str(erro.value) for campo in ("nomeClasse", "nomePdm", "descricaoItem"))
    assert "primeiro _registro: 3" in str(erro.value)


def test_textos_obrigatorios_propagam_binder_exception(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores({}).project("* EXCLUDE (descricaoItem)")

    with pytest.raises(duckdb.BinderException, match="descricaoItem"):
        validacao._validar_textos_obrigatorios(dados)


def test_textos_obrigatorios_regressao_valida_apenas_relacao_filtrada(
    conexao, carregar_relacao_identificadores
) -> None:
    dados = carregar_relacao_identificadores(
        {"descricaoItem": "Primeiro item"},
        {"descricaoItem": "\u2028"},
        {"descricaoItem": "Terceiro item"},
    )
    tabela = conexao.table("catmat_bruto").order("_registro")
    valores = tabela.fetchall()
    objetos = _objetos(conexao)
    filtrada = dados.filter("_registro <> 2")

    assert filtrada.order("_registro").project("_registro").fetchall() == [(1,), (3,)]
    assert validacao._validar_textos_obrigatorios(filtrada) is None

    assert tabela.fetchall() == valores
    assert _objetos(conexao) == objetos


def test_sem_ncm_preserva_texto_e_tipos(conexao, carregar_relacao_identificadores) -> None:
    codigos = ("", "00", "0000", "00000", "000000", "0000000", "00000000", "01234567")
    dados = carregar_relacao_identificadores(*({"codigoNcm": codigo} for codigo in codigos))
    valores = dados.order("_registro").fetchall()
    tipos = dados.types
    objetos = _objetos(conexao)

    assert validacao._validar_ncm(dados) is None

    assert dados.order("_registro").fetchall() == valores
    assert dados.types == tipos
    assert str(tipos[CABECALHO.index("codigoNcm") + 1]) == "VARCHAR"
    assert _objetos(conexao) == objetos


@pytest.mark.parametrize(
    "codigo",
    ["0", "123", "123456789", " 12", "12 ", "12\n", "\t12", "+12", "12.34", "12/34", "12a4", "١٢", "1２"],
)
def test_sem_ncm_rejeita_formatos_invalidos(carregar_relacao_identificadores, codigo: str) -> None:
    dados = carregar_relacao_identificadores({"codigoNcm": codigo})

    with pytest.raises(ValueError, match=r"NCM inválido em codigoNcm: 1 .* primeiro _registro: 1"):
        validacao._validar_ncm(dados)


def test_sem_ncm_diagnostica_null_sql_e_menor_ordinal(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores({"codigoNcm": "0123"}, {"codigoNcm": "0345"}, {"codigoNcm": "x"})
    dados = dados.project("* REPLACE (CASE WHEN _registro = 2 THEN NULL ELSE codigoNcm END AS codigoNcm)")
    valores = dados.order("_registro").fetchall()

    with pytest.raises(ValueError, match=r"codigoNcm: 2 .* primeiro _registro: 2"):
        validacao._validar_ncm(dados.order("_registro DESC"))

    assert dados.order("_registro").fetchall() == valores


def test_sem_booleanos_preserva_texto_e_diferencia_ausencia_de_false(
    conexao, carregar_relacao_identificadores
) -> None:
    dados = carregar_relacao_identificadores(
        {"aplicaMargemPreferencia": "", "statusItem": "True"},
        {"aplicaMargemPreferencia": "False", "statusItem": "False"},
        {"aplicaMargemPreferencia": "True", "statusItem": "True"},
    )
    objetos = _objetos(conexao)

    assert validacao._validar_booleanos(dados) is None

    campos = dados.order("_registro").project("aplicaMargemPreferencia, statusItem")
    assert campos.fetchall() == [("", "True"), ("False", "False"), ("True", "True")]
    assert [str(tipo) for tipo in campos.types] == ["VARCHAR", "VARCHAR"]
    assert _objetos(conexao) == objetos


@pytest.mark.parametrize("campo", ["aplicaMargemPreferencia", "statusItem"])
@pytest.mark.parametrize(
    "valor", ["true", "false", "TRUE", "FALSE", "0", "1", "yes", "no", " True", "False ", "True\n"]
)
def test_sem_booleanos_rejeita_grafias_alternativas(carregar_relacao_identificadores, campo: str, valor: str) -> None:
    dados = carregar_relacao_identificadores({campo: valor})

    with pytest.raises(ValueError, match=rf"booleano inválido em {campo}: 1 .* primeiro _registro: 1"):
        validacao._validar_booleanos(dados)


@pytest.mark.parametrize("campo", ["aplicaMargemPreferencia", "statusItem"])
def test_sem_booleanos_rejeita_null_sql(carregar_relacao_identificadores, campo: str) -> None:
    dados = carregar_relacao_identificadores({}).project(f"* REPLACE (NULL::VARCHAR AS {campo})")

    with pytest.raises(ValueError, match=rf"booleano inválido em {campo}: 1 .* primeiro _registro: 1"):
        validacao._validar_booleanos(dados)


def test_sem_booleanos_rejeita_status_vazio_e_usa_ordem_do_contrato(conexao, carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores(
        {},
        {"statusItem": ""},
        {"aplicaMargemPreferencia": "TRUE"},
        {"aplicaMargemPreferencia": "1", "statusItem": ""},
    ).order("_registro DESC")
    valores = dados.fetchall()
    tipos = dados.types
    objetos = _objetos(conexao)

    with pytest.raises(ValueError, match=r"aplicaMargemPreferencia: 2 .* primeiro _registro: 3"):
        validacao._validar_booleanos(dados)
    with pytest.raises(ValueError, match=r"statusItem: 1 .* primeiro _registro: 2"):
        validacao._validar_booleanos(dados.filter("_registro <= 2"))

    assert dados.fetchall() == valores
    assert dados.types == tipos
    assert _objetos(conexao) == objetos
    assert conexao.execute("SELECT 42").fetchone() == (42,)


def test_sem_booleanos_propaga_binder_exception(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores({}).project("* EXCLUDE (statusItem)")

    with pytest.raises(duckdb.BinderException, match="statusItem"):
        validacao._validar_booleanos(dados)


def test_sem_booleanos_e_mais_restritivo_que_try_cast(conexao, carregar_relacao_identificadores) -> None:
    resultado = conexao.execute(
        "SELECT TRY_CAST('true' AS BOOLEAN), TRY_CAST('0' AS BOOLEAN), TRY_CAST('yes' AS BOOLEAN)"
    ).fetchone()
    dados = carregar_relacao_identificadores(*({"statusItem": valor} for valor in ("true", "0", "yes")))

    with pytest.raises(ValueError, match=r"statusItem: 3 .* primeiro _registro: 1"):
        validacao._validar_booleanos(dados)

    assert resultado == (True, False, True)


def test_sem_timestamps_preserva_precisao_e_texto(carregar_relacao_identificadores) -> None:
    datas = [
        "0001-01-01 00:00:00",
        "9999-12-31 23:59:59.999999000",
        "2000-02-29 23:59:59",
        "2024-02-29 10:00:00.0000000",
        *("2026-12-03 18:05:42." + "123456"[:precisao] for precisao in range(1, 7)),
    ]
    dados = carregar_relacao_identificadores(*({"dataHoraAtualizacao": valor} for valor in datas))
    campo = dados.order("_registro").project("dataHoraAtualizacao")

    assert validacao._validar_timestamps(dados) is None

    assert campo.fetchall() == [(valor,) for valor in datas]
    assert [str(tipo) for tipo in campo.types] == ["VARCHAR"]


@pytest.mark.parametrize(
    "valor",
    [
        "",
        "0000-01-01 00:00:00",
        "10000-01-01 00:00:00",
        "1900-02-29 00:00:00",
        "2026-02-30 00:00:00",
        "2026-00-01 00:00:00",
        "2026-12-00 00:00:00",
        "2026-12-03 24:00:00",
        "2026-12-03 18:60:00",
        "2026-12-03 18:05:60",
        "2026-12-03 18:05:42.1234567",
        "2026-12-03 18:05:42.00000001",
        "2026-12-03 18:05:42.",
        "2026-12-03 18:05:42Z",
        "2026-12-03 18:05:42+00:00",
        "2026-12-03 18:05:42 UTC",
        "2026-12-03T18:05:42",
        "2026-12-03",
        "2026-2-3 8:05:42",
        " 2026-12-03 18:05:42",
        "2026-12-03 18:05:42 ",
        "2026-12-03 18:05:42\n",
        "２０２６-12-03 18:05:42",
    ],
)
def test_sem_timestamps_rejeita_fora_do_contrato(carregar_relacao_identificadores, valor: str) -> None:
    dados = carregar_relacao_identificadores({"dataHoraAtualizacao": valor})

    with pytest.raises(ValueError, match=r"timestamp inválido em dataHoraAtualizacao: 1 .* primeiro _registro: 1"):
        validacao._validar_timestamps(dados)


def test_sem_timestamps_diagnostica_null_e_formatos_permissivos(conexao, carregar_relacao_identificadores) -> None:
    valores_permissivos = ("2026-12-03", "2026-12-03 24:00:00", "2026-12-03 18:05:42.1234567")
    for valor in valores_permissivos:
        assert conexao.execute("SELECT TRY_CAST(? AS TIMESTAMP)", [valor]).fetchone()[0] is not None
    dados = carregar_relacao_identificadores(
        {}, {}, *({"dataHoraAtualizacao": valor} for valor in valores_permissivos)
    ).project("* REPLACE (CASE WHEN _registro = 2 THEN NULL ELSE dataHoraAtualizacao END AS dataHoraAtualizacao)")

    with pytest.raises(ValueError, match=r"dataHoraAtualizacao: 4 .* primeiro _registro: 2"):
        validacao._validar_timestamps(dados.order("_registro DESC"))


def test_sem_unicidade_aceita_chaves_distintas_e_ignora_registro_filtrado(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores(
        {"codigoItem": "0019"}, {"codigoItem": "0020"}, {"codigoItem": "19"}
    ).filter("_registro < 3")

    assert validacao._validar_unicidade(dados) is None

    assert dados.order("_registro").project("codigoItem").fetchall() == [("0019",), ("0020",)]


def test_sem_unicidade_conta_chaves_normalizadas_e_registros_envolvidos(
    conexao, carregar_relacao_identificadores
) -> None:
    dados = carregar_relacao_identificadores(
        {},
        {"codigoItem": "0042"},
        {"codigoItem": "0031"},
        {"codigoItem": "42"},
        {"codigoItem": "31"},
        {"codigoItem": "00042"},
    )
    valores = dados.order("_registro").fetchall()
    tipos = dados.types
    objetos = _objetos(conexao)

    with pytest.raises(
        ValueError, match=r"codigoItem: 2 chaves duplicadas, 5 registros envolvidos; primeiro _registro: 2"
    ):
        validacao._validar_unicidade(dados.order("_registro DESC"))

    assert dados.order("_registro").fetchall() == valores
    assert dados.types == tipos
    assert _objetos(conexao) == objetos


def test_sem_unicidade_rejeita_registros_identicos(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores({"codigoItem": "19"}, {"codigoItem": "19"})

    with pytest.raises(
        ValueError, match=r"codigoItem: 1 chaves duplicadas, 2 registros envolvidos; primeiro _registro: 1"
    ):
        validacao._validar_unicidade(dados)


def test_sem_hierarquia_aceita_entidades_repetidas_mesmo_com_nomes_diferentes(
    carregar_relacao_identificadores,
) -> None:
    dados = carregar_relacao_identificadores(
        {},
        {
            "codigoGrupo": "071",
            "codigoClasse": "07110",
            "codigoPdm": "0313",
            "nomeGrupo": "Outro nome",
            "nomeClasse": "Outro nome",
            "nomePdm": "Outro nome",
        },
        {"codigoClasse": "7111", "codigoPdm": "999"},
    )
    valores = dados.order("_registro").fetchall()

    assert validacao._validar_hierarquia(dados) is None

    assert dados.order("_registro").fetchall() == valores


@pytest.mark.parametrize(
    ("registros", "diagnostico"),
    [
        (
            ({}, {"codigoGrupo": "72", "codigoClasse": "07110", "codigoPdm": "314"}),
            "associação de codigoClasse com mais de um codigoGrupo",
        ),
        (
            ({}, {"codigoClasse": "7111", "codigoPdm": "00313"}),
            "associação de codigoPdm com mais de um codigoClasse",
        ),
    ],
)
def test_sem_hierarquia_rejeita_pais_distintos_apos_normalizacao(
    carregar_relacao_identificadores, registros: tuple, diagnostico: str
) -> None:
    dados = carregar_relacao_identificadores(*registros).order("_registro DESC")
    valores = dados.fetchall()

    with pytest.raises(ValueError, match=rf"{diagnostico}: 1 .* primeiro _registro: 1"):
        validacao._validar_hierarquia(dados)

    assert dados.fetchall() == valores


def test_sem_hierarquia_prioriza_classe_e_conta_entidades_em_conflito(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores(
        {"codigoClasse": "7200", "codigoGrupo": "72", "codigoPdm": "314"},
        {},
        {"codigoGrupo": "73", "codigoPdm": "0314"},
        {"codigoClasse": "07200", "codigoGrupo": "73", "codigoPdm": "0314"},
    )

    with pytest.raises(
        ValueError, match=r"associação de codigoClasse com mais de um codigoGrupo: 2 .* primeiro _registro: 1"
    ):
        validacao._validar_hierarquia(dados)


def test_sem_alertas_conta_codigos_normalizados_e_compara_nomes_brutos(
    conexao, carregar_relacao_identificadores
) -> None:
    dados = carregar_relacao_identificadores(
        {},
        {
            "codigoGrupo": "071",
            "codigoClasse": "7110",
            "codigoPdm": "0313",
            "nomeGrupo": "mobiliário",
            "nomeClasse": "Escritório ",
            "nomePdm": "Cadeira!",
        },
        {
            "codigoGrupo": "071",
            "codigoClasse": "7110",
            "codigoPdm": "00313",
            "nomeGrupo": "mobiliário",
            "nomeClasse": "Escritório ",
            "nomePdm": "Cadeira!",
        },
        {"codigoClasse": "7111", "codigoPdm": "999", "nomeClasse": "Outro"},
        {"codigoGrupo": "071", "codigoClasse": "07111", "codigoPdm": "0999", "nomeClasse": " Outro"},
    )
    valores = dados.order("_registro").fetchall()
    tipos = dados.types
    objetos = _objetos(conexao)

    assert validacao._calcular_alertas(dados) == {
        "nomes_divergentes_grupo": 1,
        "nomes_divergentes_classe": 2,
        "nomes_divergentes_pdm": 1,
        "prefixo_classe_divergente": 1,
    }

    assert dados.order("_registro").fetchall() == valores
    assert dados.types == tipos
    assert _objetos(conexao) == objetos


def test_sem_alertas_separa_codigos_diferentes_e_retornam_zeros(carregar_relacao_identificadores) -> None:
    dados = carregar_relacao_identificadores(
        {},
        {"codigoGrupo": "72", "codigoClasse": "7210", "codigoPdm": "314"},
        {"codigoGrupo": "071", "codigoClasse": "07110", "codigoPdm": "0313"},
    )

    assert validacao._calcular_alertas(dados) == {
        "nomes_divergentes_grupo": 0,
        "nomes_divergentes_classe": 0,
        "nomes_divergentes_pdm": 0,
        "prefixo_classe_divergente": 0,
    }


@pytest.fixture
def gravar_fotografia(tmp_path: Path):
    def gravar(*registros: dict[str, str]) -> Path:
        caminho = tmp_path / "fotografia.csv"
        with caminho.open("w", encoding="utf-8", newline="") as arquivo:
            escritor = csv.DictWriter(arquivo, fieldnames=CABECALHO, delimiter=";")
            escritor.writeheader()
            for ordinal, registro in enumerate(registros, start=19):
                base = dict(zip(CABECALHO, REGISTROS[0], strict=True))
                escritor.writerow({**base, "codigoItem": f"{ordinal:04}", **registro})
        return caminho

    return gravar


def test_sem_integracao_retorna_fotografia_bruta_e_alertas(conexao, gravar_fotografia) -> None:
    caminho = gravar_fotografia(
        {},
        dict(zip(CABECALHO, REGISTROS[1], strict=True)),
    )
    anterior = caminho.read_bytes()

    dados, alertas = validacao.validar_dados(conexao, caminho)

    assert dados.columns == ["_registro", *CABECALHO]
    assert [str(tipo) for tipo in dados.types] == ["BIGINT", *(["VARCHAR"] * len(CABECALHO))]
    assert dados.order("_registro").fetchall() == [(1, *REGISTROS[0]), (2, *REGISTROS[1])]
    assert alertas == {
        "nomes_divergentes_grupo": 1,
        "nomes_divergentes_classe": 0,
        "nomes_divergentes_pdm": 0,
        "prefixo_classe_divergente": 0,
    }
    assert {nome for _, _, nome in _objetos(conexao)} == {"catmat_bruto"}
    assert caminho.read_bytes() == anterior


def test_sem_integracao_propaga_falha_estrutural_e_preserva_objetos(conexao, tmp_path: Path) -> None:
    conexao.execute("CREATE TEMP VIEW preexistente AS SELECT 42 AS valor")
    objetos = _objetos(conexao)
    caminho = tmp_path / "invalido.csv"
    caminho.write_text("header;errado\n1;2", encoding="utf-8")

    with pytest.raises(ValueError, match="cabeçalho incompatível"):
        validacao.validar_dados(conexao, caminho)

    assert _objetos(conexao) == objetos
    assert conexao.execute("SELECT valor FROM preexistente").fetchone() == (42,)


@pytest.mark.parametrize(
    ("alteracoes", "diagnostico"),
    [
        ({"codigoItem": "0", "nomeGrupo": ""}, "identificador inválido em codigoItem"),
        ({"nomeGrupo": "", "codigoNcm": "1"}, "texto obrigatório inválido em nomeGrupo"),
        ({"codigoNcm": "1", "statusItem": "false"}, "NCM inválido em codigoNcm"),
        ({"statusItem": "false", "dataHoraAtualizacao": "x"}, "booleano inválido em statusItem"),
        ({"dataHoraAtualizacao": "x", "codigoItem": "00019"}, "timestamp inválido em dataHoraAtualizacao"),
        ({"codigoItem": "19", "codigoGrupo": "08"}, "codigoItem: 1 chaves duplicadas"),
        ({"codigoGrupo": "08"}, "associação de codigoClasse com mais de um codigoGrupo"),
    ],
)
def test_sem_integracao_prioriza_regras_e_limpa_fotografia_rejeitada(
    conexao, gravar_fotografia, alteracoes: dict[str, str], diagnostico: str
) -> None:
    conexao.execute("CREATE TEMP TABLE preexistente AS SELECT 42 AS valor")
    objetos = _objetos(conexao)
    caminho = gravar_fotografia({}, alteracoes)
    anterior = caminho.read_bytes()

    with pytest.raises(ValueError, match=diagnostico):
        validacao.validar_dados(conexao, caminho)

    assert _objetos(conexao) == objetos
    assert conexao.execute("SELECT valor FROM preexistente").fetchone() == (42,)
    assert caminho.read_bytes() == anterior
    dados, _ = validacao.validar_dados(conexao, gravar_fotografia({}))
    assert dados.project("codigoItem").fetchall() == [("0019",)]


def test_sem_integracao_preserva_fotografia_anterior_em_colisao(conexao, gravar_fotografia) -> None:
    caminho = gravar_fotografia({})
    anterior = validacao.carregar_dados_brutos(conexao, caminho)
    valores = anterior.fetchall()
    objetos = _objetos(conexao)

    with pytest.raises(ValueError, match="Já existe um objeto com o nome catmat_bruto"):
        validacao.validar_dados(conexao, caminho)

    assert anterior.fetchall() == valores
    assert _objetos(conexao) == objetos


def test_sem_integracao_preserva_erro_original_se_limpeza_falhar(conexao, gravar_fotografia, monkeypatch) -> None:
    executar = duckdb.DuckDBPyConnection.execute

    def executar_com_falha(self, sql, *args, **kwargs):
        if sql == "DROP TABLE temp.main.catmat_bruto":
            raise duckdb.IOException("falha simulada ao limpar")
        return executar(self, sql, *args, **kwargs)

    monkeypatch.setattr(duckdb.DuckDBPyConnection, "execute", executar_com_falha)
    caminho = gravar_fotografia({"codigoNcm": "1"})

    with pytest.raises(ValueError, match="NCM inválido em codigoNcm") as rejeicao:
        validacao.validar_dados(conexao, caminho)

    assert any("falha simulada ao limpar" in nota for nota in rejeicao.value.__notes__)
