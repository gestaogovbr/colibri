import csv
from pathlib import Path
from uuid import uuid4

import duckdb
import pyarrow as pa

from ingestion.catmats.snapshot import CABECALHO_ESPERADO, validar_csv

_TAMANHO_LOTE = 8192
_SCHEMA_ARROW = pa.schema([("_registro", pa.int64()), *((coluna, pa.string()) for coluna in CABECALHO_ESPERADO)])


def _inserir_lote(
    conexao: duckdb.DuckDBPyConnection,
    nome_arrow: str,
    lote: list[tuple[int | str, ...]],
) -> None:
    valores_por_coluna = zip(*lote, strict=True)
    colunas = [
        pa.array(valores, type=campo.type) for campo, valores in zip(_SCHEMA_ARROW, valores_por_coluna, strict=True)
    ]
    tabela = pa.Table.from_arrays(colunas, schema=_SCHEMA_ARROW)
    conexao.register(nome_arrow, tabela)
    conexao.execute(f'INSERT INTO catmat_bruto SELECT * FROM "{nome_arrow}"')
    conexao.unregister(nome_arrow)


def _carregar_csv(conexao: duckdb.DuckDBPyConnection, caminho: Path, nome_arrow: str) -> None:
    with caminho.open(encoding="utf-8-sig", newline="") as arquivo:
        leitor = csv.reader(arquivo, delimiter=";", strict=True)
        try:
            cabecalho = next(leitor, [])
            if tuple(cabecalho) != CABECALHO_ESPERADO:
                raise ValueError("CSV com cabeçalho incompatível durante a carga")
            lote = []
            for ordinal, registro in enumerate(leitor, start=1):
                if len(registro) != len(CABECALHO_ESPERADO):
                    raise ValueError(
                        f"CSV inválido na linha {leitor.line_num}: "
                        f"esperados {len(CABECALHO_ESPERADO)} campos, encontrados {len(registro)}"
                    )
                lote.append((ordinal, *registro))
                if len(lote) == _TAMANHO_LOTE:
                    _inserir_lote(conexao, nome_arrow, lote)
                    lote.clear()
            if lote:
                _inserir_lote(conexao, nome_arrow, lote)
        except UnicodeDecodeError as erro:
            raise ValueError("CSV com codificação inválida. Esperado UTF-8") from erro
        except csv.Error as erro:
            raise ValueError(f"CSV inválido na linha {leitor.line_num}: {erro}") from erro


def carregar_dados_brutos(
    conexao: duckdb.DuckDBPyConnection,
    caminho: Path,
) -> duckdb.DuckDBPyRelation:
    """Materializa um CSV estruturalmente válido na tabela temporária catmat_bruto.

    Os campos permanecem como texto, sem validação semântica. Use uma conexão
    dedicada, sem transação ativa, e mantenha-a aberta enquanto usar a relação.
    O arquivo deve permanecer estável entre a validação estrutural e a carga.

    O chamador deve fechar a conexão e descartá-la se o rollback ou a limpeza
    do registro Arrow falhar.
    """
    esperados = validar_csv(caminho)
    # No DuckDB 1.4.5, os dois SELECTs em autocommit têm IDs distintos.
    # O teste de transação ativa deve ser executado ao atualizar o DuckDB.
    consulta_transacao = "SELECT current_transaction_id()"
    if conexao.execute(consulta_transacao).fetchone() == conexao.execute(consulta_transacao).fetchone():
        raise ValueError("A carga do CATMAT exige uma conexão sem transação ativa")

    nome_arrow = f"_catmat_lote_{uuid4().hex}"
    colisao = conexao.execute(
        "SELECT table_name FROM information_schema.tables WHERE lower(table_name) IN (?, ?) LIMIT 1",
        ["catmat_bruto", nome_arrow],
    ).fetchone()
    if colisao is not None:
        raise ValueError(f"Já existe um objeto com o nome {colisao[0]} na conexão")

    colunas = ", ".join(f'"{coluna}" VARCHAR' for coluna in CABECALHO_ESPERADO)
    conexao.execute("BEGIN TRANSACTION")
    try:
        conexao.execute(f"CREATE TEMP TABLE catmat_bruto (_registro BIGINT, {colunas})")
        _carregar_csv(conexao, caminho, nome_arrow)
        (carregados,) = conexao.execute("SELECT count(*) FROM catmat_bruto").fetchone()
        if carregados != esperados:
            raise ValueError(f"CSV com contagem divergente: esperados {esperados}, carregados {carregados}")
        conexao.commit()
    except BaseException as erro:
        try:
            conexao.rollback()
        except Exception as falha:
            erro.add_note(f"Falha ao desfazer a carga do CATMAT: {falha}")
        try:
            conexao.unregister(nome_arrow)
        except Exception as falha:
            erro.add_note(f"Falha ao remover o registro Arrow da carga: {falha}")
        raise
    return conexao.table("catmat_bruto")


def _validar_identificadores(dados: duckdb.DuckDBPyRelation) -> None:
    """Exige dígitos ASCII e valor entre 1 e 2147483647 nos identificadores.

    Levanta ValueError para a primeira coluna inválida na ordem do contrato.
    Preserva os valores brutos, inclusive os zeros à esquerda.
    """
    for campo in ("codigoGrupo", "codigoClasse", "codigoPdm", "codigoItem"):
        predicado = (
            f"{campo} IS NULL "
            f"OR NOT regexp_full_match({campo}, '[0-9]+') "
            f"OR TRY_CAST({campo} AS INTEGER) IS NULL "
            f"OR TRY_CAST({campo} AS INTEGER) <= 0"
        )
        invalidos, primeiro = dados.filter(predicado).aggregate("count(*), min(_registro)").fetchone()
        if invalidos:
            raise ValueError(
                f"identificador inválido em {campo}: {invalidos} registros inválidos; primeiro _registro: {primeiro}"
            )


def _validar_textos_obrigatorios(dados: duckdb.DuckDBPyRelation) -> None:
    """Valida o preenchimento dos campos textuais obrigatórios do CATMAT.

    Rejeita NULL, strings vazias e textos compostos só por Unicode White_Space.
    Zero-width space (U+200B), BOM (U+FEFF) e controles U+001C a U+001F
    estão fora desse conjunto. A regra não avalia qualidade linguística.
    Preserva integralmente os valores brutos e levanta ValueError para a
    primeira coluna inválida na ordem do contrato.
    """
    padrao = r"[\x09-\x0d\x{0085}\p{Z}]*"
    for campo in ("nomeGrupo", "nomeClasse", "nomePdm", "descricaoItem"):
        predicado = f"{campo} IS NULL OR regexp_full_match({campo}, '{padrao}')"
        invalidos, primeiro = dados.filter(predicado).aggregate("count(*), min(_registro)").fetchone()
        if invalidos:
            raise ValueError(
                f"texto obrigatório inválido em {campo}: {invalidos} registros inválidos; "
                f"primeiro _registro: {primeiro}"
            )


def _validar_ncm(dados: duckdb.DuckDBPyRelation) -> None:
    """Valida o formato do NCM opcional e preserva o texto bruto."""
    predicado = (
        "codigoNcm IS NULL OR (length(codigoNcm) <> 0 AND NOT regexp_full_match(codigoNcm, '[0-9]{2}|[0-9]{4,8}'))"
    )
    invalidos, primeiro = dados.filter(predicado).aggregate("count(*), min(_registro)").fetchone()
    if invalidos:
        raise ValueError(f"NCM inválido em codigoNcm: {invalidos} registros inválidos; primeiro _registro: {primeiro}")


def _validar_booleanos(dados: duckdb.DuckDBPyRelation) -> None:
    """Aceita grafias booleanas exatas e preserva a ausência como texto vazio."""
    for campo, padrao in (("aplicaMargemPreferencia", "(True|False)?"), ("statusItem", "True|False")):
        predicado = f"{campo} IS NULL OR NOT regexp_full_match({campo}, '{padrao}')"
        invalidos, primeiro = dados.filter(predicado).aggregate("count(*), min(_registro)").fetchone()
        if invalidos:
            raise ValueError(
                f"booleano inválido em {campo}: {invalidos} registros inválidos; primeiro _registro: {primeiro}"
            )


def _validar_timestamps(dados: duckdb.DuckDBPyRelation) -> None:
    """Exige um horário de calendário representável sem perda em microssegundos."""
    padrao = r"[0-9]{4}-[0-9]{2}-[0-9]{2} ([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]([.][0-9]{1,6}0*)?"
    predicado = (
        "dataHoraAtualizacao IS NULL "
        f"OR NOT regexp_full_match(dataHoraAtualizacao, '{padrao}') "
        "OR starts_with(dataHoraAtualizacao, '0000-') "
        "OR TRY_CAST(dataHoraAtualizacao AS TIMESTAMP) IS NULL"
    )
    invalidos, primeiro = dados.filter(predicado).aggregate("count(*), min(_registro)").fetchone()
    if invalidos:
        raise ValueError(
            f"timestamp inválido em dataHoraAtualizacao: {invalidos} registros inválidos; "
            f"primeiro _registro: {primeiro}"
        )


def _validar_unicidade(dados: duckdb.DuckDBPyRelation) -> None:
    """Rejeita itens com a mesma chave numérica após validar os identificadores.

    O diagnóstico conta as chaves repetidas, todos os registros dessas chaves
    e o menor ordinal entre eles.
    """
    chaves = dados.project("CAST(codigoItem AS INTEGER) AS item, _registro")
    duplicadas = chaves.aggregate("count(*) AS total, min(_registro) AS primeiro", "item").filter("total > 1")
    chaves_duplicadas, registros, primeiro = duplicadas.aggregate("count(*), sum(total), min(primeiro)").fetchone()
    if chaves_duplicadas:
        raise ValueError(
            f"codigoItem: {chaves_duplicadas} chaves duplicadas, {registros} registros envolvidos; "
            f"primeiro _registro: {primeiro}"
        )


def _validar_hierarquia(dados: duckdb.DuckDBPyRelation) -> None:
    """Exige um único grupo por classe e uma única classe por PDM, por código numérico."""
    for filho, pai in (("codigoClasse", "codigoGrupo"), ("codigoPdm", "codigoClasse")):
        codigos = dados.project(f"CAST({filho} AS INTEGER) AS filho, CAST({pai} AS INTEGER) AS pai, _registro")
        conflitos = codigos.aggregate("count(DISTINCT pai) AS pais, min(_registro) AS primeiro", "filho").filter(
            "pais > 1"
        )
        afetados, primeiro = conflitos.aggregate("count(*), min(primeiro)").fetchone()
        if afetados:
            raise ValueError(
                f"associação de {filho} com mais de um {pai}: {afetados} códigos em conflito; "
                f"primeiro _registro: {primeiro}"
            )


def _calcular_alertas(dados: duckdb.DuckDBPyRelation) -> dict[str, int]:
    """Conta códigos numéricos distintos afetados por cada alerta.

    Para nomes, compara os bytes do texto bruto. Para prefixos, conta classes
    que tenham ao menos um registro cujo código bruto não começa com o código
    bruto do grupo.
    """
    alertas = {}
    for sufixo in ("Grupo", "Classe", "Pdm"):
        nomes = dados.project(f"CAST(codigo{sufixo} AS INTEGER) AS codigo, encode(nome{sufixo}) AS nome")
        divergentes = nomes.aggregate("count(DISTINCT nome) AS nomes", "codigo").filter("nomes > 1")
        (afetados,) = divergentes.aggregate("count(*)").fetchone()
        alertas[f"nomes_divergentes_{sufixo.lower()}"] = afetados

    prefixos = dados.filter("NOT starts_with(codigoClasse, codigoGrupo)")
    (afetados,) = prefixos.aggregate("count(DISTINCT CAST(codigoClasse AS INTEGER))").fetchone()
    alertas["prefixo_classe_divergente"] = afetados
    return alertas


def validar_dados(
    conexao: duckdb.DuckDBPyConnection,
    caminho: Path,
) -> tuple[duckdb.DuckDBPyRelation, dict[str, int]]:
    """Valida uma fotografia do CATMAT e retorna a relação bruta e os alertas.

    Use uma conexão dedicada, sem transação ativa. O chamador é responsável
    pela conexão e deve mantê-la aberta enquanto usar a relação. Em caso de
    sucesso, a tabela catmat_bruto permanece temporária nessa conexão.

    Uma rejeição semântica remove somente a tabela criada por esta chamada.
    Se a limpeza falhar, o erro original recebe uma nota e a conexão deve
    ser fechada e descartada.
    """
    dados = carregar_dados_brutos(conexao, caminho)
    try:
        _validar_identificadores(dados)
        _validar_textos_obrigatorios(dados)
        _validar_ncm(dados)
        _validar_booleanos(dados)
        _validar_timestamps(dados)
        _validar_unicidade(dados)
        _validar_hierarquia(dados)
        alertas = _calcular_alertas(dados)
    except BaseException as erro:
        try:
            conexao.execute("DROP TABLE temp.main.catmat_bruto")
        except Exception as falha:
            erro.add_note(f"Falha ao remover a tabela temporária do CATMAT após rejeição: {falha}")
        raise
    return dados, alertas
