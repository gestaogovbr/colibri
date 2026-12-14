import csv
from pathlib import Path

import pytest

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
REGISTRO = (
    "71",
    "Mobiliário",
    "7110",
    "Escritório",
    "313",
    "Cadeira",
    "19",
    'Peça; acabamento "azul"\nSegunda linha',
    "",
    "",
    "2026-12-03 18:05:42",
    "True",
)


def _gravar_csv(
    caminho: Path,
    cabecalho: tuple[str, ...],
    registros: list[tuple[str, ...]],
    *,
    encoding: str = "utf-8",
    delimitador: str = ";",
) -> None:
    with caminho.open("w", encoding=encoding, newline="") as arquivo:
        escritor = csv.writer(arquivo, delimiter=delimitador)
        escritor.writerow(cabecalho)
        escritor.writerows(registros)


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
def test_csv_valido_conta_registros_sem_alterar_original(tmp_path: Path, encoding: str) -> None:
    caminho = tmp_path / "catmat.csv"
    # A chave repetida é válida para esta checagem exclusivamente estrutural.
    _gravar_csv(caminho, CABECALHO, [REGISTRO, REGISTRO], encoding=encoding)
    original = caminho.read_bytes()

    assert validar_csv(caminho) == 2
    assert caminho.read_bytes() == original


@pytest.mark.parametrize(
    "cabecalho",
    [
        CABECALHO[:-1],
        (*CABECALHO, "extra"),
        (*CABECALHO[:-1], "status"),
        (*CABECALHO[:-1], CABECALHO[0]),
        (*CABECALHO[1:], CABECALHO[0]),
    ],
    ids=["ausente", "extra", "renomeada", "duplicada", "reordenada"],
)
def test_rejeita_cabecalho_incompativel(tmp_path: Path, cabecalho: tuple[str, ...]) -> None:
    caminho = tmp_path / "catmat.csv"
    _gravar_csv(caminho, cabecalho, [REGISTRO])

    with pytest.raises(ValueError, match="cabeçalho"):
        validar_csv(caminho)


@pytest.mark.parametrize("registro", [REGISTRO[:-1], (*REGISTRO, "extra")], ids=["curto", "longo"])
def test_rejeita_registro_com_largura_incorreta(tmp_path: Path, registro: tuple[str, ...]) -> None:
    caminho = tmp_path / "catmat.csv"
    _gravar_csv(caminho, CABECALHO, [registro])

    with pytest.raises(ValueError, match="campos"):
        validar_csv(caminho)


@pytest.mark.parametrize(
    "linha",
    [
        '71;Mobiliário;7110;Escritório;313;Cadeira;19;"Peça\n',
        '71;Mobiliário;7110;Escritório;313;Cadeira;19;"Peça"resto;;;;True\n',
    ],
    ids=["aspas-abertas", "texto-apos-fechamento"],
)
def test_rejeita_sintaxe_invalida_de_aspas(tmp_path: Path, linha: str) -> None:
    caminho = tmp_path / "catmat.csv"
    _gravar_csv(caminho, CABECALHO, [])
    with caminho.open("a", encoding="utf-8", newline="") as arquivo:
        arquivo.write(linha)

    with pytest.raises(ValueError, match="CSV"):
        validar_csv(caminho)


def test_arquivo_inexistente_preserva_file_not_found(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        validar_csv(tmp_path / "catmat.csv")


def test_rejeita_arquivo_com_zero_bytes(tmp_path: Path) -> None:
    caminho = tmp_path / "catmat.csv"
    caminho.touch()

    with pytest.raises(ValueError, match="vazio"):
        validar_csv(caminho)


def test_rejeita_arquivo_so_com_cabecalho(tmp_path: Path) -> None:
    caminho = tmp_path / "catmat.csv"
    _gravar_csv(caminho, CABECALHO, [])

    with pytest.raises(ValueError, match="registro"):
        validar_csv(caminho)


def test_rejeita_codificacao_utf8_invalida(tmp_path: Path) -> None:
    caminho = tmp_path / "catmat.csv"
    _gravar_csv(caminho, CABECALHO, [REGISTRO])
    caminho.write_bytes(caminho.read_bytes().replace(b"Pe\xc3\xa7a", b"Pe\xffa", 1))

    with pytest.raises(ValueError, match="UTF-8"):
        validar_csv(caminho)


def test_rejeita_delimitador_virgula(tmp_path: Path) -> None:
    caminho = tmp_path / "catmat.csv"
    _gravar_csv(caminho, CABECALHO, [REGISTRO], delimitador=",")

    with pytest.raises(ValueError, match="cabeçalho"):
        validar_csv(caminho)


def test_rejeita_linha_vazia_fora_de_campo_citado(tmp_path: Path) -> None:
    caminho = tmp_path / "catmat.csv"
    _gravar_csv(caminho, CABECALHO, [REGISTRO, (), REGISTRO])

    with pytest.raises(ValueError, match="campos"):
        validar_csv(caminho)


def test_aceita_ultimo_registro_sem_quebra_de_linha(tmp_path: Path) -> None:
    caminho = tmp_path / "catmat.csv"
    _gravar_csv(caminho, CABECALHO, [REGISTRO])
    caminho.write_bytes(caminho.read_bytes().removesuffix(b"\r\n"))

    assert validar_csv(caminho) == 1


def test_aceita_aspas_literais_em_campo_sem_delimitacao(tmp_path: Path) -> None:
    caminho = tmp_path / "catmat.csv"
    # O csv.reader aceita aspas literais no meio de um campo sem aspas externas.
    registro = (*REGISTRO[:7], 'Peça "azul"', *REGISTRO[8:])
    caminho.write_text(";".join(CABECALHO) + "\n" + ";".join(registro) + "\n", encoding="utf-8")

    assert validar_csv(caminho) == 1
