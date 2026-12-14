import csv
from pathlib import Path

CABECALHO_ESPERADO = (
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


def validar_csv(caminho: Path) -> int:
    """Valida o cabeçalho e a largura dos registros do CSV CATMAT.

    Retorna a quantidade de registros de dados, excluindo o cabeçalho.
    Lança ValueError para conteúdo estruturalmente inválido e propaga OSError,
    incluindo FileNotFoundError e PermissionError.

    A leitura preserva o arquivo original e não valida os valores dos campos.
    """
    with caminho.open(encoding="utf-8-sig", newline="") as arquivo:
        leitor = csv.reader(arquivo, delimiter=";", strict=True)
        try:
            cabecalho = next(leitor, None)
            if cabecalho is None:
                raise ValueError("CSV vazio")
            if len(cabecalho) != len(set(cabecalho)):
                raise ValueError("CSV com colunas duplicadas no cabeçalho")
            if tuple(cabecalho) != CABECALHO_ESPERADO:
                raise ValueError("CSV com cabeçalho incompatível com as 12 colunas esperadas do CATMAT")

            total_colunas = len(cabecalho)
            quantidade = 0
            for registro in leitor:
                if len(registro) != total_colunas:
                    raise ValueError(
                        f"CSV inválido na linha {leitor.line_num}: "
                        f"esperados {total_colunas} campos, encontrados {len(registro)}"
                    )
                quantidade += 1
        except UnicodeDecodeError as erro:
            raise ValueError("CSV com codificação inválida. Esperado UTF-8") from erro
        except csv.Error as erro:
            raise ValueError(f"CSV inválido na linha {leitor.line_num}: {erro}") from erro

    if quantidade == 0:
        raise ValueError("CSV sem registros de dados")

    return quantidade
