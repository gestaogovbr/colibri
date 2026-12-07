import os
from datetime import datetime
from zoneinfo import ZoneInfo

import boto3
import click
from botocore.exceptions import ClientError
from rich import box
from rich.console import Console
from rich.padding import Padding
from rich.panel import Panel
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.table import Table
from rich.text import Text

import utils.backup_lake as bk
from utils.backup_lake import TAGS_PIPELINES
from utils.carregar_segredo import carregar_segredo
from utils.constantes import (
    CATALOGO_LOCAL,
    NOME_SEGREDO_DESENVOLVEDOR,
    NOME_SEGREDO_VISUALIZADOR,
)

console = Console()
FUSO = ZoneInfo("America/Sao_Paulo")

NOME = "colibri"
SUBTITULO = "Lakehouse e orquestrador de pipelines"

# Paleta do colibri: verde + azul
VERDE = "#2ee6a6"
AZUL = "#1e9bff"
VERDE_RGB = (46, 230, 166)
AZUL_RGB = (30, 155, 255)

BANNER = r"""

 $$$$$$\            $$\ $$\ $$\                 $$\ 
$$  __$$\           $$ |\__|$$ |                \__|
$$ /  \__| $$$$$$\  $$ |$$\ $$$$$$$\   $$$$$$\  $$\ 
$$ |      $$  __$$\ $$ |$$ |$$  __$$\ $$  __$$\ $$ |
$$ |      $$ /  $$ |$$ |$$ |$$ |  $$ |$$ |  \__|$$ |
$$ |  $$\ $$ |  $$ |$$ |$$ |$$ |  $$ |$$ |      $$ |
\$$$$$$  |\$$$$$$  |$$ |$$ |$$$$$$$  |$$ |      $$ |
 \______/  \______/ \__|\__|\_______/ \__|      \__|
"""


def _mistura(ini, fim, p):
    """Interpola duas cores RGB (p de 0.0 a 1.0) e devolve em hex"""
    r, g, b = (round(ini[i] + (fim[i] - ini[i]) * p) for i in range(3))
    return f"#{r:02x}{g:02x}{b:02x}"


def _gradiente_v(linhas, ini, fim):
    """Gradiente vertical: cada linha recebe uma cor entre `ini` e `fim`"""
    texto = Text(no_wrap=True)
    n = max(len(linhas) - 1, 1)
    for i, linha in enumerate(linhas):
        texto.append(linha + "\n", style=f"bold {_mistura(ini, fim, i / n)}")
    return texto


def _gradiente_h(s, ini, fim):
    """Gradiente horizontal: cada caractere recebe uma cor entre `ini` e `fim`"""
    texto = Text(no_wrap=True)
    n = max(len(s) - 1, 1)
    for i, ch in enumerate(s):
        texto.append(ch, style=f"bold {_mistura(ini, fim, i / n)}")
    return texto


class ColibriGroup(click.Group):
    """Grupo Click que mantém o mesmo cabeçalho (banner + comandos) em todos os menus"""

    def list_commands(self, ctx):
        # Mantém a ordem de definição em vez da ordem alfabética padrão do Click
        return list(self.commands)

    def _banner(self):
        # Linhas da arte sem espaços à direita (para o centro ficar correto).
        linhas = [linha.rstrip() for linha in BANNER.splitlines() if linha.strip()]
        largura = max((len(linha) for linha in linhas), default=0)

        # Se o banner não couber na janela atual, usa um título compacto que não quebra
        if console.size.width < largura:
            return _gradiente_h(NOME, VERDE_RGB, AZUL_RGB), len(NOME)

        return _gradiente_v(linhas, VERDE_RGB, AZUL_RGB), largura

    def format_help(self, ctx, formatter):
        # Na raiz usa o subtítulo global; nos subgrupos, a própria docstring do grupo
        subtitulo = SUBTITULO if ctx.parent is None else (self.help or "").strip()

        # Tabela construída primeiro para medir a largura e calcular o recuo do banner
        tabela = Table(
            box=box.ROUNDED,
            show_header=False,
            border_style=AZUL,
            padding=(0, 2),
            title="Comandos",
            title_style=f"bold {VERDE}",
        )
        tabela.add_column(style=f"bold {VERDE}", no_wrap=True)
        tabela.add_column(style="white")
        for nome in self.list_commands(ctx):
            tabela.add_row(nome, self.get_command(ctx, nome).get_short_help_str())

        largura_tabela = console.measure(tabela).maximum
        banner, largura = self._banner()
        regua = "-" * min(largura, console.size.width)
        left_pad = max(0, (largura_tabela - largura) // 2)

        console.print()
        console.print(Padding(banner, (0, 0, 0, left_pad)))
        console.print(Padding(_gradiente_h(regua, VERDE_RGB, AZUL_RGB), (0, 0, 0, left_pad)))
        if subtitulo:
            sub_pad = max(0, (largura_tabela - len(subtitulo)) // 2)
            console.print(Padding(Text(subtitulo, style="italic dim"), (0, 0, 0, sub_pad)))
        console.print()
        console.print(tabela)
        console.print()

        # Dica de uso
        dica = Text(no_wrap=True)
        dica.append("Use ", style="dim")
        dica.append(f"{ctx.command_path} <comando> --help", style=AZUL)
        dica.append(" para ver as opções.", style="dim")
        dica_str = f"Use {ctx.command_path} <comando> --help para ver as opções."
        dica_pad = max(0, (largura_tabela - len(dica_str)) // 2)
        console.print(Padding(dica, (0, 0, 0, dica_pad)))


def _cliente(nome_segredo: str):
    c = carregar_segredo(nome_segredo)
    return boto3.client(
        "s3",
        endpoint_url=c["endpoint"],
        aws_access_key_id=c["access_key"],
        aws_secret_access_key=c["secret_key"],
        region_name="auto",
    )


def _tamanho(bytes: int) -> str:
    for unit in ["B", "KB", "MB", "GB"]:
        if bytes < 1024:
            return f"{bytes:.1f} {unit}"
        bytes /= 1024
    return f"{bytes:.1f} TB"


def _cor_tamanho(bytes: int) -> str:
    if bytes < 1_000_000:
        return "green"
    if bytes < 100_000_000:
        return "yellow"
    return "red"


def _tabela_dados(*colunas):
    """Tabela de dados com o tema verde/azul. Cada item: nome ou (nome, kwargs)"""
    tabela = Table(box=box.ROUNDED, header_style=f"bold {VERDE}", border_style=AZUL)
    for coluna in colunas:
        if isinstance(coluna, tuple):
            tabela.add_column(coluna[0], **coluna[1])
        else:
            tabela.add_column(coluna)
    return tabela


@click.group(cls=ColibriGroup)
def cli():
    """Lakehouse e orquestrador de pipelines"""
    pass


@cli.group(cls=ColibriGroup)
def lake():
    """Explora o catálogo e executa queries SQL"""
    pass


@cli.group(cls=ColibriGroup)
def pipeline():
    """Orquestra os pipelines de ingestão"""
    pass


@cli.group(cls=ColibriGroup)
def bucket():
    """Gerencia arquivos no object storage (R2)"""
    pass


@bucket.command("list")
@click.argument("bucket_name")
@click.option("--segredo", default=NOME_SEGREDO_DESENVOLVEDOR, show_default=True)
@click.option("--prefixo", default="", help="Filtrar por prefixo")
def listar(bucket_name: str, segredo: str, prefixo: str):
    """Lista arquivos no bucket"""
    s3 = _cliente(segredo)

    with Progress(
        SpinnerColumn(style=VERDE),
        TextColumn(f"[{AZUL}]Buscando arquivos..."),
        transient=True,
    ) as p:
        p.add_task("")
        paginator = s3.get_paginator("list_objects_v2")
        objetos = [
            obj for page in paginator.paginate(Bucket=bucket_name, Prefix=prefixo) for obj in page.get("Contents", [])
        ]

    if not objetos:
        console.print(
            Panel(
                f"[yellow]Bucket [bold]{bucket_name}[/bold] vazio.[/yellow]",
                border_style="yellow",
            )
        )
        return

    tabela = _tabela_dados(
        ("Arquivo", {"style": "white", "no_wrap": False, "ratio": 3}),
        ("Tamanho", {"justify": "right", "ratio": 1}),
        ("Modificado", {"style": "dim", "ratio": 1}),
    )

    total_bytes = 0
    for obj in objetos:
        size = obj["Size"]
        total_bytes += size
        modificado = obj["LastModified"].astimezone(FUSO).strftime("%Y-%m-%d %H:%M")
        tabela.add_row(
            obj["Key"],
            f"[{_cor_tamanho(size)}]{_tamanho(size)}[/]",
            modificado,
        )

    console.print(tabela)
    console.print(
        f"  [dim]{len(objetos)} arquivo(s)[/dim]  [{AZUL}]•[/]  "
        f"[bold]{_tamanho(total_bytes)}[/bold] total  [{AZUL}]•[/]  "
        f"[dim]bucket:[/dim] [{AZUL}]{bucket_name}[/]"
    )


@bucket.command("delete")
@click.argument("arquivo")
@click.argument("bucket_name")
@click.option("--segredo", default=NOME_SEGREDO_DESENVOLVEDOR, show_default=True)
def deletar(arquivo: str, bucket_name: str, segredo: str):
    """Remove um arquivo do bucket"""
    s3 = _cliente(segredo)
    try:
        s3.head_object(Bucket=bucket_name, Key=arquivo)
    except ClientError:
        console.print(f"[red]x[/red] Arquivo não encontrado: [bold]{arquivo}[/bold]")
        return

    s3.delete_object(Bucket=bucket_name, Key=arquivo)
    console.print(f"[{VERDE}]+[/] Deletado: [bold]{arquivo}[/bold]")


@bucket.command("purge")
@click.argument("bucket_name")
@click.option("--segredo", default=NOME_SEGREDO_DESENVOLVEDOR, show_default=True)
@click.option("--prefixo", default="", help="Limitar a um prefixo")
@click.confirmation_option(prompt="!  Isso vai deletar todos os objetos. Confirma?")
def deletar_tudo(bucket_name: str, segredo: str, prefixo: str):
    """Remove todos os arquivos do bucket (ou de um prefixo)"""
    s3 = _cliente(segredo)
    paginator = s3.get_paginator("list_objects_v2")
    objetos = [
        {"Key": obj["Key"]}
        for page in paginator.paginate(Bucket=bucket_name, Prefix=prefixo)
        for obj in page.get("Contents", [])
    ]

    if not objetos:
        console.print("[yellow]Nenhum arquivo encontrado.[/yellow]")
        return

    with Progress(
        SpinnerColumn(style="red"),
        TextColumn(f"[red]Deletando {len(objetos)} arquivo(s)..."),
        transient=True,
    ) as p:
        p.add_task("")
        for i in range(0, len(objetos), 1000):
            s3.delete_objects(Bucket=bucket_name, Delete={"Objects": objetos[i : i + 1000]})

    console.print(f"[{VERDE}]+[/] [bold]{len(objetos)}[/bold] arquivo(s) deletado(s) de [{AZUL}]{bucket_name}[/]")


@bucket.command("download")
@click.argument("arquivo")
@click.argument("bucket_name")
@click.option("--segredo", default=NOME_SEGREDO_DESENVOLVEDOR, show_default=True)
@click.option("--destino", default=None, help="Caminho local de destino (padrao: ./<arquivo>)")
def download(arquivo: str, bucket_name: str, segredo: str, destino: str | None):
    """Baixa um arquivo do bucket"""
    s3 = _cliente(segredo)
    nome_arquivo = os.path.basename(arquivo)
    if destino is None:
        destino = os.path.join(bucket_name, arquivo)
    elif os.path.isdir(destino):
        destino = os.path.join(destino, nome_arquivo)
    os.makedirs(os.path.dirname(destino) or ".", exist_ok=True)
    try:
        s3.download_file(bucket_name, arquivo, destino)
        tamanho = os.path.getsize(destino)
        console.print(f"[{VERDE}]+[/] Salvo em: [bold]{destino}[/bold] [dim]({_tamanho(tamanho)})[/dim]")
    except ClientError:
        console.print(f"[red]x[/red] Arquivo não encontrado: [bold]{arquivo}[/bold]")


@bucket.command("upload")
@click.argument("caminho_arquivo")
@click.argument("bucket_name")
@click.option("--segredo", default=NOME_SEGREDO_DESENVOLVEDOR, show_default=True)
@click.option(
    "--chave",
    default=None,
    help="Nome no bucket (padrão: nome do arquivo com timestamp)",
)
def upload(caminho_arquivo: str, bucket_name: str, segredo: str, chave: str | None):
    """Faz upload de um arquivo para o bucket"""
    if not os.path.exists(caminho_arquivo):
        console.print(f"[red]x[/red] Arquivo não encontrado: [bold]{caminho_arquivo}[/bold]")
        return

    if chave is None:
        nome, ext = os.path.splitext(os.path.basename(caminho_arquivo))
        ts = datetime.now(FUSO).strftime("%Y-%m-%d-%H%M%S")
        chave = f"{nome}_{ts}{ext}"

    tamanho = os.path.getsize(caminho_arquivo)
    s3 = _cliente(segredo)

    with Progress(
        SpinnerColumn(style=VERDE),
        TextColumn(f"[{AZUL}]Enviando {_tamanho(tamanho)}..."),
        transient=True,
    ) as p:
        p.add_task("")
        with open(caminho_arquivo, "rb") as f:
            s3.upload_fileobj(f, bucket_name, chave)

    console.print(f"[{VERDE}]+[/] Enviado: [bold]{chave}[/bold] [dim]({_tamanho(tamanho)})[/dim]")


def _conectar_lake(bucket: str, segredo: str):
    import utils.ducklake as dl

    caminho_meta = f"s3://{bucket}/meta.ducklake"
    data_path = f"s3://{bucket}/lake/"
    return dl.conectar(caminho_meta, data_path, segredo)


def _config_target(target: str):
    """Configuração do target do dbt para backup no catálogo local (nunca em um catálogo remoto)."""
    import utils.abrir_lake_local as local

    config = local.carregar_config_target(local.PASTA_PROFILES, local.PROFILE_PADRAO, target)
    if "://" in config.catalogo:
        raise click.ClickException(
            f"O catálogo do target '{target}' é remoto ({config.catalogo}); --target só aceita catálogo local. "
            "Para escrever no catálogo de um bucket, use --bucket."
        )
    if config.alias != "lake":
        raise click.ClickException(
            f"O backup espera o catálogo anexado como 'lake', mas o target usa '{config.alias}'."
        )
    aviso = local._verificar_versao_duckdb()
    if aviso:
        console.print(f"[yellow]![/yellow] {aviso}")
    return config


def _conectar_target(config):
    """Conexão de leitura e escrita com o catálogo local do target, sem baixá-lo nem enviá-lo ao bucket."""
    import utils.abrir_lake_local as local

    return local.abrir_conexao(config, somente_leitura=False)


def _resolver_tabela(con, tabela: str) -> str | None:
    """Resolve o schema de uma tabela ou view consultando o catálogo DuckLake."""
    row = con.execute(
        """
        SELECT s.schema_name
        FROM __ducklake_metadata_lake.main.ducklake_schema s
        JOIN __ducklake_metadata_lake.main.ducklake_table t USING (schema_id)
        WHERE t.table_name = ? AND t.end_snapshot IS NULL

        UNION ALL

        SELECT s.schema_name
        FROM __ducklake_metadata_lake.main.ducklake_schema s
        JOIN __ducklake_metadata_lake.main.ducklake_view v USING (schema_id)
        WHERE v.view_name = ? AND v.end_snapshot IS NULL

        LIMIT 1
    """,
        [tabela, tabela],
    ).fetchone()
    return row[0] if row else None


@lake.command("tables")
@click.option("--bucket", default="colibri-prod", show_default=True, help="Bucket do lake")
@click.option(
    "--segredo",
    default=NOME_SEGREDO_VISUALIZADOR,
    show_default=True,
    help="Segredo com acesso ao bucket",
)
def tabelas(bucket: str, segredo: str):
    """Lista as tabelas registradas no catalogo"""
    con = _conectar_lake(bucket, segredo)
    rows = con.execute("""
        SELECT t.table_name,
               'tabela' AS tipo,
               s.record_count AS linhas,
               count(f.data_file_id) AS parquets
        FROM __ducklake_metadata_lake.main.ducklake_table t
        LEFT JOIN __ducklake_metadata_lake.main.ducklake_table_stats s USING (table_id)
        LEFT JOIN __ducklake_metadata_lake.main.ducklake_data_file f USING (table_id)
        WHERE t.end_snapshot IS NULL
        GROUP BY t.table_name, s.record_count

        UNION ALL

        SELECT v.view_name,
               'view' AS tipo,
               NULL AS linhas,
               NULL AS parquets
        FROM __ducklake_metadata_lake.main.ducklake_view v
        WHERE v.end_snapshot IS NULL

        ORDER BY tipo, table_name
    """).fetchall()
    con.close()

    tabela = _tabela_dados(
        "Tabela",
        "Tipo",
        ("Linhas", {"justify": "right"}),
        ("Parquets", {"justify": "right"}),
    )
    for nome, tipo, linhas, parquets in rows:
        tabela.add_row(
            nome,
            tipo,
            f"{linhas:,}" if linhas else "—",
            f"{parquets:,}" if parquets else "—",
        )
    console.print(tabela)


@lake.command("download")
@click.argument("tabela")
@click.option("--destino", default=None, help="Arquivo de saída (padrão: ./<tabela>.parquet)")
@click.option("--bucket", default="colibri-prod", show_default=True, help="Bucket do lake")
@click.option(
    "--segredo",
    default=NOME_SEGREDO_VISUALIZADOR,
    show_default=True,
    help="Segredo com acesso ao bucket",
)
def lake_download(tabela: str, destino: str | None, bucket: str, segredo: str):
    """Baixa os parquets de uma tabela do catálogo para o disco"""
    con = _conectar_lake(bucket, segredo)
    try:
        schema_name = _resolver_tabela(con, tabela)
    except Exception as e:
        console.print(f"[red]x[/red] Erro ao consultar catálogo: {e}")
        con.close()
        return

    if not schema_name:
        console.print(f"[red]x[/red] Tabela não encontrada: [bold]{tabela}[/bold]")
        con.close()
        return

    saida = destino or f"{tabela}.parquet"

    with Progress(SpinnerColumn(style=VERDE), TextColumn(f"[{AZUL}]Exportando..."), transient=True) as p:
        p.add_task("")
        try:
            con.execute(f"COPY (SELECT * FROM lake.{schema_name}.{tabela}) TO '{saida}' (FORMAT PARQUET)")
        except Exception as e:
            console.print(f"[red]x[/red] Erro: {e}")
            con.close()
            return

    con.close()
    console.print(f"[{VERDE}]+[/] Salvo em [bold]{saida}[/bold]")


@lake.command("query")
@click.argument("sql")
@click.option("--bucket", default="colibri-prod", show_default=True, help="Bucket do lake")
@click.option(
    "--segredo",
    default=NOME_SEGREDO_VISUALIZADOR,
    show_default=True,
    help="Segredo com acesso ao bucket",
)
def query(sql: str, bucket: str, segredo: str):
    """Executa uma query SQL no lake"""
    con = _conectar_lake(bucket, segredo)
    try:
        resultado = con.execute(sql).fetchdf()
    except Exception as e:
        console.print(f"[red]x[/red] {e}")
        con.close()
        return
    con.close()

    if resultado.empty:
        console.print("[yellow]Sem resultados.[/yellow]")
        return

    tb = _tabela_dados(*[str(col) for col in resultado.columns])
    for _, row in resultado.iterrows():
        tb.add_row(*[str(v) for v in row])
    console.print(tb)


@lake.command("ui")
@click.option("--bucket", default="colibri-prod", show_default=True, help="Bucket do lake")
@click.option(
    "--segredo",
    default=NOME_SEGREDO_VISUALIZADOR,
    show_default=True,
    help="Segredo com acesso ao bucket",
)
def ui(bucket: str, segredo: str):
    """Abre DuckDB UI conectado ao catálogo"""
    con = _conectar_lake(bucket, segredo)
    con.execute("CALL start_ui();")
    input("Pressione Enter para fechar o servidor e encerrar o script...")


@lake.command(
    "ui-local",
    add_help_option=False,
    context_settings={"ignore_unknown_options": True},
    short_help="Abre DuckDB UI com o catálogo local de um target do dbt",
)
@click.argument("args", nargs=-1, type=click.UNPROCESSED)
def ui_local(args: tuple[str, ...]):
    """Abre DuckDB UI com o catálogo local de um target do dbt, sem baixar o catálogo do bucket"""
    # Importação tardia: o módulo traz duckdb e yaml, que a maioria dos comandos não usa.
    # Os argumentos (TARGET, --profile, --pasta-profiles e --help) são tratados pelo próprio comando.
    from utils.abrir_lake_local import main

    main.main(args=list(args), prog_name="colibri lake ui-local", standalone_mode=False)


@lake.command("drop-table")
@click.argument("tabela")
@click.option("--bucket", default="colibri-prod", show_default=True, help="Bucket do lake")
@click.option(
    "--segredo",
    default=NOME_SEGREDO_DESENVOLVEDOR,
    show_default=True,
    help="Segredo com acesso de escrita ao bucket",
)
def deletar_tabela(tabela: str, bucket: str, segredo: str):
    """Remove uma tabela do catálogo (exclusão lógica, recuperável até a próxima manutenção)"""
    import utils.ducklake as dl

    if segredo == NOME_SEGREDO_VISUALIZADOR:
        console.print(
            "[red]x[/red] Esse comando exige um segredo com acesso de escrita (o de visualizador é somente leitura)."
        )
        return

    caminho_meta = f"s3://{bucket}/meta.ducklake"
    con = _conectar_lake(bucket, segredo)

    row = con.execute(
        """
        SELECT s.schema_name
        FROM __ducklake_metadata_lake.main.ducklake_schema s
        JOIN __ducklake_metadata_lake.main.ducklake_table t USING (schema_id)
        WHERE t.table_name = ? AND t.end_snapshot IS NULL

        UNION

        SELECT s.schema_name
        FROM __ducklake_metadata_lake.main.ducklake_schema s
        JOIN __ducklake_metadata_lake.main.ducklake_view v USING (schema_id)
        WHERE v.view_name = ? AND v.end_snapshot IS NULL

        ORDER BY schema_name DESC
        LIMIT 1
        """,
        [tabela, tabela],
    ).fetchone()

    if not row:
        console.print(f"[red]x[/red] Tabela não encontrada: [bold]{tabela}[/bold]")
        con.close()
        return

    schema_name = row[0]
    console.print(
        f"Isso vai remover [bold]{schema_name}.{tabela}[/bold] do catálogo em "
        f"[bold]{bucket}[/bold] (exclusão lógica — recuperável via time travel "
        "até a próxima manutenção)."
    )
    resposta = click.prompt("Digite 'sim' para confirmar", default="", show_default=False)
    if resposta.strip().lower() != "sim":
        console.print("[yellow]Operação cancelada.[/yellow]")
        con.close()
        return

    try:
        con.execute(f'DROP TABLE lake."{schema_name}"."{tabela}"')
    except Exception:
        try:
            con.execute(f'DROP VIEW lake."{schema_name}"."{tabela}"')
        except Exception as e:
            console.print(f"[red]x[/red] {e}")
            con.close()
            return

    dl.fechar(con, caminho_meta, segredo)
    console.print(f"[{VERDE}]+[/] Tabela [bold]{schema_name}.{tabela}[/bold] removida do catálogo")


def _opcoes_backup(func):
    """Opções compartilhadas por `lake backup` e `pipeline backup`."""
    opcoes = [
        click.option(
            "--bucket",
            default=None,
            help="Bucket do lake. O comando sempre escreve, então não há padrão: informe --bucket ou --target",
        ),
        click.option(
            "--target",
            default=None,
            help="Target do dbt/profiles.yml: faz o backup no catálogo local do target, sem baixar nem enviar "
            "o catálogo ao bucket (exclusivo com --bucket)",
        ),
        click.option(
            "--segredo",
            default=NOME_SEGREDO_DESENVOLVEDOR,
            show_default=True,
            help="Segredo com acesso de escrita ao bucket",
        ),
        click.option(
            "--schema", default="backups", show_default=True, help="Schema do catálogo que recebe os backups"
        ),
        click.option(
            "--sufixo",
            default=None,
            help="Sufixo do nome do backup: <tabela>__<sufixo> "
            "(padrão: a data de hoje e a versão copiada do catálogo, AAAA_MM_DD_v<versão>)",
        ),
        click.option(
            "--versao",
            type=int,
            default=None,
            help="Snapshot do catálogo a copiar (padrão: o mais recente). Todas as tabelas saem da mesma versão",
        ),
        click.option("--substituir", is_flag=True, help="Substitui backups que já existem com o mesmo nome"),
        click.option(
            "--views-como-tabela",
            is_flag=True,
            help="Grava cada view como uma tabela com o resultado atual, sem copiar as tabelas de que ela depende",
        ),
        click.option("--dry-run", is_flag=True, help="Só mostra o que seria copiado, sem alterar nada"),
        click.option("--sim", is_flag=True, help="Não pede confirmação"),
    ]
    for opcao in reversed(opcoes):
        func = opcao(func)
    return func


def _confirma(pergunta: str) -> bool:
    """Pergunta s/N; só 's', 'sim', 'y' ou 'yes' contam como sim."""
    resposta = click.prompt(pergunta, default="n", show_default=False)
    return resposta.strip().lower() in ("s", "sim", "y", "yes")


def _fazer_backup(
    tabelas: list[str],
    *,
    descricao: str,
    bucket: str | None,
    target: str | None,
    segredo: str,
    schema: str,
    sufixo: str | None,
    versao: int | None,
    substituir: bool,
    views_como_tabela: bool,
    dry_run: bool,
    sim: bool,
):
    """Núcleo de `lake backup` e `pipeline backup`: copia as tabelas para o schema de backups."""
    import utils.ducklake as dl

    if bool(bucket) == bool(target):
        raise click.UsageError(
            "Informe --bucket (catálogo do bucket) ou --target (catálogo local do target do dbt), um dos dois. "
            "O comando sempre escreve, por isso não há padrão."
        )
    if not target and segredo == NOME_SEGREDO_VISUALIZADOR and not dry_run:
        console.print(
            "[red]x[/red] Esse comando exige um segredo com acesso de escrita (o de visualizador é somente leitura)."
        )
        return

    if target:
        config = _config_target(target)
        con = _conectar_target(config)
        onde = f"no catálogo local do target [bold]{target}[/bold] ({config.catalogo}; dados em {config.data_path})"
    else:
        caminho_meta = f"s3://{bucket}/meta.ducklake"
        if os.path.exists(CATALOGO_LOCAL):
            local = os.path.abspath(CATALOGO_LOCAL)
            console.print(
                f"[yellow]![/yellow] Já existe um catálogo local em [bold]{local}[/bold]. Com --bucket, o catálogo do "
                f"bucket é baixado por cima dele, e o que há só no arquivo local se perde (inclusive com --dry-run)."
            )
            console.print("  Para usar o catálogo local como está, use --target; ou rode o comando de outra pasta.")
            if not sim and not _confirma("Sobrescrever o catálogo local com o do bucket? [s/N]"):
                console.print("[yellow]Operação cancelada.[/yellow]")
                return
        con = _conectar_lake(bucket, segredo)
        onde = f"no bucket [bold]{bucket}[/bold]"

    try:
        versao = versao if versao is not None else bk.versao_atual(con)
        sufixo = sufixo or bk.sufixo_padrao(datetime.now(FUSO), versao)
        plano = bk.planejar(con, tabelas, schema, sufixo, versao, views_como_tabela)
        if plano.views:
            dependencias = [i for i in plano.itens if i.motivo != "pedida"]
            console.print(
                f"[yellow]![/yellow] O backup de view cria uma cópia de [bold]todas as tabelas de que ela "
                f"depende[/bold]: {len(dependencias)} tabela(s) além das pedidas, que podem ocupar bastante espaço."
            )
            console.print(
                "  Alternativa: gravar a view como uma [bold]tabela[/bold] com o resultado atual da consulta "
                "(--views-como-tabela), sem copiar as dependências."
            )
            if not (sim or dry_run) and _confirma("Gravar as views como tabelas em vez disso? [s/N]"):
                views_como_tabela = True
                plano = bk.planejar(con, tabelas, schema, sufixo, versao, views_como_tabela)
    except Exception as e:
        console.print(f"[red]x[/red] Erro ao consultar o catálogo: {e}")
        con.close()
        return

    for nome in plano.ausentes:
        console.print(f"[yellow]![/yellow] Não está no catálogo, será ignorada: [bold]{nome}[/bold]")
    for aviso in plano.externas:
        console.print(f"[yellow]![/yellow] {aviso}")
    if not plano.itens and not plano.views:
        console.print("[red]x[/red] Nada para copiar.")
        con.close()
        return
    if plano.conflitos and not substituir:
        console.print("[red]x[/red] Já existem backups com estes nomes (use --substituir ou outro --sufixo):")
        for nome in plano.conflitos:
            console.print(f"    {schema}.{nome}")
        con.close()
        return

    tabela = _tabela_dados("Objeto", "Tipo", "Origem", ("Backup", {"overflow": "fold"}), "Motivo")
    linhas = [
        (
            item.tabela,
            "view → tabela" if item.de_view else "tabela",
            item.schema_origem,
            f"{schema}.{item.destino}",
            item.motivo,
        )
        for item in plano.itens
    ] + [(view.view, "view", view.schema_origem, f"{schema}.{view.destino}", view.motivo) for view in plano.views]
    # só a exibição segue stg, int, mrt; a execução segue a ordem do plano (dependências primeiro)
    for linha in sorted(linhas, key=lambda linha: bk.ordem_camada(linha[0])):
        tabela.add_row(*linha)
    console.print(
        f"{descricao} {onde}, na versão [bold]{plano.versao}[/bold] do catálogo "
        f"([bold]{len(plano.itens)}[/bold] tabela(s), [bold]{len(plano.views)}[/bold] view(s)):"
    )
    console.print(tabela)

    if dry_run:
        console.print("[yellow]--dry-run: nada foi alterado.[/yellow]")
        con.close()
        return

    if not sim:
        resposta = click.prompt("Digite 'sim' para confirmar", default="", show_default=False)
        if resposta.strip().lower() != "sim":
            console.print("[yellow]Operação cancelada.[/yellow]")
            con.close()
            return

    try:
        bk.executar(con, plano, substituir=substituir)
        linhas = bk.contar_linhas(con, plano)
    except Exception as e:
        console.print(f"[red]x[/red] {e}\nNenhum backup foi criado: a operação é uma única transação.")
        con.close()
        return

    if target:
        con.close()
        console.print("[dim]Catálogo local atualizado; nada foi enviado ao bucket.[/dim]")
    else:
        dl.fechar(con, caminho_meta, segredo)
    for nome, n in linhas.items():
        console.print(f"[{VERDE}]+[/] [bold]{schema}.{nome}[/bold] [dim]({n:,} linhas)[/dim]")


@lake.command("backup")
@click.argument("tabelas", nargs=-1, required=True)
@_opcoes_backup
def lake_backup(
    tabelas: tuple[str, ...],
    bucket: str | None,
    target: str | None,
    segredo: str,
    schema: str,
    sufixo: str | None,
    versao: int | None,
    substituir: bool,
    views_como_tabela: bool,
    dry_run: bool,
    sim: bool,
):
    """Faz backup de tabelas e views do catálogo

    Copia cada TABELA para o schema de backups, com o nome <tabela>__<sufixo>. A cópia
    é uma tabela comum, que sobrevive à expiração de snapshots. Uma view é recriada como
    view no mesmo schema, lendo as cópias das tabelas de que depende, que entram junto.
    Isso copia todas as tabelas de que a view depende; com --views-como-tabela, a view é
    gravada como uma tabela com o resultado atual da consulta, sem copiar as dependências.

    O comando sempre escreve, por isso não há bucket padrão: informe --bucket (baixa o
    catálogo do bucket e o envia de volta ao final) ou --target (usa o catálogo local do
    target do dbt, sem baixar nem enviar nada ao bucket; bom para testar antes de produção).
    """
    _fazer_backup(
        list(tabelas),
        descricao="Copiar os objetos abaixo",
        bucket=bucket,
        target=target,
        segredo=segredo,
        schema=schema,
        sufixo=sufixo,
        versao=versao,
        substituir=substituir,
        views_como_tabela=views_como_tabela,
        dry_run=dry_run,
        sim=sim,
    )


@lake.command("maintenance")
@click.option(
    "--dias",
    default=1,
    show_default=True,
    type=int,
    help="Dias de retenção do histórico antes de expirar snapshots",
)
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Apenas mostra o que seria removido, sem excluir nada",
)
@click.option("--bucket", default="colibri-prod", show_default=True, help="Bucket do lake")
@click.option(
    "--segredo",
    default=NOME_SEGREDO_DESENVOLVEDOR,
    show_default=True,
    help="Segredo com acesso de escrita ao bucket",
)
def manutencao(dias: int, dry_run: bool, bucket: str, segredo: str):
    """Expira snapshots antigos e remove os arquivos órfãos do catálogo"""
    import utils.ducklake as dl

    caminho_meta = f"s3://{bucket}/meta.ducklake"
    con = _conectar_lake(bucket, segredo)

    def _executar(sql: str, params: list, titulo: str):
        resultado = con.execute(sql, params).fetchdf()
        console.print(f"[bold]{titulo}[/bold]")
        if resultado.empty:
            console.print("[yellow]Nada a fazer.[/yellow]")
            return
        tb = _tabela_dados(*[str(c) for c in resultado.columns])
        for _, row in resultado.iterrows():
            tb.add_row(*[str(v) for v in row])
        console.print(tb)

    try:
        _executar(
            "CALL ducklake_expire_snapshots('lake', older_than => now() - INTERVAL (?) DAY, dry_run => true)",
            [dias],
            "Snapshots que seriam expirados",
        )
        _executar(
            "CALL ducklake_cleanup_old_files('lake', cleanup_all => true, dry_run => true)",
            [],
            "Arquivos que seriam removidos",
        )
    except Exception as e:
        console.print(f"[red]x[/red] {e}")
        con.close()
        return

    if dry_run:
        con.close()
        return

    resposta = click.prompt("\nDigite 'sim' para confirmar a execução", default="", show_default=False)
    if resposta.strip().lower() != "sim":
        console.print("[yellow]Operação cancelada.[/yellow]")
        con.close()
        return

    try:
        # cleanup_all, não older_than: o "older_than" do cleanup mede a idade do
        # agendamento da exclusão (feito agora mesmo pelo expire acima), não a
        # idade do snapshot original — usá-lo aqui faria o cleanup nunca apagar
        # nada expirado na mesma execução.
        _executar(
            "CALL ducklake_expire_snapshots('lake', older_than => now() - INTERVAL (?) DAY)",
            [dias],
            "Snapshots expirados",
        )
        _executar(
            "CALL ducklake_cleanup_old_files('lake', cleanup_all => true)",
            [],
            "Arquivos removidos",
        )
    except Exception as e:
        console.print(f"[red]x[/red] {e}")
        con.close()
        return

    dl.fechar(con, caminho_meta, segredo)
    console.print(f"[{VERDE}]+[/] Catálogo sincronizado de volta para o bucket")


@pipeline.command("run")
@click.option(
    "--apenas",
    type=click.Choice(
        [
            "ncm",
            "pncp-comprasgov",
            "catmats",
            "nfe-cgu",
            "margem-preferencia",
            "tradutor-catmat-ncm",
        ]
    ),
    default=None,
    help="Rodar só um pipeline",
)
@click.option("--bucket", default=None, help="Bucket de destino (padrão: definido nas constantes)")
def run(apenas: str | None, bucket: str | None):
    """Roda o pipeline completo ou apenas um modulo"""
    import ingestion.catmats.pipeline as catmats
    import ingestion.margem_preferencia.pipeline as margem_preferencia
    import ingestion.ncm.pipeline as ncm
    import ingestion.nfe_cgu.pipeline as nfe_cgu
    import ingestion.pncp_comprasgov.pipeline as pncp_comprasgov
    import ingestion.tradutor_catmat_ncm.pipeline as tradutor_catmat_ncm

    pipelines = {
        "ncm": (ncm, "[cyan]>>> NCM[/cyan]"),
        "pncp-comprasgov": (pncp_comprasgov, "[cyan]>>> PNCP ComprasGOV[/cyan]"),
        "catmats": (catmats, "[cyan]>>> CATMATS[/cyan]"),
        "nfe-cgu": (nfe_cgu, "[cyan]>>> NFe-CGU[/cyan]"),
        "margem-preferencia": (
            margem_preferencia,
            "[cyan]>>> Margem de Preferência[/cyan]",
        ),
        "tradutor-catmat-ncm": (
            tradutor_catmat_ncm,
            "[cyan]>>> Tradutor CATMAT -> NCM[/cyan]",
        ),
    }

    ordem = list(pipelines.keys()) if apenas is None else [apenas]

    for nome in ordem:
        modulo, label = pipelines[nome]
        console.print(label)
        modulo.main(bucket=bucket)

    console.print("[green]+[/green] Pipeline concluido.")


@pipeline.command("backup")
@click.argument("pipeline", type=click.Choice(list(TAGS_PIPELINES)))
@_opcoes_backup
def pipeline_backup(
    pipeline: str,
    bucket: str | None,
    target: str | None,
    segredo: str,
    schema: str,
    sufixo: str | None,
    versao: int | None,
    substituir: bool,
    views_como_tabela: bool,
    dry_run: bool,
    sim: bool,
):
    """Faz backup das tabelas de um pipeline

    PIPELINE é o pipeline a copiar (obrigatório). Copia as tabelas dos modelos dbt do
    pipeline para o schema de backups, todas da mesma versão do catálogo. As views do
    pipeline são recriadas como views, e as tabelas de que dependem (inclusive de outros
    pipelines) entram junto; com --views-como-tabela, viram tabelas com o resultado
    atual, sem as dependências.

    Informe --bucket ou --target (catálogo local de um target do dbt, para testar sem
    tocar no bucket).

    Não há opção para todos os pipelines: para preservar o lake inteiro, o caminho é
    manter o snapshot do catálogo (veja `colibri lake maintenance` e a issue #147).
    """
    _fazer_backup(
        bk.modelos_do_pipeline(pipeline),
        descricao=f"Copiar as tabelas do pipeline [bold]{pipeline}[/bold]",
        bucket=bucket,
        target=target,
        segredo=segredo,
        schema=schema,
        sufixo=sufixo,
        versao=versao,
        substituir=substituir,
        views_como_tabela=views_como_tabela,
        dry_run=dry_run,
        sim=sim,
    )


_MANIFESTOS = [
    "ncm_manifesto.csv",
    "pncp_comprasgov_manifesto.csv",
    "catmats_manifesto.csv",
    "nfe_cgu_manifesto.csv",
]


@cli.command("sincronizar")
@click.option("--segredo", default=NOME_SEGREDO_DESENVOLVEDOR, show_default=True)
def sincronizar(segredo: str):
    """Baixa os manifestos e o catálogo DuckLake do bucket para a máquina local"""
    import os
    from pathlib import Path

    config = carregar_segredo(segredo)
    bucket = config["bucket_lake"]
    s3 = _cliente(segredo)
    raiz = Path(CATALOGO_LOCAL).parent

    itens = [(nome, str(raiz / "dados" / "manifestos" / nome)) for nome in _MANIFESTOS] + [
        ("meta.ducklake", CATALOGO_LOCAL),
    ]

    ausentes = []
    for chave, destino in itens:
        os.makedirs(os.path.dirname(destino) or ".", exist_ok=True)
        try:
            with Progress(
                SpinnerColumn(),
                TextColumn(f"[cyan]Baixando {chave}..."),
                transient=True,
            ) as p:
                p.add_task("")
                s3.download_file(bucket, chave, destino)
            tamanho = os.path.getsize(destino)
            console.print(f"[green]+[/green] {chave} -> [bold]{destino}[/bold] [dim]({_tamanho(tamanho)})[/dim]")
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                ausentes.append(chave)
                console.print(f"[yellow]![/yellow] {chave}: não encontrado no bucket")
            else:
                console.print(f"[red]x[/red] {chave}: {e}")
        except Exception as e:
            console.print(f"[red]x[/red] {chave}: {e}")

    if ausentes:
        console.print(f"\n[yellow]Arquivos não encontrados no bucket:[/yellow] {', '.join(ausentes)}")


@cli.command("docs")
@click.option("--sem-servidor", is_flag=True, help="Gera a documentação sem abrir o servidor")
@click.option(
    "--target",
    default=None,
    help="Target do dbt/profiles.yml (padrão: o target padrão do profile)",
)
def docs(sem_servidor: bool, target: str | None):
    """Gera e exibe a documentação automática do dbt"""
    import subprocess
    from pathlib import Path

    dbt_dir = Path(__file__).resolve().parent / "dbt"

    comando = [
        "dbt",
        "docs",
        "generate",
        "--project-dir",
        str(dbt_dir),
        "--profiles-dir",
        str(dbt_dir),
    ]
    if target:
        comando += ["--target", target]

    console.print("[cyan]>>> Gerando documentação...[/cyan]")
    subprocess.run(comando, cwd=str(dbt_dir), check=True)

    if not sem_servidor:
        console.print("[cyan]>>> Servindo documentação em http://localhost:8080[/cyan]")
        subprocess.run(
            [
                "dbt",
                "docs",
                "serve",
                "--project-dir",
                str(dbt_dir),
                "--profiles-dir",
                str(dbt_dir),
            ],
            cwd=str(dbt_dir),
            check=True,
        )


if __name__ == "__main__":
    cli()
