"""Abre a UI do DuckDB com o catálogo DuckLake de um target do dbt, anexado como `lake`.

O catálogo (attach.path), o data path (attach.options) e os segredos de acesso
ao bucket (secrets) são lidos do dbt/profiles.yml, para o target informado.
Uso (com o Python do ambiente, que traz o DuckDB 1.4.5):

    colibri lake ui-local <meu_target_dbt_local>

O catálogo é anexado como somente leitura. Para alterá-lo, use --escrita. Em
produção, a escrita exige digitar o nome do bucket de produção.

ou, sem a CLI:

    python -m utils.abrir_lake_local <meu_target_dbt_local>

Sem target, o script usa o último target utilizado com sucesso (guardado em
dados/.ultimo_target_lake) ou, se não houver, o target padrão do profile.

Os segredos entram no SQL pelos placeholders ${...}. Eles não são impressos.
"""

import json
import os
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path
from string import Template
from urllib.parse import urlparse

import click
import duckdb
import yaml

from utils.constantes import BUCKET_PRODUCAO, RAIZ_PROJETO, TARGET_PRODUCAO

PASTA_PROFILES = os.path.join(RAIZ_PROJETO, "dbt")
# O script não consegue alterar o ambiente do terminal que o chamou, então o
# último target fica num arquivo (dados/ é ignorado pelo git).
ARQUIVO_ULTIMO_TARGET = os.path.join(RAIZ_PROJETO, "dados", ".ultimo_target_lake")
PYPROJECT = os.path.join(RAIZ_PROJETO, "pyproject.toml")

PROFILE_PADRAO = "colibri"
ORIGEM_INFORMADO = "informado"
ORIGEM_ULTIMO = "ultimo"
ORIGEM_PADRAO = "padrao"

# --- SQL executado ao abrir ----------------------------------------------------
# Placeholders: type, key_id, secret, endpoint, region, url_style, use_ssl,
# catalogo, alias, data_path, override_data_path, somente_leitura.
SQL = """
    INSTALL httpfs; LOAD httpfs;
    INSTALL ducklake; LOAD ducklake;

    CREATE OR REPLACE SECRET r2 (
        TYPE ${type},
        KEY_ID '${key_id}',
        SECRET '${secret}',
        ENDPOINT '${endpoint}',
        REGION '${region}',
        URL_STYLE '${url_style}',
        USE_SSL ${use_ssl}
    );

    ATTACH 'ducklake:${catalogo}' AS ${alias} (
        DATA_PATH '${data_path}',
        OVERRIDE_DATA_PATH ${override_data_path}${somente_leitura}
    );
"""


def _literal(valor: str) -> str:
    """Escapa aspas simples para uso dentro de um literal SQL."""
    return str(valor).replace("'", "''")


def _ler_ultimo_target(profile: str) -> str | None:
    """Devolve o último target usado com o profile, ou None se não houver."""
    try:
        with open(ARQUIVO_ULTIMO_TARGET, encoding="utf-8") as f:
            return json.load(f).get(profile)
    except (OSError, ValueError, AttributeError):
        return None


def _salvar_ultimo_target(profile: str, target: str) -> None:
    """Guarda o target para a próxima chamada sem target. Falhas aqui não interrompem o script."""
    try:
        try:
            with open(ARQUIVO_ULTIMO_TARGET, encoding="utf-8") as f:
                dados = json.load(f)
        except (OSError, ValueError):
            dados = {}
        dados[profile] = target
        os.makedirs(os.path.dirname(ARQUIVO_ULTIMO_TARGET), exist_ok=True)
        with open(ARQUIVO_ULTIMO_TARGET, "w", encoding="utf-8") as f:
            json.dump(dados, f)
    except OSError as e:
        click.secho(f"Aviso: não foi possível guardar o target usado: {e}", fg="yellow")


def _ler_target(
    pasta_profiles: str, profile: str, target: str | None, usar_ultimo: bool = True
) -> tuple[str, str, dict]:
    """Lê o target do profiles.yml (o yaml.safe_load resolve âncoras e `<<`).

    Ordem de escolha: o target informado, o último target usado (só com
    `usar_ultimo`) ou o `target` padrão do profile. Devolve o nome resolvido, a
    origem da escolha (ORIGEM_*) e a configuração.
    """
    caminho = Path(pasta_profiles) / "profiles.yml"
    if not caminho.is_file():
        raise click.ClickException(f"profiles.yml não encontrado: {caminho}")

    with open(caminho, encoding="utf-8") as f:
        perfis = yaml.safe_load(f)

    if profile not in perfis:
        raise click.ClickException(f"Profile '{profile}' não encontrado em {caminho}")
    outputs = perfis[profile].get("outputs", {})

    if target:
        origem = ORIGEM_INFORMADO
    elif usar_ultimo and (ultimo := _ler_ultimo_target(profile)) in outputs:
        target, origem = ultimo, ORIGEM_ULTIMO
    else:
        target, origem = perfis[profile].get("target"), ORIGEM_PADRAO

    if not target:
        raise click.ClickException(f"Informe o target: o profile '{profile}' não define um target padrão.")
    if target not in outputs:
        raise click.ClickException(f"Target '{target}' não encontrado em {caminho}. Disponíveis: {', '.join(outputs)}")
    return target, origem, outputs[target]


def _verificar_versao_duckdb(pyproject: str = PYPROJECT, versao: str | None = None) -> str | None:
    """Compara a versão do DuckDB em uso com a exigida no pyproject.toml.

    Devolve o texto do aviso quando a versão não é compatível, ou None quando é
    compatível ou quando a exigência não pode ser lida. A verificação nunca
    interrompe o script: quem decide é o usuário, na confirmação.
    """
    try:
        from packaging.requirements import Requirement

        with open(pyproject, "rb") as f:
            dependencias = tomllib.load(f)["project"]["dependencies"]
        exigencia = next(req for req in map(Requirement, dependencias) if req.name.lower() == "duckdb")
    except (ImportError, OSError, KeyError, StopIteration, ValueError):
        return None

    versao = versao or duckdb.__version__
    if exigencia.specifier.contains(versao, prereleases=True):
        return None
    return (
        f"O DuckDB em uso (v{versao}) não é compatível com o pyproject.toml (duckdb{exigencia.specifier}).\n"
        "Abrir o catálogo com outra versão pode migrar o formato do arquivo e impedir o dbt de lê-lo."
    )


def _caminho_catalogo(path_attach: str, pasta_profiles: str) -> str:
    """Tira o prefixo `ducklake:` e resolve caminhos relativos a partir da pasta do dbt."""
    caminho = path_attach.removeprefix("ducklake:")
    if "://" in caminho or os.path.isabs(caminho):
        return caminho
    return os.path.normpath(os.path.join(pasta_profiles, caminho))


def _mostrar_confirmacao(
    linhas: list[tuple[str, str]],
    target: str,
    origem: str,
    varios_itens: bool,
    aviso_versao: str | None = None,
    escrita: bool = False,
) -> None:
    """Imprime o resumo do que será aberto, destacando quando o target não foi informado."""
    largura = max(len(rotulo) for rotulo, _ in linhas)
    regua = "-" * 80

    click.echo()
    click.secho(regua, dim=True)
    click.secho("  Abrir o lake com os valores abaixo", bold=True)
    click.secho(regua, dim=True)
    for rotulo, valor in linhas:
        valor_fmt = click.style(valor, fg="cyan", bold=True) if rotulo == "target" else valor
        click.echo(f"  {click.style(rotulo.ljust(largura), dim=True)}  {valor_fmt}")
    click.secho(regua, dim=True)

    if origem == ORIGEM_ULTIMO:
        click.secho(
            f"  ! Nenhum target informado: usando o ÚLTIMO target utilizado ({target}).",
            fg="yellow",
            bold=True,
        )
        click.secho("    Para usar outro, passe-o como argumento.", fg="yellow")
    elif origem == ORIGEM_PADRAO:
        click.secho(
            f"  ! Nenhum target informado nem guardado: usando o padrão do profile ({target}).",
            fg="yellow",
            bold=True,
        )
    if varios_itens:
        click.secho("  ! Só o primeiro item de attach e de secrets é usado.", fg="yellow")
    if escrita:
        click.secho(
            "  ! Modo de ESCRITA: alterações mudam o catálogo local e podem gravar no data_path.", fg="red", bold=True
        )
    if aviso_versao:
        primeira, *demais = aviso_versao.split("\n")
        click.secho(f"  ! {primeira}", fg="red", bold=True)
        for linha in demais:
            click.secho(f"    {linha}", fg="red")
    if origem != ORIGEM_INFORMADO or varios_itens or escrita or aviso_versao:
        click.secho(regua, dim=True)


@dataclass(frozen=True)
class ConfigTarget:
    """O que o lake precisa de um target do profiles.yml: catálogo, data path e segredo de acesso."""

    target: str
    origem: str  # ORIGEM_*
    catalogo: str
    alias: str
    data_path: str
    override_data_path: bool
    segredo: dict
    varios_itens: bool  # attach ou secrets têm mais de um item; só o primeiro é usado


def carregar_config_target(
    pasta_profiles: str,
    profile: str,
    target: str | None,
    *,
    usar_ultimo: bool = True,
    exigir_catalogo: bool = True,
    somente_local: bool = False,
) -> ConfigTarget:
    """Lê e valida o target do profiles.yml. Levanta ClickException se faltar algo.

    Sem `exigir_catalogo`, aceita um catálogo local que ainda não existe: é o caso de
    quem vai baixá-lo do bucket em seguida (pipelines, `sincronizar`, `bucket clone`).
    Com `somente_local`, exige target explícito e caminhos no filesystem,
    resolvidos a partir da pasta do profile, sem exigir um segredo.
    """
    if somente_local and not (target and target.strip()):
        raise click.ClickException("Informe um target explícito para o DuckLake local.")
    target, origem, saida = _ler_target(pasta_profiles, profile, target, usar_ultimo)

    anexos = saida.get("attach") or []
    if not anexos:
        raise click.ClickException(f"O target '{target}' não tem a chave attach.")
    anexo = anexos[0]
    opcoes = anexo.get("options", {})
    if "data_path" not in opcoes:
        raise click.ClickException(f"O target '{target}' não define attach.options.data_path.")

    data_path = opcoes["data_path"]
    segredos = saida.get("secrets") or []
    segredo = {}
    if somente_local:
        if len(anexos) != 1:
            raise click.ClickException(f"O target local '{target}' precisa ter exatamente um attach.")
        caminho = anexo.get("path")
        if not isinstance(caminho, str) or not caminho.removeprefix("ducklake:").strip():
            raise click.ClickException(f"O target local '{target}' precisa definir attach.path.")
        if "://" in caminho or not isinstance(data_path, str) or not data_path.strip() or "://" in data_path:
            raise click.ClickException(f"O target '{target}' precisa de catálogo e data_path locais.")
        data_path = str((Path(pasta_profiles) / data_path).resolve())
    else:
        if not segredos:
            raise click.ClickException(f"O target '{target}' não tem a chave secrets.")
        segredo = segredos[0]
        faltam = [c for c in ("key_id", "secret", "endpoint") if c not in segredo]
        if faltam:
            raise click.ClickException(f"secrets[0] do target '{target}' não tem: {', '.join(faltam)}")

    catalogo = _caminho_catalogo(anexo["path"], pasta_profiles)
    if exigir_catalogo and "://" not in catalogo and not os.path.isfile(catalogo):
        raise click.ClickException(f"Catálogo não encontrado: {catalogo}")

    return ConfigTarget(
        target=target,
        origem=origem,
        catalogo=catalogo,
        alias=anexo.get("alias", "lake"),
        data_path=data_path,
        override_data_path=bool(opcoes.get("override_data_path", False)),
        segredo=segredo,
        varios_itens=len(anexos) > 1 or len(segredos) > 1,
    )


def abrir_conexao(config: ConfigTarget, somente_leitura: bool = True) -> duckdb.DuckDBPyConnection:
    """Conexão DuckDB com o catálogo do target anexado, sem baixar nem enviar nada ao bucket."""
    segredo = config.segredo
    if not segredo:
        raise click.ClickException("A conexão de lake com bucket exige um segredo configurado.")
    sql = Template(SQL).substitute(
        type=_literal(segredo.get("type", "s3")),
        key_id=_literal(segredo["key_id"]),
        secret=_literal(segredo["secret"]),
        endpoint=_literal(segredo["endpoint"]),
        region=_literal(segredo.get("region", "auto")),
        url_style=_literal(segredo.get("url_style", "path")),
        use_ssl=str(bool(segredo.get("use_ssl", True))).upper(),
        catalogo=_literal(config.catalogo),
        alias=config.alias,
        data_path=_literal(config.data_path),
        override_data_path=str(config.override_data_path).upper(),
        somente_leitura=",\n        READ_ONLY" if somente_leitura else "",
    )
    con = duckdb.connect()
    try:
        con.execute(sql)
    except duckdb.Error as e:
        con.close()
        raise click.ClickException(f"Falha ao anexar o catálogo: {e}") from e
    return con


def _escreve_em_producao(config: ConfigTarget) -> bool:
    """O target é o de produção ou grava os dados no bucket de produção (mesmo com outro nome)."""
    return config.target == TARGET_PRODUCAO or urlparse(config.data_path).netloc == BUCKET_PRODUCAO


def _confirmar(config: ConfigTarget, escrita: bool) -> None:
    """Pede confirmação antes de abrir. Escrita em produção exige o nome do bucket digitado."""
    if escrita and _escreve_em_producao(config):
        click.secho("  ! Este target escreve em PRODUÇÃO.", fg="red", bold=True)
        resposta = click.prompt(f"Digite '{BUCKET_PRODUCAO}' para confirmar", default="", show_default=False)
        confirmado = resposta.strip() == BUCKET_PRODUCAO
    else:
        resposta = click.prompt("Confirma? [s/N]", default="n", show_default=False)
        confirmado = resposta.strip().lower() in ("s", "sim", "y", "yes")
    if not confirmado:
        raise click.Abort()


@click.command()
@click.argument("target", required=False)
@click.option("--profile", default=PROFILE_PADRAO, show_default=True, help="Profile do profiles.yml")
@click.option(
    "--pasta-profiles",
    default=PASTA_PROFILES,
    show_default=True,
    help="Pasta do profiles.yml (caminhos relativos do attach são resolvidos a partir dela)",
)
@click.option("--escrita", is_flag=True, help="Anexa o catálogo com permissão de escrita (padrão: somente leitura)")
def main(target: str | None, profile: str, pasta_profiles: str, escrita: bool) -> None:
    """Abre a UI do DuckDB com o catálogo DuckLake de um target do dbt.

    TARGET é o target do dbt/profiles.yml (ex.: teste, dev, prod). Se omitido,
    usa o último target utilizado ou, na falta dele, o target padrão do profile.
    """
    config = carregar_config_target(pasta_profiles, profile, target)
    target, alias, catalogo, data_path = config.target, config.alias, config.catalogo, config.data_path

    _mostrar_confirmacao(
        [
            ("target", f"{target}  (profile {profile})"),
            ("catalogo", catalogo),
            ("alias", alias),
            ("data_path", data_path),
            ("endpoint", config.segredo["endpoint"]),
            ("modo", "leitura e escrita" if escrita else "somente leitura"),
            ("DuckDB", f"v{duckdb.__version__}"),
        ],
        target=target,
        origem=config.origem,
        varios_itens=config.varios_itens,
        aviso_versao=_verificar_versao_duckdb(),
        escrita=escrita,
    )
    _confirmar(config, escrita)

    con = abrir_conexao(config, somente_leitura=not escrita)
    con.sql("CALL start_ui()")
    _salvar_ultimo_target(profile, target)

    click.echo()
    modo = "leitura e escrita" if escrita else "somente leitura"
    click.echo(f"UI aberta com o catálogo anexado como `{alias}` ({modo}).")
    click.echo(f"  target      : {target} (profile {profile})")
    click.echo(f"  catalogo    : {catalogo}")
    click.echo(f"  data_path   : {data_path}")
    click.echo(f"Nos notebooks, use nomes qualificados, ex.: {alias}.main_staging.stg_margem__resolucoes")
    click.pause("Pressione uma tecla para encerrar e liberar o catálogo...")


if __name__ == "__main__":
    sys.exit(main())
