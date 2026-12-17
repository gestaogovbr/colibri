"""O lake de um target do dbt: bucket, catálogo local e `dbt run`, tirados do dbt/profiles.yml.

Regra (#152): todo comando que baixa, lê ou envia um catálogo local o resolve a partir de um
target do profiles.yml, e não de um caminho fixo.

- No bucket, o catálogo se chama sempre meta.ducklake (CHAVE_CATALOGO), inclusive no bucket
  criado por `colibri bucket clone`.
- Na máquina, cada target tem o seu arquivo (attach.path do target): meta.ducklake no prod,
  meta_dev.ducklake no dev, meta_bruno.ducklake num target bruno. O nome muda no download:
  baixar o catálogo de um bucket nunca sobrescreve o de outro target.
- O bucket é o do data_path do target (s3://<bucket>/lake/): o catálogo e os parquets ficam
  sempre no mesmo bucket.
"""

import json
import subprocess
from dataclasses import dataclass
from urllib.parse import urlparse

import click

import utils.abrir_lake_local as local
from utils.baixar_catalogo import baixar_catalogo
from utils.carregar_segredo import carregar_segredo
from utils.constantes import BUCKET_PRODUCAO, CHAVE_CATALOGO, DBT_DIR, NOME_SEGREDO_DESENVOLVEDOR
from utils.criar_cliente import criar_cliente
from utils.salvar_arquivo_no_bucket import salvar_arquivo_no_bucket

# Variável do dbt que desliga a checagem de catálogo vazio (macro exigir_catalogo_existente)
VAR_PERMITIR_CATALOGO_VAZIO = "permitir_catalogo_vazio"


@dataclass(frozen=True)
class LakeDoTarget:
    target: str
    bucket: str
    catalogo: str  # caminho local absoluto, do attach.path do target
    data_path: str

    @property
    def caminho_meta(self) -> str:
        return f"s3://{self.bucket}/{CHAVE_CATALOGO}"


def resolver_lake(
    target: str | None = None, *, pasta_profiles: str | None = None, profile: str | None = None
) -> LakeDoTarget:
    """Bucket e catálogo local de um target do profiles.yml.

    Sem target, usa o target padrão do profile: o mesmo que o `dbt run` usa sem --target.
    O catálogo local pode ainda não existir (quem chama vai baixá-lo).
    """
    config = local.carregar_config_target(
        pasta_profiles or local.PASTA_PROFILES,
        profile or local.PROFILE_PADRAO,
        target,
        usar_ultimo=False,
        exigir_catalogo=False,
    )
    if "://" in config.catalogo:
        raise click.ClickException(
            f"O catálogo do target '{config.target}' é remoto ({config.catalogo}); "
            "este comando só trabalha com um catálogo local, baixado do bucket."
        )

    url = urlparse(config.data_path)
    if url.scheme != "s3" or not url.netloc:
        raise click.ClickException(
            f"O data_path do target '{config.target}' ({config.data_path}) não é um caminho s3://<bucket>/...; "
            "não há de onde tirar o bucket do catálogo."
        )
    bucket = url.netloc

    if bucket != BUCKET_PRODUCAO and not config.override_data_path:
        raise click.ClickException(
            f"O target '{config.target}' grava em {config.data_path}, mas não define override_data_path: true. "
            f"Se o catálogo de {bucket} foi clonado de outro bucket (colibri bucket clone), ele guarda o "
            "data_path de origem, e os parquets novos iriam para lá. Inclua override_data_path: true em "
            "attach.options, como no target teste do dbt/profiles_template.yml."
        )
    return LakeDoTarget(target=config.target, bucket=bucket, catalogo=config.catalogo, data_path=config.data_path)


def baixar_catalogo_do_target(lake: LakeDoTarget, cliente) -> bool:
    """Baixa s3://<bucket>/meta.ducklake para o catálogo local do target. False: não há catálogo no bucket."""
    return baixar_catalogo(cliente, lake.bucket, CHAVE_CATALOGO, lake.catalogo)


def enviar_catalogo(lake: LakeDoTarget, nome_segredo: str = NOME_SEGREDO_DESENVOLVEDOR) -> None:
    """Envia o catálogo local do target para s3://<bucket>/meta.ducklake."""
    salvar_arquivo_no_bucket(lake.catalogo, lake.bucket, nome_segredo, CHAVE_CATALOGO)


def preparar_pipeline(target: str, nome_segredo: str = NOME_SEGREDO_DESENVOLVEDOR) -> tuple[LakeDoTarget, bool]:
    """Resolve o lake do target e baixa o catálogo dele. Devolve o lake e se o catálogo já existia no bucket."""
    lake = resolver_lake(target)
    print(f"[lake] target {lake.target}: bucket {lake.bucket}, catálogo local {lake.catalogo}")
    cliente = criar_cliente(carregar_segredo(nome_segredo))
    return lake, baixar_catalogo_do_target(lake, cliente)


def comando_dbt_run(
    lake: LakeDoTarget,
    selecao: str,
    variaveis: dict | None = None,
    *,
    full_refresh: bool = False,
    catalogo_novo: bool = False,
) -> list[str]:
    """`dbt run` no target do lake, com bucket_lake apontando para o bucket do target.

    `catalogo_novo`: o bucket ainda não tinha catálogo, então o dbt pode começar de um vazio.
    """
    variaveis = {"bucket_lake": lake.bucket, **(variaveis or {})}
    if catalogo_novo:
        variaveis[VAR_PERMITIR_CATALOGO_VAZIO] = True
    comando = [
        "dbt",
        "run",
        "--select",
        selecao,
        "--vars",
        json.dumps(variaveis),
        "--project-dir",
        str(DBT_DIR),
        "--profiles-dir",
        str(DBT_DIR),
        "--target",
        lake.target,
    ]
    if full_refresh:
        comando.append("--full-refresh")
    return comando


def rodar_dbt(lake: LakeDoTarget, selecao: str, variaveis: dict | None = None, **opcoes) -> None:
    subprocess.run(comando_dbt_run(lake, selecao, variaveis, **opcoes), cwd=str(DBT_DIR), check=True)
