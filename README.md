<picture>
  <source media="(prefers-color-scheme: dark)" srcset="site/img/colibri_vinculo_negativa.svg">
  <img src="site/img/colibri_vinculo_colorida.svg" alt="Colibri, do Observatório de Contratações Públicas" width="480">
</picture>

O Colibri é o ambiente de dados das compras públicas do Observatório de Contratações
Públicas, do Ministério da Gestão e da Inovação em Serviços Públicos (MGI): um lakehouse
com bases de compras públicas tratadas e documentadas, prontas para consultar em SQL,
Python ou R.

- **Conheça o Colibri:** https://gestaogovbr.github.io/colibri/
- **Documentação completa** — instalação passo a passo, guia do analista (SQL, R,
  Python, DuckDB UI) e guia do desenvolvedor:
  https://gestaogovbr.github.io/colibri/documentacao/

Este README é o caminho mais curto para **instalar o Colibri e consultar os dados**.

# Instalação

## 1. Python

O Colibri requer Python 3.12 ou superior.

Se ainda não tiver o Python instalado:

<details>
<summary>Mac</summary>

Recomendamos instalar via [Homebrew](https://brew.sh/) em vez de baixar o
instalador do site oficial, pois este último exige rodar manualmente o
`Install Certificates.command` para que o Python reconheça certificados SSL
corretamente.

Se já tiver o Homebrew instalado, rode:

```bash
brew install python@3.12
```

</details>

<details>
<summary>Windows/Linux</summary>

Baixe o instalador em
[python.org/downloads](https://www.python.org/downloads/) e siga as
instruções. No Windows, marque a opção *Add python.exe to PATH* na primeira
tela do instalador.

</details>

## 2. Clonar o repositório e criar o ambiente virtual

Um ambiente virtual isola as dependências do Colibri do resto do sistema. Crie-o
dentro da pasta do repositório, com o nome `env` — é o que o `.gitignore` e o
restante da documentação assumem.

**Mac / Linux**

```bash
git clone https://github.com/gestaogovbr/colibri
cd colibri
python3 -m venv env
source env/bin/activate
```

**Windows (PowerShell)**

```powershell
git clone https://github.com/gestaogovbr/colibri
cd colibri
python -m venv env
.\env\Scripts\Activate.ps1
```

Se o PowerShell bloquear a ativação com um erro de política de execução, rode
uma vez (sem precisar de administrador) e ative de novo:

```powershell
Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
```

Com o ambiente ativo, o prompt passa a mostrar `(env)`. Ative-o sempre que abrir
um terminal novo para usar o colibri.

## 3. Instalar a CLI

```bash
pip install -e .
colibri --help
```

## 4. Credenciais

Copie o template e preencha com as credenciais que você recebeu:

```bash
cp .segredos_template.yml .segredos.yml     # Windows: copy .segredos_template.yml .segredos.yml
```

O arquivo tem dois perfis:

- `colibri-token-visualizador` — **somente leitura**. É o que os comandos
  `colibri lake` usam por padrão, e tudo de que você precisa para consultar os dados.
- `colibri-token-desenvolvedor` — leitura e escrita, para rodar pipelines e alterar
  o lake. Só quem desenvolve precisa dele (veja [Para desenvolver](#para-desenvolver)).

Enquanto o Colibri está em fase de testes, as credenciais são concedidas pela equipe
do projeto: peça a sua pelo e-mail do Observatório,
[seges.decs.observatorio@gestao.gov.br](mailto:seges.decs.observatorio@gestao.gov.br).
Sem elas, é possível apontar o Colibri para um bucket S3 próprio — veja
[Instalar o ambiente em um S3 próprio](https://gestaogovbr.github.io/colibri/documentacao/04-guia-instalacao.html#instalar-o-ambiente-em-um-s3-próprio).

Pronto. Não há mais nada a baixar: os comandos `lake` buscam o catálogo do lake
(`meta.ducklake`) no bucket a cada execução.

# Consultar os dados

```bash
colibri lake tables                     # tabelas e views do catálogo, com contagem de linhas
colibri lake query "<sql>"              # consulta SQL livre
colibri lake download <tabela>          # exporta uma tabela para parquet local
colibri lake ui                         # abre a DuckDB UI no navegador, conectada ao lake
```

## No SQL, o nome completo; nos outros comandos, só o nome

Os exemplos abaixo usam as compras do ComprasGov, uma das bases mais importantes do
Colibri.

> [!WARNING]
> **ComprasGov:** a fonte desses dados foi descontinuada pelo MGI, e um novo pipeline
> está sendo desenvolvido para a nova fonte. As tabelas `*_pncp_comprasgov_*` continuam
> no lake, com os dados extraídos até a descontinuação.

Numa consulta SQL a tabela precisa do caminho completo, `lake.<schema>.<tabela>`:

```bash
colibri lake query "SELECT count(*) FROM lake.main_marts.mrt_pncp_comprasgov_compras"
# contagem de linhas por ano
colibri lake query "SELECT ano_compra, count(*) FROM lake.main_marts.mrt_pncp_comprasgov_compras GROUP BY ALL ORDER BY 1"
```

Se faltar o caminho, o erro já traz o nome certo:

```
x Catalog Error: Table with name mrt_pncp_comprasgov_compras does not exist!
Did you mean "lake.main_marts.mrt_pncp_comprasgov_compras"?
```

No `download` basta o nome da tabela — o Colibri descobre o schema:

```bash
colibri lake download mrt_pncp_comprasgov_compras                                  # salva ./mrt_pncp_comprasgov_compras.parquet
colibri lake download mrt_pncp_comprasgov_compras --destino ~/dados/compras.parquet
```

Os schemas seguem as camadas do dbt:

| Schema | O que tem |
|--------|-----------|
| `main_marts` | tabelas finais para análise — **comece por aqui** |
| `main_intermediate` | dados tratados, com histórico versionado (SCD2) |
| `main_staging` | dados como chegaram da fonte |

## O que existe hoje

| Tema | Tabelas | Schema |
|------|---------|--------|
| Margens de preferência | `mrt_margem__ncms_cics`, `mrt_margem__ncms_ciiapac` — NCMs com margem de preferência em vigor, por resolução (CICS / CIIAPAC) | `main_marts` |
| ComprasGov | `mrt_pncp_comprasgov_compras`, `mrt_pncp_comprasgov_itens`, `mrt_pncp_comprasgov_resultados` — versão atual de cada compra, item e resultado; o histórico de cada registro está em `int_pncp_comprasgov__*` | `main_marts` e `main_intermediate` |
| Notas fiscais eletrônicas | `stg_nfe_cgu__nf`, `stg_nfe_cgu__itens`, `stg_nfe_cgu__eventos` — camada tratada em breve | `main_staging` |
| NCM | `int_ncm`, `int_ncm_prefixos` | `main_intermediate` |
| Tradutor CATMAT → NCM | `mrt_tradutor_catmat_ncm__mapeamento_ia` — classificação humana com apoio de IA | `main_marts` |
| CATMAT | em breve | — |

A lista completa e atual é a do `colibri lake tables`.

## DuckDB UI

`colibri lake ui` abre a [DuckDB UI](https://duckdb.org/2025/03/12/duckdb-ui)
no navegador, já conectada ao lake — um caderno de SQL com resultado imediato,
tipo de dado e percentual de nulos por coluna. Pressione Enter no terminal para
encerrar.

Na primeira abertura a UI carrega um caderno-exemplo do próprio DuckDB
("DuckDB UI basics"); a última célula dele grava um `trains.csv` de 33 MB na
pasta de onde você rodou o comando. É só um conjunto de dados de amostra — pode
apagar (`trains.csv` está no `.gitignore` para não entrar em commit por engano).

## Bucket e credencial

Todos os comandos `lake` aceitam `--bucket` (padrão `colibri-prod`) e `--segredo`
(padrão `colibri-token-visualizador`) — útil para apontar a um ambiente próprio.

# Validação

Uma checagem rápida de sanidade: compras publicadas por ano, para comparar com o
painel ["PNCP em Números"](https://pncp.gov.br/app/pncp-em-numeros). Como a fonte do
ComprasGov foi descontinuada, os períodos posteriores à descontinuação ficam abaixo do painel.

```bash
colibri lake query "SELECT substr(data_publicacao_pncp, 1, 4) AS ano, count(*) AS compras FROM lake.main_marts.mrt_pncp_comprasgov_compras GROUP BY 1 ORDER BY 1"
```

# Para desenvolver

Rodar pipelines, escrever no bucket e manter o lake exigem o
`colibri-token-desenvolvedor`, o dbt configurado (`dbt deps`, `dbt/profiles.yml`)
e, para não tocar a produção, um ambiente próprio. Os comandos:

```bash
colibri pipeline run --apenas <fonte> [--target dev]   # ncm, pncp-comprasgov, catmats, nfe-cgu, margem-preferencia, tradutor-catmat-ncm
colibri bucket <comando>                # list, download, upload, delete, purge, clone
colibri sincronizar [--target dev]      # baixa manifestos e o catálogo do target, antes do `dbt run`
colibri lake drop-table <tabela>        # exclusão lógica (recuperável via time travel)
colibri lake maintenance                # expira snapshots antigos e apaga parquets órfãos
colibri docs [--target prod]            # documentação dos modelos dbt (exige o dbt configurado)
```

Os comandos que usam um catálogo local (`pipeline run`, `sincronizar`, `bucket clone
--target`) o tiram de um target do `dbt/profiles.yml`: o bucket é o do `data_path` e o
arquivo é o do `attach.path` (`meta.ducklake` no `prod`, `meta_dev.ducklake` no `dev`).
No bucket, o catálogo se chama sempre `meta.ducklake`. Os comandos `lake --bucket` usam
uma cópia temporária e não alteram nenhum desses arquivos.

`colibri <comando> --help` mostra as opções. O passo a passo — instalação do dbt,
ambiente de desenvolvimento, camadas, testes e checklist de PR — está no site:

- [Guia de instalação](https://gestaogovbr.github.io/colibri/documentacao/04-guia-instalacao.html) — passos 4 a 6: dbt e `profiles.yml`
- [Guia do desenvolvedor](https://gestaogovbr.github.io/colibri/documentacao/05-guia-desenvolvedor.html)
- [Guia do analista](https://gestaogovbr.github.io/colibri/documentacao/06-guia-analista.html) — conexão direta via R e Python

# Arquitetura

```
R2 (colibri-prod)
├── meta.ducklake          ← catálogo DuckLake (metadados)
└── lake/
    ├── main_staging/
    ├── main_intermediate/
    └── main_marts/        ← parquets das tabelas

R2 (colibri-arquivos)
└── ...                    ← arquivos brutos das fontes, por pipeline
```

# Desinstalação

```bash
pip uninstall colibri
```

Ou simplesmente apague a pasta `env/` — o ambiente virtual inteiro vai junto.
