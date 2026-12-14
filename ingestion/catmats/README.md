# CATMAT — validação e conversão local

O pipeline legado consulta todas as páginas da API a cada execução, recalcula os
hashes por página e alimenta o staging com um CSV local. Páginas são úteis para
controlar a extração, mas sua composição pode mudar sem identificar por si só
quais materiais foram inseridos, atualizados ou removidos.

Esta etapa prepara uma fotografia tipada a partir do CSV oficial do CNBS, fonte
prevista para a coleta semanal. A CLI continua chamando o pipeline legado. Os
módulos deste diretório recebem um CSV já disponível localmente.
[CSV oficial do CATMAT](https://repositorio.dados.gov.br/seges/comprasgov/catalogo_cnbs/catmat.csv)

## Fluxo

1. Valida cabeçalho, ordem e quantidade de campos do CSV UTF-8 com delimitador
   ponto e vírgula.
2. Carrega os 12 campos como texto no DuckDB, em lotes Arrow, com o ordinal
   auxiliar usado nos diagnósticos.
3. Valida identificadores positivos que caibam em INTEGER, textos obrigatórios,
   formato do NCM, booleanos estritos e timestamps representáveis sem perda
   em microssegundos. Depois confere unicidade do item e as relações classe–grupo
   e PDM–classe pelos códigos numéricos.
4. Conta alertas de nomes divergentes por código numérico de grupo, classe ou PDM.
   O alerta de prefixo conta classes distintas com pelo menos um código bruto de
   classe que não começa pelo código bruto do grupo.
5. Projeta as 12 colunas de negócio, grava o Parquet ZSTD em um diretório
   temporário junto ao destino e reabre o arquivo. Compara esquema, contagem e
   conteúdo com `EXCEPT ALL` nas duas direções, incluindo a multiplicidade das
   linhas. A ordem física das linhas é livre.

## Schema do snapshot

| Coluna | Tipo DuckDB | Aceita nulo |
| --- | --- | --- |
| codigoGrupo | INTEGER | Não |
| nomeGrupo | VARCHAR | Não |
| codigoClasse | INTEGER | Não |
| nomeClasse | VARCHAR | Não |
| codigoPdm | INTEGER | Não |
| nomePdm | VARCHAR | Não |
| codigoItem | INTEGER | Não |
| descricaoItem | VARCHAR | Não |
| codigoNcm | VARCHAR | Sim |
| aplicaMargemPreferencia | BOOLEAN | Sim |
| dataHoraAtualizacao | TIMESTAMP | Não |
| statusItem | BOOLEAN | Não |

Apenas os campos opcionais convertem o texto vazio em NULL. O NCM aceita
2, 4, 5, 6, 7 ou 8 dígitos ASCII quando preenchido. Zeros à esquerda, nomes,
descrições e espaços são preservados. Os booleanos aceitam exatamente `True`
ou `False`. A data usa calendário válido, sem fuso, com precisão de microssegundos.
O ordinal de diagnóstico fica apenas na carga bruta.

## Uso local

O diretório do destino precisa existir e aceitar hard links. O CSV precisa
permanecer estável durante a leitura.

~~~python
from pathlib import Path

from ingestion.catmats.parquet import converter_para_parquet

total, alertas = converter_para_parquet(
    Path("dados/catmat.csv"),
    Path("dados/catmat.parquet"),
)
print(total, alertas)
~~~

O hard link disponibiliza o nome do arquivo completo de forma atômica e
preserva um destino já existente, inclusive em caso de concorrência. Essa
operação por si só não garante durabilidade após uma falha abrupta de energia.
O DuckDB permite nulos no metadado físico do Parquet. A validação semântica
assegura o preenchimento dos campos obrigatórios antes da conversão.

## Testes e aceitação

~~~bash
python -m pytest -q tests/catmats
ruff check ingestion/catmats tests/catmats
ruff format --check ingestion/catmats tests/catmats
~~~

A fotografia de referência apresentou 346.937 linhas, zero alertas e zero
divergências, também na conferência independente em Python e PyArrow.
O CSV tinha 129.693.388 bytes e o Parquet tinha 10.707.323 bytes, uma redução
de 91,7441%. A conversão levou 9,9198 s, com pico de RSS de 1.361.840 KiB
no ambiente de validação.

## Próximas etapas

O NCM é validado por formato. A existência e a vigência na nomenclatura serão
avaliadas na integração com os dados de referência. As próximas etapas incluem
extração HTTP e garantia de estabilidade da fotografia, manifesto, cálculo de
deltas, staging incremental, histórico SCD Type 2, integração com a CLI e
enriquecimento com margens de preferência. Esses componentes ainda não estão
implementados nesta refatoração.
