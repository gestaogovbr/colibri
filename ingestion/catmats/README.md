# CATMAT — captura, validação e deltas locais

O pipeline legado consulta todas as páginas da API a cada execução, recalcula os
hashes por página e alimenta o staging com um CSV local. Páginas são úteis para
controlar a extração, mas sua composição pode mudar sem identificar por si só
quais materiais foram inseridos, atualizados ou removidos.

Esta etapa prepara uma fotografia tipada a partir do CSV oficial do CNBS, fonte
prevista para a coleta semanal. A CLI continua chamando o pipeline legado. Os
módulos deste diretório também podem receber um CSV já disponível localmente.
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
orquestração de capturas, garantia de completude da fotografia, manifesto,
staging incremental, histórico SCD Type 2, integração com a CLI e
enriquecimento com margens de preferência.

## Deltas entre fotografias

O comparador recebe dois Parquets locais com o schema tipado acima, na ordem
definida pelo conversor. As fotografias devem estar completas, passar pela
validação do conversor e permanecer estáveis durante a leitura. O comparador
confere esquema, presença de registros e chaves positivas,
preenchidas e únicas. Uma fotografia anterior indicada por um caminho deve
existir e ser legível. Somente `None` representa primeira carga.

~~~python
from pathlib import Path

from ingestion.catmats.delta import gerar_delta

contagens = gerar_delta(
    anterior=Path("dados/snapshot-anterior.parquet"),
    atual=Path("dados/snapshot-atual.parquet"),
    destino=Path("dados/delta-catmat.parquet"),
)
print(contagens)
~~~

| Operação | Condição | Campos gravados |
| --- | --- | --- |
| INSERT | Item presente somente na fotografia atual, incluindo primeira carga e reaparecimento | Linha atual completa |
| UPDATE | Item nas duas fotografias, com algum atributo diferente | Linha atual completa |
| DELETE | Item presente somente na fotografia anterior | Linha anterior completa |

A comparação usa `codigoItem` como chave. As inclusões e exclusões usam
`ANTI JOIN`. O `INNER JOIN` identifica atualizações e `IS DISTINCT FROM`
compara todos os atributos, incluindo `dataHoraAtualizacao`. Dois nulos são
equivalentes e uma mudança de ou para nulo é uma atualização. Alterações em
`statusItem` também são atualizações. A ordem física das linhas é livre.

A saída tem os 12 campos de negócio seguidos de `operacao` (VARCHAR). Um
delta sem eventos produz um Parquet ZSTD vazio com o mesmo schema e três
contagens zeradas. O arquivo é validado antes de disponibilizar o destino
por hard link, com as mesmas condições da conversão local.

Um arquivo parcial com schema e chaves válidos pode gerar DELETEs indevidos.
O comparador produz eventos locais. A escolha da última fotografia aplicada
e a verificação de completude pertencem à futura orquestração. Manifesto,
staging incremental e SCD Type 2 ainda não estão implementados.

## Captura HTTP do CSV

`baixar_snapshot(destino, referencia=None)` recebe a fotografia oficial por
GET em streaming com timeouts de conexão e leitura. O resultado registra
status, caminho, SHA-256 e tamanho do CSV, ETag, Last-Modified e instante UTC.
Um 200 retorna `recebido`. Um 304 retorna `nao_modificado` e o caminho local
da referência, sem gravar no destino. A referência só autoriza
`If-None-Match` quando seu SHA-256 confere. A integridade é conferida novamente
antes de reutilizar um 304. Se a referência tiver mudado ou o ETag retornado
for incompatível, a captura repete o GET sem condição uma vez.

O SHA-256 identifica os bytes decodificados. Last-Modified é metadado
auxiliar. O tamanho de transporte é verificado quando informado, inclusive
para gzip, cujo comprimento representa os bytes compactados. Respostas vazias,
parciais e falhas de transporte são rejeitadas. O CSV recebido é publicado
com o mesmo padrão local de temporário e hard link. O recebimento ainda exige
validação estrutural e semântica para produzir uma fotografia tipada.

~~~python
from pathlib import Path

from ingestion.catmats.captura import baixar_snapshot
from ingestion.catmats.parquet import converter_para_parquet

recebido = baixar_snapshot(Path("dados/captura-catmat.csv"))
total, alertas = converter_para_parquet(recebido.caminho, Path("dados/snapshot-catmat.parquet"))
~~~

Nas próximas execuções, o chamador pode passar uma `ReferenciaHTTP` com
caminho, SHA-256 e ETag de uma captura da mesma fonte. A referência precisa ter conteúdo, permanecer
estável e usar um ETag singular válido. A ausência de Content-Length e de enquadramento verificável
pelo transporte pode impedir distinguir o fim legítimo de um corte silencioso.
Uma fotografia parcial pode passar nas validações de estrutura e tipos. O
orquestrador precisará avaliar completude antes de liberar DELETEs, registrar
observações e selecionar a última fotografia efetivamente aplicada. Os testes
de captura simulam todas as respostas e rodam com `python -m pytest -q tests/catmats`.
