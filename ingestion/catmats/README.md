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

A primeira fotografia da demonstração em escala real veio do CSV oficial
previamente baixado e auditado. As duas seguintes são derivações sintéticas
para validar alterações, exclusões e reaparecimento.
A fotografia de referência apresentou 346.937 linhas, zero alertas e zero
divergências, também na conferência independente em Python e PyArrow.
O CSV tinha 129.693.388 bytes e o Parquet tinha 10.707.323 bytes, uma redução
de 91,7441%. A conversão levou 9,9198 s, com pico de RSS de 1.361.840 KiB
no ambiente de validação.

## Próximas etapas

O NCM é validado por formato. A existência e a vigência na nomenclatura serão
avaliadas na integração com os dados de referência. As próximas etapas incluem
avaliação de completude, publicação por target, integração com a CLI e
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
O orquestrador prepara os lotes localmente. A aplicação exige a liberação
explícita da completude. O manifesto avança a referência depois que o
aplicador valida o marcador persistido no DuckLake.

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
orquestrador registra observações e seleciona a última fotografia
efetivamente aplicada. A decisão de completude cabe ao responsável pela
liberação do lote. Os testes de captura simulam as respostas e rodam com `python -m pytest -q tests/catmats`.

## Manifesto local do CATMAT

O manifesto usa um banco DuckDB dedicado de caminho explícito. A abertura
migra os esquemas v1 e v2 para v3, preserva os dados anteriores e separa os
marcadores de aplicações locais das evidências sintéticas. Os caminhos
referenciam artefatos locais. O chamador verifica a integridade antes do reúso.

| Entidade | Identidade e função |
| --- | --- |
| Conteúdo | SHA-256 do CSV decodificado, tamanho e caminho canônico inicial |
| Observação | ID da ocorrência fornecido pelo chamador, fonte, instante UTC, metadados HTTP e conteúdo |
| Fotografia aceita | ID próprio e par único de conteúdo e versão de conversão, com Parquet, hash físico, linhas e alertas |
| Lote | ID próprio e intenção única por fonte, ambiente, geração-base, fotografia candidata e versão do comparador |
| Referência aplicada | Par fonte e ambiente, geração monotônica e fotografia aplicada. A geração zero representa ausência de referência |
| Evento de lote | Ordem e registro de preparo, artefato, decisão, tentativa, aplicação ou obsolescência |
| Preparação | Observação e ambiente, versão do comparador, fotografia, geração e lote opcional |

O mesmo SHA-256 pode aparecer em várias observações, com ETags diferentes.
O registro repetido da mesma ocorrência exige os mesmos dados. O caminho
canônico inicial de um conteúdo é preservado, e tamanho conflitante para o
mesmo SHA-256 é rejeitado. A aceitação registra o resultado da validação e
da conversão. Uma fotografia aceita pode ser localizada por conteúdo e
versão sem se tornar a referência da próxima comparação.

### Interfaces públicas

- Entre em `Manifesto(caminho)` com `with` para abrir ou inicializar o banco.
- `registrar_observacao(id_observacao, fonte, captura)` persiste a ocorrência
  HTTP. `consultar_observacao` devolve fonte e metadados para retomada.
- `registrar_fotografia` persiste o resultado do conversor.
  `encontrar_fotografia` busca por conteúdo e versão. `consultar_fotografia`
  resolve o ID para recuperar o caminho e os metadados.
- `referencia_aplicada(fonte, ambiente)` informa a base confirmada.
  `preparar_lote` recebe a geração e a fotografia-base usadas na comparação.
  `registrar_delta` associa o Parquet e as três contagens sem liberar o lote.
- `bloquear_completude` e `liberar_completude` exigem responsável e
  justificativa. A liberação exige um delta registrado, inclusive se vazio.
- `iniciar_aplicacao` vincula o lote ao catálogo local. Após o commit,
  o aplicador consulta o marcador e chama `confirmar_aplicacao_catalogo`.
  `confirmar_aplicacao` com evidência sintética atende aos testes.
- `registrar_falha` anexa uma tentativa mantendo o estado.
  `listar_pendentes`, `consultar_lote` e `consultar_eventos` apoiam a retomada.

### Estados e retomada

~~~mermaid
stateDiagram-v2
    [*] --> preparado
    preparado --> bloqueado: completude insuficiente
    preparado --> pronto: liberar com delta
    bloqueado --> pronto: liberar com justificativa e delta
    pronto --> bloqueado: nova decisão de completude
    pronto --> em_aplicacao: iniciar
    em_aplicacao --> aplicado: confirmar após verificar o marcador
    preparado --> obsoleto: outra aplicação avança a referência
    bloqueado --> obsoleto: outra aplicação avança a referência
    pronto --> obsoleto: outra aplicação avança a referência
    aplicado --> [*]
    obsoleto --> [*]
~~~

A confirmação atualiza estado e referência na mesma transação local e
invalida outras intenções da geração anterior no mesmo ambiente. A repetição
com a mesma evidência devolve a geração que o lote confirmou. Retomar um
lote usa sua chave original, incluindo a geração-base. Na sequência
A → B → A, o segundo A reutiliza a fotografia aceita, mas a transição B → A
tem outra geração-base e outro lote.

Uma falha registrada não muda o estado. Um lote em aplicação após
interrupção requer reconciliação da evidência antes de qualquer repetição
de efeitos externos. Um lote vazio segue as mesmas decisões e pode avançar
a referência sem fabricar eventos de catálogo.

O fluxo local pressupõe um escritor por vez. O aplicador confirma a
referência depois de verificar o marcador no DuckLake. A integração
institucional ainda precisa definir coordenação de escritores, validação
de completude e recuperação entre catálogo e manifesto.

## Preparação local de uma execução

Use uma identidade de execução estável para retomar a mesma observação. A
fonte e o ambiente identificam o fluxo, e as versões identificam os
contratos usados para converter e comparar.

~~~python
from pathlib import Path

from ingestion.catmats.orquestracao import preparar_execucao

diretorio = Path("dados/catmat-local")
resultado = preparar_execucao(
    diretorio,
    diretorio / "manifesto.duckdb",
    fonte="catmat-cnbs",
    ambiente="teste",
    execucao="coleta-2026-12-15",
    versao_conversao="1",
    versao_comparador="1",
)
print(resultado.situacao, resultado.diagnostico)
~~~

~~~mermaid
flowchart TD
    A[Abrir manifesto] --> B{Lote em aplicação?}
    B -->|Sim| C[Retornar necessidade de reconciliação]
    B -->|Não| D[Recuperar observação ou capturar CSV]
    D --> E[Conferir hash e aceitar ou reutilizar fotografia]
    E --> F{Mesma fotografia já aplicada?}
    F -->|Sim| G[Registrar execução sem lote]
    F -->|Não| H[Preparar intenção com a geração aplicada]
    H --> I[Gerar ou validar delta e registrar]
    I --> J[Retornar lote e diagnóstico]
~~~

A referência HTTP é a observação mais recente da mesma fonte entre as que
têm ETag e CSV íntegro, ordenada por instante UTC e ID. A referência do
delta é a fotografia aplicada da fonte e do ambiente. Quando uma execução
já foi registrada, ela retoma sua decisão original. Trocar as versões
depois de preparar a execução exige outra identidade de execução.

| Artefato | Identidade do caminho |
| --- | --- |
| CSV | `csv/<sha256>.csv` |
| Fotografia | `fotografias/<sha-do-csv>-<sha-da-versao>.parquet` |
| Delta | `deltas/<id-do-lote>.parquet` |
| Temporário | Diretório exclusivo por tentativa em `temporarios/` |
| Diagnóstico de falha | `falhas/<id-da-observação>.jsonl` |
| Manifesto | Arquivo DuckDB do caminho informado |

O hash físico do Parquet é registrado separadamente do nome lógico.
Antes de usar um artefato registrado, a preparação verifica o hash e a
estrutura correspondente. O CSV usa também o tamanho informado. Se uma
publicação de Parquet ficou sem registro, a retomada reconstrói o resultado
esperado e compara schema e linhas nos dois sentidos antes de adotar o
arquivo existente. Um Parquet registrado que desapareceu só é republicado
se for possível reproduzir seu hash físico. Uma divergência interrompe a
execução e o arquivo existente é preservado. CSV registrado ausente ou
fotografia aplicada indisponível exigem recuperação do artefato original.

`preparar_execucao` retorna o lote preparado, bloqueado, pronto, aplicado
ou obsoleto conforme o vínculo persistido. Um lote em aplicação no mesmo
escopo retorna `reconciliacao_necessaria` sem iniciar outra captura.
A mesma fotografia já aplicada registra `sem_mudancas`. Uma fotografia
diferente com delta vazio mantém um lote que exige confirmação explícita.

O diagnóstico traz registros anteriores e atuais, diferença em linhas
e percentual quando houver base, contagens de operações e alertas. A
observação no resultado contém as evidências HTTP. A diferença em linhas é
calculada como atual menos anterior. Esses dados apoiam a revisão de
completude. A liberação e o avanço da referência continuam separados da
preparação. O diretório requer hard links e um escritor local por vez.

### Preparação incremental pela CLI

Use o profile `colibri` com um target DuckLake local, alias `lake` e
diretório de dados já existente. Por exemplo, para um `profiles.yml`
em `dados/catmat-local`, configure o target `local` com
`attach.path: ducklake:catmat.ducklake` e
`attach.options.data_path: lake`. Caminhos no profile são relativos
à pasta do profile.

~~~bash
colibri pipeline catmat-preparar --target local --profiles-dir dados/catmat-local \
  --artefatos dados/catmat-local/artefatos --manifesto dados/catmat-local/manifesto.duckdb \
  --execucao coleta-2026-12-18
~~~

O comando usa a fonte oficial CNBS. Reutilize os mesmos caminhos, target
e identificador de execução para retomar a mesma observação. A saída JSON
mostra o estado, o ID do lote, o diagnóstico de completude e as contagens
de INSERT, UPDATE e DELETE. Uma execução sem mudanças pode terminar sem
lote. A liberação de completude e a aplicação continuam etapas explícitas.
`colibri pipeline run --apenas catmats` continua acionando o legado.

## Aplicação em DuckLake local

Para obter o destino de um target do dbt, use `aplicar_lote_do_target_local`
com uma pasta de profiles explícita. Configure um único `attach` com
alias `lake`, catálogo local e `options.data_path` local. Caminhos
relativos partem da pasta de `profiles.yml`. Crie antes o diretório de
dados. Use o mesmo nome de target como `ambiente` ao preparar o lote.
Após a liberação de completude, chame:

~~~python
from pathlib import Path

from ingestion.catmats.aplicacao import aplicar_lote_do_target_local

referencia = aplicar_lote_do_target_local(
    Path("dados/catmat-local/manifesto.duckdb"),
    pasta_profiles=Path("dados/catmat-local"),
    target="local",
    lote_id="id-do-lote-liberado",
    fonte="catmat-cnbs",
)
~~~

A função só aceita um target local e valida o destino antes de abrir o
manifesto. Ela não carrega credenciais nem baixa ou publica catálogos.
O comando institucional e o pipeline legado seguem com seus próprios
targets e comportamento padrão.

O aplicador recebe explicitamente o lote, a fonte, o ambiente, o manifesto e
os caminhos locais do catálogo e dos dados. O diretório de dados precisa
existir. Cada catálogo CATMAT tem uma fonte e um ambiente próprios. Use um
escritor local por vez e mantenha os artefatos estáveis durante a aplicação.

~~~python
from pathlib import Path

from ingestion.catmats.aplicacao import aplicar_lote_local
from ingestion.catmats.manifesto import Manifesto

raiz = Path("dados/catmat-local")
dados = raiz / "lake"
dados.mkdir(parents=True, exist_ok=True)
manifesto = raiz / "manifesto.duckdb"
lote_id = "id-do-lote-selecionado"

# Execute somente após uma decisão explícita de completude.
with Manifesto(manifesto) as banco:
    banco.liberar_completude(lote_id, responsavel="operador local", justificativa="evidência registrada da revisão")

referencia = aplicar_lote_local(
    manifesto, raiz / "catmat.ducklake", dados, lote_id=lote_id, fonte="catmat-cnbs", ambiente="teste"
)
print(referencia)
~~~

O aplicador confere a geração no manifesto e no catálogo, o vínculo do
lote, o hash, o esquema e as contagens do delta. Confere também a identidade
do catálogo e seu caminho de dados. A extensão DuckLake precisa estar
disponível localmente. O manifesto migra bancos v1 e v2 para a versão 3 e
preserva as evidências sintéticas existentes em um campo próprio.

O aplicador é o único escritor de eventos no staging físico
`catmats_eventos`. A tabela `catmats_lotes` registra o marcador na mesma
transação dos eventos, inclusive para um lote vazio. Após o commit, o
aplicador reabre o catálogo, verifica o marcador e confirma a referência no
manifesto. A retomada consulta o mesmo catálogo e aproveita o marcador
confirmado. Se identidade, geração ou marcador registrado divergirem, a
execução interrompe com diagnóstico.

O dbt publica `stg_catmats__mudancas_itens` como view dos eventos e
`int_catmats__versoes_itens` como histórico SCD Type 2. O histórico usa
intervalos `[valido_de, valido_ate)` com fim exclusivo. A ordem durável
dos lotes define a sequência. A vigência começa na observação ou, quando
necessário, um microssegundo após o último lote para assegurar intervalos
ordenados. `observado_em` e `dataHoraAtualizacao` conservam seus valores de
origem. DELETE encerra a última versão, e o reaparecimento abre outra.
Uma versão vigente tem intervalo aberto. Já `statusItem` é o estado
informado pelo catálogo. Uma versão vigente pode ter `statusItem = false`.

A transação do catálogo cobre eventos e marcador. A confirmação no banco
do manifesto ocorre depois, em outra transação. A garantia de retomada
depende da identidade e integridade do catálogo local. A resolução do
target institucional, a coordenação entre escritores e a publicação
remota são etapas posteriores.

~~~bash
python -m pytest -q tests/catmats/test_aplicacao.py
python -m pytest -q tests/catmats
~~~

### Liberação de completude pela CLI

Após revisar o diagnóstico de completude retornado pela
preparação, registre explicitamente a decisão de liberação:

```bash
colibri pipeline catmat-liberar \
  --manifesto dados/catmat-local/manifesto.duckdb \
  --lote-id ID_DO_LOTE \
  --responsavel "Nome do responsável" \
  --justificativa "Evidências de completude verificadas"
```

Todos os parâmetros são obrigatórios. O comando rejeita
identificadores, responsáveis e justificativas vazios.

A liberação utiliza as regras existentes do manifesto e
permite a transição do lote para o estado `pronto`.

A saída JSON informa o identificador, o estado do lote,
o responsável e a justificativa.

A operação não aplica eventos no DuckLake nem avança a
referência da última fotografia aplicada.

### Aplicação incremental pela CLI

Após preparar o lote com `catmat-preparar`, revise o diagnóstico
de completude antes de autorizar sua aplicação.

A decisão de completude deve ser registrada explicitamente no
manifesto, com responsável e justificativa:

```python
from pathlib import Path
from ingestion.catmats.manifesto import Manifesto

with Manifesto(Path("dados/catmat-local/manifesto.duckdb")) as banco:
    banco.liberar_completude(
        "ID_DO_LOTE",
        responsavel="RESPONSAVEL",
        justificativa="JUSTIFICATIVA_DA_LIBERACAO",
    )
```

Após a liberação, execute:

```bash
colibri pipeline catmat-aplicar \
  --target local \
  --profiles-dir dados/catmat-local \
  --manifesto dados/catmat-local/manifesto.duckdb \
  --lote-id ID_DO_LOTE
```

O comando retorna um JSON com o target, o ID do lote,
a geração e o identificador da fotografia aplicada.

Lotes não liberados são rejeitados. A reaplicação de um lote
já confirmado no mesmo catálogo não duplica eventos.
A operação permanece restrita a targets DuckLake locais.

### Demonstração reproduzível

A partir da raiz do repositório, com DuckLake e os pacotes do dbt já
disponíveis no ambiente, execute o exemplo em um diretório novo. Ele
fornece três fotografias sintéticas ao orquestrador e cria um profile
local junto ao catálogo. O aplicador efetua os commits nesse catálogo.

~~~bash
python -m ingestion.catmats.exemplo_local dados/catmat-demo
dbt build --project-dir dbt --profiles-dir dados/catmat-demo --target local \
  --vars '{"bucket_lake":"fixture-local","bucket_arquivos":"fixture-local","catmats_incremental_habilitado":true}' \
  --select stg_catmats__mudancas_itens int_catmats__versoes_itens catmat_eventos_unicos catmat_sem_sobreposicao
~~~

Para demonstrar retomada entre processos, informe uma fotografia por
execução e use uma raiz dedicada por ambiente da demonstração. O exemplo
usa a fonte sintética `catmat-demonstracao` e o ambiente `local`. Cada raiz
tem seu próprio manifesto v3 (`manifesto.duckdb`), catálogo (`catmat.ducklake`),
dados DuckLake (`lake/`) e artefatos (`artefatos/`). Mantenha esses
caminhos entre execuções e use um escritor por vez.

~~~bash
python -m ingestion.catmats.exemplo_local dados/catmat-retomada --fotografia a
python -m ingestion.catmats.exemplo_local dados/catmat-retomada --fotografia b
python -m ingestion.catmats.exemplo_local dados/catmat-isolado --fotografia b
~~~

A primeira execução parte da geração 0 e aplica dois INSERTs. Na segunda,
`geracao_base` é 1 e `fotografia_base_id` é o `fotografia_id` da primeira
execução. O delta contém um INSERT, um UPDATE e um DELETE. Na raiz isolada,
a mesma fotografia `b` parte da geração 0, sem fotografia base, e gera
dois INSERTs. Sem `--fotografia`, o exemplo continua aplicando as três
fotografias em um diretório novo.

A variável `catmats_incremental_habilitado` habilita o source, os modelos e
os testes incrementais. Seu valor padrão é `false`. A CLI continua no
fluxo legado, cujo seletor é `stg_catmats`. Use a habilitação explícita
depois que o aplicador criar `catmats_eventos` no catálogo local.
