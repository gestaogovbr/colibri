---
name: documentar-pipeline
description: Escreve ou atualiza o capítulo de um pipeline do Colibri (NCM, NF-e, margem etc.) na parte "Pipelines" do livro Quarto em docs/, com dicionário de dados gerado dos .yml do dbt, consultas SQL testadas no lake e conferência das menções a modelos e colunas no portal e no livro. Use quando pedirem para documentar um pipeline, atualizar a página de um pipeline depois de mudar modelos ou colunas, ou conferir se a documentação cita os nomes certos.
---

# Documentar um pipeline do Colibri

Cada pipeline tem um capítulo no livro (`docs/`, na `main`), na parte
**Pipelines**. O capítulo explica o pipeline a quem vai rodá-lo ou consultar suas tabelas:
de onde vêm os dados, como o pipeline funciona, o que cada modelo e coluna significa, como
consultar e o que pode dar errado. O exemplo de referência é `docs/pipelines/ncm.qmd`.

O capítulo serve **a desenvolvedores e a analistas**: não o apresente como parte do guia do
desenvolvedor (nem em título, subtítulo, descrição ou texto de busca) nem do guia do
analista. Escreva cada seção para quem vai usá-la: as consultas, o dicionário e os cuidados
de leitura sem pressupor que o leitor conhece o código; o fluxo, o passo a passo da primeira
execução e os arquivos para quem vai rodar ou alterar o pipeline.

O livro, o código dos pipelines e esta skill estão no mesmo repositório. Chame os scripts
com o Python do ambiente do colibri, que tem `duckdb`, `yaml` e `click`:

```bash
SCRIPTS=.claude/skills/documentar-pipeline/scripts
alias python=env/bin/python
```

Eles rodam de qualquer pasta do repositório (os caminhos do git são resolvidos pela raiz)
e leem o código de um ref do git, não do disco. O ref padrão é o `HEAD`, isto é, o código
da branch em que está o capítulo. Para os tipos e as consultas, usam o `utils/` e o
`dbt/profiles.yml` do clone em que estão. O `profiles.yml` não é versionado, então, num
worktree, chame os scripts pelo caminho do clone principal ou passe `--pasta-codigo`.

| Script | O que faz |
|---|---|
| `gerar_dicionario.py` | gera o dicionário de dados (`_<fonte>-dicionario.qmd`) a partir dos `.yml` do dbt e, com `--target`, dos tipos do catálogo |
| `gerar_linhagem.py` | gera o grafo interativo de linhagem de todos os modelos (`_linhagem.qmd`), para o capítulo `pipelines/linhagem.qmd` |
| `verificar_mencoes.py` | confere se portal, README e livro citam modelos e colunas que existem no código |
| `testar_consultas.py` | roda, só para leitura, cada `colibri lake query "..."` da página e mostra a saída |
| `marcar_alteracoes.py` | põe na página renderizada uma caixa de seleção que marca o que o PR mudou em relação à página publicada |
| `posprocessar_artifact.py` | prepara o HTML do Quarto para publicar como artefato no claude.ai (opcional) |

## 1. Onde trabalhar

- Se o capítulo acompanha uma mudança de código (um pipeline novo, ou modelos e colunas
  que mudaram), atualize-o **na mesma branch e no mesmo PR** do código. Assim o capítulo
  chega ao ar junto com o código que descreve.
- Se é só documentação de um pipeline que já está na `main`, crie uma branch da `main`
  (`docs/pipeline-<fonte>`). Se o usuário estiver no meio de outro trabalho, use um worktree
  à parte para não mexer na branch dele.
- Página: `docs/pipelines/<nome>.qmd`, com o mesmo nome de `colibri pipeline run --apenas <nome>`.
- Registre o capítulo em `docs/_quarto.yml`, na parte Pipelines. A parte fica **no fim** de
  `chapters:`: no Quarto, todo capítulo listado depois de um `part:` entra nessa parte.

  ```yaml
      - part: Pipelines
        chapters:
          - pipelines/linhagem.qmd
          - pipelines/ncm.qmd
          - pipelines/<nome>.qmd
  ```

## 2. Levantar os fatos no código, nunca de memória

Leia, no ref certo: `ingestion/<fonte>/pipeline.py` (e o extrator), os `.sql` e `.yml` em
`dbt/modelos/*/<fonte>/`, variáveis em `dbt/dbt_project.yml`, testes em `tests/`, e
`utils/lake_do_target.py` para o fluxo comum (baixar catálogo, `dbt run`, enviar catálogo).
Toda afirmação da página (URL da API, mínimo de linhas, o que acontece numa exclusão, qual
target é o padrão) precisa vir de uma linha de código que você leu.

## 3. Estrutura do capítulo

Siga a do `ncm.qmd`, adaptando:

1. `# Pipeline de <fonte>`, um parágrafo do que ele faz e o comando que o roda.
2. `## Visão geral`: as tabelas que ele produz e para que servem.
3. `## A fonte`: URL, formato, periodicidade, limites.
4. `## Como funciona`: o fluxo passo a passo (extração, delta, dbt, envio do catálogo).
5. Seções próprias do pipeline (na NCM, `## O ciclo de vida de um código`).
6. `## Os modelos`: tabela modelo → camada → materialização → papel.
7. `## Dicionário de dados`: um parágrafo de introdução e `{{< include _<nome>-dicionario.qmd >}}`.
8. `## Perguntas frequentes`: `###` por pergunta, com consultas prontas.
9. `## Cuidados`: callouts (`caution` para o que corrompe dados, `warning` para o que
   engana, `note` para o resto), com título que diz o cuidado.
10. `## Primeira vez no pipeline`: lista numerada, com link para `../04-guia-instalacao.qmd`.
11. `## Arquivos principais`: tabela arquivo → papel, com links para o GitHub.

Regras de nome do projeto valem no texto: tabelas e colunas em português, código NCM só com
algarismos e o formatado em coluna à parte, prefixo de NCM com `prefixo_` no nome. Não
chame o Colibri de "mini lakehouse".

## 4. Dicionário de dados

Gere, nunca escreva à mão:

```bash
python $SCRIPTS/gerar_dicionario.py \
  --fonte <pasta da fonte em dbt/modelos/*/> \
  --saida docs/pipelines/_<nome>-dicionario.qmd \
  --target dev
```

- Sai um `###` por modelo (staging → intermediate → marts), com camada, esquema, descrição,
  testes do modelo e a tabela Coluna | Tipo | Descrição | Testes. Cada tipo ganha um ícone
  do Bootstrap Icons (classe `tipo-icone`, estilizada em `colibri.scss`).
- `--target` lê os tipos do catálogo local, só para leitura; sem ele, a coluna Tipo some.
  As views precisam existir com a definição atual: se o código mudou, rode antes `dbt run`
  dos modelos do pipeline nesse target (views só recriam metadados).
- O arquivo começa com `_` para o Quarto não o renderizar como página. Se uma descrição
  sair errada, corrija o `.yml` do dbt (no PR do código) e gere de novo.
- O script escapa `|`, `"`, `--`, `*`, `<`, `>`, `[`, `]` das descrições: sem isso o Pandoc
  quebra a tabela, troca `--vars` por travessão e vira aspas ao contrário.

### Linhagem dos modelos

O capítulo `docs/pipelines/linhagem.qmd`, o primeiro da parte Pipelines, mostra o grafo de
todos os modelos. Gere de novo o `_linhagem.qmd` sempre que um pipeline ganhar ou perder
modelos, colunas ou `ref()`, e depois de criar o capítulo de um pipeline (o grafo só põe o
link para o dicionário de quem já tem capítulo):

```bash
python $SCRIPTS/gerar_linhagem.py \
  --saida docs/pipelines/_linhagem.qmd --target dev
```

- Cada modelo aberto no grafo mostra as colunas do YAML (sem colunas no YAML, as do
  catálogo), com o ícone do tipo; o tipo e a descrição aparecem ao passar o mouse.
- O link vai para `<pipeline>.html#<modelo>`: a âncora que o `gerar_dicionario.py` põe no
  título de cada modelo do dicionário. Por isso o capítulo do pipeline precisa ter o
  dicionário gerado pelo script.
- Ao abrir ou fechar um modelo, o nó clicado fica no mesmo ponto da tela (o grafo rola para
  compensar o deslocamento), para o leitor não se perder. Ao mexer no
  `linhagem_modelo.html`, confira isso medindo `getBoundingClientRect().top` do nó antes e
  depois do clique, com a página já rolada até o grafo.
- O pipeline de cada modelo vem do `MODELOS_DBT` de `ingestion/<pipeline>/pipeline.py`; o
  script avisa quais modelos nenhum pipeline roda.
- Os modelos que não estão no catálogo do `--target` ficam com os tipos que já tinham no
  arquivo de `--saida`: basta ter no catálogo local o pipeline que mudou.
- O CI compara o grafo com o código (`--conferir docs/pipelines/_linhagem.qmd`) e avisa, sem
  falhar, se os modelos, os `ref()` ou os pipelines mudaram. Mudança só nas colunas não gera
  aviso.
- Confira numa captura de tela com um clique simulado: acrescente, numa cópia do HTML, um
  `<script>` que dispare `click` no nó (`[aria-label=<modelo>]`) e use
  `--virtual-time-budget=3000`. As 4 colunas do grafo devem caber a 1440 px de largura.
- Na prévia como artefato, troque nos links do `_linhagem.qmd` o `<pipeline>.html#` pela URL
  da prévia do capítulo do pipeline.

## 5. Consultas SQL

- Uma consulta por bloco `bash`, com `colibri lake query "` numa linha, o SQL em várias
  linhas indentadas (uma cláusula por linha) e `"` sozinho no fim.
- Sempre `ORDER BY` e `LIMIT` (20 é bom) em consultas que podem devolver muitas linhas.
  Selecione só as colunas que respondem à pergunta, para a saída caber no terminal.
- Teste todas:

  ```bash
  python $SCRIPTS/testar_consultas.py \
    docs/pipelines/<nome>.qmd --target dev
  ```

  Use `--copiar` se o catálogo estiver travado (ex.: `colibri lake ui-local` aberto): a
  consulta roda numa cópia temporária. Não encerre processos do usuário para liberar a trava.
  Confira se cada saída responde à pergunta da seção e se é legível.
- O catálogo do bucket pode estar defasado em relação ao local: não envie catálogo para
  bucket nenhum só para testar, e não grave nada.

## 6. Conferir as menções

```bash
python $SCRIPTS/verificar_mencoes.py --fonte <fonte>
```

Por padrão lê `site/index.html` (portal), `README.md` e `docs/` do disco; `--ref-docs`
lê de um ref. Aponta modelos citados que não existem (ex.: nomes antigos no
`06-guia-analista.qmd` ou no portal) e, na página do pipeline, nomes entre crases que não
aparecem no código. Nomes antigos citados de propósito (aviso de migração) entram num
comentário na página: `<!-- verificar_mencoes: ignorar stg_ncm int_ncm__prefixos -->`.
O portal (`site/`) está no mesmo repositório: corrija os nomes dele no mesmo PR.

## 7. Renderizar e olhar

```bash
cd docs && quarto render pipelines/<nome>.qmd
```

Sem avisos. Depois, tire uma captura da página inteira e **olhe** de fato:

```bash
"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless=new \
  --hide-scrollbars --window-size=1400,14000 \
  --screenshot=/tmp/pagina.png "file://$PWD/_book/pipelines/<nome>.html"
```

Recorte a imagem em pedaços de ~2000 px de altura (PIL) para ler. No modo headless, âncoras
na URL não rolam a página; para achar as seções, procure o quadradinho verde dos `h2`
(#00A37A) na coluna x≈331. Confira:

- Nada passa da borda direita da coluna de texto para trás do índice. Comandos longos vão em bloco de código com `\` no fim da linha, nunca inline.
- `colibri.scss` já tem as regras: código inline em parágrafo e lista quebra nos espaços
  (`white-space: pre-wrap`, porque o Bootstrap põe `pre` em todo `code`) e em palavras
  longas (`overflow-wrap: break-word`, não `anywhere`, que parte nomes em tabelas); em
  tabelas e blocos, o código fica inteiro (`word-break: normal`, contra o `.table a` do Quarto).
- Tabelas sem colunas espremidas, callouts com título, ícones de tipo aparecendo.

## 8. Publicar

Cada capítulo de `docs/pipelines/` sai com um carimbo de versão logo abaixo do título, posto
pelo filtro `docs/filtros/versao-capitulo.lua` na hora do render. O carimbo diz a data e o
commit da última alteração do capítulo (o `.qmd` e os arquivos que ele inclui) e o commit do
código de que o dicionário ou o grafo foram gerados: o último que mexeu em `dbt/` ou
`ingestion/`. Esse segundo commit vem do comentário que `gerar_dicionario.py` e
`gerar_linhagem.py` escrevem no topo do arquivo gerado: faça o commit do código e só então
gere de novo. Se o carimbo disser "com alterações ainda não commitadas", falta um commit.

1. Faça o commit (mensagem em português, no imperativo, sem `Co-Authored-By` do Claude).
   Não commite `docs/_book`. Nunca pule os hooks do pre-commit.
2. Pergunte antes de dar push e abrir o PR para a `main`.
3. No PR, o workflow `pages.yml` renderiza o livro para conferir que nada quebrou.
   Depois do merge, o mesmo workflow publica o livro em `/documentacao/` do portal. Não há
   `quarto publish`.

## 9. Marcar o que o PR mudou

Para a revisão, gere uma cópia da página com as alterações marcadas em relação à versão
publicada no portal:

```bash
python $SCRIPTS/marcar_alteracoes.py \
  docs/_book/pipelines/<nome>.html /tmp/<nome>-marcado.html \
  --publicada https://gestaogovbr.github.io/colibri/documentacao/pipelines/<nome>.html
```

A cópia ganha, no canto inferior direito, a caixa "Marcar alterações em relação à página
publicada" (marcada ao abrir), a contagem de blocos novos (verde), alterados (amarelo) e
removidos (vermelho, riscados, no lugar onde estavam) e botões ▲ ▼ para ir de uma
alteração a outra. A comparação é por bloco (título, parágrafo, item, linha de tabela,
bloco de código) e ignora a numeração das seções. Uma página que ainda não foi publicada
(a URL dá 404) aparece toda como nova. `--publicada` também aceita um arquivo ou
`<ref>:<caminho>` do git.

Nunca publique no livro a cópia marcada: ela serve à prévia como artefato (passo 10) e a
quem abre o HTML localmente. Confira a marcação numa captura de tela, como no passo 7, com `--virtual-time-budget=3000`
no Chrome para o script rodar antes da captura.

## 10. Prévia como artefato (opcional)

Para mostrar a página antes do merge, gere um HTML autocontido: copie o capítulo e o
dicionário para uma pasta de rascunho com um `_quarto.yml` de tipo `default`, tema
`[cosmo, colibri.scss]`, `toc: true`, `number-sections: true` e `embed-resources: true`;
tire o `# título` (vai para o `title:` do front matter, com `subtitle: "Pipelines do Colibri"`)
e troque links relativos por URLs do portal. Título do artefato: `Pipeline de <fonte> ·
Pipelines do Colibri`.
Depois:

```bash
quarto render <nome>.qmd
python $SCRIPTS/marcar_alteracoes.py <pasta>/<nome>.html <pasta>/<nome>-marcado.html \
  --publicada https://gestaogovbr.github.io/colibri/documentacao/pipelines/<nome>.html
python $SCRIPTS/posprocessar_artifact.py \
  <nome>-marcado.html index.html --busca "Documentação do pipeline ... do Colibri, para desenvolvedores e analistas. ..."
```

O visualizador bloqueia CSS e scripts em `data:` (a página sairia sem estilo); o script os
torna inline e põe a meta `claude:search`. Publique o `index.html` com `publish_files` e
ponha o link da prévia na descrição do PR.
