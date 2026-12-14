---
name: documentar-pipeline
description: Escreve ou atualiza o capítulo de um pipeline do Colibri (NCM, NF-e, margem etc.) na parte "Pipelines" do livro Quarto em docs/, com dicionário de dados gerado dos .yml do dbt, consultas SQL testadas no lake e conferência das menções a modelos e colunas no portal e no livro. Use quando pedirem para documentar um pipeline, atualizar a página de um pipeline depois de mudar modelos ou colunas, ou conferir se a documentação cita os nomes certos.
---

# Documentar um pipeline do Colibri

Cada pipeline tem um capítulo no livro (`docs/`, branch `docs-projeto-mvp`), na parte
**Pipelines**. O capítulo explica o pipeline a quem vai rodá-lo ou consultar suas tabelas:
de onde vêm os dados, como o pipeline funciona, o que cada modelo e coluna significa, como
consultar e o que pode dar errado. O exemplo de referência é `docs/pipelines/ncm.qmd`.

O capítulo serve **a desenvolvedores e a analistas**: não o apresente como parte do guia do
desenvolvedor (nem em título, subtítulo, descrição ou texto de busca) nem do guia do
analista. Escreva cada seção para quem vai usá-la: as consultas, o dicionário e os cuidados
de leitura sem pressupor que o leitor conhece o código; o fluxo, o passo a passo da primeira
execução e os arquivos para quem vai rodar ou alterar o pipeline.

A skill e seus scripts vivem na `main`; o livro, na `docs-projeto-mvp`. Trabalhe num worktree
do livro (passo 1) e chame os scripts pelo caminho do clone da `main`, que tem `utils/` e o
`dbt/profiles.yml` que eles usam:

```bash
SCRIPTS=<clone da main>/.claude/skills/documentar-pipeline/scripts
alias python=<clone da main>/env/bin/python   # o ambiente do colibri, com duckdb, yaml e click
```

Eles rodam de qualquer pasta do repositório (os caminhos do git são resolvidos pela raiz)
e leem o código de um ref do git, não do disco:

| Script | O que faz |
|---|---|
| `gerar_dicionario.py` | gera o dicionário de dados (`_<fonte>-dicionario.qmd`) a partir dos `.yml` do dbt e, com `--target`, dos tipos do catálogo |
| `verificar_mencoes.py` | confere se portal, README e livro citam modelos e colunas que existem no código |
| `testar_consultas.py` | roda, só para leitura, cada `colibri lake query "..."` da página e mostra a saída |
| `marcar_alteracoes.py` | põe na página renderizada uma caixa de seleção que marca o que o PR mudou em relação à página publicada |
| `posprocessar_artifact.py` | prepara o HTML do Quarto para publicar como artefato no claude.ai (opcional) |

## 1. Onde trabalhar

- O livro vive na branch `docs-projeto-mvp`. Crie uma branch a partir dela, num worktree
  à parte para não mexer na branch de código em que o usuário está:
  `git worktree add ../wt-docs -b docs/pipeline-<fonte> origin/docs-projeto-mvp`.
  Os passos seguintes rodam dentro desse worktree.
- O código descrito pode ainda não estar na `main` (um PR aberto). Nesse caso, leia o
  código do ref do PR (`git show origin/<branch>:<arquivo>`) e ponha no topo da página um
  `callout-note` dizendo que a página descreve o PR #N, ainda não mesclado.
- Página: `docs/pipelines/<nome>.qmd`, com o mesmo nome de `colibri pipeline run --apenas <nome>`.
- Registre o capítulo em `docs/_quarto.yml`, na parte Pipelines. A parte fica **no fim** de
  `chapters:`: no Quarto, todo capítulo listado depois de um `part:` entra nessa parte.

  ```yaml
      - part: Pipelines
        chapters:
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
  --ref-codigo origin/main \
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
python $SCRIPTS/verificar_mencoes.py \
  --fonte <fonte> --ref-codigo origin/main
```

Por padrão lê `site/index.html` (portal), `README.md` e `docs/` do disco; `--ref-docs`
lê de um ref. Aponta modelos citados que não existem (ex.: nomes antigos no
`06-guia-analista.qmd` ou no portal) e, na página do pipeline, nomes entre crases que não
aparecem no código. Nomes antigos citados de propósito (aviso de migração) entram num
comentário na página: `<!-- verificar_mencoes: ignorar stg_ncm int_ncm__prefixos -->`.
O portal (`site/`) fica na `main`: corrigir um nome lá é um PR à parte para a `main`.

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

1. Commit na branch de docs (mensagem em português, imperativa; sem `Co-Authored-By` do
   Claude; não commite `docs/_book`). Nunca pule os hooks do pre-commit.
2. Pergunte antes de dar push e abrir o PR para `docs-projeto-mvp`.
3. Depois do merge, a publicação é manual e também pede confirmação: `quarto publish
   gh-pages` em `docs/`, e em seguida `gh workflow run pages.yml` (o workflow copia o
   gh-pages para `/documentacao/` do portal).

## 9. Marcar o que o PR mudou

Para a revisão, gere uma cópia da página com as alterações marcadas em relação à versão
publicada (a da branch `gh-pages`; faça `git fetch` antes). Rode dentro do repositório:

```bash
python $SCRIPTS/marcar_alteracoes.py \
  docs/_book/pipelines/<nome>.html /tmp/<nome>-marcado.html \
  --publicada origin/gh-pages:pipelines/<nome>.html
```

A cópia ganha, no canto inferior direito, a caixa "Marcar alterações em relação à página
publicada" (marcada ao abrir), a contagem de blocos novos (verde), alterados (amarelo) e
removidos (vermelho, riscados, no lugar onde estavam) e botões ▲ ▼ para ir de uma
alteração a outra. A comparação é por bloco (título, parágrafo, item, linha de tabela,
bloco de código) e ignora a numeração das seções. Uma página que ainda não está na
`gh-pages` aparece toda como nova. `--publicada` também aceita a URL da página no portal
ou um arquivo.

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
# dentro do repositório, para o git achar a gh-pages:
python $SCRIPTS/marcar_alteracoes.py <pasta>/<nome>.html <pasta>/<nome>-marcado.html \
  --publicada origin/gh-pages:pipelines/<nome>.html
python $SCRIPTS/posprocessar_artifact.py \
  <nome>-marcado.html index.html --busca "Documentação do pipeline ... do Colibri, para desenvolvedores e analistas. ..."
```

O visualizador bloqueia CSS e scripts em `data:` (a página sairia sem estilo); o script os
torna inline e põe a meta `claude:search`. Publique o `index.html` com `publish_files` e
ponha o link da prévia na descrição do PR.
