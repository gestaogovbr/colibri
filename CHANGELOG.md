# Changelog

Mudanças relevantes de cada versão do colibri, para quem usa o lake ou a CLI. O formato
segue o [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/). Nas versões 0.x, nomes
de tabelas, colunas e comandos ainda podem mudar; essas mudanças ficam em **Atenção ao atualizar**.

## [Não lançado]

### Atenção ao atualizar

- `colibri pipeline run` usa o target `dev` por padrão. Para gravar em produção, passe
  `--target prod`. A opção `--bucket` saiu: o bucket vem do target ([#164](https://github.com/gestaogovbr/colibri/pull/164)).
- Revise o seu `dbt/profiles.yml` com base no novo `dbt/profiles_template.yml`: cada target
  passa a ter o seu catálogo local e, fora da produção, a CLI exige
  `override_data_path: true` ([#116](https://github.com/gestaogovbr/colibri/pull/116), [#164](https://github.com/gestaogovbr/colibri/pull/164)).
- As tabelas da NCM mudaram de nome e de colunas ([#156](https://github.com/gestaogovbr/colibri/pull/156), [#157](https://github.com/gestaogovbr/colibri/pull/157)). Consultas que usam
  os nomes antigos precisam ser ajustadas:

  | Antes | Agora |
  |---|---|
  | `stg_ncm` | `stg_ncm__mudancas_codigos` |
  | `int_ncm` | `int_ncm__prefixos_versoes` |
  | `int_ncm_prefixos` | `int_ncm__tradutor_prefixo_subitem` |

  Principais colunas renomeadas:

  - `int_ncm__prefixos_versoes`: `codigo` virou `prefixo_codigo`, e `is_current` virou
    `vigente`.
  - `int_ncm__tradutor_prefixo_subitem`: `prefixo` virou `prefixo_codigo`, e `codigo`
    virou `subitem_codigo`.

  Nas duas primeiras tabelas, o código agora vem sem pontos (`01012100`). A versão com
  pontos está em `codigo_formatado` e `prefixo_formatado`.

### Adicionado

- `colibri bucket clone`: deixa um bucket igual a outro, copiando no próprio servidor só o
  que mudou. O que existe no destino e não na origem é apagado ([#129](https://github.com/gestaogovbr/colibri/pull/129)).
- `colibri lake backup` e `colibri pipeline backup`: cópia de segurança de tabelas e views
  do lake ([#151](https://github.com/gestaogovbr/colibri/pull/151)).
- `colibri lake ui-local`: abre a UI do DuckDB com o catálogo local de um target, somente
  leitura por padrão; `--escrita` libera alterações ([#149](https://github.com/gestaogovbr/colibri/pull/149), [#154](https://github.com/gestaogovbr/colibri/pull/154)).
- Opção `--target` em `pipeline run`, `sincronizar` e `bucket clone` ([#164](https://github.com/gestaogovbr/colibri/pull/164)).
- `stg_margem__resolucoes` traz mais campos do cadastro de resoluções ([#130](https://github.com/gestaogovbr/colibri/pull/130)).
- [Página de apresentação](https://gestaogovbr.github.io/colibri/) do projeto ([#141](https://github.com/gestaogovbr/colibri/pull/141)).
- Parte **Pipelines** na documentação, com a
  [linhagem dos modelos](https://gestaogovbr.github.io/colibri/documentacao/pipelines/linhagem.html),
  um grafo interativo das tabelas e das suas colunas ([#192](https://github.com/gestaogovbr/colibri/pull/192)), e o
  [capítulo da NCM](https://gestaogovbr.github.io/colibri/documentacao/pipelines/ncm.html),
  com dicionário de dados e consultas prontas ([#179](https://github.com/gestaogovbr/colibri/pull/179)).
- Para quem desenvolve: skill `documentar-pipeline`, que escreve e confere o capítulo de um
  pipeline, com a seção correspondente no guia do desenvolvedor ([#177](https://github.com/gestaogovbr/colibri/pull/177), [#178](https://github.com/gestaogovbr/colibri/pull/178)).

### Alterado

- O pipeline da NCM grava só os códigos incluídos, alterados ou excluídos desde a última
  carga. Sem mudança na fonte, nada é gravado ([#157](https://github.com/gestaogovbr/colibri/pull/157)).
- O dbt para com erro quando o catálogo local está vazio, em vez de começar um lake novo
  sem avisar ([#164](https://github.com/gestaogovbr/colibri/pull/164)).
- O pipeline de margens lê a planilha de resoluções de 06/12/2026 ([#130](https://github.com/gestaogovbr/colibri/pull/130), [#181](https://github.com/gestaogovbr/colibri/pull/181)).
- Descrições dos modelos da NCM revistas e completadas ([#155](https://github.com/gestaogovbr/colibri/pull/155)).
- As fontes da documentação ficam em `docs/`, na `main`, e o site é publicado a cada merge que
  mexe nelas ([#183](https://github.com/gestaogovbr/colibri/pull/183)).

### Corrigido

- Os comandos `colibri lake` com `--bucket` usam uma cópia temporária do catálogo e não
  sobrescrevem mais o `meta.ducklake` local ([#164](https://github.com/gestaogovbr/colibri/pull/164)).
- Os pipelines gravam no mesmo catálogo que baixam e enviam ao bucket ([#153](https://github.com/gestaogovbr/colibri/pull/153), [#164](https://github.com/gestaogovbr/colibri/pull/164)).
- Códigos excluídos da NCM deixam de aparecer como vigentes ([#157](https://github.com/gestaogovbr/colibri/pull/157)).

## [0.1.0] - 2026-12-01

Primeira versão, em estado alfa.

- CLI `colibri` para listar tabelas, rodar SQL, exportar para parquet e abrir a UI do DuckDB.
- Pipelines de ingestão e modelos dbt em camadas sobre DuckLake, com compras do
  ComprasGov/PNCP, NF-e, NCM, margens de preferência e tradutor CATMAT → NCM.
- Testes de dados no dbt e testes unitários no CI.
- Licença GPL-3.0-or-later.

A cobertura de cada base, as limitações e a lista completa de mudanças estão nas
[notas da versão](https://github.com/gestaogovbr/colibri/releases/tag/v0.1.0).

[Não lançado]: https://github.com/gestaogovbr/colibri/compare/v0.1.0...main
[0.1.0]: https://github.com/gestaogovbr/colibri/releases/tag/v0.1.0
