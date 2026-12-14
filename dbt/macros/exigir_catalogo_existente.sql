{#
  Hook on-run-start: interrompe o dbt quando o catálogo anexado como `lake` está vazio.

  Se o arquivo do attach.path do target não existe, o DuckLake cria um catálogo vazio sem
  avisar, e o dbt gravaria nele um lake novo, em vez de usar o que está no bucket. Isso
  acontece, por exemplo, ao rodar `dbt run --target bruno` antes de baixar o catálogo do
  bucket do target bruno.

  Só vale para os comandos que gravam (run, build, seed, snapshot). Para começar um lake do
  zero de propósito, passe --vars '{permitir_catalogo_vazio: true}'; os pipelines fazem isso
  sozinhos quando o bucket ainda não tem catálogo.
#}
{% macro exigir_catalogo_existente() %}
  {% if execute and flags.WHICH in ('run', 'build', 'seed', 'snapshot') and not var('permitir_catalogo_vazio', false) %}
    {% set consulta %}
      select
        (select count(*) from duckdb_tables() where database_name = 'lake')
        + (select count(*) from duckdb_views() where database_name = 'lake' and not internal)
    {% endset %}
    {% set objetos = run_query(consulta).columns[0].values()[0] %}
    {% if objetos == 0 %}
      {{ exceptions.raise_compiler_error(
        "O catálogo do target '" ~ target.name ~ "' está vazio: nenhuma tabela nem view no `lake`. "
        ~ "Provavelmente o arquivo do attach.path não tinha sido baixado, e o DuckLake criou um catálogo novo. "
        ~ "Baixe o catálogo do bucket do target com `colibri sincronizar --target " ~ target.name ~ "` "
        ~ "(ou `colibri bucket clone --target " ~ target.name ~ "`) e rode de novo. "
        ~ "Para começar um lake do zero de propósito, passe --vars '{permitir_catalogo_vazio: true}'."
      ) }}
    {% endif %}
  {% endif %}
{% endmacro %}
