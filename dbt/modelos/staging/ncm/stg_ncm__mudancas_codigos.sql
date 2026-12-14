{{ config(
    materialized='incremental',
    incremental_strategy='append',
    database='lake',
    tags=['staging', 'ncm']
) }}

{# Histórico de deltas da NCM: cada carga acrescenta só os códigos que mudaram.
   O arquivo é gerado e apagado por ingestion/ncm/pipeline.py, que informa o caminho
   em --vars ncm_delta. Sem ele, o modelo não grava nada: falha em run/build (um
   --full-refresh vazio apagaria o histórico) e compila vazio no resto (docs, compile). #}
{% set arquivo = var('ncm_delta', none) %}
{% if arquivo is none and execute and flags.WHICH in ('run', 'build') %}
    {{ exceptions.raise_compiler_error(
        "stg_ncm__mudancas_codigos só roda pelo pipeline: colibri pipeline run --apenas ncm"
    ) }}
{% endif %}

SELECT
    codigo::VARCHAR            AS codigo,
    codigo_formatado::VARCHAR  AS codigo_formatado,
    descricao::VARCHAR         AS descricao,
    data_inicio::DATE          AS data_inicio,
    data_fim::DATE             AS data_fim,
    tipo_ato_inicio::VARCHAR   AS tipo_ato_inicio,
    numero_ato_inicio::VARCHAR AS numero_ato_inicio,
    ano_ato_inicio::INTEGER    AS ano_ato_inicio,
    excluido::BOOLEAN          AS excluido,
    extraido_em::TIMESTAMPTZ   AS extraido_em
{% if arquivo is none %}
FROM (
    SELECT
        NULL AS codigo, NULL AS codigo_formatado, NULL AS descricao,
        NULL AS data_inicio, NULL AS data_fim,
        NULL AS tipo_ato_inicio, NULL AS numero_ato_inicio, NULL AS ano_ato_inicio,
        NULL AS excluido, NULL AS extraido_em
)
WHERE false
{% else %}
FROM read_parquet('{{ arquivo }}')
{% endif %}
