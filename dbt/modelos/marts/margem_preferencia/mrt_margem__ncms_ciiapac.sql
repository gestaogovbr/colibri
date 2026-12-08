{{ config(
    materialized='view',
    database='lake',
    tags=['marts', 'margem_preferencia']
) }}

SELECT
    ncm.codigo AS ncm,
    v.resolucao_inicial,
    v.vigente_desde,
    d.* EXCLUDE (comissao, ultima, ativa)
FROM {{ ref('int_margem__ncm_prefixos') }} AS d
JOIN {{ ref('int_ncm__prefixos') }} AS ncm
    ON ncm.prefixo = d.prefixo_ncm
JOIN {{ ref('int_margem__ncm_vigencia') }} AS v
    ON v.comissao = d.comissao AND v.ncm = ncm.codigo
WHERE d.comissao = 'ciiapac'
    AND d.ativa
