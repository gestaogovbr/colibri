{{ config(
    materialized='view',
    database='lake',
    tags=['marts', 'margem_preferencia']
) }}

-- prefixo que não consta na NCM vigente não é descartado: entra como está na resolução, marcado
SELECT
    COALESCE(ncm.codigo, d.prefixo_ncm) AS ncm,
    ncm.codigo IS NOT NULL              AS consta_na_ncm_vigente,
    v.resolucao_inicial,
    v.vigente_desde,
    d.* EXCLUDE (comissao, ultima, ativa)
FROM {{ ref('int_margem__vigencia_prefixos') }} AS d
LEFT JOIN {{ ref('int_ncm__prefixos') }} AS ncm
    ON ncm.prefixo = d.prefixo_ncm
JOIN {{ ref('int_margem__inicio_cobertura_ncm') }} AS v
    ON v.comissao = d.comissao AND v.ncm = COALESCE(ncm.codigo, d.prefixo_ncm)
WHERE d.comissao = 'ciiapac'
    AND d.ativa
