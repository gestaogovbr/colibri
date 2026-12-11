-- Prefixos com margem em vigor que não existem na tabela NCM atual (código extinto ou
-- digitado errado, ou tabela NCM desatualizada). Nos marts, aparecem com
-- consta_na_ncm_vigente falso.
{{ config(severity='warn', tags=['margem_preferencia']) }}

SELECT
    d.comissao,
    d.prefixo_ncm,
    d.resolucao
FROM {{ ref('int_margem__vigencia_prefixos') }} AS d
WHERE d.ativa
    AND d.prefixo_ncm NOT IN (SELECT prefixo FROM {{ ref('int_ncm__prefixos') }})
