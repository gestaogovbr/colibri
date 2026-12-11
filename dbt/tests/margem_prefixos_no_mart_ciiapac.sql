-- Todo prefixo das resoluções CIIA-PAC deve aparecer no mart, já que uma resolução não
-- revoga a anterior. Isso vale também para o que não consta na NCM vigente.
{{ config(severity='warn', tags=['margem_preferencia']) }}

SELECT e.prefixo_ncm, e.resolucao, e.num_linha
FROM {{ ref('stg_margem__itens_resolucao') }} AS e
JOIN {{ ref('stg_margem__resolucoes') }} AS r ON r.resolucao = e.resolucao
WHERE r.comissao = 'ciiapac'
    AND e.prefixo_ncm NOT IN (SELECT prefixo_ncm FROM {{ ref('mrt_margem__ncms_ciiapac') }})
