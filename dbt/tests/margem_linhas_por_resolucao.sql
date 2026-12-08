-- Toda resolução que lista prefixos precisa estar em stg_margem__itens_resolucao, com o mesmo
-- número de linhas informado em qtd_prefixos_ncm. Ficam de fora as resoluções da
-- CIIA-PAC que tratam de conteúdo local, e não de margem de preferência.
{{ config(tags=['margem_preferencia']) }}

SELECT
    r.resolucao,
    r.qtd_prefixos_ncm,
    count(e.resolucao) AS linhas
FROM {{ ref('stg_margem__resolucoes') }} AS r
LEFT JOIN {{ ref('stg_margem__itens_resolucao') }} AS e ON e.resolucao = r.resolucao
WHERE r.qtd_prefixos_ncm > 0
    AND r.resolucao NOT IN ('ciiapac_1', 'ciiapac_5')
GROUP BY r.resolucao, r.qtd_prefixos_ncm
HAVING count(e.resolucao) != r.qtd_prefixos_ncm
