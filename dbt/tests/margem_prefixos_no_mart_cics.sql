-- Todo prefixo da lista CICS em vigor (a mais recente) deve aparecer no mart. Isso vale
-- também para o que não consta na NCM vigente. As listas anteriores ficam de fora porque
-- foram revogadas.
{{ config(severity='warn', tags=['margem_preferencia']) }}

WITH eventos AS (
    SELECT e.prefixo_ncm, e.resolucao, e.num_linha, e.data_inicio
    FROM {{ ref('stg_margem__eventos') }} AS e
    JOIN {{ ref('stg_margem__resolucoes') }} AS r ON r.resolucao = e.resolucao
    WHERE r.comissao = 'cics'
)

SELECT prefixo_ncm, resolucao, num_linha
FROM eventos
WHERE data_inicio = (SELECT max(data_inicio) FROM eventos)
    AND prefixo_ncm NOT IN (SELECT prefixo_ncm FROM {{ ref('mrt_margem__ncms_cics') }})
