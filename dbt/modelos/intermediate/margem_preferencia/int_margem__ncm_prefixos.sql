{{ config(
    materialized='table',
    database='lake',
    tags=['intermediate', 'margem_preferencia'],
    contract={'enforced': true}
) }}

WITH eventos AS (
    SELECT
        e.prefixo_ncm,
        e.resolucao,
        r.comissao,
        e.data_evento                  AS data_inicio,
        e.margem_normal_comprovante,
        e.margem_normal_pct,
        e.margem_adicional_comprovante,
        e.margem_adicional_pct,
        e.margem_sustentabilidade_comprovante,
        e.margem_sustentabilidade_pct,
        e.grupo_de_produtos,
        e.comentario,
        e.num_linha
    FROM {{ ref('stg_margem__eventos') }} e
    JOIN {{ ref('stg_margem__resolucoes') }} r
        ON e.resolucao = r.id
),

-- código repetido: vale a maior margem; resolucao e num_linha desempatam de forma determinística
dedup AS (
    SELECT * EXCLUDE (num_linha)
    FROM eventos
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY comissao, prefixo_ncm, data_inicio
        ORDER BY (
            COALESCE(margem_normal_pct, 0)
            + COALESCE(margem_adicional_pct, 0)
            + COALESCE(margem_sustentabilidade_pct, 0)
        ) DESC, resolucao, num_linha
    ) = 1
),

-- cada resolução CICS revoga toda a lista da anterior
listas_cics AS (
    SELECT
        data_inicio,
        LEAD(data_inicio) OVER (ORDER BY data_inicio) AS proxima_data
    FROM (SELECT DISTINCT data_inicio FROM dedup WHERE comissao = 'cics')
),

intervalos AS (
    SELECT
        d.*,
        -- CICS: até a lista seguinte. CIIA-PAC: até o mesmo prefixo ser redefinido
        CASE d.comissao
            WHEN 'cics' THEN l.proxima_data
            ELSE LEAD(d.data_inicio) OVER (PARTITION BY d.comissao, d.prefixo_ncm ORDER BY d.data_inicio)
        END AS proxima_data
    FROM dedup d
    LEFT JOIN listas_cics l
        ON d.comissao = 'cics' AND d.data_inicio = l.data_inicio
)

SELECT
    prefixo_ncm,
    resolucao,
    comissao,
    data_inicio,
    -- CAST necessário: DATE - INTERVAL retorna TIMESTAMP no DuckDB (issue #66)
    CAST(proxima_data - INTERVAL 1 DAY AS DATE) AS data_fim,
    margem_normal_comprovante,
    margem_normal_pct,
    margem_adicional_comprovante,
    margem_adicional_pct,
    margem_sustentabilidade_comprovante,
    margem_sustentabilidade_pct,
    grupo_de_produtos,
    comentario,
    ROW_NUMBER() OVER (PARTITION BY comissao, prefixo_ncm ORDER BY data_inicio DESC) = 1 AS ultima,
    ultima AND proxima_data IS NULL AS ativa
FROM intervalos
