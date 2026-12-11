{{ config(
    materialized='table',
    database='lake',
    tags=['intermediate', 'margem_preferencia'],
    contract={'enforced': true}
) }}

-- Desde quando cada NCM tem margem sem interrupção, em cada comissão. Mudar o
-- percentual ou o prefixo que abrange o NCM não reinicia a contagem.
WITH coberturas AS (
    SELECT
        d.comissao,
        -- prefixo fora da NCM vigente entra como está na resolução
        COALESCE(ncm.codigo, d.prefixo_ncm) AS ncm,
        d.resolucao,
        d.data_inicio,
        COALESCE(d.data_fim, DATE '9999-12-31') AS data_fim
    FROM {{ ref('int_margem__vigencia_prefixos') }} AS d
    LEFT JOIN {{ ref('int_ncm__prefixos') }} AS ncm
        ON ncm.prefixo = d.prefixo_ncm
),

marcadas AS (
    SELECT
        *,
        -- começa um período novo quando nenhum intervalo anterior alcança a véspera deste
        COALESCE(
            data_inicio > MAX(data_fim) OVER (
                PARTITION BY comissao, ncm
                ORDER BY data_inicio
                RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL 1 DAY PRECEDING
            ) + 1,
            TRUE
        ) AS inicia_periodo
    FROM coberturas
),

ultimo_periodo AS (
    SELECT
        comissao,
        ncm,
        MAX(data_inicio) FILTER (WHERE inicia_periodo) AS vigente_desde
    FROM marcadas
    GROUP BY comissao, ncm
)

SELECT
    m.comissao,
    m.ncm,
    MIN(m.resolucao) AS resolucao_inicial,
    u.vigente_desde
FROM ultimo_periodo AS u
JOIN marcadas AS m
    ON m.comissao = u.comissao AND m.ncm = u.ncm AND m.data_inicio = u.vigente_desde
GROUP BY m.comissao, m.ncm, u.vigente_desde
