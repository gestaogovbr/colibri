{{ config(
    database='lake',
    tags=['intermediate', 'ncm']
) }}

-- Versões de cada código NCM a partir do histórico de deltas (stg_ncm__mudancas_codigos).
-- Cada evento abre uma versão e fecha a anterior do mesmo código; um evento de exclusão
-- só fecha.

WITH versoes AS (
    SELECT
        codigo,
        codigo_formatado,
        descricao,
        data_inicio,
        data_fim,
        tipo_ato_inicio,
        numero_ato_inicio,
        ano_ato_inicio,
        excluido,
        extraido_em AS valido_de,
        -- 1 microssegundo (a precisão do TIMESTAMP) antes da carga seguinte: mantém o fim
        -- inclusivo sem deixar valido_ate < valido_de quando duas cargas caem no mesmo dia.
        LEAD(extraido_em) OVER (PARTITION BY codigo ORDER BY extraido_em)
            - INTERVAL '1 microsecond' AS valido_ate
    FROM {{ ref('stg_ncm__mudancas_codigos') }}
)

SELECT
    codigo,
    codigo_formatado,
    descricao,
    CASE LENGTH(codigo)
        WHEN 2 THEN 'Capítulo'
        WHEN 4 THEN 'Posição'
        WHEN 5 THEN 'Subposição 1'
        WHEN 6 THEN 'Subposição 2'
        WHEN 7 THEN 'Item'
        WHEN 8 THEN 'Subitem'
    END                                  AS nivel,
    LEFT(codigo, 2)                      AS capitulo_codigo,
    -- Prefixo de cada nível acima do código; nulo se o código é mais curto que o nível
    CASE WHEN LENGTH(codigo) >= 4 THEN LEFT(codigo, 4) END AS posicao_codigo,
    CASE WHEN LENGTH(codigo) >= 5 THEN LEFT(codigo, 5) END AS subposicao1_codigo,
    CASE WHEN LENGTH(codigo) >= 6 THEN LEFT(codigo, 6) END AS subposicao2_codigo,
    CASE WHEN LENGTH(codigo) >= 7 THEN LEFT(codigo, 7) END AS item_codigo,
    data_inicio,
    -- A API usa uma data muito distante (31/12/9999) para "sem fim previsto"
    CASE
        WHEN data_fim <= DATE '{{ var("ncm_data_fim_maxima") }}' THEN data_fim
    END                                  AS data_fim,
    tipo_ato_inicio,
    numero_ato_inicio,
    ano_ato_inicio,
    valido_de,
    valido_ate,
    valido_ate IS NULL                   AS vigente
FROM versoes
WHERE NOT excluido
