{{ config(
    database='lake',
    tags=['intermediate', 'ncm']
) }}

-- Versões de cada código NCM a partir do histórico de deltas (stg_ncm__mudancas_codigos).
-- Cada evento abre uma versão e fecha a anterior do mesmo código; um evento de exclusão
-- só fecha.

{# Separador dos níveis em `caminho`, definido em dbt_project.yml. O teste em
   descricao (_ncm__models.yml) garante que ele não aparece em nenhuma descrição. #}
{% set separador_caminho = var('ncm_separador_caminho') %}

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
),

codigos AS (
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
    END                                  AS nivel_descricao,
    -- 1 = Capítulo (2 dígitos), 2 = Posição (4), 3 = Subposição 1 (5), 4 = Subposição 2 (6),
    -- 5 = Item (7), 6 = Subitem (8)
    CASE LENGTH(codigo)
        WHEN 2 THEN 1
        WHEN 4 THEN 2
        WHEN 5 THEN 3
        WHEN 6 THEN 4
        WHEN 7 THEN 5
        WHEN 8 THEN 6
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
),

-- Caminho: as descrições dos níveis de cima até o próprio código, na ordem da hierarquia.
-- Cada nível entra com a versão vigente no fim da versão do código (ou hoje, se ela é a
-- vigente), para a versão vigente nunca mostrar um capítulo desatualizado.
caminhos AS (
    SELECT
        c.codigo,
        c.valido_de,
        STRING_AGG(nivel_acima.descricao, '{{ separador_caminho }}' ORDER BY n.tamanho) AS caminho
    FROM codigos AS c
    JOIN (VALUES (2), (4), (5), (6), (7), (8)) AS n (tamanho)
        ON n.tamanho <= LENGTH(c.codigo)
    JOIN codigos AS nivel_acima
        ON nivel_acima.codigo = LEFT(c.codigo, n.tamanho)
        AND nivel_acima.valido_de <= COALESCE(c.valido_ate, TIMESTAMPTZ 'infinity')
        AND COALESCE(nivel_acima.valido_ate, TIMESTAMPTZ 'infinity') >= COALESCE(c.valido_ate, TIMESTAMPTZ 'infinity')
    GROUP BY c.codigo, c.valido_de
)

SELECT
    c.codigo                             AS prefixo_codigo,
    c.codigo_formatado                   AS prefixo_formatado,
    c.descricao,
    c.nivel_descricao,
    c.nivel,
    c.capitulo_codigo,
    c.posicao_codigo,
    c.subposicao1_codigo,
    c.subposicao2_codigo,
    c.item_codigo,
    k.caminho,
    c.data_inicio,
    c.data_fim,
    c.tipo_ato_inicio,
    c.numero_ato_inicio,
    c.ano_ato_inicio,
    c.valido_de,
    c.valido_ate,
    c.vigente
FROM codigos AS c
LEFT JOIN caminhos AS k USING (codigo, valido_de)
