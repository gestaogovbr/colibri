{{ config(
    database='lake',
    tags=['intermediate', 'ncm']
) }}

{# Separador dos níveis em `caminho`, definido em dbt_project.yml. O teste em
   int_ncm__versoes_codigos.descricao garante que ele não aparece em nenhuma descrição. #}
{% set separador_caminho = var('ncm_separador_caminho') %}

-- Lookup prefixo → subitem: para cada nó da NCM vigente (capítulo, posição, subposições,
-- item e o próprio subitem), todos os subitens (8 dígitos) que ele abrange.

WITH nos AS (
    SELECT codigo, codigo_formatado, descricao, nivel
    FROM {{ ref('int_ncm__versoes_codigos') }}
    WHERE is_current AND nivel IS NOT NULL
),

subitens AS (
    SELECT * FROM nos WHERE nivel = 'Subitem'
),

-- Pares (nó, subitem) em que o nó abrange o subitem, incluindo o subitem consigo mesmo
abrangencias AS (
    SELECT
        no.codigo           AS prefixo,
        no.codigo_formatado AS prefixo_formatado,
        no.descricao        AS descricao_prefixo,
        s.codigo,
        s.codigo_formatado,
        s.descricao,
        s.nivel
    FROM subitens AS s
    JOIN nos AS no ON STARTS_WITH(s.codigo, no.codigo)
)

SELECT
    prefixo,
    prefixo_formatado,
    codigo,
    codigo_formatado,
    descricao,
    nivel,
    LEFT(codigo, 2)                                                        AS capitulo_codigo,
    ANY_VALUE(descricao_prefixo) FILTER (LENGTH(prefixo) = 2) OVER subitem AS capitulo_descricao,
    STRING_AGG(descricao_prefixo, '{{ separador_caminho }}') OVER (
        subitem ORDER BY LENGTH(prefixo)
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    )                                                                      AS caminho
FROM abrangencias
WINDOW subitem AS (PARTITION BY codigo)
