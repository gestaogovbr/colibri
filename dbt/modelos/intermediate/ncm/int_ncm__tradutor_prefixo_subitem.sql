{{ config(
    database='lake',
    tags=['intermediate', 'ncm']
) }}

-- Tradutor prefixo → subitem: para cada nó da NCM vigente (capítulo, posição, subposições,
-- item e o próprio subitem), todos os subitens (8 dígitos) que ele abrange.

WITH nos AS (
    SELECT prefixo_codigo, descricao, nivel_descricao, nivel, caminho
    FROM {{ ref('int_ncm__prefixos_versoes') }}
    WHERE vigente AND nivel IS NOT NULL
)

-- Pares (nó, subitem) em que o nó abrange o subitem, incluindo o subitem consigo mesmo
SELECT
    prefixo.prefixo_codigo AS prefixo_codigo,
    prefixo.descricao AS prefixo_descricao,
    prefixo.nivel_descricao AS prefixo_nivel_descricao,
    prefixo.nivel     AS prefixo_nivel,
    prefixo.caminho   AS prefixo_caminho,
    subitem.prefixo_codigo AS subitem_codigo,
    subitem.descricao AS subitem_descricao,
    subitem.nivel_descricao AS subitem_nivel_descricao,
    subitem.nivel     AS subitem_nivel,
    subitem.caminho   AS subitem_caminho
FROM nos AS subitem
JOIN nos AS prefixo ON STARTS_WITH(subitem.prefixo_codigo, prefixo.prefixo_codigo)
WHERE subitem.nivel = 6  -- Subitem
