{{ config(enabled=var('catmats_incremental_habilitado', false)) }}

WITH intervalos AS (
    SELECT
        *,
        LAG(valido_ate) OVER w AS fim_anterior,
        ROW_NUMBER() OVER w AS posicao
    FROM {{ ref('int_catmats__versoes_itens') }}
    WINDOW w AS (PARTITION BY fonte, ambiente, codigoItem ORDER BY ordem_aplicacao)
)

SELECT *
FROM intervalos
WHERE (posicao > 1 AND (fim_anterior IS NULL OR fim_anterior > valido_de))
   OR valido_ate <= valido_de
