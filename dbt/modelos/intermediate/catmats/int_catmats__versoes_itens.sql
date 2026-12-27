{{ config(
    enabled=var('catmats_incremental_habilitado', false),
    materialized='view',
    database='lake',
    tags=['intermediate', 'catmats', 'catmats_incremental']
) }}

WITH intervalos AS (
    SELECT
        *,
        instante_vigencia AS valido_de,
        LEAD(instante_vigencia) OVER (
            PARTITION BY fonte, ambiente, codigoItem
            ORDER BY ordem_aplicacao
        ) AS valido_ate
    FROM {{ ref('stg_catmats__mudancas_itens') }}
)

-- Fim exclusivo. DELETE encerra o intervalo anterior, sem abrir uma versão.
SELECT
    * EXCLUDE (instante_vigencia),
    valido_ate IS NULL AS vigente
FROM intervalos
WHERE operacao <> 'DELETE'
