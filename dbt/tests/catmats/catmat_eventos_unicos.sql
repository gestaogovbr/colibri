{{ config(enabled=var('catmats_incremental_habilitado', false)) }}

SELECT lote_id, codigoItem
FROM {{ ref('stg_catmats__mudancas_itens') }}
GROUP BY lote_id, codigoItem
HAVING COUNT(*) <> 1
