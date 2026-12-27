{{ config(
    enabled=var('catmats_incremental_habilitado', false),
    materialized='view',
    database='lake',
    tags=['staging', 'catmats', 'catmats_incremental']
) }}

SELECT *
FROM {{ source('catmats_incremental', 'catmats_eventos') }}
