{{ config(
    materialized='table',
    database='lake',
    tags=['staging', 'margem_preferencia'],
    contract={'enforced': true}
) }}

{% set resolucoes = [
    'cics_1', 'cics_3', 'cics_4', 'cics_7', 'cics_8', 'cics_9', 'cics_10',
    'ciiapac_3', 'ciiapac_4',
] %}

-- uma linha por linha da planilha: a deduplicação e o fim da vigência ficam no intermediate
WITH base AS (

    {% for resolucao in resolucoes %}
        {{ margem_eventos(resolucao) }}
        {{ "UNION ALL" if not loop.last }}
    {% endfor %}

)

SELECT
    ROW_NUMBER() OVER (ORDER BY r.vigencia_inicio, base.resolucao, base.num_linha)
                                     AS id_evento_margem,
    base.resolucao,
    base.num_linha,
    r.vigencia_inicio::DATE          AS data_evento,
    base.prefixo_ncm,
    base.margem_normal_comprovante,
    base.margem_normal_pct,
    base.margem_adicional_comprovante,
    base.margem_adicional_pct,
    NULL::VARCHAR                    AS margem_sustentabilidade_comprovante,
    NULL::DECIMAL(3,2)               AS margem_sustentabilidade_pct,
    base.grupo_de_produtos,
    base.comentario
FROM base
JOIN {{ ref('stg_margem__resolucoes') }} AS r ON r.id = base.resolucao
ORDER BY id_evento_margem
