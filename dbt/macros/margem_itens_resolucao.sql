{% macro margem_itens_resolucao(resolucao) %}
    {% set aba = 'res_' ~ resolucao %}
    {% set path = 's3://' ~ var('bucket_arquivos') ~ '/raw/resolucoes_cics_e_ciia_pac/' ~ var('margem_arquivo_resolucoes') %}

    SELECT
        '{{ resolucao }}'                                                AS resolucao,
        TRY_CAST(trim(num_linha) AS INTEGER)                             AS num_linha,
        trim(ncm)                                                        AS prefixo_ncm,
        trim(regra_de_origem)                                            AS margem_normal_comprovante,
        round(TRY_CAST(trim(margem_normal)         AS DOUBLE) / 100, 4)  AS margem_normal_pct,
        replace(nullif(trim(regra_de_qualificacao), ''), ' ', '_')       AS margem_adicional_comprovante,
        round(TRY_CAST(trim(margem_adicional)      AS DOUBLE) / 100, 4)  AS margem_adicional_pct,
        trim(grupo_de_produtos)                                          AS grupo_de_produtos,
        trim(comentario)                                                 AS comentario
    FROM read_xlsx('{{ path }}', sheet='{{ aba }}', all_varchar=true)
    WHERE trim(resolucao) = '{{ resolucao }}' AND trim(ncm) IS NOT NULL AND trim(ncm) != ''
{% endmacro %}
