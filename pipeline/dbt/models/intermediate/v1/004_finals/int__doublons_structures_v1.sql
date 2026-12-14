WITH resultats AS (
    SELECT * FROM {{ source('python_models', 'int__resultats_deduplication_v1') }}
),

final AS (
    SELECT
        cluster_id,
        score,
        structure_id,
        SPLIT_PART(structure_id, '--', 1)       AS "source",
        COUNT(*) OVER (PARTITION BY cluster_id) AS "size"
    FROM resultats
)

SELECT * FROM final
