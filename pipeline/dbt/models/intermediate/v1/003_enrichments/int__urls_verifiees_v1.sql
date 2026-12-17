WITH resultats AS (
    SELECT * FROM {{ source('python_models', 'int__resultats_urls_v1') }}
),

final AS (
    SELECT
        input_url,
        CASE
            -- malformed
            WHEN cleaned_url IS NULL THEN NULL
            -- dead: several failures in a row, over several days
            WHEN failure_count >= 3 AND last_checked_at - first_failure_at >= INTERVAL '7 days' THEN NULL
            -- not checked yet, or no success yet: `resolved_url` is not set
            ELSE COALESCE(resolved_url, cleaned_url)
        END AS "url"
    FROM resultats
)

SELECT * FROM final
