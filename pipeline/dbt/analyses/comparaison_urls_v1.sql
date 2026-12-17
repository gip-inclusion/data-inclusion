-- Links that the new check (`int__urls_verifiees_v1`) would change in the marts, compared with the
-- current one (`int__urls_v1`). To remove after the switch.
--
-- To run it, from the dbt directory:
--     dbt show --select comparaison_urls_v1 --limit 100 --output json
--
-- One row per source and field. It counts uses, not distinct URLs: a link shared by 800 structures
-- counts 800 times.
--
-- - total: all the links, including those that do not change.
-- - added: only the new check publishes a link. Mostly links that the current check drops at the
--   first failure, and the new one after 3 failures over at least 7 days.
-- - removed: only the current check publishes a link. These are malformed URLs and, from the 8th day
--   after the first run, links that keep failing. The ones to review before the switch.
-- - rewritten: both publish a link, but not the same one. Mostly redirects: the current check
--   follows them all, the new one only the permanent ones. A slash at the end is ignored.
-- - missing: the new check has not seen the link yet. Close to 0, except when new links have arrived
--   since its last run.
--
-- A dead link (404, 410) that both checks publish counts as unchanged.
--
-- To read examples, replace the last SELECT with:
--     SELECT * FROM final WHERE difference = 'removed'

WITH liens AS (
    SELECT
        source,
        'site_web' AS "champ",
        site_web   AS "input_url"
    FROM {{ ref('int__union_structures_v1') }}
    UNION ALL
    SELECT
        source,
        'accessibilite_lieu' AS "champ",
        accessibilite_lieu   AS "input_url"
    FROM {{ ref('int__union_structures_v1') }}
    UNION ALL
    SELECT
        source,
        'lien_mobilisation' AS "champ",
        lien_mobilisation   AS "input_url"
    FROM {{ ref('int__union_services_v1') }}
),

final AS (
    SELECT
        liens.source,
        liens.champ,
        liens.input_url,
        actuel.url            AS "url_actuelle",
        nouveau.url           AS "nouvelle_url",
        resultats.status_code AS "status_code",
        resultats.error       AS "error",
        CASE
            WHEN resultats.input_url IS NULL THEN 'missing'
            WHEN actuel.url IS NULL AND nouveau.url IS NULL THEN 'same'
            WHEN actuel.url IS NULL THEN 'added'
            WHEN nouveau.url IS NULL THEN 'removed'
            -- the current check always adds a slash after the host
            WHEN RTRIM(actuel.url, '/') = RTRIM(nouveau.url, '/') THEN 'same'
            ELSE 'rewritten'
        END                   AS "difference"
    FROM liens
    LEFT JOIN {{ ref('int__urls_v1') }} AS actuel
        ON liens.input_url = actuel.input_url AND actuel.status_code > 0
    LEFT JOIN {{ ref('int__urls_verifiees_v1') }} AS nouveau
        ON liens.input_url = nouveau.input_url
    LEFT JOIN {{ source('python_models', 'int__resultats_urls_v1') }} AS resultats
        ON liens.input_url = resultats.input_url
    WHERE liens.input_url IS NOT NULL
)

SELECT
    source,
    champ,
    COUNT(*)                                           AS "total",
    COUNT(*) FILTER (WHERE difference = 'added')     AS "added",
    COUNT(*) FILTER (WHERE difference = 'removed')   AS "removed",
    COUNT(*) FILTER (WHERE difference = 'rewritten') AS "rewritten",
    COUNT(*) FILTER (WHERE difference = 'missing')   AS "missing"
FROM final
GROUP BY source, champ
ORDER BY source, champ
