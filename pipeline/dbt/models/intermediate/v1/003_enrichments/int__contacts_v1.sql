WITH contacts AS (
    SELECT * FROM {{ ref('int__union_contacts_v1') }}
),

courriels_verifies AS (
    SELECT
        courriel,
        has_hardbounced,
        was_objected_to
    FROM {{ ref('int__courriels_verifies_v1') }}
),

telephones AS (
    SELECT
        input_telephone,
        telephone,
        is_french_mobile
    FROM {{ source('python_models', 'int__telephones_v1') }}
),

final AS (
    SELECT
        contacts.id                        AS "id",
        CASE
            WHEN
                courriels_verifies.courriel IS NOT NULL
                AND courriels_verifies.was_objected_to
                THEN NULL
            ELSE contacts.contact_nom_prenom
        END                                AS "contact_nom_prenom",
        CASE
            WHEN
                courriels_verifies.courriel IS NOT NULL
                AND (
                    courriels_verifies.was_objected_to
                    OR courriels_verifies.has_hardbounced
                )
                THEN NULL
            ELSE contacts.courriel
        END                                AS "courriel",
        CASE
            WHEN
                courriels_verifies.courriel IS NOT NULL
                AND courriels_verifies.was_objected_to
                THEN NULL
            ELSE telephones.telephone
        END                                AS "telephone",
        CASE
            WHEN
                courriels_verifies.courriel IS NOT NULL
                AND courriels_verifies.was_objected_to
                THEN FALSE
            ELSE COALESCE(telephones.is_french_mobile, FALSE)
        END                                AS "_is_telephone_mobile",
        courriels_verifies.was_objected_to AS "rgpd_notice_was_objected_to",
        courriels_verifies.has_hardbounced AS "rgpd_notice_has_hardbounced"
    FROM contacts
    LEFT JOIN courriels_verifies
        ON
            contacts.courriel = courriels_verifies.courriel
    LEFT JOIN telephones
        ON
            contacts.telephone = telephones.input_telephone
)

SELECT * FROM final
