# Parquet resources published on
# https://www.data.gouv.fr/datasets/base-sirene-des-entreprises-et-de-leurs-etablissements-siren-siret
#
# Only the columns used by the staging models are imported.
FILES = {
    "etablissement_historique": {
        "url": "https://www.data.gouv.fr/api/1/datasets/r/2b3a0c79-f97b-46b8-ac02-8be6c1f01a8c",
        "columns": [
            "siret",
            "dateDebut",
            "etatAdministratifEtablissement",
            "changementEtatAdministratifEtablissement",
        ],
    },
    "etablissement_succession": {
        "url": "https://www.data.gouv.fr/api/1/datasets/r/6ea8c0d2-a4b9-4ea2-ba63-7ec89c2dd4f4",
        "columns": [
            "siretEtablissementPredecesseur",
            "siretEtablissementSuccesseur",
            "dateLienSuccession",
        ],
    },
    # not used by any model
    # "stock_unite_legale": {
    #     "url": "https://www.data.gouv.fr/api/1/datasets/r/350182c9-148a-46e0-8389-76c2ec1374a3",
    #     "columns": [],
    # },
    "stock_etablissement": {
        "url": "https://www.data.gouv.fr/api/1/datasets/r/a29c1297-1f92-4e2a-8f6b-8c902ce96c5f",
        "columns": [
            "siret",
            "etatAdministratifEtablissement",
        ],
    },
}
