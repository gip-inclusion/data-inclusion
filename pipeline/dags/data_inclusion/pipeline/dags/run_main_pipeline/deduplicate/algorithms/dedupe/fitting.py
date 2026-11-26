"""Fitting a `dedupe` model: what it compares structures on, and how it learns.

This is where the model is designed. A change here only reaches the pipeline
once a model fitted with it replaces the committed one.
"""

import hashlib
import random

import datetimetype
import dedupe
import dedupe.variables
import numpy as np

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.algorithms.dedupe import (  # noqa: E501
    matcher,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.records import Record

# dedupe learns how to find candidate pairs on a sample of the structures.
# the memory it needs grows with the square of this size: 5000 structures
# take more than 13 GB
SAMPLE_SIZE = 2000

SEED = 0

MATCH = "match"
DISTINCT = "distinct"


def variables() -> list:
    """What two structures are compared on. Those of the production model."""
    return [
        dedupe.variables.String("nom", name="nom", crf=True),
        dedupe.variables.String("commune", name="commune", has_missing=True),
        dedupe.variables.String("adresse", name="adresse", has_missing=True),
        dedupe.variables.LatLong("location", name="location", has_missing=True),
        dedupe.variables.ShortString(
            "code_postal", name="code_postal", has_missing=True
        ),
        dedupe.variables.ShortString("code_insee", name="code_insee"),
        dedupe.variables.ShortString("siren", name="siren", has_missing=True),
        dedupe.variables.ShortString("siret", name="siret", has_missing=True),
        dedupe.variables.ShortString("telephone", name="telephone", has_missing=True),
        dedupe.variables.ShortString("courriel", name="courriel", has_missing=True),
        dedupe.variables.ShortString("source", name="source"),
        datetimetype.DateTime("date_maj", name="date_maj"),
        # fields that say more together than each on its own
        dedupe.variables.Interaction("siret", "siren"),
        dedupe.variables.Interaction(
            "commune",
            "adresse",
            "location",
            "code_postal",
            "code_insee",
        ),
    ]


def _sample(*, records: dict[str, Record]) -> dict[str, Record]:
    """About `SAMPLE_SIZE` records, the same ones from one run to the next."""
    rate = max(1, len(records) // SAMPLE_SIZE)
    return {
        id_: record
        for id_, record in records.items()
        # not `hash`, which changes from one process to the next
        if int(hashlib.md5(id_.encode()).hexdigest(), 16) % rate == 0
    }


def fit(
    *,
    records: dict[str, Record],
    labels: list[dict],
    recall: float,
    threshold: float | None = None,
) -> matcher.DedupeMatcher:
    # dedupe draws the pairs it learns the blocking from. this does not make
    # a fit reproducible: dedupe also uses generators it seeds itself
    random.seed(SEED)
    np.random.seed(SEED)

    deduper = dedupe.Dedupe(variables(), num_cores=matcher.NUM_CORES)
    # the labels first: dedupe then takes their structures into account
    # without them being part of the sample
    deduper.mark_pairs(
        {
            value: [
                (records[label["left"]], records[label["right"]])
                for label in labels
                if label["label"] == value
            ]
            # pairs labelled otherwise teach nothing to dedupe
            for value in (MATCH, DISTINCT)
        }
    )
    deduper.prepare_training(_sample(records=records))
    deduper.train(recall=recall)
    # frees the sample and the pairs
    deduper.cleanup_training()

    return matcher.DedupeMatcher(deduper=deduper, threshold=threshold, recall=recall)
