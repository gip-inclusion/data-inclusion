"""Fitting a `dedupe` model: which structures it compares, and on what.

This is where the model is designed. A change here only reaches the pipeline
once a model fitted with it replaces the committed one.
"""

import io

import dedupe
import dedupe.variables
from dedupe import predicates
from dedupe.predicates import CompoundPredicate, SimplePredicate

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.algorithms.dedupe import (  # noqa: E501
    matcher,
)
from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.records import Record

MATCH = "match"
DISTINCT = "distinct"


def variables() -> list:
    """What two structures are compared on."""
    return [
        dedupe.variables.String("nom", name="nom", crf=True),
        # the words two names share, whatever their order and what is around.
        # every word counts the same: counting common words for less would
        # take the words of all the names, which the model would then hold,
        # and the model is public
        dedupe.variables.Set("nom_mots", name="nom_mots", has_missing=True),
        dedupe.variables.String("commune", name="commune", has_missing=True),
        dedupe.variables.String("adresse", name="adresse", has_missing=True),
        dedupe.variables.LatLong("location", name="location", has_missing=True),
        dedupe.variables.ShortString(
            "code_postal", name="code_postal", has_missing=True
        ),
        dedupe.variables.ShortString("code_insee", name="code_insee", has_missing=True),
        # the same place or not, when both addresses are verified. the codes
        # above, as typed, can be close without being the same
        dedupe.variables.Exact(
            "code_postal_verifie", name="code_postal_verifie", has_missing=True
        ),
        dedupe.variables.Exact(
            "code_insee_verifie", name="code_insee_verifie", has_missing=True
        ),
        # the same number or not: two numbers a few digits apart are two
        # organisations, not nearly the same one
        dedupe.variables.Exact("siren", name="siren", has_missing=True),
        dedupe.variables.Exact("siret", name="siret", has_missing=True),
        dedupe.variables.ShortString("telephone", name="telephone", has_missing=True),
        dedupe.variables.ShortString("courriel", name="courriel", has_missing=True),
        # the domains of the email and of the site, compared together:
        # structures of the same organisation often have different emails
        # on the same domain, or the email of one is on the site of the other
        dedupe.variables.Set("domaines", name="domaines", has_missing=True),
        # same source or not: a distance between the names of two sources
        # would mean nothing
        dedupe.variables.Exact("source", name="source"),
        # fields that say more together than each on its own
        dedupe.variables.Interaction(
            "commune",
            "adresse",
            "location",
            "code_postal",
            "code_insee",
        ),
        # structures in the same building are the same one when their names
        # share words, where the same name elsewhere is often another branch
        dedupe.variables.Interaction("nom_mots", "adresse"),
        # the town hall, the social centre: the same words in two communes
        # are two structures
        dedupe.variables.Interaction("nom_mots", "code_insee_verifie"),
    ]


def blocking_rules() -> list:
    """Which structures are compared: those that share what one rule asks for.

    Two structures no rule puts together are never compared, and so never
    merged. dedupe can learn such rules, from a sample it draws at random: two
    fits then compare different pairs. Written here, a fit only depends on
    the variables and the labels.

    The evaluation report tells how many pairs the rules compare, and which
    labelled duplicates they miss.
    """

    def same(field: str) -> SimplePredicate:
        return SimplePredicate(predicates.wholeFieldPredicate, field)

    def all_of(*rules: SimplePredicate) -> CompoundPredicate:
        return CompoundPredicate(rules)

    return [
        same("siret"),
        # the organisation, where it is
        all_of(same("siren"), same("code_postal")),
        # not the phone alone: networks give the same number to all their sites
        all_of(same("telephone"), same("code_postal")),
        same("courriel"),
        all_of(
            SimplePredicate(predicates.commonSetElementPredicate, "domaines"),
            same("code_postal"),
        ),
        # the same address, whatever the order of its words
        all_of(SimplePredicate(predicates.fingerprint, "adresse"), same("code_postal")),
        all_of(
            SimplePredicate(predicates.commonTwoElementsPredicate, "nom_mots"),
            same("code_postal"),
        ),
        # for structures without an address or a postal code
        all_of(
            SimplePredicate(predicates.fingerprint, "nom"),
            SimplePredicate(predicates.fingerprint, "commune"),
        ),
    ]


def fit(
    *,
    records: dict[str, Record],
    labels: list[dict],
    threshold: float | None = None,
) -> matcher.DedupeMatcher:
    deduper = dedupe.Dedupe(variables(), num_cores=matcher.NUM_CORES)

    # pairs labelled otherwise teach nothing
    examples = {
        value: [
            (records[label["left"]], records[label["right"]])
            for label in labels
            if label["label"] == value
        ]
        for value in (MATCH, DISTINCT)
    }
    # how much each variable counts. this is the first half of what
    # `Dedupe.train` does, the second being to learn blocking rules
    deduper.classifier.fit(
        deduper.data_model.distances(examples[MATCH] + examples[DISTINCT]),
        [1] * len(examples[MATCH]) + [0] * len(examples[DISTINCT]),
    )
    deduper.predicates = blocking_rules()

    # a model is its variables, its classifier and its rules. reading them
    # back gives the same object as loading a saved model
    settings = io.BytesIO()
    matcher.write_settings(deduper=deduper, file=settings)
    settings.seek(0)
    return matcher.DedupeMatcher(
        deduper=dedupe.StaticDedupe(settings, num_cores=matcher.NUM_CORES),
        threshold=threshold,
    )
