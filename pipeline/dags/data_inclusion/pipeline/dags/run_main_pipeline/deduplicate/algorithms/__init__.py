"""The deduplication algorithms, by the name a model keeps in its params.

Each one is imported when asked for: finding duplicates in the pipeline does
not load what is only needed to fit a model.
"""

from data_inclusion.pipeline.dags.run_main_pipeline.deduplicate.matcher import (
    Fit,
    Matcher,
)

DEFAULT = "dedupe"


class UnknownAlgorithmError(Exception):
    pass


def matcher_class(*, algorithm: str) -> type[Matcher]:
    if algorithm == "dedupe":
        from .dedupe import matcher

        return matcher.DedupeMatcher
    raise UnknownAlgorithmError(algorithm)


def fit_function(*, algorithm: str = DEFAULT) -> Fit:
    if algorithm == "dedupe":
        from .dedupe import fitting

        return fitting.fit
    raise UnknownAlgorithmError(algorithm)
